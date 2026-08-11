"""Unit tests for the deterministic Scala `dbutils.fs.ls` → `OciFs.ls` rewriter.

Validates:
  - Injection triggers when a %scala cell references `dbutils.fs.ls(`
  - Also triggers when a %scala cell already references `OciFs.ls(` but the
    notebook has no `object OciFs` definition (P0 defect scenario — retry-loop
    hook rewrites cells in place before save-back sees them)
  - Rewrite replaces `dbutils.fs.ls(` → `OciFs.ls(` in every %scala cell
  - Config path is parameterized (no hardcoded Navi path in the emitted helper)
  - Idempotent: no-op on a second pass
  - Python cells with `dbutils.fs.ls` remain UNTOUCHED (aidp_compat handles them)

The on-cluster Scala semantics of the helper itself (FileNotFoundException on
missing path, FileInfo shape, prefix vs object handling) were validated live
during design — see /tmp/test_scala_sdk_helper_v2.py in the design doc.

Usage:
    pytest tests/test_scala_oci_fs_ls_helper.py -v
    python3 tests/test_scala_oci_fs_ls_helper.py
"""
import ast
import os
import sys
import types

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(REPO, "scripts/job_migrate.py")


def _extract(names):
    with open(SRC) as f:
        tree = ast.parse(f.read())
    kept = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Assign)):
            name = getattr(node, "name", None) or (
                node.targets[0].id if (isinstance(node, ast.Assign)
                                       and isinstance(node.targets[0], ast.Name))
                else None
            )
            if name in names:
                kept.append(node)
        elif isinstance(node, ast.Import):
            for a in node.names:
                if a.name in ("re",):
                    kept.append(node); break
    mod = types.ModuleType("m")
    mod.__file__ = SRC
    src = ast.unparse(ast.Module(body=kept, type_ignores=[]))
    exec(src, mod.__dict__)
    return mod


_JM = _extract({
    "_AIDP_IMPORT_LINE",
    "OCI_CONFIG_PATH",
    "_oci_fs_ls_helper_source",
    "_SCALA_DBUTILS_FS_LS_RE",
    "_SCALA_OCIFS_LS_RE",
    "_cell_looks_scala",
    "_scala_active_ranges",
    "_has_active_dbutils_fs_ls",
    "_has_active_ocifs_ls",
    "_rewrite_dbutils_fs_ls_active",
    "_ensure_oci_fs_ls_helper",
})
_JM.tprint = print  # stub the module's progress logger
# re is used in the extracted namespace; ensure importable
import re as _re_mod
_JM.re = _re_mod


def _cell(src):
    return {"cell_type": "code", "source": [src]}


def _md(src):
    return {"cell_type": "markdown", "source": [src]}


def _has_helper(cells):
    """After the P1c REPL-redef fix, the helper is wrapped in `object OciFs`
    (not top-level `def _oci_fs_ls`). Check for the object marker."""
    return any(
        "object OciFs" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )


def _has_rewrite(cells):
    return any(
        "OciFs.ls(" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    ) and not any(
        "dbutils.fs.ls(" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )


# ═══════════════════════════════════════════════════════════════════════
def test_helper_source_interpolates_config_path():
    out = _JM._oci_fs_ls_helper_source("/some/other/Config")
    assert '"/some/other/Config"' in out, "config path must be interpolated"
    assert "sachin-connection-keys" not in out, \
        "hardcoded Navi path leaked into template"


def test_helper_source_uses_default_when_not_overridden():
    default = _JM.OCI_CONFIG_PATH
    out = _JM._oci_fs_ls_helper_source(default)
    assert f'"{default}"' in out


def test_helper_source_declares_expected_symbols():
    out = _JM._oci_fs_ls_helper_source("/x/y")
    for sym in ("object OciFs", "case class FileInfo", "def ls(uri", "lazy val client",
                "FileNotFoundException", "%scala"):
        assert sym in out, f"missing {sym!r} in helper source"


# ═══════════════════════════════════════════════════════════════════════
def test_no_op_when_no_scala_dbutils_ls():
    cells = [_cell("import numpy as np"), _cell('print("hi")')]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert len(got) == 2, "should not have inserted a helper cell"
    assert not _has_helper(got)


def test_no_op_on_python_dbutils_fs_ls():
    """Python cells that use dbutils.fs.ls via aidp_compat MUST NOT trigger
    the Scala helper. That's aidp_compat's job."""
    cells = [_cell("dbutils.fs.ls('/foo')")]  # NO %scala prefix → python
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert not _has_helper(got)
    # source still references dbutils.fs.ls (not rewritten)
    assert "dbutils.fs.ls" in "".join(got[0].get("source", []))


def test_injects_when_scala_cell_uses_dbutils_fs_ls():
    cells = [_cell("%scala\nval x = dbutils.fs.ls(\"oci://a@b/c/\").toString")]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert len(got) == 2, "should have prepended a helper cell"
    assert _has_helper(got)
    # Cell 0 is the helper (must be %scala)
    helper_src = "".join(got[0].get("source", []))
    assert helper_src.lstrip().startswith("%scala"), helper_src[:80]
    assert "object OciFs" in helper_src
    # User's cell now uses OciFs.ls, not dbutils.fs.ls
    user_src = "".join(got[1].get("source", []))
    assert "OciFs.ls(" in user_src
    assert "dbutils.fs.ls(" not in user_src


def test_rewrites_multiple_calls_across_cells():
    cells = [
        _cell("%scala\nval a = dbutils.fs.ls(p1)"),
        _cell("%scala\nval b = dbutils.fs.ls(p2)"),
        _cell("%scala\nval c = if (dbutils.fs.ls(p3).nonEmpty) 1 else 0"),
    ]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    # First cell should be the injected helper
    assert _has_helper(got)
    # Every original scala cell (now shifted by 1) has the rewrite
    for c in got[1:]:
        src = "".join(c.get("source", []))
        assert "OciFs.ls(" in src
        assert "dbutils.fs.ls(" not in src


def test_idempotent_on_second_pass():
    """Running twice must not double-insert the helper or re-rewrite."""
    cells = [_cell("%scala\nval x = dbutils.fs.ls(p)")]
    first = _JM._ensure_oci_fs_ls_helper(list(cells))
    n1 = len(first)
    second = _JM._ensure_oci_fs_ls_helper(list(first))
    assert len(second) == n1, "helper duplicated on second pass"
    # Only ONE helper cell in the final list
    helper_count = sum(1 for c in second if c.get("cell_type") == "code"
                       and "object OciFs" in "".join(c.get("source", [])))
    assert helper_count == 1


def test_ignores_markdown_cells():
    cells = [
        _md("# some markdown\ndbutils.fs.ls('x')"),
        _cell("%scala\ndbutils.fs.ls(p)"),
    ]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert _has_helper(got)
    # Markdown untouched
    assert "dbutils.fs.ls" in "".join(got[-2].get("source", []))


def test_helper_inserted_before_first_code_cell():
    """Helper must run before any user Scala cell that calls OciFs.ls."""
    cells = [_cell("%scala\nprintln(dbutils.fs.ls(x).size)")]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    # The injected cell contains `object OciFs`; the user cell contains
    # `OciFs.ls(` (after rewrite). Helper's index must precede user's.
    helper_idx = next(i for i, c in enumerate(got)
                      if "object OciFs" in "".join(c.get("source", [])))
    user_idx = next(i for i, c in enumerate(got)
                    if "OciFs.ls(x)" in "".join(c.get("source", []))
                    and "object OciFs" not in "".join(c.get("source", [])))
    assert helper_idx < user_idx, \
        f"helper at index {helper_idx} must come before user cell at {user_idx}"


def test_matches_only_word_boundary():
    """`_SCALA_DBUTILS_FS_LS_RE` must not match hypothetical variants like
    `xdbutils.fs.ls` or `dbutils_fs_ls`."""
    # These should NOT match:
    for src in [
        "%scala\nval x = xdbutils.fs.ls(p)",
        "%scala\nval x = mydbutils.fs.ls(p)",
    ]:
        cells = [_cell(src)]
        got = _JM._ensure_oci_fs_ls_helper(list(cells))
        assert not _has_helper(got), \
            f"false-positive rewrite on {src!r}"


def test_matches_across_whitespace():
    cells = [_cell("%scala\nval x = dbutils.fs.ls  (path)")]  # extra ws before (
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert _has_helper(got), "helper should trigger on `dbutils.fs.ls   (`"
    user = "".join(got[1].get("source", []))
    assert "OciFs.ls(" in user


def test_custom_config_path_flows_through():
    """When _ensure_oci_fs_ls_helper is called with a specific config_path,
    the injected helper embeds that exact path (parameterization works)."""
    cells = [_cell("%scala\nval x = dbutils.fs.ls(p)")]
    got = _JM._ensure_oci_fs_ls_helper(list(cells), config_path="/customer/keys/config")
    helper_src = "".join(got[0].get("source", []))
    assert '"/customer/keys/config"' in helper_src


# ═══════════════════════════════════════════════════════════════════════
# P0 defect regression: retry-loop hook rewrites cells in place before
# save-back sees them, so a saved cell may only have `OciFs.ls(` and no
# `dbutils.fs.ls(` marker. Without gate case (2), save-back would skip
# injection → notebook ships with calls to an undefined `object OciFs`.
# ═══════════════════════════════════════════════════════════════════════
def test_p0_injection_triggers_when_cells_have_ocifs_ls_and_no_object():
    """The P0 scenario — retry hook rewrote cells; save-back must still inject."""
    cells = [_cell('%scala\nval x = OciFs.ls("oci://a@b/c/")')]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert _has_helper(got), \
        "P0 regression: cell with OciFs.ls but no object OciFs was NOT injected"
    # Helper cell prepended, user cell shifts to index 1
    assert len(got) == 2
    assert "object OciFs" in "".join(got[0].get("source", []))


def test_p0_no_double_inject_when_object_already_present():
    """Positive-idempotent path — a cell already carrying the object OciFs
    definition (from prior save-back run) must not trigger another injection."""
    cells = [
        _cell('%scala\nobject OciFs { def ls(uri: String) = Seq.empty }'),
        _cell('%scala\nval x = OciFs.ls("oci://a@b/c/")'),
    ]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    assert len(got) == 2, "should NOT have inserted a second helper cell"
    # Count `object OciFs` occurrences across cells — must remain 1
    occurrences = sum(
        "object OciFs" in "".join(c.get("source", []))
        for c in got if c.get("cell_type") == "code"
    )
    assert occurrences == 1, f"expected 1 object OciFs cell, got {occurrences}"


def test_p0_mixed_dbutils_and_ocifs_triggers_once():
    """Notebook with both raw dbutils.fs.ls (rewritten now) and pre-existing
    OciFs.ls (from prior fix loop) still gets exactly ONE helper cell."""
    cells = [
        _cell('%scala\nval a = dbutils.fs.ls(p1)'),
        _cell('%scala\nval b = OciFs.ls(p2)'),
    ]
    got = _JM._ensure_oci_fs_ls_helper(list(cells))
    injections = sum(
        "object OciFs" in "".join(c.get("source", []))
        for c in got if c.get("cell_type") == "code"
    )
    assert injections == 1
    # First cell got rewritten
    assert "OciFs.ls(p1)" in "".join(got[1].get("source", []))
    # Second cell unchanged
    assert "OciFs.ls(p2)" in "".join(got[2].get("source", []))


# ═══════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    fns = [(n, f) for n, f in globals().items()
           if n.startswith("test_") and callable(f)]
    failures = []
    for name, fn in fns:
        try:
            fn()
            print(f"  ✓ {name}")
        except AssertionError as e:
            failures.append((name, str(e)))
            print(f"  ✗ {name}\n      {e}")
    print("=" * 60)
    if failures:
        print(f"✗ {len(failures)} FAILURE(S) out of {len(fns)}")
        sys.exit(1)
    print(f"✓ ALL {len(fns)} TESTS PASSED")
