"""Test suite for Fix 7r (aidp_dbutils rewrite) and Fix 7s (DBX bare-abs %run resolution).

Fix 7r  — `_rewrite_dbutils_api_renames` rewrites `from aidp_dbutils import _DBUtils`
          + companion `dbutils = _DBUtils(...)` init (paren-balanced multi-line safe).
Fix 7s  — DBX bare-abs prefixes (Users/, Repos/, Shared/, Workspace/) are treated as
          absolute (equivalent to /Workspace/<raw>), not relative. Applied to ALL
          %run resolvers found in scripts/job_migrate.py (there are 6+).

Runs offline — no cluster, no network. Every fix change should keep this suite green.

Usage:
    pytest tests/test_fix_7r_7s.py -v
    # or standalone:
    python3 tests/test_fix_7r_7s.py
"""
import ast
import os
import re
import sys
import types
from typing import Any, Dict, Optional

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(REPO, "scripts/job_migrate.py")


def _load_module():
    """Extract Fix 7r/7s helpers from job_migrate.py without executing the full
    module (which would drag in heavy runtime deps). Uses ast to keep only the
    functions/constants under test."""
    with open(SRC) as f:
        tree = ast.parse(f.read())

    wanted_funcs = {
        "_rewrite_dbutils_api_renames",
        "_rewrite_internal_paths",
        "_match_close_paren",
        "_split_top_level_args",
        "_reshape_taskvalues_set",
        "_reshape_taskvalues_get",
        "_pos_is_commented",
        "normalize_nb_path",
        "_fix_notebook_run_timeout",
        "_tag_positional",
        "_get_kw_default",
    }
    wanted_names = {"_OLD_NB_BASES", "_DBX_ABS_PREFIXES", "_TV_SET_RE", "_TV_GET_RE"}

    keep = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted_funcs:
            keep.append(node)
        elif isinstance(node, ast.Assign):
            for tgt in node.targets:
                if isinstance(tgt, ast.Name) and tgt.id in wanted_names:
                    keep.append(node)
                    break

    mod = types.ModuleType("job_migrate_partial")
    mod.re = re
    mod.os = os
    mod.Optional = Optional
    mod.Dict = Dict
    mod.Any = Any
    mod.tprint = lambda *a, **k: None
    mod.EXPORT_BASE = ""

    mod_ast = ast.Module(body=keep, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    exec(compile(mod_ast, SRC, "exec"), mod.__dict__)

    # Mock helpers called by _rewrite_internal_paths but not under test here.
    mod._fix_notebook_run_timeout = lambda s: s
    mod._apply_field_learned_swaps = lambda s: s
    mod._apply_catalog_remap = lambda s: s
    mod._normalize_table_refs = lambda s: (s, False)
    return mod


M = _load_module()


# ═══════════════════════ Fix 7r: aidp_dbutils rewrite ═══════════════════════

def test_7r_realworld_case():
    """The exact 63-char cell shape that appears in customer notebooks — the
    canonical legacy import + init pattern that used to require an Opus
    round-trip to rewrite. Fix 7r handles it deterministically."""
    src = "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(oidlUtils)"
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils, displayHTML, sql, translate_path" in out
    assert "from aidp_dbutils" not in out
    assert "# dbutils = _DBUtils(oidlUtils)" in out


def test_7r_import_only_no_init():
    src = "from aidp_dbutils import _DBUtils\nprint('after import')"
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils" in out
    assert "print('after import')" in out


def test_7r_idempotent_already_migrated():
    src = "from aidp_compat import dbutils, displayHTML, sql, translate_path"
    out = M._rewrite_dbutils_api_renames(src)
    assert out.strip() == src.strip()


def test_7r_no_op_unrelated():
    src = "import pandas as pd\nx = 1 + 2\n"
    out = M._rewrite_dbutils_api_renames(src)
    assert out == src


def test_7r_commented_lines_untouched():
    src = "# from aidp_dbutils import _DBUtils\n# dbutils = _DBUtils(oidlUtils)"
    out = M._rewrite_dbutils_api_renames(src)
    assert out == src


def test_7r_indented_import_preserves_whitespace():
    src = "def setup():\n    from aidp_dbutils import _DBUtils\n    dbutils = _DBUtils(oidlUtils)\n"
    out = M._rewrite_dbutils_api_renames(src)
    assert "    from aidp_compat import dbutils" in out
    assert "# dbutils = _DBUtils(oidlUtils)" in out


def test_7r_composable_with_notebook_exit():
    src = "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(oidlUtils)\ndbutils.notebook.exit('x')\n"
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils" in out
    assert "oidlUtils.notebook.exit('x')" in out


def test_7r_defect1_trailing_comment_on_import():
    """Regression: trailing inline comment must not block rewrite."""
    src = "from aidp_dbutils import _DBUtils  # legacy shim\ndbutils = _DBUtils(oidlUtils)\n"
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils" in out
    assert "aidp_dbutils" not in out


def test_7r_defect2_multiline_init():
    """Regression: multi-line _DBUtils(...) init must be commented out entirely."""
    src = (
        "from aidp_dbutils import _DBUtils\n"
        "dbutils = _DBUtils(\n"
        "    spark,\n"
        "    dbutils_original,\n"
        ")\n"
        "print('after')\n"
    )
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils" in out
    # Every line of the init should be commented
    assert "# dbutils = _DBUtils(" in out
    assert "print('after')" in out
    # No uncommented `_DBUtils` reference (would be NameError at runtime)
    uncommented = [l for l in out.split("\n") if "_DBUtils" in l and not l.lstrip().startswith("#")]
    assert not uncommented, f"uncommented _DBUtils refs: {uncommented}"


def test_7r_defect3_nested_parens_in_init():
    src = "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(build_thing(x, y))\n"
    out = M._rewrite_dbutils_api_renames(src)
    assert "from aidp_compat import dbutils" in out
    assert "# dbutils = _DBUtils(build_thing(x, y))" in out


def test_7r_idempotency_across_forms():
    """Second application must produce byte-identical output — critical for %run pass loops."""
    cases = {
        "real": "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(oidlUtils)",
        "trailing-comment": "from aidp_dbutils import _DBUtils  # legacy shim\ndbutils = _DBUtils(oidlUtils)",
        "multi-line": "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(\n    spark,\n)\n",
        "nested-parens": "from aidp_dbutils import _DBUtils\ndbutils = _DBUtils(build_thing(x, y))",
    }
    for label, src in cases.items():
        out1 = M._rewrite_dbutils_api_renames(src)
        out2 = M._rewrite_dbutils_api_renames(out1)
        assert out1 == out2, f"idempotency failed for {label}"


# ═══════════════════════ Fix 7s: DBX bare-abs %run resolution ═══════════════════════
#
# Path constants below use generic placeholder values (user@example.com, sample job
# names) but preserve the *shape* of the real-world regression: a cross-user %run
# targeting a Databricks bare-absolute `Users/<email>/<notebook>` path from within
# a nested inline in another user's directory. Do not simplify the shape — the
# bug only manifests when the caller notebook lives in a different subdirectory
# than the target and the target uses a DBX bare-abs prefix.

MIGRATED_BASE = (
    "/Workspace/sample/migration_run/aidp_migrate/"
    "job_sample_v1/notebooks"
)
ALL_UTILS_PATH = (
    "/Workspace/sample/migration_run/dbx_export/notebooks/"
    "GIT/SampleJob/HelperFunctions/all_utils.ipynb"
)


def _build_dep_map():
    """Reconstruct a dep_path_map matching the shape of the original regression case."""
    dbx_target = (
        "/Workspace/sample/migration_run/dbx_export/notebooks/"
        "Users/user@example.com/UpstreamReader.ipynb"
    )
    mig = f"{MIGRATED_BASE}/sample/migration_run/dbx_export/notebooks/Users/user@example.com/UpstreamReader.ipynb"
    return {
        dbx_target: mig,
        "sample/migration_run/dbx_export/notebooks/users/user@example.com/upstreamreader.ipynb": mig,
    }


def test_7s_v15_regression_no_mangling():
    """THE test — a DBX bare-abs `%run Users/<email>/<nb>` from within a subdir must NOT
    produce `<caller_dir>/Users/<email>/…` mangling. Original v15 failure case."""
    src = "%run Users/user@example.com/UpstreamReader\n"
    out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, _build_dep_map())
    assert "HelperFunctions/Users/user@example.com" not in out, \
        f"v15 mangling still present: {out}"
    assert "Users/user@example.com/UpstreamReader.ipynb" in out


def test_7s_empty_depmap_priority_1_5():
    """With no dep_path_map, Priority 1.5 must fire (anchor at migrated_base + /Workspace/<raw>)."""
    src = "%run Users/user@example.com/UpstreamReader\n"
    out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, {})
    assert "HelperFunctions/Users/user@example.com" not in out
    assert "DBX bare-abs" in out
    assert f"{MIGRATED_BASE}/Users/user@example.com" in out


def test_7s_all_four_prefixes():
    for prefix in ["Users/", "Repos/", "Shared/", "Workspace/"]:
        src = f"%run {prefix}some/path/notebook\n"
        out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, {})
        assert "HelperFunctions/" + prefix not in out, \
            f"{prefix} still mangled under caller dir: {out}"


def test_7s_regression_relative_paths_still_work():
    """Legit relative paths (./ ../) must still resolve under caller dir."""
    src_rel = "%run ./sibling_utils\n"
    out_rel = M._rewrite_internal_paths(src_rel, MIGRATED_BASE, ALL_UTILS_PATH, {})
    assert "HelperFunctions/sibling_utils.ipynb" in out_rel

    src_up = "%run ../SaveTableUtils\n"
    out_up = M._rewrite_internal_paths(src_up, MIGRATED_BASE, ALL_UTILS_PATH, {})
    # ALL_UTILS_PATH lives under SampleJob/HelperFunctions/, so `../X` → SampleJob/X.ipynb
    assert "SampleJob/SaveTableUtils.ipynb" in out_up


def test_7s_regression_bareword_no_prefix_stays_relative():
    """A bareword like `foo_notebook` (not matching a DBX prefix) must remain relative."""
    src = "%run bareword_notebook\n"
    out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, {})
    assert "HelperFunctions/bareword_notebook.ipynb" in out


def test_7s_regression_absolute_workspace_path():
    """`/Workspace/…` absolute paths must be preserved (no mangling under caller dir)."""
    src = "%run /Workspace/GIT/some_notebook\n"
    out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, {})
    # Just make sure we don't prepend HelperFunctions/ to it
    after_run = out.split("%run")[1] if "%run" in out else ""
    assert "HelperFunctions/" not in after_run


def test_7s_priority_1_still_wins_with_depmap():
    """When dep_path_map has an entry that matches by suffix, Priority 1 must still hit
    (annotation 'path → migrated dep path'), NOT the newer 1.5."""
    dep_map = _build_dep_map()
    dbx_key = next(iter(dep_map))  # long dbx_export absolute path
    src = f"%run {dbx_key}\n"
    out = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, dep_map)
    expected_mig = dep_map[dbx_key]
    assert expected_mig in out


def test_7s_idempotent_second_pass():
    """Applying the rewrite twice must not re-mangle."""
    src = "%run Users/user@example.com/UpstreamReader\n"
    out1 = M._rewrite_internal_paths(src, MIGRATED_BASE, ALL_UTILS_PATH, _build_dep_map())
    out2 = M._rewrite_internal_paths(out1, MIGRATED_BASE, ALL_UTILS_PATH, _build_dep_map())
    assert "HelperFunctions/Users/user@example.com" not in out2


# ═══════════════════════ Fix 7s: OTHER RESOLVERS (v16 gap coverage) ═══════════════════════
#
# The v16 launch revealed that `_rewrite_internal_paths` is only ONE of many
# resolvers. Below we exercise the other resolvers we patched. Because these are
# nested closures / inline logic, we test them by inlining the same DBX-abs
# check the fix applies. This isn't ideal — a proper refactor would extract
# `resolve_dbx_bare_abs(raw)` and test that one helper — but this at least
# guards each resolver against re-introducing the bug.

def test_7s_dbx_prefixes_constant_exists():
    """Every fix depends on `_DBX_ABS_PREFIXES` being available at module scope."""
    assert hasattr(M, "_DBX_ABS_PREFIXES")
    assert set(M._DBX_ABS_PREFIXES) == {"Users/", "Repos/", "Shared/", "Workspace/"}


def test_7s_bare_abs_detection_logic():
    """The invariant every resolver must respect: if raw starts with a DBX prefix
    and has no leading /, it is NOT relative."""
    for prefix in M._DBX_ABS_PREFIXES:
        raw = f"{prefix}foo/bar"
        is_dbx_absolute = (
            not raw.startswith("/")
            and any(raw.startswith(p) for p in M._DBX_ABS_PREFIXES)
        )
        assert is_dbx_absolute, f"{raw!r} misclassified"

    # Counter-examples: these MUST be treated as relative
    for raw in ["bareword_notebook", "./sibling", "../up_one", "foo/bar"]:
        is_dbx_absolute = (
            not raw.startswith("/")
            and any(raw.startswith(p) for p in M._DBX_ABS_PREFIXES)
        )
        assert not is_dbx_absolute, f"{raw!r} wrongly classified as DBX-abs"

    # Absolute paths short-circuit — is_dbx_absolute is False since startswith("/")
    for raw in ["/Workspace/GIT/foo", "/Users/x/y"]:
        is_dbx_absolute = (
            not raw.startswith("/")
            and any(raw.startswith(p) for p in M._DBX_ABS_PREFIXES)
        )
        assert not is_dbx_absolute


def test_7s_all_resolver_sites_have_dbx_check():
    """Structural test: every `%run`-adjacent resolver in job_migrate.py that has
    `if not X.startswith("/"):` immediately followed by `os.path.normpath(os.path.join(...))`
    must have a `_DBX_ABS_PREFIXES` reference somewhere in the ENCLOSING FUNCTION.
    Fails if a new resolver is added without applying Fix 7s.

    We use function-scoped presence rather than a line-window because Fix 7s
    is often applied several lines earlier (converting DBX-abs to /Workspace/…
    BEFORE the relative-path join). A function-scoped check catches
    genuinely-missing coverage while allowing the natural code layout.
    """
    with open(SRC) as f:
        source = f.read()
        lines = source.splitlines()

    tree = ast.parse(source)

    # Map (line_no) → enclosing function-def source text
    fn_bodies_by_line = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            start = node.lineno
            end = node.end_lineno or start
            body = "\n".join(lines[start - 1:end])
            for ln in range(start, end + 1):
                # Prefer the innermost (smallest) enclosing function
                if ln not in fn_bodies_by_line or len(body) < len(fn_bodies_by_line[ln]):
                    fn_bodies_by_line[ln] = body

    findings = []
    for i, line in enumerate(lines):
        m = re.match(r'^(\s*)if not (\w+)\.startswith\("/"\):\s*$', line)
        if not m:
            continue
        var = m.group(2)
        # Detection: the very next few lines must contain `normpath(os.path.join(` — a
        # relative-path join anchored on `var`.
        window_next = "\n".join(lines[i:i + 4])
        if f"normpath(os.path.join(" not in window_next or var not in window_next:
            continue
        enclosing = fn_bodies_by_line.get(i + 1, "")
        if "_DBX_ABS_PREFIXES" not in enclosing:
            findings.append((i + 1, line.rstrip()))
    assert not findings, (
        "Found %run resolver(s) whose enclosing function has no _DBX_ABS_PREFIXES "
        "guard (Fix 7s regression risk):\n"
        + "\n".join(f"  line {ln}: {t}" for ln, t in findings)
    )


# ═══════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import inspect
    fns = [
        (name, fn) for name, fn in globals().items()
        if name.startswith("test_") and callable(fn)
    ]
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
