"""Unit tests for Option C — on-failure deterministic rewrite for
%scala dbutils.fs.ls (validated on live cluster in /tmp/poc_option_c_flow.py).

Preserves execute-first: only fires when a Scala cell has ALREADY failed
with the specific 'not found: value dbutils' signature AND the code has an
active `dbutils.fs.ls(` call. Bypasses Opus on success; falls through on
any failure.

Usage:
    pytest tests/test_option_c_dbutils_hook.py -v
    python3 tests/test_option_c_dbutils_hook.py
"""
import asyncio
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
    mod = types.ModuleType("m")
    mod.__file__ = SRC
    # Pre-populate imports the extracted code will reference. `exec` only sees
    # names in mod.__dict__, but our extracted functions reference `re` (for
    # the module-level regex assignments) — inject it explicitly.
    import re as _re
    mod.re = _re
    src = ast.unparse(ast.Module(body=kept, type_ignores=[]))
    exec(src, mod.__dict__)
    return mod


_JM = _extract({
    "OCI_CONFIG_PATH",
    "_oci_fs_ls_helper_source",
    "_SCALA_DBUTILS_FS_LS_RE",
    "_cell_looks_scala",
    "_scala_active_ranges",
    "_has_active_dbutils_fs_ls",
    "_rewrite_dbutils_fs_ls_active",
    "_DBUTILS_NOT_DEFINED_RE",
    "_SCALA_COMMAND_FAILED_RE",
    "_OCIFS_BOOTSTRAP_MARKER",
    "_cell_failed_with_dbutils_not_defined",
    "_ensure_scala_ocifs_bootstrap",
    "_try_deterministic_dbutils_fs_ls_fix",
})
# Stub module-level functions the extracted code references but we didn't
# include (they're defined elsewhere in job_migrate.py).
import re as _re_mod
_JM.re = _re_mod
_JM.tprint = print
# format_outputs mimic — the real one is in aidp_executor; for testing the
# hook we just concatenate stringifiable text.
def _format_outputs(outputs):
    parts = []
    for o in (outputs or []):
        if isinstance(o, dict):
            t = o.get("text") or o.get("value") or ""
            if isinstance(t, list):
                t = "".join(t)
            if t:
                parts.append(t)
        elif isinstance(o, str):
            parts.append(o)
    return "\n".join(parts)
_JM.format_outputs = _format_outputs


# ═══════════════════════════════════════════════════════════════════════
#  Predicate: _cell_failed_with_dbutils_not_defined
# ═══════════════════════════════════════════════════════════════════════
def test_predicate_matches_scala_error():
    out = "<console>:22: error: not found: value dbutils\n  dbutils.fs.ls(\"oci://a/b\")"
    assert _JM._cell_failed_with_dbutils_not_defined(out)


def test_predicate_matches_case_variants():
    for out in [
        "error: not found: value dbutils",
        "not found: value DBUTILS",   # case-insensitive
        "   not found:  value  dbutils   ",  # extra whitespace
    ]:
        assert _JM._cell_failed_with_dbutils_not_defined(out), out


def test_predicate_rejects_unrelated_errors():
    """Failures with different root cause must NOT trigger the hook."""
    for out in [
        "",  # empty
        "NameError: name 'X' is not defined",  # Python NameError
        "Traceback (most recent call last):\nFileNotFoundError: [Errno 2]",
        "org.apache.spark.SparkException: Job aborted due to stage failure",
        "not found: dbutils",  # missing "value" keyword
        "value dbutils not found",  # wrong order
    ]:
        assert not _JM._cell_failed_with_dbutils_not_defined(out), out


def test_predicate_rejects_none():
    assert not _JM._cell_failed_with_dbutils_not_defined(None)


# ═══════════════════════════════════════════════════════════════════════
#  Bootstrap: _ensure_scala_ocifs_bootstrap (idempotency + flag)
# ═══════════════════════════════════════════════════════════════════════
class _FakeSession:
    """Minimal mock recording each execute call. Returns configurable
    responses so we can simulate bootstrap success / failure."""
    def __init__(self, responses=None):
        self.calls = []
        self._responses = list(responses or [])
        self.cluster_id = "test-cluster"

    async def execute(self, code, timeout=None):
        self.calls.append({"code": code, "timeout": timeout})
        if self._responses:
            return self._responses.pop(0)
        return {"status": "ok", "outputs": []}


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro) if hasattr(asyncio, "get_event_loop") \
        else asyncio.run(coro)


# The bootstrap now uses positive-assertion via the OCIFS_BOOTSTRAP_OK marker
# printed at end of the helper source. Successful bootstrap must show that
# text in output; anything else (including status='ok' with empty output)
# is treated as failure.
_MARKER = _JM._OCIFS_BOOTSTRAP_MARKER


def _ok_output():
    """Bootstrap-success response — output MUST contain the marker."""
    return {"status": "ok", "outputs": [{"text": _MARKER}]}


def test_bootstrap_succeeds_only_with_marker():
    session = _FakeSession(responses=[_ok_output()])
    ok = _run(_JM._ensure_scala_ocifs_bootstrap(session))
    assert ok is True
    assert len(session.calls) == 1
    assert "object OciFs" in session.calls[0]["code"]
    # The dispatched code must ITSELF contain the marker print — otherwise
    # even a healthy cluster couldn't emit the marker back to us.
    assert _MARKER in session.calls[0]["code"]


def test_bootstrap_returns_false_when_marker_missing():
    """No marker in output ⇒ helper didn't finish defining OciFs (missing SDK
    jar, bad config, compile error). Must NOT report success."""
    session = _FakeSession(responses=[{"status": "ok", "outputs": []}])
    ok = _run(_JM._ensure_scala_ocifs_bootstrap(session))
    assert ok is False


def test_bootstrap_returns_false_on_compile_failure_wrapped_as_ok():
    """AIDP wraps Scala compile errors as status='ok' + text. Marker won't
    be printed because the cell errored before reaching the `println`."""
    session = _FakeSession(responses=[{
        "status": "ok",
        "outputs": [{"text": "Command ID xyz-1234 failed with java.lang.RuntimeException"}],
    }])
    ok = _run(_JM._ensure_scala_ocifs_bootstrap(session))
    assert ok is False


def test_bootstrap_returns_false_on_missing_sdk_jar():
    """Simulated: SDK not on classpath → helper fails before marker."""
    session = _FakeSession(responses=[{
        "status": "ok",
        "outputs": [{"text": "error: object bmc is not a member of package com.oracle"}],
    }])
    ok = _run(_JM._ensure_scala_ocifs_bootstrap(session))
    assert ok is False


def test_bootstrap_returns_false_on_exception():
    """Network errors, WS drops, etc. must not crash — return False so caller
    falls through to Opus."""
    class _CrashSession:
        def __init__(self): self.cluster_id = "x"
        async def execute(self, *a, **k): raise RuntimeError("WS dropped")
    session = _CrashSession()
    ok = _run(_JM._ensure_scala_ocifs_bootstrap(session))
    assert ok is False


def test_bootstrap_uses_module_default_config_path():
    session = _FakeSession(responses=[_ok_output()])
    _run(_JM._ensure_scala_ocifs_bootstrap(session))
    default = _JM.OCI_CONFIG_PATH
    assert f'"{default}"' in session.calls[0]["code"]


def test_bootstrap_uses_override_config_path():
    session = _FakeSession(responses=[_ok_output()])
    _run(_JM._ensure_scala_ocifs_bootstrap(session, config_path="/custom/cfg"))
    assert '"/custom/cfg"' in session.calls[0]["code"]


def test_bootstrap_runs_every_call_no_flag_cache():
    """P2 fix: no session-flag cache. Every hook call re-executes the bootstrap
    (Scala REPL silently rebinds `object OciFs`). This guards against the
    reconnect scenario where session survives but the JVM's OciFs is gone."""
    session = _FakeSession(responses=[_ok_output(), _ok_output(), _ok_output()])
    for _ in range(3):
        assert _run(_JM._ensure_scala_ocifs_bootstrap(session)) is True
    assert len(session.calls) == 3, \
        "bootstrap must re-execute on every call — flag caching would break reconnect resilience"


# ═══════════════════════════════════════════════════════════════════════
#  Hook branch: _try_deterministic_dbutils_fs_ls_fix
# ═══════════════════════════════════════════════════════════════════════
_SCALA_FAIL_CODE = '%scala\nval x = dbutils.fs.ls("oci://a@b/c/").size'
_SCALA_FAIL_OUTPUT = "<console>:22: error: not found: value dbutils"


def test_hook_bypasses_opus_when_retry_succeeds():
    session = _FakeSession(responses=[
        _ok_output(),  # bootstrap (marker present)
        {"status": "ok", "outputs": [{"text": "8"}]},  # retry success
    ])
    ok, code, result = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok is True
    assert "OciFs.ls(" in code and "dbutils.fs.ls(" not in code
    assert result["outputs"][0]["text"] == "8"


def test_hook_falls_through_when_predicate_no_match():
    """Non-dbutils failure → hook doesn't apply, caller proceeds to Opus."""
    session = _FakeSession()
    ok, code, result = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, "NameError: name 'X' is not defined"))
    assert ok is False
    assert code == _SCALA_FAIL_CODE   # unchanged
    assert result is None
    # No session.execute calls should have happened
    assert len(session.calls) == 0


def test_hook_falls_through_when_not_scala_cell():
    session = _FakeSession()
    py_code = 'dbutils.fs.ls("s3://x")'  # no %scala prefix
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, py_code, _SCALA_FAIL_OUTPUT))
    assert ok is False
    assert code == py_code
    assert len(session.calls) == 0


def test_hook_falls_through_when_no_active_dbutils_fs_ls():
    """Code that has `dbutils.fs.ls` only inside a comment/string is NOT
    fixable by rewrite — hook must decline (predicate matched but the code
    has no active occurrence to rewrite)."""
    session = _FakeSession()
    only_in_comment = '%scala\n// TODO: replace dbutils.fs.ls(x)\nprintln("hi")'
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, only_in_comment, _SCALA_FAIL_OUTPUT))
    assert ok is False
    assert code == only_in_comment
    assert len(session.calls) == 0


def test_hook_falls_through_when_retry_still_fails():
    """Rewritten code that STILL fails at runtime (e.g. non-oci path variable
    → IllegalArgumentException) must fall through to Opus with the ORIGINAL
    code so Opus sees the raw failure it can reason about."""
    session = _FakeSession(responses=[
        _ok_output(),  # bootstrap
        {"status": "ok", "outputs": [{"text": "Failing command: OciFs.ls\njava.lang.IllegalArgumentException: URI must be oci://"}]},
    ])
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok is False
    assert code == _SCALA_FAIL_CODE


# ══════════════════════ P2 regression: broader retry-failure detection ══════════
def test_hook_falls_through_when_retry_wrapped_in_command_id_failed():
    """P2 fix: `Command ID <uuid> failed with` wrapper is AIDP's alternative
    compile-error surface. Retry output with this wrapper (status='ok') was
    previously falsely reported as success — must now be rejected."""
    session = _FakeSession(responses=[
        _ok_output(),  # bootstrap
        {"status": "ok",
         "outputs": [{"text": "Command ID abc-123-def failed with java.lang.RuntimeException: something"}]},
    ])
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok is False, \
        "P2 regression: hook accepted Command-ID-failed output as success"
    assert code == _SCALA_FAIL_CODE


def test_hook_falls_through_when_bootstrap_marker_missing():
    """P2 fix: bootstrap without the OCIFS_BOOTSTRAP_OK marker means OciFs
    is not actually defined (compile error before println, missing SDK,
    bad config). Hook must NOT proceed to retry — falls through to Opus."""
    session = _FakeSession(responses=[
        {"status": "ok", "outputs": [{"text": "error: object bmc is not a member of package com.oracle"}]},
    ])
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok is False
    assert code == _SCALA_FAIL_CODE
    # Bootstrap was tried; retry was NOT.
    assert len(session.calls) == 1


def test_hook_reruns_bootstrap_across_multiple_cells_no_flag_cache():
    """P2 fix: no flag caching — every hook call re-runs the bootstrap. This
    ensures reconnect resilience (JVM restart wipes OciFs, but flag would
    have said 'bootstrapped' and short-circuited)."""
    session = _FakeSession(responses=[
        _ok_output(),                                       # cell 1 bootstrap
        {"status": "ok", "outputs": [{"text": "5"}]},       # cell 1 retry
        _ok_output(),                                       # cell 2 bootstrap (re-run!)
        {"status": "ok", "outputs": [{"text": "9"}]},       # cell 2 retry
    ])
    ok1, _, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    ok2, _, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok1 and ok2
    # 2 bootstraps + 2 retries = 4 calls
    assert len(session.calls) == 4
    # Bootstrap cells at index 0 and 2 both contain `object OciFs`
    assert "object OciFs" in session.calls[0]["code"]
    assert "object OciFs" in session.calls[2]["code"]
    # Retry cells at index 1 and 3 use the rewritten form
    assert "OciFs.ls(" in session.calls[1]["code"]
    assert "OciFs.ls(" in session.calls[3]["code"]


def test_hook_correctly_rewrites_multiple_calls_in_one_cell():
    """A single cell with 2 dbutils.fs.ls calls should get both rewritten."""
    session = _FakeSession(responses=[
        _ok_output(),
        {"status": "ok", "outputs": [{"text": "done"}]},
    ])
    multi = '%scala\nval a = dbutils.fs.ls(p1)\nval b = dbutils.fs.ls(p2)'
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, multi, _SCALA_FAIL_OUTPUT))
    assert ok
    assert code.count("OciFs.ls(") == 2
    assert "dbutils.fs.ls(" not in code


def test_hook_leaves_string_literal_dbutils_untouched():
    """Rewrite must skip dbutils.fs.ls inside string literals — those aren't
    the failing invocation, just data."""
    session = _FakeSession(responses=[
        _ok_output(),
        {"status": "ok", "outputs": [{"text": "done"}]},
    ])
    mixed = '%scala\nval msg = "call dbutils.fs.ls(x) here"\nval a = dbutils.fs.ls(p)'
    ok, code, _ = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, mixed, _SCALA_FAIL_OUTPUT))
    assert ok
    # The active call is rewritten, the string literal is untouched
    assert 'call dbutils.fs.ls(x) here' in code
    assert code.count("OciFs.ls(") == 1


def test_hook_p1_returns_fresh_result_dict_on_success():
    """P1 fix: caller uses the returned result dict for artifact capture.
    The result MUST be the retry-success result, not the stale failed one."""
    fresh_result = {"status": "ok", "outputs": [{"text": "fresh 42"}]}
    session = _FakeSession(responses=[_ok_output(), fresh_result])
    ok, _, ret = _run(_JM._try_deterministic_dbutils_fs_ls_fix(
        session, _SCALA_FAIL_CODE, _SCALA_FAIL_OUTPUT))
    assert ok is True
    assert ret is fresh_result, \
        "P1 regression: caller must receive the RETRY result, not the stale one"
    assert ret["outputs"][0]["text"] == "fresh 42"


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
        except Exception as e:
            failures.append((name, f"{type(e).__name__}: {e}"))
            print(f"  ✗ {name}\n      {type(e).__name__}: {e}")
    print("=" * 60)
    if failures:
        print(f"✗ {len(failures)} FAILURE(S) out of {len(fns)}")
        sys.exit(1)
    print(f"✓ ALL {len(fns)} TESTS PASSED")
