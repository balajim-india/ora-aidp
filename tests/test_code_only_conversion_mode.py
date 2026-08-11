"""Contract checks for root-task code-only conversion mode."""

from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
ENGINE = (ROOT / "scripts" / "job_migrate.py").read_text(encoding="utf-8")
WORKFLOW = (ROOT / "scripts" / "job_migrate_from_workflow.py").read_text(
    encoding="utf-8"
)


def test_both_entrypoints_expose_code_only_flag():
    assert '"--code-only"' in ENGINE
    assert '"--code-only"' in WORKFLOW


def test_root_tasks_use_existing_non_execution_path():
    assert "run_all=not CODE_ONLY" in ENGINE
    assert 'overall = "CONVERTED_NOT_VALIDATED"' in ENGINE
    assert '("PASS", "PARTIAL", "CONVERTED_NOT_VALIDATED")' in ENGINE


def test_code_only_never_promotes_workflow_or_creates_redirect_schema():
    assert 'return {"status": "DEFERRED_CODE_ONLY"}' in ENGINE
    assert "if not CODE_ONLY:\n                await _ensure_redirect_schema(session)" in ENGINE


def test_workflow_entrypoint_wires_mode_into_engine():
    assert "jm.CODE_ONLY = args.code_only" in WORKFLOW
    assert "if not args.code_only:\n        _bootstrap_snippets.append(_runtime_bucket_bootstrap)" in WORKFLOW
