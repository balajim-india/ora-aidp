"""Focused contract tests for the explicit strict-preflight opt-out."""

from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = (ROOT / "scripts" / "job_migrate_from_workflow.py").read_text(
    encoding="utf-8"
)
BSRISK = (ROOT / "scripts" / "create_bsrisk_runbook_job.py").read_text(
    encoding="utf-8"
)


def test_workflow_exposes_explicit_opt_out_flag():
    assert '"--no-strict-preflight"' in WORKFLOW
    assert "action=\"store_true\"" in WORKFLOW


def test_opt_out_skips_only_the_pass_marker_assertion():
    assert "and not args.no_strict_preflight" in WORKFLOW
    assert "_bootstrap_timeout = 180 if args.no_strict_preflight else 30" in WORKFLOW
    assert "cluster.register_bootstrap(snippet)" in WORKFLOW


def test_bsrisk_runbook_builder_adds_the_opt_out():
    assert "Could not add the BSRISK strict-preflight opt-out flag" in BSRISK
    assert "opt_out_count != 1" in BSRISK
    assert "OCI_CONFIG" in BSRISK
