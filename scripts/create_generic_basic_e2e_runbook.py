#!/usr/bin/env python3
"""Create a basic hardcoded E2E job-migration notebook for AIDP operators."""

from __future__ import annotations

import hashlib
import json
import sys
import textwrap
import uuid
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


TARGET = "/Workspace/testing/param/MIGRATION_RUNBOOK_GENERIC_JOB_E2E_BASIC.ipynb"
LOCAL = REPO / "reports" / TARGET.rsplit("/", 1)[-1]


def new_cell(kind: str, source: str) -> dict:
    result = {
        "cell_type": kind,
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": textwrap.dedent(source).strip("\n") + "\n",
    }
    if kind == "code":
        result.update(execution_count=None, outputs=[])
    return result


def build_notebook() -> dict:
    cells = [
        new_cell("markdown", r"""
        # Generic Databricks → AIDP job migration — basic E2E runbook

        This notebook deliberately uses a small hardcoded configuration and sequential
        commands. Copy it for each job, edit the configuration cell, and run it in two phases.

        1. Set `RUN_PHASE = "EXPORT"` and run all cells.
        2. Read the export output and fill `AIDP_JOB_NAME`, `AIDP_JOB_KEY`, and
           `TARGET_CLUSTER_ID` in the configuration cell.
        3. Make any explicitly approved manual changes under `ai_tool_exported`.
        4. Set `RUN_PHASE = "CONVERT"` and run all cells again.

        Start the control cluster manually before Phase 1. The notebook intentionally does
        not create, delete, restart, or rename clusters by itself except through the existing
        export/library-preparation tools.
        """),
        new_cell("markdown", "## 0. Hardcoded configuration — edit this cell for each job"),
        new_cell("code", r'''
        RUN_PHASE = "EXPORT"  # EXPORT or CONVERT

        # Source job
        DBX_JOB_ID = "REPLACE_DATABRICKS_JOB_ID"
        DBX_PROXY = "pilot-job-migration-vnic.compute.apm1paidpntlcom.oraclevcn.com:8080"

        # Control cluster used to run export/DAG commands.
        CONTROL_CLUSTER_ID = "REPLACE_CONTROL_CLUSTER_ID"

        # Migration behavior
        FRESH_MIGRATION = True
        MANUAL_CHANGES_REQUIRED = False
        MANUAL_CHANGES_CONFIRMED = False
        STRICT_CELL_GATING_CONFIRMED = False
        CLONE_WORKFLOW = True

        # Fixed environment coordinates for this AIDP workspace.
        CODE_BASE = "/Workspace/testing/param/AI_TOOL"
        SCRIPTS = f"{CODE_BASE}/scripts"
        OCI_CONFIG = "/Workspace/testing/param/CONFIG/navi_config"
        OCI_PROFILE = "DEFAULT"
        LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
        WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
        AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
        TARGET_BASE = "/Workspace/ai_tool_exported"
        OUTPUT_BASE = "/Workspace/ai_tool_migrated"
        REPORT_DIR = f"{CODE_BASE}/reports"
        EXPORT_REPORT_DIR = f"{REPORT_DIR}/dbx_export"
        MANIFEST = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_manifest.json"
        DATA_REPORT = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_data_check.json"

        if RUN_PHASE not in {"EXPORT", "CONVERT"}:
            raise ValueError("RUN_PHASE must be EXPORT or CONVERT")
        print("Phase:", RUN_PHASE)
        print("Databricks job:", DBX_JOB_ID)
        '''),
        new_cell("markdown", "## 1. Minimal command runner"),
        new_cell("code", r'''
        import json
        import os
        import subprocess
        import sys
        from pathlib import Path

        os.environ.update({
            "DBX_PROXY": DBX_PROXY,
            "DBX_JOB_ID": DBX_JOB_ID,
            "TARGET_BASE": TARGET_BASE,
            "CODE_BASE": CODE_BASE,
            "OCI_CONFIG": OCI_CONFIG,
            "OCI_CONFIG_FILE": OCI_CONFIG,
            "PYTHONIOENCODING": "utf-8",
        })

        def run_step(args, title):
            command = [sys.executable, "-u", *args]
            print("\n" + "=" * 88)
            print(title)
            print("$", " ".join(command))
            print("=" * 88, flush=True)
            result = subprocess.run(command, cwd=CODE_BASE, env=os.environ.copy())
            if result.returncode:
                raise RuntimeError(f"{title} failed with exit code {result.returncode}")
        '''),
        new_cell("markdown", "## 2. Control-cluster preflight"),
        new_cell("code", r'''
        if "REPLACE_" in CONTROL_CLUSTER_ID:
            raise ValueError("Set CONTROL_CLUSTER_ID in the configuration cell")

        run_step([
            f"{SCRIPTS}/aidp_executor.py",
            "--cluster", CONTROL_CLUSTER_ID,
            "--profile", OCI_PROFILE,
            "--lake", LAKE_OCID,
            "--workspace", WORKSPACE_ID,
            "--code", "print('kernel OK, Spark', spark.version)",
        ], "Control-cluster preflight")
        '''),
        new_cell("markdown", "## 3. Phase 1 — fresh export"),
        new_cell("code", r'''
        if RUN_PHASE != "EXPORT":
            print("SKIPPED: export")
        else:
            args = [
                "-m", "dbx_export",
                "--job-id", DBX_JOB_ID,
                "--dbx-proxy", DBX_PROXY,
                "--target-base", TARGET_BASE,
                "--prefix", "ai_tool",
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
                "--oci-config-path", OCI_CONFIG,
                "--report-dir", EXPORT_REPORT_DIR,
                "--strict", "--strict-deps",
            ]
            if FRESH_MIGRATION:
                args.append("--overwrite")
            run_step(args, "Export Databricks job")
            print("\nSTOP HERE.")
            print("From the export output, fill AIDP_JOB_NAME, AIDP_JOB_KEY, TARGET_CLUSTER_ID, and TARGET_CLUSTER_NAME.")
            print("Apply any approved manual exported-notebook changes before running CONVERT.")
        '''),
        new_cell("markdown", r"""
        ## 4. Values produced by export — fill this cell after Phase 1

        Copy the workflow and cluster values from the completed export output or AIDP console.
        Then add the exported workflow's parameter overrides and required libraries/JARs in
        this same cell. These settings are deliberately located after export because they can
        only be confirmed from the exported workflow and cluster. Rerun the notebook with
        `RUN_PHASE = "CONVERT"` after filling them.
        """),
        new_cell("code", r'''
        AIDP_JOB_NAME = "REPLACE_AFTER_EXPORT"
        AIDP_JOB_KEY = "REPLACE_AFTER_EXPORT"
        TARGET_CLUSTER_ID = "REPLACE_AFTER_EXPORT"
        TARGET_CLUSTER_NAME = "REPLACE_AFTER_EXPORT"

        # Add the workflow parameter overrides identified from the export/DAG.
        PARAM_OVERRIDES = {
            # "parameter_name": "parameter_value",
        }

        # Add every required JAR, wheel, or requirements file after reviewing
        # the source job dependencies and the exported target cluster.
        REQUIRED_LIBRARIES = [
            "/Workspace/migration-dependencies/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
            "/Workspace/migration-dependencies/jars/scala-logging_2.12-3.9.5.jar",
            "/Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl",
            "/Workspace/migration-dependencies/default_requirements.txt",
            # "/Workspace/path/to/job-specific.jar",
            # "/Workspace/path/to/job-specific.whl",
        ]

        print("Exported AIDP workflow:", AIDP_JOB_NAME, AIDP_JOB_KEY)
        print("Exported target cluster:", TARGET_CLUSTER_NAME, TARGET_CLUSTER_ID)
        print("Parameter overrides:", PARAM_OVERRIDES or "(none)")
        print("Required libraries/JARs:", len(REQUIRED_LIBRARIES))
        '''),
        new_cell("markdown", r"""
        ## 5. Phase 2 — build DAG

        Before running Phase 2, fill the four `REPLACE_AFTER_EXPORT` values in the
        configuration cell. If the job has multiple task clusters, use the primary validation
        cluster here and migrate individual clusters separately if their libraries differ.
        """),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: DAG")
        else:
            required_values = [AIDP_JOB_NAME, AIDP_JOB_KEY, TARGET_CLUSTER_ID, TARGET_CLUSTER_NAME]
            if any("REPLACE_AFTER_EXPORT" in value for value in required_values):
                raise ValueError("Fill AIDP job and target-cluster values from the export output")
            if MANUAL_CHANGES_REQUIRED and not MANUAL_CHANGES_CONFIRMED:
                raise RuntimeError("Complete and confirm the approved manual exported-notebook changes")
            run_step([
                f"{SCRIPTS}/build_dag_from_workflow.py",
                "--job-key", AIDP_JOB_KEY,
                "--job-name", AIDP_JOB_NAME,
                "--cluster", CONTROL_CLUSTER_ID,
                "--output", MANIFEST,
                "--target-base", TARGET_BASE,
                "--source-base", TARGET_BASE,
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
            ], "Build workflow DAG")
        '''),
        new_cell("markdown", r"""
        ## 6. Verify required libraries and JARs

        Confirm every listed artifact is `INSTALLED` or `RESOLVED`. Do not continue while an
        item is `PENDING`, `INSTALLING`, `INSTALL_ON_RESTART`, `FAILED`, or `SKIPPED`.
        `prepare_validation_cluster.py` attaches missing items, restarts when required, starts
        the target cluster, installs compatibility support, and verifies final status.
        """),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: target-cluster library/JAR gate")
        else:
            print("Target cluster:", TARGET_CLUSTER_NAME, TARGET_CLUSTER_ID)
            print("Required libraries/JARs:")
            for item in REQUIRED_LIBRARIES:
                print("  -", item)

            args = [
                f"{SCRIPTS}/prepare_validation_cluster.py",
                "--cluster", TARGET_CLUSTER_ID,
                "--aidp-base", AIDP_BASE,
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
                "--oci-config-path", OCI_CONFIG,
            ]
            for item in REQUIRED_LIBRARIES:
                args += ["--library", item]
            run_step(args, "Prepare and verify target cluster")
        '''),
        new_cell("markdown", "## 7. Check data availability"),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: data check")
        else:
            run_step([
                f"{SCRIPTS}/check_data_availability_for_workflow.py",
                "--manifest", MANIFEST,
                "--cluster", TARGET_CLUSTER_ID,
                "--output", DATA_REPORT,
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
            ], "Data availability check")
        '''),
        new_cell("markdown", "## 8. Convert, execute, verify, and save notebooks"),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: conversion")
        else:
            if not STRICT_CELL_GATING_CONFIRMED:
                raise RuntimeError(
                    "Confirm strict root and dependency cell gating before starting conversion. "
                    "Use $aidp-strict-cell-gated-conversion for future controlled runs."
                )
            if not os.environ.get("ANTHROPIC_API_KEY"):
                raise RuntimeError("ANTHROPIC_API_KEY is unavailable on the runbook cluster")

            args = [
                f"{SCRIPTS}/job_migrate_from_workflow.py",
                "--job-key", AIDP_JOB_KEY,
                "--job-name", AIDP_JOB_NAME,
                "--manifest", MANIFEST,
                "--cluster", TARGET_CLUSTER_ID,
                "--output-base", OUTPUT_BASE,
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
                "--oci-config-path", OCI_CONFIG,
                "--no-strict-preflight",
                "--no-skip-migrated" if FRESH_MIGRATION else "--skip-migrated",
            ]
            for key, value in PARAM_OVERRIDES.items():
                args += ["--param", f"{key}={value}"]
            run_step(args, "Migrate notebooks")
        '''),
        new_cell("markdown", "## 9. Clone the workflow with migrated notebook paths"),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT" or not CLONE_WORKFLOW:
            print("SKIPPED: workflow clone")
        else:
            registry = f"{OUTPUT_BASE}/{AIDP_JOB_NAME}/migration_registry.json"
            if not os.path.exists(registry):
                raise FileNotFoundError(f"Migration registry missing: {registry}")
            args = [
                f"{SCRIPTS}/clone_workflow.py",
                "--job-key", AIDP_JOB_KEY,
                "--registry", registry,
                "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
            ]
            for key, value in PARAM_OVERRIDES.items():
                args += ["--param", f"{key}={value}"]
            run_step(args, "Clone migrated workflow")
        '''),
        new_cell("markdown", "## 10. Migration report"),
        new_cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("Export phase complete. Fill the exported values and rerun with RUN_PHASE='CONVERT'.")
        else:
            report = f"{OUTPUT_BASE}/{AIDP_JOB_NAME}/JOB_REPORT.md"
            print("Manifest:", MANIFEST, os.path.exists(MANIFEST))
            print("Data report:", DATA_REPORT, os.path.exists(DATA_REPORT))
            print("Job report:", report, os.path.exists(report))
            if not os.path.exists(report):
                raise FileNotFoundError("JOB_REPORT.md was not produced")
            print("\n" + Path(report).read_text(encoding="utf-8"))
        '''),
        new_cell("markdown", r"""
        ## Operator rules

        - Never modify `ai_tool_exported` unless the workload explicitly requires an approved manual change.
        - Never hardcode a runtime task value unless the source workflow itself does so.
        - `AS_IS_CANDIDATE` is not a successful cell result; wait for `OK` or `OK (fixed attempt N)`.
        - Stop if any executable root or dependency cell remains unverified.
        - For multi-cluster jobs, repeat the library gate for each target task cluster.
        """),
    ]
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def digest(notebook: dict) -> str:
    def source_text(cell_value: dict) -> str:
        source = cell_value.get("source", "")
        return "".join(source) if isinstance(source, list) else str(source)

    slim = [
        {"cell_type": c.get("cell_type"), "source": source_text(c).rstrip()}
        for c in notebook.get("cells", [])
    ]
    return hashlib.sha256(json.dumps(slim, sort_keys=True).encode()).hexdigest()


def main() -> None:
    notebook = build_notebook()
    LOCAL.parent.mkdir(parents=True, exist_ok=True)
    LOCAL.write_text(json.dumps(notebook, indent=1), encoding="utf-8")
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    upload_notebook(session, TARGET, notebook)
    verified = download_notebook(session, TARGET)
    if digest(verified) != digest(notebook):
        raise RuntimeError("Generic runbook read-back verification failed")
    print(json.dumps({
        "workspace_runbook": TARGET,
        "local_runbook": str(LOCAL),
        "cells": len(notebook["cells"]),
        "semantic_sha256": digest(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
