#!/usr/bin/env python3
"""Create a self-contained, two-phase BSRISK E2E migration operator runbook.

The currently tested exported bsrisk_scoring notebook is read only to capture
the approved manual replacement cells.  Neither it nor the active runbook is
modified.  The generated notebook is uploaded to a new workspace path.
"""

from __future__ import annotations

import hashlib
import json
import sys
import textwrap
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import (  # noqa: E402
    download_notebook,
    upload_notebook,
)


SOURCE_NOTEBOOK = (
    "/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/"
    "BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
)
TARGET_RUNBOOK = (
    "/Workspace/testing/param/"
    "MIGRATION_RUNBOOK_BSRISK_Scoring_Job_E2E.ipynb"
)
LOCAL_RUNBOOK = REPO / "reports" / TARGET_RUNBOOK.rsplit("/", 1)[-1]
MANUAL_CELL_INDICES = (9, 10, 11, 13, 26, 27, 28, 31)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def cell(cell_type: str, source: str) -> dict:
    result = {
        "cell_type": cell_type,
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": textwrap.dedent(source).strip("\n") + "\n",
    }
    if cell_type == "code":
        result.update(execution_count=None, outputs=[])
    return result


def build_notebook(expected_cells: dict[int, str]) -> dict:
    expected_literal = repr(expected_cells)
    cells = [
        cell("markdown", r"""
        # BSRISK Scoring Job — E2E migration operator runbook

        This is the supported hand-off notebook for Databricks job `908233304254603`.
        It is designed for a new operator and intentionally runs in **two phases** because
        Navi's production gateway is unavailable from AIDP and eight exported cells require
        the already-tested manual replacements before conversion.

        **Do not edit `/Workspace/ai_tool_exported` except for the eight explicitly listed
        `bsrisk_scoring.ipynb` cells in the manual checkpoint below.**

        Quick start:

        1. Set `RUN_PHASE = "EXPORT_DAG"` and run all cells.
        2. Confirm the target `ai_tool_scoring` cluster is ready and every required library/JAR is healthy.
        3. Manually update cells 9, 10, 11, 13, 26, 27, 28, and 31 using the embedded tested sources.
        4. Set `RUN_PHASE = "CONVERT"`, `MANUAL_CHANGES_CONFIRMED = True`, and
           `STRICT_CELL_GATING_CONFIRMED = True`; then run all cells again.
        5. Read the final report. Do not call the migration successful if any executable
           root or dependency cell is unverified.
        """),
        cell("markdown", "## 0. Operator configuration — edit only this cell"),
        cell("code", r'''
        RUN_PHASE = "EXPORT_DAG"  # EXPORT_DAG or CONVERT
        MANUAL_CHANGES_CONFIRMED = False
        STRICT_CELL_GATING_CONFIRMED = False
        CLONE_WORKFLOW_AFTER_CONVERSION = True

        DBX_JOB_ID = "908233304254603"
        CONTROL_CLUSTER_ID = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
        TARGET_CLUSTER_NAME = "ai_tool_scoring"
        DECISION_PATH = "/Volumes/default/default/dbfs/FileStore/vaibhav_tripathi/bsrisk_revamp/ace_ios_plus_repeat_scoring_tof_base_v2.csv"

        if RUN_PHASE not in {"EXPORT_DAG", "CONVERT"}:
            raise ValueError("RUN_PHASE must be EXPORT_DAG or CONVERT")
        print("Selected phase:", RUN_PHASE)
        '''),
        cell("markdown", "## 1. Shared configuration and helper functions"),
        cell("code", r'''
        import glob
        import hashlib
        import json
        import os
        import subprocess
        import sys
        from pathlib import Path
        from urllib.parse import quote

        CODE_BASE = "/Workspace/testing/param/AI_TOOL"
        SCRIPTS = f"{CODE_BASE}/scripts"
        OCI_CONFIG = "/Workspace/testing/param/CONFIG/navi_config"
        OCI_PROFILE = "DEFAULT"
        AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
        LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
        WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
        DBX_PROXY = "pilot-job-migration-vnic.compute.apm1paidpntlcom.oraclevcn.com:8080"
        TARGET_BASE = "/Workspace/ai_tool_exported"
        OUTPUT_BASE = "/Workspace/ai_tool_migrated"
        PREFIX = "ai_tool"
        REPORT_DIR = f"{CODE_BASE}/reports"
        EXPORT_REPORT_DIR = f"{REPORT_DIR}/dbx_export"
        MANIFEST = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_manifest.json"
        DATA_REPORT = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_data_check.json"
        EXPORTED_SCORING_NOTEBOOK = "/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
        REQUIRED_LIBRARIES = [
            "/Workspace/migration-dependencies/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
            "/Workspace/migration-dependencies/jars/scala-logging_2.12-3.9.5.jar",
            "/Workspace/migration-dependencies/default_requirements.txt",
            "/Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl",
            "/Workspace/dbc/libraries/aidp_dbutils-0.3.7-py3-none-any.whl",
            "/Workspace/Databricks Jars/Production Jar/spade-assembly-1.6.1-fixed.jar",
            "/Workspace/migration-dependencies/jars/uw-ds-decryptor-1.0-SNAPSHOT-all.jar",
        ]
        PARAM_OVERRIDES = {"decision_path": DECISION_PATH}
        JOB_NAME = ""
        JOB_KEY = ""
        VALIDATION_CLUSTER_ID = ""

        os.environ.update({
            "DBX_PROXY": DBX_PROXY,
            "DBX_JOB_ID": DBX_JOB_ID,
            "TARGET_BASE": TARGET_BASE,
            "CODE_BASE": CODE_BASE,
            "OCI_CONFIG": OCI_CONFIG,
            "OCI_CONFIG_FILE": OCI_CONFIG,
            "PYTHONIOENCODING": "utf-8",
        })

        def run_command(arguments, title):
            command = [sys.executable, "-u", *map(str, arguments)]
            print("\n" + "=" * 88, title, "$ " + " ".join(command), "=" * 88, sep="\n", flush=True)
            process = subprocess.Popen(
                command, cwd=CODE_BASE, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                errors="replace", bufsize=1, env=os.environ.copy(),
            )
            for line in process.stdout:
                print(line, end="", flush=True)
            code = process.wait()
            if code:
                raise RuntimeError(f"{title} failed with exit code {code}")

        def signer_and_api():
            if SCRIPTS not in sys.path:
                sys.path.insert(0, SCRIPTS)
            from aidp_executor import get_oci_signer
            _, signer = get_oci_signer(OCI_PROFILE)
            api = f"{AIDP_BASE}/dataLakes/{LAKE_OCID}/workspaces/{WORKSPACE_ID}"
            return signer, api

        def download_workspace_notebook(path):
            import requests
            signer, api = signer_and_api()
            response = requests.post(
                f"{api}/actions/downloadFileMeta",
                headers={"Content-Type": "application/json", "path": path, "type": "NOTEBOOK"},
                data="", auth=signer, timeout=60,
            )
            response.raise_for_status()
            content = requests.get(response.json()["parUrl"], timeout=120)
            content.raise_for_status()
            return content.json()

        def load_exported_job():
            global JOB_NAME, JOB_KEY
            reports = glob.glob(f"{EXPORT_REPORT_DIR}/export_dbx_job_{DBX_JOB_ID}_*.json")
            if not reports:
                raise FileNotFoundError("Export report missing. Run phase EXPORT_DAG first.")
            latest = max(reports, key=os.path.getmtime)
            with open(latest, encoding="utf-8") as handle:
                report = json.load(handle)
            jobs = report.get("jobs") or []
            root = next((j for j in jobs if str(j.get("dbx_job_id")) == DBX_JOB_ID), jobs[0] if jobs else None)
            if not root or not root.get("aidp_workflow_name"):
                raise RuntimeError(f"Invalid export report: {latest}")
            JOB_NAME = root["aidp_workflow_name"]
            JOB_KEY = root.get("aidp_workflow_key") or ""
            print("Export report:", latest)
            print("AIDP workflow:", JOB_NAME, JOB_KEY)
            return latest

        def resolve_job_key():
            global JOB_KEY
            import requests
            if not JOB_NAME:
                load_exported_job()
            if JOB_KEY:
                return JOB_KEY
            signer, api = signer_and_api()
            page = None
            while True:
                response = requests.get(f"{api}/jobs", params={"page": page} if page else None, auth=signer, timeout=60)
                response.raise_for_status()
                for job in response.json().get("items", []) or []:
                    if (job.get("name") or "").removesuffix(".job") == JOB_NAME.removesuffix(".job"):
                        JOB_KEY = job["key"]
                        return JOB_KEY
                page = response.headers.get("opc-next-page")
                if not page:
                    raise RuntimeError(f"Workflow not found: {JOB_NAME}")

        def resolve_validation_cluster_id():
            global VALIDATION_CLUSTER_ID
            import requests
            if VALIDATION_CLUSTER_ID:
                return VALIDATION_CLUSTER_ID
            with open(MANIFEST, encoding="utf-8") as handle:
                manifest = json.load(handle)
            cluster_ids = sorted({str(t.get("cluster_id")) for t in manifest["jobs"][0]["tasks"] if t.get("cluster_id")})
            signer, api = signer_and_api()
            matches = []
            observed = {}
            for cluster_id in cluster_ids:
                response = requests.get(f"{api}/clusters/{cluster_id}", auth=signer, timeout=60)
                response.raise_for_status()
                display_name = response.json().get("displayName")
                observed[cluster_id] = display_name
                if display_name == TARGET_CLUSTER_NAME:
                    matches.append(cluster_id)
            if len(matches) != 1:
                raise RuntimeError(f"Expected one {TARGET_CLUSTER_NAME} cluster; observed {observed}")
            VALIDATION_CLUSTER_ID = matches[0]
            return VALIDATION_CLUSTER_ID
        '''),
        cell("markdown", "## 2. Preflight — always runs"),
        cell("code", r'''
        required = [
            OCI_CONFIG,
            f"{CODE_BASE}/dbx_export/__main__.py",
            f"{SCRIPTS}/aidp_executor.py",
            f"{SCRIPTS}/build_dag_from_workflow.py",
            f"{SCRIPTS}/check_data_availability_for_workflow.py",
            f"{SCRIPTS}/prepare_validation_cluster.py",
            f"{SCRIPTS}/job_migrate_from_workflow.py",
            f"{SCRIPTS}/clone_workflow.py",
        ]
        missing = [path for path in required if not os.path.exists(path)]
        if missing:
            raise FileNotFoundError("Missing migration assets:\n" + "\n".join(missing))
        run_command([
            f"{SCRIPTS}/aidp_executor.py", "--cluster", CONTROL_CLUSTER_ID,
            "--profile", OCI_PROFILE, "--lake", LAKE_OCID,
            "--workspace", WORKSPACE_ID, "--code", "print('kernel OK, Spark', spark.version)",
        ], "Control-cluster preflight")
        print("Preflight PASS")
        '''),
        cell("markdown", "## 3. Phase 1 — fresh export and DAG generation"),
        cell("code", r'''
        if RUN_PHASE != "EXPORT_DAG":
            print("SKIPPED: phase 1 export/DAG")
        else:
            export_args = [
                "-m", "dbx_export", "--job-id", DBX_JOB_ID,
                "--dbx-proxy", DBX_PROXY, "--target-base", TARGET_BASE,
                "--prefix", PREFIX, "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID, "--oci-profile", OCI_PROFILE,
                "--oci-config-path", OCI_CONFIG, "--report-dir", EXPORT_REPORT_DIR,
                "--strict", "--strict-deps", "--overwrite",
            ]
            run_command(export_args, "Fresh Databricks export")
            load_exported_job()
            dag_args = [
                f"{SCRIPTS}/build_dag_from_workflow.py",
                "--job-key", resolve_job_key(), "--job-name", JOB_NAME,
                "--cluster", CONTROL_CLUSTER_ID, "--output", MANIFEST,
                "--target-base", TARGET_BASE, "--source-base", TARGET_BASE,
                "--lake-ocid", LAKE_OCID, "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE,
            ]
            run_command(dag_args, "Build workflow DAG")
            print("Phase 1 export/DAG PASS:", MANIFEST)
        '''),
        cell("markdown", r"""
        ## 4. Post-export library and JAR gate

        Verify the following artifacts on the exported **`ai_tool_scoring`** cluster before
        conversion. The next cell attaches anything missing, performs any required restart,
        and stops unless every artifact finishes in `INSTALLED` or `RESOLVED` state.

        Required JARs:

        - `/Workspace/migration-dependencies/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar`
        - `/Workspace/migration-dependencies/jars/scala-logging_2.12-3.9.5.jar`
        - `/Workspace/Databricks Jars/Production Jar/spade-assembly-1.6.1-fixed.jar`
        - `/Workspace/migration-dependencies/jars/uw-ds-decryptor-1.0-SNAPSHOT-all.jar`

        Required Python libraries/manifests:

        - `/Workspace/dbc/libraries/aidp_dbutils-0.3.7-py3-none-any.whl`
        - `/Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl`
        - `/Workspace/migration-dependencies/default_requirements.txt`

        Operator acceptance criteria:

        - Every item is present on `ai_tool_scoring`.
        - Final state for every item is `INSTALLED` or `RESOLVED`.
        - No item remains `PENDING`, `INSTALLING`, `INSTALL_ON_RESTART`, `FAILED`, or `SKIPPED`.
        - After a JAR-triggered restart, the cluster is `ACTIVE` and a fresh Spark kernel starts.
        - `com.navi.datascience.spade.GenerateSmsVars` and
          `com.navi.datascience.spade.GenerateBankStatementVars` resolve from the spade JAR.
        - `decrypt_raw_data` is available after the decryptor utility dependency is initialized.
        - `import mlflow`, `import pkg_resources`, and `import aidp_dbutils` succeed in a clean kernel.
        """),
        cell("code", r'''
        if RUN_PHASE != "EXPORT_DAG":
            print("SKIPPED: library/JAR preparation belongs to phase 1")
        else:
            cluster_id = resolve_validation_cluster_id()
            args = [
                f"{SCRIPTS}/prepare_validation_cluster.py",
                "--cluster", cluster_id, "--aidp-base", AIDP_BASE,
                "--lake-ocid", LAKE_OCID, "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE, "--oci-config-path", OCI_CONFIG,
            ]
            for library in REQUIRED_LIBRARIES:
                args += ["--library", library]
            run_command(args, "Install and verify required libraries/JARs on ai_tool_scoring")
            print("Library/JAR gate PASS for", TARGET_CLUSTER_NAME, cluster_id)
            print("Required artifacts:")
            for library in REQUIRED_LIBRARIES:
                print("  -", library)
        '''),
        cell("markdown", r"""
        ## 5. Required manual checkpoint — exported `bsrisk_scoring.ipynb`

        Modify only this notebook:

        `/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb`

        Use the exact tested replacement source embedded in the next code cell for notebook
        cell indices **9, 10, 11, 13, 26, 27, 28, and 31**.

        Change summary:

        - **9:** comment out MLflow `client.download_artifacts` for `model_folder_path.csv`.
        - **10:** comment out MLflow `client.download_artifacts` for `scaling_files`.
        - **11:** retain the tested six-entry `vectors_list`.
        - **13:** derive bureau, bank-statement, bs2vec, and service feature lists.
        - **26:** replace direct Keras `load_model` with the tested TensorFlow SavedModel
          signature inspection and `keras.layers.TFSMLayer` approach.
        - **27:** stop using the old `model_scaling_files_path`; load from
          `scaling_files_path`, make stored paths absolute under `/Volumes/default/default/`,
          and normalize bs2vec feature names to `bstwovec_embed_<n>`.
        - **28:** assemble and normalize `cols_to_sel`, then build `eval_data_v2`.
        - **31:** retain the `vectors_list` inspection used by the tested flow.

        This checkpoint exists because AIDP cannot access Navi's production gateway. Do not
        replace it with a new MLflow download or gateway call.
        """),
        cell("code", f'''
        EXPECTED_MANUAL_CELLS = {expected_literal}

        print("Exact tested manual replacement sources")
        print("=" * 88)
        for index in sorted(EXPECTED_MANUAL_CELLS):
            print(f"\\n--- CELL {{index}} ---\\n{{EXPECTED_MANUAL_CELLS[index]}}")
        '''),
        cell("markdown", "## 6. Phase 2 gate — verify all eight manual replacements exactly"),
        cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: manual-change verification belongs to phase 2")
        else:
            if not MANUAL_CHANGES_CONFIRMED:
                raise RuntimeError("Set MANUAL_CHANGES_CONFIRMED=True only after editing all eight exported cells")
            if not STRICT_CELL_GATING_CONFIRMED:
                raise RuntimeError(
                    "Before conversion, invoke $aidp-strict-cell-gated-conversion and have the operator "
                    "confirm strict root+dependency cell gating for this new run."
                )
            notebook = download_workspace_notebook(EXPORTED_SCORING_NOTEBOOK)
            mismatches = {}
            for index, expected in EXPECTED_MANUAL_CELLS.items():
                actual_source = notebook["cells"][index].get("source", "")
                actual = "".join(actual_source) if isinstance(actual_source, list) else str(actual_source)
                if actual.rstrip() != expected.rstrip():
                    mismatches[index] = {
                        "expected_sha256": hashlib.sha256(expected.rstrip().encode()).hexdigest(),
                        "actual_sha256": hashlib.sha256(actual.rstrip().encode()).hexdigest(),
                    }
            if mismatches:
                raise RuntimeError("Manual exported-cell verification FAILED: " + json.dumps(mismatches, indent=2))
            print("Manual exported-cell gate PASS:", sorted(EXPECTED_MANUAL_CELLS))
        '''),
        cell("markdown", "## 7. Phase 2 — data readiness, cluster readiness, and clean conversion"),
        cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("SKIPPED: conversion belongs to phase 2")
        else:
            if not os.path.exists(MANIFEST):
                raise FileNotFoundError(f"Manifest missing: {MANIFEST}. Run phase 1 first.")
            if not os.environ.get("ANTHROPIC_API_KEY"):
                raise RuntimeError("ANTHROPIC_API_KEY is unavailable on the runbook cluster")
            load_exported_job()
            cluster_id = resolve_validation_cluster_id()

            data_args = [
                f"{SCRIPTS}/check_data_availability_for_workflow.py",
                "--manifest", MANIFEST, "--cluster", cluster_id,
                "--output", DATA_REPORT, "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID, "--oci-profile", OCI_PROFILE,
            ]
            run_command(data_args, "Data availability check")

            library_args = [
                f"{SCRIPTS}/prepare_validation_cluster.py",
                "--cluster", cluster_id, "--aidp-base", AIDP_BASE,
                "--lake-ocid", LAKE_OCID, "--workspace-id", WORKSPACE_ID,
                "--oci-profile", OCI_PROFILE, "--oci-config-path", OCI_CONFIG,
            ]
            for library in REQUIRED_LIBRARIES:
                library_args += ["--library", library]
            run_command(library_args, "Reconfirm libraries/JARs before conversion")

            migration_args = [
                f"{SCRIPTS}/job_migrate_from_workflow.py",
                "--job-key", resolve_job_key(), "--job-name", JOB_NAME,
                "--manifest", MANIFEST, "--cluster", cluster_id,
                "--output-base", OUTPUT_BASE, "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID, "--oci-profile", OCI_PROFILE,
                "--oci-config-path", OCI_CONFIG, "--no-strict-preflight",
                "--no-skip-migrated",
            ]
            for key, value in PARAM_OVERRIDES.items():
                migration_args += ["--param", f"{key}={value}"]
            run_command(migration_args, "Strict clean notebook conversion")
        '''),
        cell("markdown", "## 8. Clone the migrated workflow"),
        cell("code", r'''
        if RUN_PHASE != "CONVERT" or not CLONE_WORKFLOW_AFTER_CONVERSION:
            print("SKIPPED: workflow clone")
        else:
            registry = f"{OUTPUT_BASE}/{JOB_NAME}/migration_registry.json"
            if not os.path.exists(registry):
                raise FileNotFoundError(f"Migration registry missing: {registry}")
            clone_args = [
                f"{SCRIPTS}/clone_workflow.py", "--job-key", resolve_job_key(),
                "--registry", registry, "--lake-ocid", LAKE_OCID,
                "--workspace-id", WORKSPACE_ID, "--oci-profile", OCI_PROFILE,
            ]
            for key, value in PARAM_OVERRIDES.items():
                clone_args += ["--param", f"{key}={value}"]
            run_command(clone_args, "Clone workflow with migrated notebook paths")
            print("Cloned workflow:", f"clone_{JOB_NAME}")
        '''),
        cell("markdown", "## 9. Final report and operator sign-off"),
        cell("code", r'''
        if RUN_PHASE != "CONVERT":
            print("Phase 1 complete. Perform the manual checkpoint, then rerun with RUN_PHASE='CONVERT'.")
        else:
            report = f"{OUTPUT_BASE}/{JOB_NAME}/JOB_REPORT.md"
            registry = f"{OUTPUT_BASE}/{JOB_NAME}/migration_registry.json"
            print("=" * 88)
            print("BSRISK E2E migration summary")
            print("Workflow:", JOB_NAME, resolve_job_key())
            print("Validation cluster:", TARGET_CLUSTER_NAME, resolve_validation_cluster_id())
            print("Manifest:", MANIFEST, os.path.exists(MANIFEST))
            print("Data report:", DATA_REPORT, os.path.exists(DATA_REPORT))
            print("Registry:", registry, os.path.exists(registry))
            print("Job report:", report, os.path.exists(report))
            if not os.path.exists(report):
                raise FileNotFoundError("JOB_REPORT.md was not produced")
            report_text = Path(report).read_text(encoding="utf-8")
            print("\n" + report_text)
            forbidden = (
                "FAILED — keeping code UNCHANGED",
                "DATA_UNAVAILABLE_AT_MIGRATION",
                "code-only migrating",
            )
            present = [marker for marker in forbidden if marker in report_text]
            if present:
                raise RuntimeError(f"Strict sign-off FAILED; unverified continuation markers: {present}")
            print("Runbook completed. Review every task/cell as PASS before production sign-off.")
        '''),
        cell("markdown", r"""
        ## Troubleshooting rules

        - Do not edit `/Workspace/ai_tool_exported` outside the eight approved cells.
        - Do not hardcode `scoring_timestamp`; `CacheEmbeddings` creates it and subsequent tasks consume it as a string task value.
        - If a cell is only `AS_IS_CANDIDATE`, it is not yet confirmed.
        - If a library/JAR is missing or queued for restart, do not start conversion; rerun the library gate.
        - If conversion fails, capture the full notebook path, root/dependency designation, cell number, Spark error, and run key.
        - Never silently continue after an unverified cell in a future run.
        """),
    ]
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3"},
            "bsrisk_operator_runbook": {
                "source_job_id": "908233304254603",
                "manual_cell_indices": list(MANUAL_CELL_INDICES),
                "generated_at": datetime.now(timezone.utc).isoformat(),
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def semantic_digest(notebook: dict) -> str:
    cells = [
        {"cell_type": c.get("cell_type"), "source": source_text(c).rstrip()}
        for c in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(cells, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    tested = download_notebook(session, SOURCE_NOTEBOOK)
    if len(tested.get("cells", [])) <= max(MANUAL_CELL_INDICES):
        raise RuntimeError("Tested exported notebook does not contain all manual cells")
    expected = {index: source_text(tested["cells"][index]) for index in MANUAL_CELL_INDICES}
    if any(not value.strip() for value in expected.values()):
        raise RuntimeError("One or more tested manual replacement cells are empty")

    notebook = build_notebook(expected)
    LOCAL_RUNBOOK.parent.mkdir(parents=True, exist_ok=True)
    LOCAL_RUNBOOK.write_text(json.dumps(notebook, indent=1), encoding="utf-8")
    upload_notebook(session, TARGET_RUNBOOK, notebook)
    verified = download_notebook(session, TARGET_RUNBOOK)
    if semantic_digest(verified) != semantic_digest(notebook):
        raise RuntimeError("Uploaded E2E runbook failed semantic read-back verification")
    print(json.dumps({
        "workspace_runbook": TARGET_RUNBOOK,
        "local_runbook": str(LOCAL_RUNBOOK),
        "source_notebook_unchanged": SOURCE_NOTEBOOK,
        "manual_cells": list(MANUAL_CELL_INDICES),
        "cell_count": len(notebook["cells"]),
        "semantic_sha256": semantic_digest(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
