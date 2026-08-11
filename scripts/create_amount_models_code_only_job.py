"""Create and launch a dedicated Amount Models code-only conversion workflow."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import upload_notebook  # noqa: E402
from create_amount_models_resume_job import (  # noqa: E402
    API,
    CONTROL_CLUSTER,
    create_or_update_job,
    launch_job,
)


SOURCE_WORKFLOW_KEY = "aeb39c59-e848-4b07-9766-c39bc7f6a7e5"
RUNBOOK_PATH = (
    "/Workspace/testing/param/"
    "MIGRATION_RUNBOOK_Amount_Models_Monitoring_CODE_ONLY.ipynb"
)
JOB_NAME = "MIGRATION_RUNBOOK_Amount_Models_Monitoring_CODE_ONLY"


def cell(cell_type: str, source: str) -> dict:
    item = {
        "cell_type": cell_type,
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": source.strip() + "\n",
    }
    if cell_type == "code":
        item.update(execution_count=None, outputs=[])
    return item


def build_runbook() -> dict:
    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "language_info": {"name": "python"},
            "migration_runbook": {
                "mode": "code-only",
                "source_workflow_key": SOURCE_WORKFLOW_KEY,
                "source_cells_executed": False,
            },
        },
        "cells": [
            cell(
                "markdown",
                """
# Amount Models Monitoring — code-only conversion

This workflow converts all root and dependency notebooks from the immutable
export snapshot. Customer notebook cells are never executed. Outputs are
written to a timestamped path and marked `CONVERTED_NOT_VALIDATED`; the source
workflow is not repointed.
""",
            ),
            cell(
                "code",
                r'''
import os
import subprocess
import sys
from datetime import datetime, timezone

CODE_BASE = "/Workspace/testing/param/AI_TOOL"
SCRIPTS = f"{CODE_BASE}/scripts"
SOURCE_WORKFLOW_KEY = "aeb39c59-e848-4b07-9766-c39bc7f6a7e5"
SOURCE_JOB_NAME = "ai_tool_Amount_Models_Monitoring"
CONTROL_CLUSTER = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
OCI_PROFILE = "DEFAULT"
OCI_CONFIG = "/Workspace/testing/param/CONFIG/navi_config"

run_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
OUTPUT_BASE = f"/Workspace/ai_tool_code_only_runs/{run_stamp}"

command = [
    sys.executable,
    "-u",
    f"{SCRIPTS}/job_migrate_from_workflow.py",
    "--job-key", SOURCE_WORKFLOW_KEY,
    "--job-name", SOURCE_JOB_NAME,
    "--cluster", CONTROL_CLUSTER,
    "--output-base", OUTPUT_BASE,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
    "--oci-config-path", OCI_CONFIG,
    "--code-only",
    "--skip-migrated",
]

environment = os.environ.copy()
environment.update(
    CODE_BASE=CODE_BASE,
    OCI_CONFIG=OCI_CONFIG,
    OCI_CONFIG_FILE=OCI_CONFIG,
    PYTHONIOENCODING="utf-8",
)

print("CODE_ONLY_RUN_STAMP=", run_stamp)
print("CODE_ONLY_OUTPUT_BASE=", OUTPUT_BASE)
print("SOURCE_WORKFLOW_KEY=", SOURCE_WORKFLOW_KEY)
print("SOURCE_NOTEBOOK_CELLS_EXECUTED=false")
print("$", " ".join(command), flush=True)

process = subprocess.Popen(
    command,
    cwd=CODE_BASE,
    env=environment,
    stdout=subprocess.PIPE,
    stderr=subprocess.STDOUT,
    text=True,
    encoding="utf-8",
    errors="replace",
    bufsize=1,
)
for line in process.stdout:
    print(line, end="", flush=True)
return_code = process.wait()
print("CODE_ONLY_EXIT_CODE=", return_code, flush=True)
if return_code:
    raise RuntimeError(f"Code-only conversion failed with exit code {return_code}")
''',
            ),
        ],
    }


def payload() -> dict:
    return {
        "name": JOB_NAME,
        "path": "/Workspace/testing/param",
        "description": (
            "Fresh code-only conversion of Amount Models Monitoring. "
            "Does not execute customer notebook cells or promote the source workflow."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [
            {
                "type": "NOTEBOOK_TASK",
                "taskKey": "Convert_Amount_Models_Code_Only",
                "notebookPath": RUNBOOK_PATH,
                "dependsOn": [],
                "runIf": "ALL_SUCCESS",
                "maxRetries": 0,
                "minRetryIntervalMillis": 20,
                "isRetryOnTimeout": False,
                "cluster": {"clusterKey": CONTROL_CLUSTER},
                "parameters": [],
                "timeoutSeconds": 36000,
            }
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)

    source_response = session.get(
        f"{API}/jobs/{SOURCE_WORKFLOW_KEY}", timeout=60
    )
    source_response.raise_for_status()
    source_job = source_response.json()
    source_paths = [
        task.get("notebookPath") for task in source_job.get("tasks", []) or []
    ]
    if len(source_paths) != 8 or not all(
        str(path).startswith("/Workspace/ai_tool_exported/notebooks/")
        for path in source_paths
    ):
        raise RuntimeError(
            "Source workflow is not the expected eight-task immutable export snapshot"
        )

    upload_notebook(session, RUNBOOK_PATH, build_runbook())
    job_key, action = create_or_update_job(session, payload())
    result = {
        "job_name": JOB_NAME,
        "job_key": job_key,
        "job_action": action,
        "runbook": RUNBOOK_PATH,
        "control_cluster": CONTROL_CLUSTER,
        "source_workflow_key": SOURCE_WORKFLOW_KEY,
        "source_tasks": len(source_paths),
        "source_cells_executed": False,
    }
    if args.run:
        result["run"] = launch_job(session, job_key)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
