#!/usr/bin/env python3
"""Configure BSRISK runbook to stop after fresh export and DAG generation."""

from __future__ import annotations

import copy
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def semantic_digest(notebook: dict) -> str:
    cells = [
        {"cell_type": cell.get("cell_type"), "source": source_text(cell).rstrip()}
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(cells, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def disable(cell: dict, message: str) -> None:
    cell["source"] = f'print("{message}")\n'
    cell["execution_count"] = None
    cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def find_job(session: requests.Session) -> dict:
    page = None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        for item in response.json().get("items", []) or []:
            if item.get("name") == JOB_NAME:
                detail = session.get(f"{API}/jobs/{item['key']}", timeout=60)
                detail.raise_for_status()
                return detail.json()
        page = response.headers.get("opc-next-page")
        if not page:
            raise RuntimeError(f"Job not found: {JOB_NAME}")


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    current = download_notebook(session, RUNBOOK)
    updated = copy.deepcopy(current)

    export_cells = [cell for cell in updated["cells"] if "export_args =" in source_text(cell)]
    dag_cells = [cell for cell in updated["cells"] if "dag_args =" in source_text(cell)]
    data_cells = [
        cell for cell in updated["cells"]
        if "data_args =" in source_text(cell)
        or "DISABLED for export-DAG phase: Step 4 data check" in source_text(cell)
    ]
    migration_cells = [
        cell for cell in updated["cells"]
        if "migration_args =" in source_text(cell)
        or "DISABLED for export-DAG phase: Step 5 conversion" in source_text(cell)
    ]
    if tuple(map(len, (export_cells, dag_cells, data_cells, migration_cells))) != (1, 1, 1, 1):
        raise RuntimeError(
            "Unexpected runbook phase cell counts: "
            f"export={len(export_cells)}, dag={len(dag_cells)}, "
            f"data={len(data_cells)}, migration={len(migration_cells)}"
        )
    dag_source = source_text(dag_cells[0]).replace(
        '"--cluster", CLUSTER_ID,', '"--cluster", CONTROL_CLUSTER_ID,'
    )
    dag_cells[0]["source"] = dag_source.rstrip() + "\n"
    data_index = updated["cells"].index(data_cells[0])
    migration_index = updated["cells"].index(migration_cells[0])
    disable(data_cells[0], "DISABLED for export-DAG phase: Step 4 data check")
    disable(migration_cells[0], "DISABLED for export-DAG phase: Step 5 conversion")

    # Step 6 was already disabled for conversion-only mode; assert it stays off.
    if not any(
        "DISABLED" in source_text(cell) and "Step 6" in source_text(cell)
        for cell in updated["cells"]
    ):
        raise RuntimeError("Step 6 workflow clone is not disabled")
    for cell in updated["cells"]:
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_export_dag_only_{stamp}.ipynb")
    upload_notebook(session, backup, current)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(current):
        raise RuntimeError("Export-DAG runbook backup verification failed")
    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Export-DAG runbook read-back verification failed")

    job = find_job(session)
    task = job["tasks"][0]
    payload = {
        "name": JOB_NAME,
        "path": job.get("path") or "/Workspace/testing/param",
        "description": (
            "BSRISK phase 1 only: fresh export and DAG generation. Data check, "
            "conversion, workflow cloning, and migrated workflow execution are disabled."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [{
            "type": "NOTEBOOK_TASK",
            "taskKey": "Fresh_BSRISK_Export_DAG_Only",
            "notebookPath": RUNBOOK,
            "dependsOn": [],
            "runIf": "ALL_SUCCESS",
            "maxRetries": 0,
            "minRetryIntervalMillis": 20,
            "isRetryOnTimeout": False,
            "cluster": task.get("cluster"),
            "parameters": task.get("parameters") or [],
            "timeoutSeconds": 36000,
        }],
    }
    response = session.put(f"{API}/jobs/{job['key']}", json=payload, timeout=60)
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Job update failed HTTP {response.status_code}: {response.text[:800]}")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "semantic_sha256": semantic_digest(verified),
        "active_phases": ["preflight", "export", "dag"],
        "disabled_cells": {"data_check": data_index + 1, "conversion": migration_index + 1, "workflow_clone": 16},
        "job_key": job.get("key"),
        "job_task": "Fresh_BSRISK_Export_DAG_Only",
        "exported_notebooks_manual_change_pending": True,
    }, indent=2))


if __name__ == "__main__":
    main()
