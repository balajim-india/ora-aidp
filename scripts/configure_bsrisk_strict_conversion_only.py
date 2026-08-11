#!/usr/bin/env python3
"""Configure BSRISK for strict conversion-only execution without re-export."""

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
TEMPLATE = (
    "/Workspace/testing/param/"
    "MIGRATION_RUNBOOK_BSRISK_Scoring_Job.before_export_dag_only_20260805T120358Z.ipynb"
)
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    if cell.get("cell_type") == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def semantic_digest(notebook: dict) -> str:
    payload = [
        {"cell_type": cell.get("cell_type"), "source": source_text(cell).rstrip()}
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def find_one(notebook: dict, marker: str) -> tuple[int, dict]:
    found = [
        (index, cell) for index, cell in enumerate(notebook.get("cells", []))
        if marker in source_text(cell)
    ]
    if len(found) != 1:
        raise RuntimeError(f"Expected one cell containing {marker!r}; found {len(found)}")
    return found[0]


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
    template = download_notebook(session, TEMPLATE)
    updated = copy.deepcopy(current)

    conversion_index, conversion_template = find_one(template, "migration_args =")
    if conversion_index != 13:
        raise RuntimeError(f"Unexpected conversion template cell: {conversion_index + 1}")
    updated["cells"][conversion_index] = copy.deepcopy(conversion_template)
    set_source(updated["cells"][conversion_index], source_text(conversion_template))

    disabled = {
        7: "DISABLED for strict conversion-only run: Step 2 export",
        9: "DISABLED for strict conversion-only run: Step 3 DAG generation",
        11: "DISABLED for strict conversion-only run: Step 4 data check (user accepted)",
        15: "DISABLED for strict conversion-only run: Step 6 workflow clone/execution",
    }
    for index, message in disabled.items():
        set_source(updated["cells"][index], f'print("{message}")')

    combined = "\n".join(source_text(cell) for cell in updated.get("cells", []))
    required = (
        "migration_args =",
        "prepare_validation_cluster.py",
        "resolve_validation_cluster_id()",
        'TARGET_CLUSTER_NAME = "ai_tool_scoring"',
    )
    missing = [marker for marker in required if marker not in combined]
    forbidden = [marker for marker in ("export_args =", "dag_args =", "data_args =", "clone_args =") if marker in combined]
    if missing or forbidden:
        raise RuntimeError(f"Unsafe conversion-only layout: missing={missing}, active_forbidden={forbidden}")

    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_strict_conversion_only_{stamp}.ipynb")
    upload_notebook(session, backup, current)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(current):
        raise RuntimeError("Runbook backup verification failed")
    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Runbook conversion-only read-back verification failed")

    job = find_job(session)
    task = job["tasks"][0]
    payload = {
        "name": JOB_NAME,
        "path": job.get("path") or "/Workspace/testing/param",
        "description": (
            "BSRISK strict conversion-only job. Existing manifest and manually updated "
            "exported notebooks are consumed; export, DAG, data-check, clone and migrated "
            "workflow execution are disabled."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [{
            "type": "NOTEBOOK_TASK",
            "taskKey": "BSRISK_Strict_Conversion_Only",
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
        "active_cell": {"conversion": conversion_index + 1},
        "disabled_cells": [index + 1 for index in disabled],
        "job_key": job["key"],
        "job_task": "BSRISK_Strict_Conversion_Only",
        "exported_notebooks_modified": False,
        "data_check_skipped_by_user_instruction": True,
    }, indent=2))


if __name__ == "__main__":
    main()
