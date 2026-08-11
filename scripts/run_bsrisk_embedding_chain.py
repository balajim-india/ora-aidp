#!/usr/bin/env python3
"""Configure and launch the BSRISK EmbeddingGeneration-to-Scoring rerun."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402

from create_bsrisk_runbook_job import (  # noqa: E402
    API, JOB_NAME, NOTEBOOK_PATH, create_or_update_job, launch_job, source_text,
)


TIMESTAMP = "1786037000065359"
START_TASK = "EmbeddingGeneration"
ONLY_TASKS = "EmbeddingGeneration,upsert_embeddings,Scoring"


def set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    if cell.get("cell_type") == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def semantic_digest(notebook: dict) -> str:
    normalized = [
        {"cell_type": c.get("cell_type"), "source": source_text(c).rstrip()}
        for c in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def configure(notebook: dict) -> dict:
    updated = copy.deepcopy(notebook)
    config_count = migration_count = 0
    for cell in updated.get("cells", []):
        source = source_text(cell)
        if all(marker in source for marker in (
            "PARAM_OVERRIDES", "FRESH_MIGRATION", "START_TASK", "ONLY_TASKS",
        )):
            parameter_block = f'''PARAM_OVERRIDES = {{
    "decision_path": "/Volumes/default/default/dbfs/FileStore/vaibhav_tripathi/bsrisk_revamp/ace_ios_plus_repeat_scoring_tof_base_v2.csv",
    "scoring_timestamp": "{TIMESTAMP}",
}}'''
            source, n0 = re.subn(
                r"(?ms)^PARAM_OVERRIDES\s*=\s*\{.*?^\}", parameter_block, source,
            )
            source, n1 = re.subn(
                r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
                "FRESH_MIGRATION = False", source,
            )
            source, n2 = re.subn(
                r'(?m)^START_TASK\s*=\s*["\'][^"\']*["\']\s*$',
                f'START_TASK = "{START_TASK}"', source,
            )
            source, n3 = re.subn(
                r'(?m)^ONLY_TASKS\s*=\s*["\'][^"\']*["\']\s*$',
                f'ONLY_TASKS = "{ONLY_TASKS}"', source,
            )
            if (n0, n1, n2, n3) != (1, 1, 1, 1):
                raise RuntimeError(f"Unexpected config replacement counts: {(n0,n1,n2,n3)}")
            set_source(cell, source)
            config_count += 1
        elif "job_migrate_from_workflow.py" in source and "migration_args" in source:
            set_source(cell, source)
            migration_count += 1
        elif cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []
    if config_count != 1 or migration_count != 1:
        raise RuntimeError(
            f"Required runbook cells missing: config={config_count}, migration={migration_count}"
        )
    return updated


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, NOTEBOOK_PATH)
    updated = configure(original)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(".ipynb", f".before_embedding_chain_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(original):
        raise RuntimeError("Runbook backup verification failed")
    upload_notebook(session, NOTEBOOK_PATH, updated)
    if semantic_digest(download_notebook(session, NOTEBOOK_PATH)) != semantic_digest(updated):
        raise RuntimeError("Runbook update verification failed")

    # Preserve the working control cluster from the existing one-task job.
    existing_key = None
    existing_cluster = None
    page = None
    while True:
        response = session.get(f"{API}/jobs", params={"page": page} if page else None, timeout=60)
        response.raise_for_status()
        for item in response.json().get("items", []) or []:
            if item.get("name") == JOB_NAME:
                existing_key = item.get("key")
                detail = session.get(f"{API}/jobs/{existing_key}", timeout=60)
                detail.raise_for_status()
                existing_cluster = detail.json()["tasks"][0]["cluster"]
                break
        if existing_key:
            break
        page = response.headers.get("opc-next-page")
        if not page:
            break
    if not existing_cluster:
        raise RuntimeError("Existing BSRISK control job/cluster was not found")

    payload = {
        "name": JOB_NAME,
        "path": "/Workspace/testing/param",
        "description": "Scoped BSRISK rerun: EmbeddingGeneration through Scoring.",
        "maxConcurrentRuns": 1,
        "tasks": [{
            "type": "NOTEBOOK_TASK",
            "taskKey": "Rerun_BSRISK_Embedding_To_Scoring",
            "notebookPath": NOTEBOOK_PATH,
            "dependsOn": [],
            "runIf": "ALL_SUCCESS",
            "maxRetries": 0,
            "minRetryIntervalMillis": 20,
            "isRetryOnTimeout": False,
            "cluster": existing_cluster,
            "parameters": [],
            "timeoutSeconds": 36000,
        }],
    }
    job_key, action = create_or_update_job(session, payload)
    launched = launch_job(session)
    print(json.dumps({
        "runbook": NOTEBOOK_PATH,
        "backup": backup,
        "start_task": START_TASK,
        "only_tasks": ONLY_TASKS,
        "scoring_timestamp": TIMESTAMP,
        "exported_source_modified": False,
        "job_key": job_key,
        "job_action": action,
        "run": launched,
    }, indent=2))


if __name__ == "__main__":
    main()
