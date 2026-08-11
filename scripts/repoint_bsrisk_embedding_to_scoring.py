#!/usr/bin/env python3
"""Move BSRISK EmbeddingGeneration to ai_tool_scoring and arm task-4 resume."""

from __future__ import annotations

import copy
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402
from recreate_bsrisk_embedding_cluster import (  # noqa: E402
    API,
    MANIFEST,
    download_workspace_file,
    upload_workspace_file,
    workflow_update_payload,
)


WORKFLOW_KEY = "35d51069-51f0-4109-b140-c6584b4a7f10"
RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
TASK_KEY = "EmbeddingGeneration"
SCORING_CLUSTER = "cd1242aa-744f-4b1d-b999-bf755e3e4760"
EXPECTED_SCORING_NAME = "ai_tool_scoring"


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    cluster_response = session.get(f"{API}/clusters/{SCORING_CLUSTER}", timeout=60)
    cluster_response.raise_for_status()
    cluster = cluster_response.json()
    if cluster.get("displayName") != EXPECTED_SCORING_NAME:
        raise RuntimeError(f"Unexpected scoring cluster identity: {cluster}")

    workflow_response = session.get(f"{API}/jobs/{WORKFLOW_KEY}", timeout=60)
    workflow_response.raise_for_status()
    workflow = workflow_response.json()
    workflow_tasks = workflow.get("tasks") or []
    matches = [task for task in workflow_tasks if task.get("taskKey") == TASK_KEY]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one {TASK_KEY} workflow task, found {len(matches)}")
    workflow_before = copy.deepcopy(workflow)
    old_workflow_cluster = (
        matches[0].get("existingClusterId")
        or matches[0].get("clusterId")
        or (matches[0].get("cluster") or {}).get("clusterKey")
    )
    if not old_workflow_cluster:
        raise RuntimeError(f"{TASK_KEY} has no workflow cluster assignment")
    for field in ("existingClusterId", "clusterId"):
        if field in matches[0]:
            matches[0][field] = SCORING_CLUSTER
    if isinstance(matches[0].get("cluster"), dict):
        matches[0]["cluster"]["clusterKey"] = SCORING_CLUSTER

    manifest_bytes = download_workspace_file(session, MANIFEST)
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    manifest_matches = [
        task
        for job in manifest.get("jobs", [])
        for task in job.get("tasks", [])
        if task.get("task_key") == TASK_KEY
    ]
    if len(manifest_matches) != 1:
        raise RuntimeError(f"Expected one {TASK_KEY} manifest task, found {len(manifest_matches)}")
    old_manifest_cluster = manifest_matches[0].get("cluster_id")
    if not old_manifest_cluster:
        raise RuntimeError(f"{TASK_KEY} has no manifest cluster assignment")
    manifest_matches[0]["cluster_id"] = SCORING_CLUSTER

    runbook = download_notebook(session, RUNBOOK)
    updated_runbook = copy.deepcopy(runbook)
    config_matches = []
    for cell in updated_runbook.get("cells", []):
        source = source_text(cell)
        if "FRESH_MIGRATION" in source and "START_TASK" in source and "ONLY_TASKS" in source:
            config_matches.append(cell)
    if len(config_matches) != 1:
        raise RuntimeError(f"Expected one runbook config cell, found {len(config_matches)}")
    config = config_matches[0]
    source = source_text(config)
    source = re.sub(r"(?m)^FRESH_MIGRATION\s*=.*$", "FRESH_MIGRATION = True", source)
    source = re.sub(r"(?m)^START_TASK\s*=.*$", 'START_TASK = "EmbeddingGeneration"', source)
    source = re.sub(r"(?m)^ONLY_TASKS\s*=.*$", 'ONLY_TASKS = ""', source)
    config["source"] = source.rstrip() + "\n"
    config["execution_count"] = None
    config["outputs"] = []

    all_source = "\n".join(source_text(cell) for cell in updated_runbook.get("cells", []))
    required = (
        "DISABLED for strict conversion-only run: Step 2 export",
        "DISABLED for strict conversion-only run: Step 3 DAG generation",
        "DISABLED for strict conversion-only run: Step 4 data check",
        "DISABLED for strict conversion-only run: Step 6 workflow clone/execution",
        'START_TASK = "EmbeddingGeneration"',
    )
    missing = [marker for marker in required if marker not in all_source]
    if missing:
        raise RuntimeError(f"Runbook safety verification failed: {missing}")

    manifest_backup = MANIFEST.replace(".json", f".before_embedding_to_scoring_{stamp}.json")
    runbook_backup = RUNBOOK.replace(".ipynb", f".before_embedding_to_scoring_{stamp}.ipynb")
    upload_workspace_file(session, manifest_backup, manifest_bytes)
    upload_notebook(session, runbook_backup, runbook)

    backup_dir = Path("reports") / "workflow_backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    workflow_backup = backup_dir / f"bsrisk_workflow_before_embedding_to_scoring_{stamp}.json"
    workflow_backup.write_text(json.dumps(workflow_before, indent=2), encoding="utf-8")

    workflow_payload = workflow_update_payload(workflow, old_workflow_cluster, SCORING_CLUSTER)
    unique_job_clusters = []
    seen_cluster_keys = set()
    for item in workflow_payload.get("jobClusters", []) or []:
        key = item.get("clusterKey")
        if key in seen_cluster_keys:
            continue
        seen_cluster_keys.add(key)
        unique_job_clusters.append(item)
    if unique_job_clusters:
        workflow_payload["jobClusters"] = unique_job_clusters
    workflow_update = session.put(
        f"{API}/jobs/{WORKFLOW_KEY}",
        json=workflow_payload,
        timeout=120,
    )
    if workflow_update.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Workflow update failed: {workflow_update.text[:1000]}")
    upload_workspace_file(
        session,
        MANIFEST,
        (json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
    )
    upload_notebook(session, RUNBOOK, updated_runbook)

    live_workflow = session.get(f"{API}/jobs/{WORKFLOW_KEY}", timeout=60)
    live_workflow.raise_for_status()
    live_task = next(
        task for task in live_workflow.json().get("tasks", []) if task.get("taskKey") == TASK_KEY
    )
    live_cluster = (
        live_task.get("existingClusterId")
        or live_task.get("clusterId")
        or (live_task.get("cluster") or {}).get("clusterKey")
    )
    live_manifest = json.loads(download_workspace_file(session, MANIFEST).decode("utf-8"))
    live_manifest_task = next(
        task
        for job in live_manifest.get("jobs", [])
        for task in job.get("tasks", [])
        if task.get("task_key") == TASK_KEY
    )
    live_runbook = download_notebook(session, RUNBOOK)
    live_runbook_source = "\n".join(source_text(cell) for cell in live_runbook.get("cells", []))
    if live_cluster != SCORING_CLUSTER:
        raise RuntimeError(f"Workflow verification failed: {live_cluster}")
    if live_manifest_task.get("cluster_id") != SCORING_CLUSTER:
        raise RuntimeError("Manifest verification failed")
    if 'START_TASK = "EmbeddingGeneration"' not in live_runbook_source:
        raise RuntimeError("Runbook resume verification failed")

    print(json.dumps({
        "task": TASK_KEY,
        "old_workflow_cluster": old_workflow_cluster,
        "old_manifest_cluster": old_manifest_cluster,
        "new_cluster": SCORING_CLUSTER,
        "new_cluster_name": cluster.get("displayName"),
        "new_cluster_state": cluster.get("state"),
        "workflow_key": WORKFLOW_KEY,
        "manifest": MANIFEST,
        "manifest_backup": manifest_backup,
        "runbook": RUNBOOK,
        "runbook_backup": runbook_backup,
        "workflow_backup": str(workflow_backup.resolve()),
        "resume_from": TASK_KEY,
        "force_regenerate_tasks_4_to_6": True,
        "exported_notebooks_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
