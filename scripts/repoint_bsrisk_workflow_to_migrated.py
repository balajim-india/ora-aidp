#!/usr/bin/env python3
"""Point the BSRISK AIDP workflow at migrated notebooks, never export inputs."""

from __future__ import annotations

import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_latest_migration_runbook import download_notebook  # noqa: E402
from install_cluster_libraries import (  # noqa: E402
    AIDP_BASE,
    DATALAKE_OCID,
    WORKSPACE_ID,
    get_signer,
)


JOB_KEY = "35d51069-51f0-4109-b140-c6584b4a7f10"
JOB_NAME = "ai_tool_BSRISK_Scoring_Job"
EXPORTED_PREFIX = "/Workspace/ai_tool_exported/notebooks/"
MIGRATED_PREFIX = (
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/"
)
WRITABLE_JOB_FIELDS = (
    "name",
    "description",
    "schedule",
    "continuous",
    "maxConcurrentRuns",
    "gitConfig",
    "queue",
    "path",
    "jobClusters",
    "tasks",
    "parameters",
    "timeoutSeconds",
    "jobTag",
    "runAs",
)


def api_url() -> str:
    return (
        f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/"
        f"{WORKSPACE_ID}/jobs/{JOB_KEY}"
    )


def migrated_path(path: str) -> str:
    if not path.startswith(EXPORTED_PREFIX):
        return path
    return MIGRATED_PREFIX + path[len(EXPORTED_PREFIX):]


def main() -> None:
    signer = get_signer()
    url = api_url()
    response = requests.get(url, auth=signer, timeout=60)
    response.raise_for_status()
    before = response.json()
    if before.get("name") != JOB_NAME:
        raise RuntimeError(
            f"Refusing to update unexpected workflow {before.get('name')!r}"
        )

    after = copy.deepcopy(before)
    changed = []
    for task in after.get("tasks", []) or []:
        old = task.get("notebookPath")
        if not old:
            continue
        new = migrated_path(old)
        if new != old:
            task["notebookPath"] = new
            changed.append((task.get("taskKey"), old, new))

    if not changed:
        print("No exported notebook task paths remain; workflow already corrected.")
        return

    # Validate every destination before updating the workflow. This is read-only
    # and prevents replacing a runnable source path with a dangling target.
    session = requests.Session()
    session.auth = signer
    for _, _, target in changed:
        download_notebook(session, target)

    backup_dir = REPO / "reports" / "deployment_backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = backup_dir / f"bsrisk_workflow_before_migrated_paths_{stamp}.json"
    backup.write_text(json.dumps(before, indent=2), encoding="utf-8")

    payload = {
        key: after[key]
        for key in WRITABLE_JOB_FIELDS
        if key in after and after[key] is not None
    }
    update = requests.put(url, auth=signer, json=payload, timeout=60)
    if update.status_code not in (200, 201, 202):
        raise RuntimeError(
            f"Workflow update failed: HTTP {update.status_code}: {update.text[:1000]}"
        )

    verify = requests.get(url, auth=signer, timeout=60)
    verify.raise_for_status()
    verified = verify.json()
    current = {
        task.get("taskKey"): task.get("notebookPath")
        for task in verified.get("tasks", []) or []
        if task.get("notebookPath")
    }
    failures = [
        (task_key, target, current.get(task_key))
        for task_key, _, target in changed
        if current.get(task_key) != target
    ]
    if failures:
        raise RuntimeError(f"Workflow path verification failed: {failures}")
    if any(path.startswith(EXPORTED_PREFIX) for path in current.values()):
        raise RuntimeError("At least one workflow task still points at ai_tool_exported")

    print(f"JOB={JOB_NAME} ({JOB_KEY})")
    print(f"BACKUP={backup}")
    print(f"UPDATED_TASKS={len(changed)}")
    for task_key, old, new in changed:
        print(f"  {task_key}: {old} -> {new}")
    print("VERIFIED=True")


if __name__ == "__main__":
    main()
