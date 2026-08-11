#!/usr/bin/env python3
"""Resume only the first Amount Models task with gated dependency scope."""

from __future__ import annotations

import copy
import json
import re
from datetime import datetime, timezone

import requests

from create_amount_models_resume_job import (
    CONFIG,
    JOB_NAME,
    NOTEBOOK_PATH,
    OciSigner,
    cleanup_stale_sessions,
    create_or_update_job,
    download_notebook,
    job_payload,
    launch_job,
    set_source,
    source_text,
    upload_notebook,
)


ONLY_TASK = "Amount_Models_Monitoring_Base_Prep"


def prepare(notebook: dict) -> tuple[dict, dict]:
    updated = copy.deepcopy(notebook)
    config_found = migration_found = False

    for cell in updated.get("cells", []):
        source = source_text(cell)
        if (
            "CODE_BASE =" in source
            and "DBX_JOB_ID" in source
            and "FRESH_MIGRATION" in source
            and "PARAM_OVERRIDES" in source
            and "def run_command" in source
        ):
            source, fresh_count = re.subn(
                r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
                "FRESH_MIGRATION = False",
                source,
            )
            source, task_count = re.subn(
                r'(?m)^ONLY_TASKS\s*=\s*["\'][^"\']*["\']\s*$',
                f'ONLY_TASKS = "{ONLY_TASK}"',
                source,
            )
            if fresh_count != 1 or task_count != 1:
                raise RuntimeError(
                    "Expected exactly one FRESH_MIGRATION and ONLY_TASKS assignment; "
                    f"found {fresh_count} and {task_count}"
                )
            if "SKIP_MIGRATED = not FRESH_MIGRATION" not in source:
                raise RuntimeError("Runbook no longer derives SKIP_MIGRATED from fresh mode")
            set_source(cell, source)
            config_found = True
            continue

        if "migration_args = [" in source and '"--job-key", ensure_job_key()' in source:
            marker = 'migration_args += ["--no-dependency-backfill"]'
            if marker not in source:
                anchor = 'migration_args += ["--skip-migrated"] if SKIP_MIGRATED else ["--no-skip-migrated"]'
                if anchor not in source:
                    raise RuntimeError("Step 5 migration argument anchor was not found")
                source = source.replace(anchor, anchor + "\n" + marker, 1)
            set_source(cell, source)
            migration_found = True

    if not config_found or not migration_found:
        raise RuntimeError(
            f"Required runbook cells missing: config={config_found}, migration={migration_found}"
        )

    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    return updated, {
        "fresh_migration": False,
        "skip_migrated": True,
        "start_task": "",
        "only_tasks": ONLY_TASK,
        "dependency_backfill": False,
    }


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, NOTEBOOK_PATH)
    updated, summary = prepare(original)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(".ipynb", f".before_gated_resume_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    upload_notebook(session, NOTEBOOK_PATH, updated)
    _, verified_summary = prepare(download_notebook(session, NOTEBOOK_PATH))
    if verified_summary != summary:
        raise RuntimeError(f"Uploaded runbook verification mismatch: {verified_summary!r}")

    payload = job_payload()
    payload["description"] = (
        "Gated resume of only Amount_Models_Monitoring_Base_Prep; "
        "known-good dependencies cached and global backfill disabled."
    )
    payload["tasks"][0]["taskKey"] = "Gated_Amount_Models_Base_Prep"
    job_key, action = create_or_update_job(session, payload)
    deleted = cleanup_stale_sessions(session)
    launched = launch_job(session, job_key)
    print(json.dumps({
        "job_name": JOB_NAME,
        "job_key": job_key,
        "job_action": action,
        "workflow_task_key": payload["tasks"][0]["taskKey"],
        "migration_only_task": ONLY_TASK,
        "notebook": NOTEBOOK_PATH,
        "backup": backup,
        "notebook_changes": verified_summary,
        "stale_sessions_deleted": deleted,
        "run": launched,
    }, indent=2))


if __name__ == "__main__":
    main()
