#!/usr/bin/env python3
"""Run exactly one Amount Models workflow task through the gated runbook."""

from __future__ import annotations

import argparse
import copy
import json
import re
from datetime import datetime, timezone

import requests

from create_amount_models_resume_job import (
    CONFIG, JOB_NAME, NOTEBOOK_PATH, OciSigner, cleanup_stale_sessions,
    create_or_update_job, download_notebook, job_payload, launch_job,
    set_source, source_text, upload_notebook,
)


def prepare(
    notebook: dict,
    only_task: str,
    force_reexecute: bool = False,
) -> tuple[dict, dict]:
    updated = copy.deepcopy(notebook)
    config_found = migration_found = False
    for cell in updated.get("cells", []):
        source = source_text(cell)
        if all(marker in source for marker in (
            "CODE_BASE =", "DBX_JOB_ID", "FRESH_MIGRATION",
            "PARAM_OVERRIDES", "def run_command",
        )):
            source, fresh_count = re.subn(
                r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
                "FRESH_MIGRATION = False", source,
            )
            source, task_count = re.subn(
                r'(?m)^ONLY_TASKS\s*=\s*["\'][^"\']*["\']\s*$',
                f'ONLY_TASKS = "{only_task}"', source,
            )
            skip_value = "False" if force_reexecute else "not FRESH_MIGRATION"
            source, skip_count = re.subn(
                r"(?m)^SKIP_MIGRATED\s*=\s*[^\n]+$",
                f"SKIP_MIGRATED = {skip_value}", source,
            )
            if fresh_count != 1 or task_count != 1 or skip_count != 1:
                raise RuntimeError(
                    "Expected one FRESH_MIGRATION, SKIP_MIGRATED, and ONLY_TASKS "
                    f"assignment; found {fresh_count}, {skip_count}, and {task_count}"
                )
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
        "skip_migrated": not force_reexecute,
        "start_task": "",
        "only_tasks": only_task,
        "dependency_backfill": False,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task", required=True)
    parser.add_argument(
        "--force-reexecute",
        action="store_true",
        help="Pass --no-skip-migrated for this exact task without enabling fresh export.",
    )
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, NOTEBOOK_PATH)
    updated, summary = prepare(original, args.task, args.force_reexecute)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(".ipynb", f".before_gated_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    upload_notebook(session, NOTEBOOK_PATH, updated)
    _, verified = prepare(
        download_notebook(session, NOTEBOOK_PATH),
        args.task,
        args.force_reexecute,
    )
    if verified != summary:
        raise RuntimeError(f"Uploaded runbook verification mismatch: {verified!r}")

    safe_key = re.sub(r"[^A-Za-z0-9_]", "_", args.task)
    payload = job_payload()
    payload["description"] = (
        f"Gated migration of only {args.task}; known-good dependencies reused "
        "and global dependency backfill disabled."
    )
    payload["tasks"][0]["taskKey"] = f"Gated_{safe_key}"
    job_key, action = create_or_update_job(session, payload)
    deleted = cleanup_stale_sessions(session)
    launched = launch_job(session, job_key)
    print(json.dumps({
        "job_name": JOB_NAME,
        "job_key": job_key,
        "job_action": action,
        "workflow_task_key": payload["tasks"][0]["taskKey"],
        "migration_only_task": args.task,
        "notebook": NOTEBOOK_PATH,
        "backup": backup,
        "notebook_changes": verified,
        "stale_sessions_deleted": deleted,
        "run": launched,
    }, indent=2))


if __name__ == "__main__":
    main()
