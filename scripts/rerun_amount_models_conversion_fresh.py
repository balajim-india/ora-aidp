#!/usr/bin/env python3
"""Launch only the Amount Models conversion step as a fresh migration."""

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
    prepare_notebook,
    set_source,
    source_text,
    upload_notebook,
)


def prepare_fresh_notebook(notebook: dict) -> tuple[dict, dict]:
    updated, summary = prepare_notebook(notebook)
    config_found = False

    for cell in updated.get("cells", []):
        source = source_text(cell)
        if (
            "CODE_BASE =" in source
            and "DBX_JOB_ID" in source
            and "FRESH_MIGRATION" in source
            and "PARAM_OVERRIDES" in source
            and "def run_command" in source
        ):
            source, count = re.subn(
                r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
                "FRESH_MIGRATION = True",
                source,
            )
            if count != 1:
                raise RuntimeError(
                    f"Expected one FRESH_MIGRATION assignment, found {count}"
                )
            if "SKIP_MIGRATED = not FRESH_MIGRATION" not in source:
                raise RuntimeError("Runbook no longer derives SKIP_MIGRATED from fresh mode")
            set_source(cell, source)
            config_found = True
            break

    if not config_found:
        raise RuntimeError("Amount Models runbook configuration cell was not found")

    summary = copy.deepcopy(summary)
    summary.update(
        {
            "fresh_migration": True,
            "skip_migrated": False,
            "start_task": "",
            "only_tasks": "",
        }
    )
    return updated, summary


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)

    original = download_notebook(session, NOTEBOOK_PATH)
    updated, summary = prepare_fresh_notebook(original)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(
        ".ipynb", f".before_fresh_conversion_{stamp}.ipynb"
    )
    upload_notebook(session, backup, original)
    upload_notebook(session, NOTEBOOK_PATH, updated)

    verified = download_notebook(session, NOTEBOOK_PATH)
    _, verified_summary = prepare_fresh_notebook(verified)
    if verified_summary != summary:
        raise RuntimeError(
            f"Uploaded runbook verification mismatch: {verified_summary!r}"
        )

    payload = job_payload()
    payload["description"] = (
        "Fresh Amount Models conversion only: Step 5 with "
        "FRESH_MIGRATION=True and skip-migrated disabled."
    )
    payload["tasks"][0]["taskKey"] = "Fresh_Amount_Models_Monitoring_Conversion"
    job_key, action = create_or_update_job(session, payload)

    deleted = cleanup_stale_sessions(session)
    launched = launch_job(session, job_key)
    print(
        json.dumps(
            {
                "job_name": JOB_NAME,
                "job_key": job_key,
                "job_action": action,
                "task_key": payload["tasks"][0]["taskKey"],
                "notebook": NOTEBOOK_PATH,
                "backup": backup,
                "notebook_changes": verified_summary,
                "stale_sessions_deleted": deleted,
                "run": launched,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
