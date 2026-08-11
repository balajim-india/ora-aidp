"""Prepare and launch the managed Amount Models migration-resume workflow."""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
NOTEBOOK_PATH = (
    "/Workspace/testing/param/"
    "MIGRATION_RUNBOOK_Amount_Models_Monitoring.ipynb"
)
JOB_NAME = "MIGRATION_RUNBOOK_Amount_Models_Monitoring"
CONTROL_CLUSTER = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
STALE_SESSION_NAMES = {
    "MIGRATION_RUNBOOK_Amount_Models_Monitoring.ipynb",
    "aidp_mig_ai_tool_Amount_Models_Monitoring_Amount_Models_Monitoring_Base_Prep.ipynb",
    "aidp_pool_ai_tool_Amount_Models_Monitoring_Amount_Models_Monitoring_Base_Prep_session_0.ipynb",
}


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


def disable_cell(cell: dict, label: str) -> None:
    set_source(
        cell,
        f'print("DISABLED for managed Amount Models resume job: {label}")',
    )
    tags = cell.setdefault("metadata", {}).setdefault("tags", [])
    for tag in ("disabled", "managed-resume-skip"):
        if tag not in tags:
            tags.append(tag)


def prepare_notebook(notebook: dict) -> tuple[dict, dict]:
    updated = copy.deepcopy(notebook)
    disabled = []
    config_found = migration_found = False

    for index, cell in enumerate(updated.get("cells", [])):
        source = source_text(cell)
        disabled_prefix = 'print("DISABLED for managed Amount Models resume job: '
        if source.strip().startswith(disabled_prefix):
            label = source.strip()[len(disabled_prefix):].removesuffix('")')
            disabled.append({"cell": index, "label": label})
            continue

        if cell.get("cell_type") == "markdown" and index == 0:
            set_source(
                cell,
                "# Amount Models Monitoring migration — managed resume runbook\n\n"
                "This notebook is configured as a one-task AI-DP workflow. Export, "
                "DAG rebuild, data scan, workflow cloning, and optional diagnostics "
                "are disabled. Step 5 resumes conversion with migrated-notebook "
                "caching enabled.",
            )
            continue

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
            if fresh_count != 1:
                raise RuntimeError(
                    f"Expected one FRESH_MIGRATION assignment, found {fresh_count}"
                )
            if "SKIP_MIGRATED = not FRESH_MIGRATION" not in source:
                raise RuntimeError("Runbook no longer derives SKIP_MIGRATED from fresh mode")
            set_source(cell, source)
            config_found = True
            continue

        skip_markers = {
            "export_args =": "Step 2 export",
            "dag_args =": "Step 3 DAG rebuild",
            "data_args =": "Step 4 data availability scan",
            "clone_args =": "Step 6 workflow clone",
            "fetch_spark_logs.py": "optional Spark diagnostics",
        }
        matched = next(
            (label for marker, label in skip_markers.items() if marker in source),
            None,
        )
        if matched:
            disable_cell(cell, matched)
            disabled.append({"cell": index, "label": matched})
            continue

        if "job_migrate_from_workflow.py" in source and "migration_args" in source:
            migration_found = True
            set_source(cell, source)

    if not config_found or not migration_found:
        raise RuntimeError(
            f"Required cells missing: config={config_found}, migration={migration_found}"
        )
    if len(disabled) != 5:
        raise RuntimeError(f"Expected 5 disabled cells; found {disabled}")

    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    return updated, {
        "disabled": disabled,
        "fresh_migration": False,
        "skip_migrated": True,
        "start_task": "",
        "only_tasks": "",
    }


def list_sessions(session: requests.Session) -> list[dict]:
    response = session.get(f"{API}/notebook/api/sessions", timeout=60)
    response.raise_for_status()
    payload = response.json()
    return payload if isinstance(payload, list) else payload.get("items", [])


def cleanup_stale_sessions(session: requests.Session) -> list[dict]:
    matches = [
        item for item in list_sessions(session)
        if item.get("name") in STALE_SESSION_NAMES
    ]
    runbook = [
        item for item in matches
        if item.get("name") == "MIGRATION_RUNBOOK_Amount_Models_Monitoring.ipynb"
    ]
    if len(runbook) > 1:
        raise RuntimeError(f"Ambiguous runbook sessions: {len(runbook)}")
    if runbook:
        state = str((runbook[0].get("kernel") or {}).get("execution_state") or "")
        if state.lower() == "busy":
            raise RuntimeError("Interactive runbook is still busy; refusing managed overlap")

    deleted = []
    for item in matches:
        response = session.delete(
            f"{API}/notebook/api/sessions/{item['id']}", timeout=60
        )
        if response.status_code not in {200, 202, 204, 404}:
            response.raise_for_status()
        deleted.append(
            {
                "name": item.get("name"),
                "session_id": item.get("id"),
                "previous_state": (item.get("kernel") or {}).get("execution_state"),
                "delete_http": response.status_code,
            }
        )
    remaining = [
        item.get("name") for item in list_sessions(session)
        if item.get("name") in STALE_SESSION_NAMES
    ]
    if remaining:
        raise RuntimeError(f"Stale sessions remain after cleanup: {remaining}")
    return deleted


def find_job(session: requests.Session, name: str) -> str | None:
    page = None
    while True:
        response = session.get(
            f"{API}/jobs",
            params={"page": page} if page else None,
            timeout=60,
        )
        response.raise_for_status()
        for item in response.json().get("items", []) or []:
            if item.get("name") == name:
                return item.get("key")
        page = response.headers.get("opc-next-page")
        if not page:
            return None


def job_payload() -> dict:
    return {
        "name": JOB_NAME,
        "path": "/Workspace/testing/param",
        "description": (
            "Managed resume of Databricks job 907958413087457 migration. "
            "Runs Step 5 conversion with skip-migrated caching enabled."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [
            {
                "type": "NOTEBOOK_TASK",
                "taskKey": "Resume_Amount_Models_Monitoring_Migration",
                "notebookPath": NOTEBOOK_PATH,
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


def create_or_update_job(
    session: requests.Session, payload: dict
) -> tuple[str, str]:
    key = find_job(session, payload["name"])
    action = "updated"
    if not key:
        shell = {
            field: payload[field]
            for field in ("name", "path", "description", "maxConcurrentRuns")
        }
        response = session.post(f"{API}/jobs", json=shell, timeout=60)
        if response.status_code not in {200, 201, 202}:
            raise RuntimeError(
                f"Create job failed HTTP {response.status_code}: {response.text[:800]}"
            )
        key = response.json().get("key")
        if not key:
            raise RuntimeError("Create job response contained no key")
        action = "created"

    response = session.put(f"{API}/jobs/{key}", json=payload, timeout=60)
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(
            f"Update job failed HTTP {response.status_code}: {response.text[:800]}"
        )
    return str(key), action


def launch_job(session: requests.Session, job_key: str) -> dict:
    response = session.post(
        f"{API}/jobRuns", json={"jobKey": job_key}, timeout=60
    )
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(
            f"Launch failed HTTP {response.status_code}: {response.text[:800]}"
        )
    run_key = response.json().get("key")
    if not run_key:
        raise RuntimeError("Launch response contained no run key")

    observed = None
    for _ in range(6):
        status = session.get(f"{API}/jobRuns/{run_key}", timeout=60)
        status.raise_for_status()
        observed = status.json()
        state = (observed.get("state") or {}).get("status")
        if state not in {None, "PENDING", "ACCEPTED", "QUEUED"}:
            break
        time.sleep(5)
    return {
        "run_key": run_key,
        "status": ((observed or {}).get("state") or {}).get("status"),
        "state": (observed or {}).get("state"),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--run", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, NOTEBOOK_PATH)
    updated, summary = prepare_notebook(original)
    payload = job_payload()

    if not args.apply:
        print(
            json.dumps(
                {
                    "notebook": NOTEBOOK_PATH,
                    "notebook_changes": summary,
                    "job_payload": payload,
                    "existing_job_key": find_job(session, JOB_NAME),
                },
                indent=2,
            )
        )
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(
        ".ipynb", f".before_managed_resume_{stamp}.ipynb"
    )
    upload_notebook(session, backup, original)
    upload_notebook(session, NOTEBOOK_PATH, updated)
    verified = download_notebook(session, NOTEBOOK_PATH)
    _, verified_summary = prepare_notebook(verified)
    job_key, action = create_or_update_job(session, payload)

    result = {
        "job_name": JOB_NAME,
        "job_key": job_key,
        "job_action": action,
        "task_key": payload["tasks"][0]["taskKey"],
        "notebook": NOTEBOOK_PATH,
        "backup": backup,
        "notebook_changes": verified_summary,
    }
    if args.run:
        result["stale_sessions_deleted"] = cleanup_stale_sessions(session)
        result["run"] = launch_job(session, job_key)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
