"""Prepare the BSRISK runbook for managed resume and create its one-task job."""

from __future__ import annotations

import argparse
import base64
import copy
import gzip
import json
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
NOTEBOOK_PATH = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
CONTROL_CLUSTER = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
SCORING_TIMESTAMP = "1785906709621687"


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
        f'print("DISABLED for managed BSRISK resume job: {label}")',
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

        disabled_prefix = 'print("DISABLED for managed BSRISK resume job: '
        if source.strip().startswith(disabled_prefix):
            label = source.strip()[len(disabled_prefix):].removesuffix('")')
            disabled.append({"cell": index, "label": label})
            continue

        # The same runbook may previously have been prepared by the strict
        # conversion-only flow. Normalize those disabled cells into the
        # managed-resume form instead of requiring the original command cells
        # to still be present.
        strict_prefix = 'print("DISABLED for strict conversion-only run: '
        if source.strip().startswith(strict_prefix):
            strict_label = source.strip()[len(strict_prefix):].removesuffix('")')
            label = next(
                managed
                for marker, managed in (
                    ("Step 2 export", "Step 2 export"),
                    ("Step 3 DAG", "Step 3 DAG rebuild"),
                    ("Step 4 data", "Step 4 data availability scan"),
                    ("Step 6 workflow", "Step 6 workflow clone"),
                )
                if marker in strict_label
            )
            disable_cell(cell, label)
            disabled.append({"cell": index, "label": label})
            continue

        if cell.get("cell_type") == "markdown" and index == 0:
            set_source(
                cell,
                "# BSRISK Scoring migration — managed resume runbook\n\n"
                "This notebook is configured as a one-task AI-DP job. Export, DAG rebuild, "
                "data scan, workflow cloning, and optional diagnostics are disabled; the "
                "migration resumes only the final `Scoring` task.",
            )
            continue

        if (
            "CODE_BASE =" in source
            and "DBX_JOB_ID" in source
            and "FRESH_MIGRATION" in source
            and "PARAM_OVERRIDES" in source
            and "def run_command" in source
        ):
            parameter_block = f'''PARAM_OVERRIDES = {{
    "decision_path": "/Volumes/default/default/dbfs/FileStore/vaibhav_tripathi/bsrisk_revamp/ace_ios_plus_repeat_scoring_tof_base_v2.csv",
    "scoring_timestamp": "{SCORING_TIMESTAMP}",
}}'''
            source, np = re.subn(
                r"(?ms)^PARAM_OVERRIDES\s*=\s*\{.*?^\}",
                parameter_block,
                source,
            )
            source, n1 = re.subn(
                r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
                "FRESH_MIGRATION = False",
                source,
            )
            source, n2 = re.subn(
                r'(?m)^START_TASK\s*=\s*["\'][^"\']*["\']\s*$',
                'START_TASK = "Scoring"',
                source,
            )
            source, n3 = re.subn(
                r'(?m)^ONLY_TASKS\s*=\s*["\'][^"\']*["\']\s*$',
                'ONLY_TASKS = "Scoring"',
                source,
            )
            if (np, n1, n2, n3) != (1, 1, 1, 1):
                raise RuntimeError(
                    f"Unexpected config replacement counts: {(np, n1, n2, n3)}; "
                    f"config source={source[:5000]!r}"
                )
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
        matched = next((label for marker, label in skip_markers.items() if marker in source), None)
        if matched:
            disable_cell(cell, matched)
            disabled.append({"cell": index, "label": matched})
            continue

        if "job_migrate_from_workflow.py" in source and "migration_args" in source:
            if '"--no-strict-preflight"' not in source:
                migration_prefix, migration_body = source.split(
                    "migration_args = [", 1
                )
                migration_body, opt_out_count = re.subn(
                    r'(?m)^([ \t]*"--oci-config-path",[ \t]*OCI_CONFIG,[ \t]*)$',
                    r'\1\n    "--no-strict-preflight",',
                    migration_body,
                    count=1,
                )
                if opt_out_count != 1:
                    raise RuntimeError(
                        "Could not add the BSRISK strict-preflight opt-out flag"
                    )
                source = migration_prefix + "migration_args = [" + migration_body
            migration_found = True
            set_source(cell, source)

    if not config_found or not migration_found:
        raise RuntimeError(
            f"Required cells missing: config={config_found}, migration={migration_found}"
        )
    if len(disabled) != 5:
        raise RuntimeError(f"Expected to disable 5 cells; disabled {disabled}")

    # Clear stale outputs from every executable cell so old DSPROXY/errors are
    # not mistaken for managed-run output.
    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    return updated, {"disabled": disabled, "start_task": "Scoring", "only_tasks": "Scoring"}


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
            "Managed resume of Databricks job 908233304254603 migration. "
            "Runs only the Scoring phase with migrated notebook caching enabled."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [
            {
                "type": "NOTEBOOK_TASK",
                "taskKey": "Resume_BSRISK_Scoring_Migration",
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


def create_or_update_job(session: requests.Session, payload: dict) -> tuple[str, str]:
    key = find_job(session, payload["name"])
    action = "updated"
    if not key:
        shell = {
            "name": payload["name"],
            "path": payload["path"],
            "description": payload["description"],
            "maxConcurrentRuns": payload["maxConcurrentRuns"],
        }
        response = session.post(f"{API}/jobs", json=shell, timeout=60)
        if response.status_code not in {200, 201, 202}:
            raise RuntimeError(f"Create job failed HTTP {response.status_code}: {response.text[:800]}")
        key = response.json().get("key")
        if not key:
            raise RuntimeError("Create job response contained no key")
        action = "created"

    response = session.put(f"{API}/jobs/{key}", json=payload, timeout=60)
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Update job failed HTTP {response.status_code}: {response.text[:800]}")
    return str(key), action


def launch_job(session: requests.Session) -> dict:
    job_key = find_job(session, JOB_NAME)
    if not job_key:
        raise RuntimeError(f"Job {JOB_NAME!r} was not found")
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
    for _ in range(4):
        status_response = session.get(f"{API}/jobRuns/{run_key}", timeout=60)
        if status_response.status_code == 200:
            observed = status_response.json()
            state = (observed.get("state") or {}).get("status")
            if state not in {None, "PENDING", "ACCEPTED", "QUEUED"}:
                break
        time.sleep(5)

    state_obj = (observed or {}).get("state") or {}
    return {
        "job_name": JOB_NAME,
        "job_key": job_key,
        "run_key": run_key,
        "status": state_obj.get("status"),
        "state": state_obj,
        "task_runs": [
            {
                "task_key": task.get("taskKey"),
                "key": task.get("key"),
                "status": (task.get("state") or {}).get("status"),
            }
            for task in ((observed or {}).get("taskRuns") or [])
        ],
    }


def fetch_run_status(session: requests.Session, run_key: str) -> dict:
    response = session.get(f"{API}/jobRuns/{run_key}", timeout=60)
    if response.status_code != 200:
        raise RuntimeError(
            f"Run status failed HTTP {response.status_code}: {response.text[:800]}"
        )
    data = response.json()
    task_candidates = list(data.get("tasks") or [])
    summary_map = data.get("taskRunSummaryMap") or {}
    task_candidates.extend(summary_map.values())
    return {
        "run_key": run_key,
        "job_key": data.get("jobKey"),
        "status": (data.get("state") or {}).get("status"),
        "state": data.get("state"),
        "task_runs": [
            {
                "task_key": task.get("taskKey"),
                "key": task.get("key") or task.get("taskRunKey"),
                "status": (task.get("state") or {}).get("status"),
                "state_message": (task.get("state") or {}).get("stateMessage"),
                "notebook_path": task.get("notebookPath"),
            }
            for task in task_candidates
        ],
        "response_keys": sorted(data.keys()),
        "task_summary_count": len(summary_map),
    }


def cancel_job_run(session: requests.Session, run_key: str) -> dict:
    import oci

    config = oci.config.from_file(file_location=CONFIG, profile_name="DEFAULT")
    signer = oci.signer.Signer(
        tenancy=config["tenancy"],
        user=config["user"],
        fingerprint=config["fingerprint"],
        private_key_file_location=config["key_file"],
        pass_phrase=config.get("pass_phrase"),
    )
    attempts = []
    for action in ("cancel", "stop", "abort"):
        response = requests.post(
            f"{API}/jobRuns/{run_key}/actions/{action}",
            auth=signer,
            headers={"opc-retry-token": uuid.uuid4().hex},
            data="",
            timeout=60,
        )
        attempts.append({
            "action": action,
            "status_code": response.status_code,
            "body": response.text[:500],
        })
        if response.ok:
            return {"run_key": run_key, "cancelled_via": action, "attempts": attempts}
    raise RuntimeError(f"Unable to cancel run {run_key}: {attempts}")


def _output_text(output: dict) -> str:
    text = output.get("text", "")
    if isinstance(text, list):
        text = "".join(text)
    if text:
        return str(text)
    data = output.get("data") or {}
    plain = data.get("text/plain", "")
    return "".join(plain) if isinstance(plain, list) else str(plain)


def _safe_tail(value: str, limit: int = 16000) -> str:
    value = re.sub(r"https?://\S+", "<url-redacted>", value)
    value = re.sub(
        r"(?i)(authorization|token|secret|api[_-]?key)\s*[:=]\s*\S+",
        r"\1=<redacted>",
        value,
    )
    return value[-limit:]


def fetch_live_task_output(session: requests.Session, run_key: str) -> dict:
    run_response = session.get(f"{API}/jobRuns/{run_key}", timeout=60)
    run_response.raise_for_status()
    run = run_response.json()
    summaries = run.get("taskRunSummaryMap") or {}
    if not summaries:
        raise RuntimeError("No task run is available yet")
    task_run_key = next(iter(summaries))

    detail_response = session.get(f"{API}/taskRuns/{task_run_key}", timeout=60)
    detail_response.raise_for_status()
    detail = detail_response.json()
    output_key = detail.get("outputKey")
    output_response = session.post(
        f"{API}/taskRuns/{task_run_key}/actions/fetchOutput",
        json={"outputKey": output_key} if output_key else {},
        headers={"opc-retry-token": uuid.uuid4().hex},
        timeout=120,
    )
    output_response.raise_for_status()
    payload = output_response.json()

    notebooks = []
    raw_tails = []
    for item in payload.get("data") or []:
        value = item.get("value", "")
        if item.get("isBase64"):
            raw = base64.b64decode(value)
            if str(item.get("compression") or "").upper() == "GZIP":
                raw = gzip.decompress(raw)
            value = raw.decode(item.get("charset") or "utf-8", errors="replace")
        try:
            parsed = json.loads(value)
        except (TypeError, json.JSONDecodeError):
            raw_tails.append(_safe_tail(str(value)))
            continue
        if isinstance(parsed, dict) and isinstance(parsed.get("cells"), list):
            notebooks.append(parsed)
        else:
            raw_tails.append(_safe_tail(json.dumps(parsed, default=str)))

    notebook_summaries = []
    for notebook in notebooks:
        cells = notebook.get("cells") or []
        cell_summaries = []
        migration_events = {}
        failure_contexts = []
        verify_contexts = []
        for index, cell in enumerate(cells):
            outputs = cell.get("outputs") or []
            if cell.get("execution_count") is None and not outputs:
                continue
            source = source_text(cell)
            combined = "\n".join(_output_text(out) for out in outputs)
            lines = combined.splitlines()
            for line_index, line in enumerate(lines):
                if re.search(r"FAILED after \d+ attempts|FAILING JOB|Traceback \(most recent call last\)", line):
                    start = max(0, line_index - 24)
                    end = min(len(lines), line_index + 20)
                    snippet = _safe_tail("\n".join(lines[start:end]), 12000)
                    if snippet and snippet not in failure_contexts:
                        failure_contexts.append(snippet)
                if "VERIFY FAIL" in line:
                    start = max(0, line_index - 24)
                    end = min(len(lines), line_index + 20)
                    snippet = _safe_tail("\n".join(lines[start:end]), 12000)
                    if snippet and snippet not in verify_contexts:
                        verify_contexts.append(snippet)
            for match in re.finditer(
                r"\[(?P<job>[^\]/]+)/(?:(?:\d+)_)?(?P<task>[^\]]+)\]\s+"
                r"(?:\[child:(?P<child>[^\]]+)\]\s+)?"
                r"Cell (?P<cell>\d+)/(?P<total>\d+): (?P<message>[^\r\n]+)",
                combined,
            ):
                key = (
                    match.group("task"),
                    match.group("child") or "",
                    int(match.group("cell")),
                )
                migration_events[key] = {
                    "task": match.group("task"),
                    "child": match.group("child") or None,
                    "cell": int(match.group("cell")),
                    "total": int(match.group("total")),
                    "message": _safe_tail(match.group("message"), 500),
                }
            cell_summaries.append({
                "cell": index,
                "execution_count": cell.get("execution_count"),
                "outputs": len(outputs),
                "first": next((line.strip() for line in source.splitlines() if line.strip()), "")[:160],
                "tail": _safe_tail(combined, 16000),
            })
        notebook_summaries.append({
            "execution_info": (notebook.get("metadata") or {}).get("execution_info"),
            "last_active_cell": (notebook.get("metadata") or {}).get("Last_Active_Cell_Index"),
            "executed_cells": cell_summaries,
            "migration_events": sorted(
                migration_events.values(),
                key=lambda event: (event["task"], event["child"] or "", event["cell"]),
            ),
            "failure_contexts": failure_contexts[-6:],
            "verify_contexts": verify_contexts[-9:],
        })

    return {
        "run_key": run_key,
        "run_status": ((run.get("state") or {}).get("status")),
        "task_run_key": task_run_key,
        "task_key": detail.get("taskKey"),
        "task_status": ((detail.get("state") or {}).get("status")),
        "task_state_message": ((detail.get("state") or {}).get("stateMessage")),
        "start_time": detail.get("startTime"),
        "execution_duration": detail.get("executionDuration"),
        "is_truncated": payload.get("isTruncated"),
        "notebooks": notebook_summaries,
        "raw_tails": raw_tails,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--status-run")
    parser.add_argument("--cancel-run")
    parser.add_argument("--task-output-run")
    parser.add_argument("--task-error-run")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    if args.run:
        print(json.dumps(launch_job(session), indent=2))
        return
    if args.status_run:
        print(json.dumps(fetch_run_status(session, args.status_run), indent=2))
        return
    if args.cancel_run:
        print(json.dumps(cancel_job_run(session, args.cancel_run), indent=2))
        return
    if args.task_output_run:
        print(json.dumps(fetch_live_task_output(session, args.task_output_run), indent=2))
        return
    if args.task_error_run:
        live = fetch_live_task_output(session, args.task_error_run)
        print(json.dumps({
            "run_key": live["run_key"],
            "run_status": live["run_status"],
            "task_status": live["task_status"],
            "failure_contexts": [
                context
                for notebook in live["notebooks"]
                for context in notebook.get("failure_contexts", [])
            ],
            "verify_contexts": [
                context
                for notebook in live["notebooks"]
                for context in notebook.get("verify_contexts", [])
            ],
        }, indent=2))
        return
    original = download_notebook(session, NOTEBOOK_PATH)
    updated, summary = prepare_notebook(original)
    payload = job_payload()

    if not args.apply:
        print(json.dumps({
            "notebook": NOTEBOOK_PATH,
            "notebook_changes": summary,
            "job_payload": payload,
            "existing_job_key": find_job(session, JOB_NAME),
        }, indent=2))
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = NOTEBOOK_PATH.replace(".ipynb", f".before_managed_job_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    upload_notebook(session, NOTEBOOK_PATH, updated)

    verified = download_notebook(session, NOTEBOOK_PATH)
    _, verify_summary = prepare_notebook(verified)
    key, action = create_or_update_job(session, payload)

    print(json.dumps({
        "job_name": JOB_NAME,
        "job_key": key,
        "job_action": action,
        "task_key": payload["tasks"][0]["taskKey"],
        "notebook": NOTEBOOK_PATH,
        "backup": backup,
        "notebook_changes": verify_summary,
    }, indent=2))


if __name__ == "__main__":
    main()
