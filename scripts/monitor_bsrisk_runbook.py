"""Read-only monitor for the live BSRISK migration runbook session."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


PATH = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
SESSION_PATH = PATH.removeprefix("/")
OUTPUT_ROOT = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job"
REGISTRY_PATH = f"{OUTPUT_ROOT}/migration_registry.json"
JOB_REPORT_PATH = f"{OUTPUT_ROOT}/JOB_REPORT.md"
MANIFEST_PATH = "/Workspace/testing/param/AI_TOOL/reports/dbx_job_908233304254603_manifest.json"
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def output_text(output: dict) -> str:
    if output.get("output_type") == "error":
        return f"{output.get('ename', '')}: {output.get('evalue', '')}"
    text = output.get("text", "")
    if isinstance(text, list):
        text = "".join(text)
    if text:
        return str(text)
    data = output.get("data") or {}
    plain = data.get("text/plain", "")
    return "".join(plain) if isinstance(plain, list) else str(plain)


def safe_tail(text: str, limit: int = 500) -> str:
    # Avoid surfacing active presigned URLs, tokens, or Authorization headers.
    text = re.sub(r"https?://\S+", "<url-redacted>", text)
    text = re.sub(
        r"(?i)(authorization|token|secret|api[_-]?key)\s*[:=]\s*\S+",
        r"\1=<redacted>",
        text,
    )
    return re.sub(r"\s+", " ", text).strip()[-limit:]


def download_file(session: requests.Session, path: str) -> bytes | None:
    response = session.post(
        f"{API}/actions/downloadFileMeta",
        headers={"Content-Type": "application/json", "path": path, "type": "FILE"},
        data="",
        timeout=60,
    )
    if response.status_code in {400, 404}:
        return None
    response.raise_for_status()
    par_url = response.json().get("parUrl")
    if not par_url:
        return None
    content = requests.get(par_url, timeout=120)
    content.raise_for_status()
    return content.content


def snapshot(session: requests.Session) -> dict:
    response = session.get(
        f"{API}/notebook/api/sessions",
        params={"path": SESSION_PATH},
        timeout=60,
    )
    response.raise_for_status()
    items = response.json().get("items", [])
    live = items[0] if items else {}
    kernel = live.get("kernel") or {}

    all_response = session.get(f"{API}/notebook/api/sessions", timeout=60)
    all_response.raise_for_status()
    bsrisk_sessions = []
    for item in all_response.json().get("items", []):
        if "BSRISK" not in (item.get("name") or ""):
            continue
        item_kernel = item.get("kernel") or {}
        bsrisk_sessions.append(
            {
                "name": item.get("name"),
                "session_id": item.get("id"),
                "cluster_id": item.get("cluster_id"),
                "lifecycle_state": item.get("lifecycleState"),
                "execution_state": item_kernel.get("execution_state"),
                "last_activity": item_kernel.get("last_activity"),
            }
        )

    notebook = download_notebook(session, PATH)
    cells = notebook.get("cells", [])
    executed = []
    errors = []
    bsrisk_markers = []
    for index, cell in enumerate(cells):
        outputs = cell.get("outputs") or []
        combined = "\n".join(output_text(output) for output in outputs)
        error_outputs = [
            output_text(output)
            for output in outputs
            if output.get("output_type") == "error"
        ]
        if cell.get("execution_count") is not None or outputs:
            first = next(
                (line.strip() for line in source_text(cell).splitlines() if line.strip()),
                "",
            )
            executed.append(
                {
                    "cell": index,
                    "execution_count": cell.get("execution_count"),
                    "outputs": len(outputs),
                    "first": first[:100],
                    "tail": safe_tail(combined),
                }
            )
        if error_outputs:
            errors.append(
                {
                    "cell": index,
                    "errors": [safe_tail(value, 300) for value in error_outputs],
                }
            )
        if "BSRISK" in combined or "908233304254603" in combined:
            bsrisk_markers.append(index)

    registry_summary = None
    registry_content = download_file(session, REGISTRY_PATH)
    if registry_content:
        registry = json.loads(registry_content)
        statuses = {}
        latest = None
        latest_path = None
        for path, entry in registry.items():
            status = str(entry.get("status") or "UNKNOWN")
            statuses[status] = statuses.get(status, 0) + 1
            timestamp = entry.get("timestamp")
            if timestamp and (latest is None or timestamp > latest):
                latest = timestamp
                latest_path = path
        registry_summary = {
            "entries": len(registry),
            "statuses": statuses,
            "latest_timestamp": latest,
            "latest_source": latest_path,
            "non_pass": [
                {
                    "source": path,
                    "status": entry.get("status"),
                    "target": entry.get("target_path") or entry.get("target"),
                    "detail": safe_tail(json.dumps(entry, default=str), 1200),
                }
                for path, entry in registry.items()
                if str(entry.get("status") or "UNKNOWN") != "PASS"
            ],
        }

    report_summary = None
    report_content = download_file(session, JOB_REPORT_PATH)
    if report_content:
        report_text = report_content.decode("utf-8", errors="replace")
        report_summary = {
            "bytes": len(report_content),
            "tail": safe_tail(report_text, 1000),
        }

    manifest_summary = None
    manifest_content = download_file(session, MANIFEST_PATH)
    if manifest_content:
        manifest = json.loads(manifest_content)
        jobs = manifest.get("jobs") or []
        job = jobs[0] if jobs else manifest
        manifest_summary = {
            "tasks": [
                {
                    "task_key": task.get("task_key"),
                    "notebook_path": task.get("notebook_path"),
                    "depends_on": [
                        dep.get("task_key") if isinstance(dep, dict) else dep
                        for dep in task.get("depends_on", [])
                    ],
                }
                for task in job.get("tasks", [])
            ],
            "execution_layers": job.get("execution_layers") or manifest.get("execution_layers"),
        }

    return {
        "observed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "session_id": live.get("id"),
        "lifecycle_state": live.get("lifecycleState"),
        "execution_state": kernel.get("execution_state"),
        "last_activity": kernel.get("last_activity"),
        "connections": kernel.get("connections"),
        "bsrisk_sessions": bsrisk_sessions,
        "registry": registry_summary,
        "job_report": report_summary,
        "manifest": manifest_summary,
        "executed_cells": executed,
        "error_cells": errors,
        "bsrisk_marker_cells": bsrisk_markers,
    }


def signature(data: dict) -> tuple:
    executed = data.get("executed_cells") or []
    last = executed[-1] if executed else {}
    return (
        data.get("session_id"),
        data.get("lifecycle_state"),
        data.get("execution_state"),
        data.get("last_activity"),
        last.get("cell"),
        last.get("execution_count"),
        last.get("outputs"),
        last.get("tail"),
        tuple(item.get("cell") for item in data.get("error_cells") or []),
        json.dumps(data.get("bsrisk_sessions"), sort_keys=True),
        json.dumps(data.get("registry"), sort_keys=True),
        json.dumps(data.get("job_report"), sort_keys=True),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--follow", action="store_true")
    parser.add_argument("--interval", type=int, default=20)
    parser.add_argument("--max-polls", type=int, default=180)
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    previous = None
    stable_idle = 0
    polls = args.max_polls if args.follow else 1
    for _ in range(polls):
        data = snapshot(session)
        current = signature(data)
        if current != previous:
            print(json.dumps(data, default=str), flush=True)
            previous = current

        state = (data.get("execution_state") or "").lower()
        session_states = {
            (item.get("execution_state") or "").lower()
            for item in data.get("bsrisk_sessions") or []
        }
        any_busy = "busy" in session_states
        if (
            not any_busy
            and (not data.get("session_id") or state in {"idle", "dead"})
        ):
            stable_idle += 1
        else:
            stable_idle = 0
        # Require two observations so a momentary idle transition between
        # execution requests does not prematurely end monitoring.
        if args.follow and stable_idle >= 2:
            terminal = "REPORT_READY" if data.get("job_report") else (state or "NO_SESSION")
            print("MONITOR_TERMINAL=" + terminal, flush=True)
            return
        if not args.follow:
            return
        time.sleep(max(5, args.interval))
    print("MONITOR_TERMINAL=MAX_POLLS", flush=True)


if __name__ == "__main__":
    main()
