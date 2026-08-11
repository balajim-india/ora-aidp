import json
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
CODEX_ROOT = ROOT.parent
sys.path[:0] = [str(ROOT), str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from scripts.create_bsrisk_runbook_job import API, CONFIG, OciSigner


JOB_NAME = "ai_tool_BSRISK_Scoring_Job_Scoring_Retry"
CLUSTER_ID = "cd1242aa-744f-4b1d-b999-bf755e3e4760"
NOTEBOOK = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
TIMESTAMP = "1785906709621687"


def list_jobs(session):
    items = []
    page = None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        items.extend(response.json().get("items", []) or [])
        page = response.headers.get("opc-next-page")
        if not page:
            return items


session = requests.Session()
session.auth = OciSigner(CONFIG)
existing = next((item for item in list_jobs(session) if item.get("name") == JOB_NAME), None)
if existing:
    job_key = existing["key"]
else:
    response = session.post(
        f"{API}/jobs",
        json={
            "name": JOB_NAME,
            "path": "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job",
            "description": "Isolated retry of migrated BSRISK Scoring after MLflow compatibility fix.",
            "maxConcurrentRuns": 1,
        },
        timeout=60,
    )
    response.raise_for_status()
    job_key = response.json()["key"]

payload = {
    "name": JOB_NAME,
    "path": "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job",
    "description": "Isolated retry of migrated BSRISK Scoring after MLflow compatibility fix.",
    "maxConcurrentRuns": 1,
    "parameters": [],
    "tasks": [{
        "type": "NOTEBOOK_TASK",
        "taskKey": "Scoring",
        "dependsOn": [],
        "runIf": "ALL_SUCCESS",
        "maxRetries": 0,
        "minRetryIntervalMillis": 20,
        "isRetryOnTimeout": False,
        "notebookPath": NOTEBOOK,
        "cluster": {"clusterKey": CLUSTER_ID},
        "parameters": [{"name": "scoring_timestamp", "value": TIMESTAMP}],
        "timeoutSeconds": 36000,
    }],
}
response = session.put(f"{API}/jobs/{job_key}", json=payload, timeout=60)
response.raise_for_status()
response = session.post(f"{API}/jobRuns", json={"jobKey": job_key}, timeout=60)
response.raise_for_status()
run_key = response.json()["key"]

observed = None
for _ in range(6):
    time.sleep(5)
    status = session.get(f"{API}/jobRuns/{run_key}", timeout=60)
    status.raise_for_status()
    observed = status.json()
    state = (observed.get("state") or {}).get("status")
    if state not in {None, "PENDING", "ACCEPTED", "QUEUED"}:
        break

print(json.dumps({
    "job_name": JOB_NAME,
    "job_key": job_key,
    "run_key": run_key,
    "cluster": CLUSTER_ID,
    "notebook": NOTEBOOK,
    "scoring_timestamp": TIMESTAMP,
    "state": (observed or {}).get("state"),
    "task_runs": (observed or {}).get("taskRuns") or (observed or {}).get("tasks"),
}, indent=2))
