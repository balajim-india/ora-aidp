import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
CODEX_ROOT = ROOT.parent
sys.path[:0] = [str(ROOT), str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from scripts.create_bsrisk_runbook_job import API, CONFIG, OciSigner


JOB_KEY = "35d51069-51f0-4109-b140-c6584b4a7f10"
session = requests.Session()
session.auth = OciSigner(CONFIG)
response = session.get(f"{API}/jobs/{JOB_KEY}", timeout=60)
response.raise_for_status()
job = response.json()
runs_response = session.get(f"{API}/jobRuns", params={"jobKey": JOB_KEY}, timeout=60)
runs = []
if runs_response.ok:
    for run in runs_response.json().get("items", []) or []:
        runs.append({
            "key": run.get("key"),
            "jobKey": run.get("jobKey"),
            "state": run.get("state"),
            "timeCreated": run.get("timeCreated"),
            "parameters": run.get("parameters"),
            "taskRuns": run.get("taskRuns") or run.get("tasks"),
        })
print(json.dumps({
    "key": job.get("key"),
    "name": job.get("name"),
    "path": job.get("path"),
    "parameters": job.get("parameters"),
    "tasks": job.get("tasks"),
    "runs": runs[:10],
}, indent=2))
