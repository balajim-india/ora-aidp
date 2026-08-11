import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
CODEX_ROOT = ROOT.parent
sys.path[:0] = [str(ROOT), str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from scripts.create_bsrisk_runbook_job import API, CONFIG, OciSigner


session = requests.Session()
session.auth = OciSigner(CONFIG)


def list_all(resource):
    items = []
    page = None
    while True:
        response = session.get(
            f"{API}/{resource}", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        items.extend(response.json().get("items", []) or [])
        page = response.headers.get("opc-next-page")
        if not page:
            return items


clusters = [
    {
        "key": item.get("key"),
        "displayName": item.get("displayName"),
        "state": item.get("state") or item.get("lifecycleState"),
        "timeUpdated": item.get("timeUpdated"),
    }
    for item in list_all("clusters")
    if "scoring" in str(item.get("displayName", "")).lower()
]
jobs = [
    {"key": item.get("key"), "name": item.get("name"), "timeUpdated": item.get("timeUpdated")}
    for item in list_all("jobs")
    if "bsrisk" in str(item.get("name", "")).lower()
]

print(json.dumps({"clusters": clusters, "jobs": jobs}, indent=2))
