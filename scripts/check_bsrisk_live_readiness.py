#!/usr/bin/env python3
"""Read-only live readiness snapshot for the BSRISK fresh migration run."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
CLUSTERS = {
    "ai_tool_scoring": "e76006cb-f47b-49fb-b331-1472b10b1db8",
    "For_ai_tool_migration": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
}
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    notebook = download_notebook(session, RUNBOOK)
    cells = []
    config = {}
    for index, cell in enumerate(notebook.get("cells", []), 1):
        source = source_text(cell)
        if (
            "FRESH_MIGRATION" in source
            and "PARAM_OVERRIDES" in source
            and "def run_command" in source
        ):
            for name in (
                "CONTROL_CLUSTER_ID",
                "TARGET_CLUSTER_NAME",
                "VALIDATION_CLUSTER_ID",
                "CLUSTER_ID",
                "FRESH_MIGRATION",
                "START_TASK",
                "ONLY_TASKS",
            ):
                match = re.search(rf"(?m)^{name}\s*=\s*(.+)$", source)
                config[name] = match.group(1).strip() if match else None
            config["has_scoring_timestamp_override"] = bool(
                re.search(r'["\']scoring_timestamp["\']\s*:', source)
            )
            config["has_decision_path_override"] = bool(
                re.search(r'["\']decision_path["\']\s*:', source)
            )
        if "DISABLED for managed BSRISK" in source:
            cells.append({"cell": index, "first_line": source.splitlines()[0]})

    job = None
    page = None
    while True:
        response = session.get(
            f"{API}/jobs",
            params={"page": page} if page else None,
            timeout=60,
        )
        response.raise_for_status()
        job = next(
            (item for item in response.json().get("items", []) if item.get("name") == JOB_NAME),
            None,
        )
        if job:
            break
        page = response.headers.get("opc-next-page")
        if not page:
            break
    job_detail = None
    if job:
        response = session.get(f"{API}/jobs/{job['key']}", timeout=60)
        response.raise_for_status()
        job_detail = response.json()

    clusters = {}
    for name, cluster_id in CLUSTERS.items():
        response = session.get(f"{API}/clusters/{cluster_id}", timeout=60)
        if response.ok:
            data = response.json()
            runtime = data.get("clusterRuntimeConfig") or {}
            clusters[name] = {
                "key": data.get("key"),
                "displayName": data.get("displayName"),
                "state": data.get("state"),
                "stateDetails": data.get("stateDetails"),
                "sparkVersion": runtime.get("sparkVersion"),
                # Report only variable names; values may contain credentials.
                "sparkEnvVariableNames": sorted(
                    (runtime.get("sparkEnvVariables") or {}).keys()
                ),
            }
        else:
            clusters[name] = {
                "http": response.status_code,
                "body": response.text[:300],
            }

    print(json.dumps({
        "runbook_config": config,
        "disabled_cells": cells,
        "job": job_detail,
        "clusters": clusters,
    }, indent=2, default=str))


if __name__ == "__main__":
    main()
