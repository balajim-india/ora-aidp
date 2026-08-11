#!/usr/bin/env python3
"""Read-only comparison of recent BSRISK dbx_export reports."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT), str(Path(__file__).parent)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from fix_bsrisk_mlflow_and_registry import get_text_file  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
REPORT_DIR = "/Workspace/testing/param/AI_TOOL/reports/dbx_export"
PREFIX = "export_dbx_job_908233304254603_"


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    response = session.get(f"{API}/objects", params={"path": REPORT_DIR}, timeout=60)
    response.raise_for_status()
    paths = sorted(
        (
            "/Workspace/" + str(item.get("path") or "")
            .removeprefix("/Workspace/")
            .removeprefix("Workspace/")
        )
        for item in response.json().get("items", []) or []
        if Path(str(item.get("path") or "")).name.startswith(PREFIX)
        and str(item.get("path") or "").endswith(".json")
    )
    result = []
    for path in paths[-12:]:
        try:
            report = json.loads(get_text_file(session, path))
        except Exception as exc:
            result.append({"path": path, "error": f"{type(exc).__name__}: {exc}"})
            continue
        jobs = report.get("jobs") or []
        result.append({
            "path": path,
            "summary": report.get("summary"),
            "jobs": [
                {
                    "status": job.get("status"),
                    "cluster_status": job.get("cluster_status"),
                    "workflow_key": job.get("aidp_workflow_key"),
                }
                for job in jobs
            ],
            "errors": report.get("errors"),
        })
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
