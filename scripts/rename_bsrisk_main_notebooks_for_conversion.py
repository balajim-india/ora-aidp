#!/usr/bin/env python3
"""Back up and remove the user-selected BSRISK migrated notebook targets."""

from __future__ import annotations

import hashlib
import json
import sys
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
TARGETS = [
    "/Workspace/ai_tool_migrated/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/cache_embeddings.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/ledger_extraction.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/embedding_data_prep.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/embeddings_generation.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/upsert_embeddings.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb",
]


def digest(notebook: dict) -> str:
    payload = json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def content_url(path: str) -> str:
    relative = path.removeprefix("/Workspace/").lstrip("/")
    return f"{API}/notebook/api/contents/{quote(relative, safe='')}"


def missing(session: requests.Session, path: str) -> bool:
    response = session.post(
        f"{API}/actions/downloadFileMeta",
        headers={"Content-Type": "application/json", "path": path, "type": "NOTEBOOK"},
        data="",
        timeout=60,
    )
    return response.status_code in {400, 404}


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    downloaded = {}
    results = []
    for path in TARGETS:
        try:
            downloaded[path] = download_notebook(session, path)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code in {400, 404}:
                results.append({"path": path, "status": "SKIPPED_MISSING"})
                continue
            raise

    # Verify every recoverable backup before deleting any original.
    backups = {}
    for path, notebook in downloaded.items():
        backup = path.replace(".ipynb", f".before_fresh_conversion_{stamp}.ipynb")
        upload_notebook(session, backup, notebook)
        verified = download_notebook(session, backup)
        if digest(verified) != digest(notebook):
            raise RuntimeError(f"Backup verification failed: {backup}")
        backups[path] = backup

    for path, notebook in downloaded.items():
        response = session.delete(content_url(path), timeout=60)
        if response.status_code not in {200, 202, 204}:
            raise RuntimeError(
                f"Failed to remove {path}: HTTP {response.status_code}: {response.text[:500]}"
            )
        if not missing(session, path):
            raise RuntimeError(f"Original still resolves after delete: {path}")
        results.append({
            "path": path,
            "status": "RENAMED",
            "backup": backups[path],
            "cells": len(notebook.get("cells", [])),
            "sha256": digest(notebook),
            "delete_http": response.status_code,
        })

    print(json.dumps({
        "timestamp": stamp,
        "results": results,
        "exported_notebooks_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
