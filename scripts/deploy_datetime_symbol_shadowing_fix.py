#!/usr/bin/env python3
"""Deploy the generic import-shadowing guard and repair the current artifact."""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402
from create_latest_migration_runbook import (  # noqa: E402
    download_notebook,
    upload_notebook,
)


REMOTE_ENGINE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
MIGRATED_NOTEBOOK = (
    "/Workspace/ai_tool_code_only_runs/20260807T102344Z/"
    "ai_tool_Amount_Models_Monitoring/notebooks/Users/"
    "ujjwal.jain@navi.com/Amount_Models_Monitoring/Imports.ipynb"
)
BAD_IMPORT = "from datetime import date  # Oracle tool modification: added missing import\n"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def object_url(path: str) -> str:
    return f"{BASE}/objects/{quote(path, safe='')}"


def upload_file(session: requests.Session, path: str, content: bytes) -> int:
    response = api(
        session,
        "POST",
        f"{BASE}/objects",
        data=content,
        headers={
            "accept": "application/x-yaml",
            "content-type": "application/x-yaml",
            "path": path,
            "type": "FILE",
            "is-overwrite": "true",
            "is-upload-file-base64-encoded": "false",
            "opc-retry-token": uuid.uuid4().hex,
        },
    )
    return response.status_code


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    local_engine = (REPO / "scripts" / "job_migrate.py").read_bytes()
    compile(local_engine.decode("utf-8"), REMOTE_ENGINE, "exec")
    previous_engine = api(
        session,
        "GET",
        object_url(REMOTE_ENGINE),
        headers={"accept": "application/x-yaml"},
    ).content
    engine_backup = REMOTE_ENGINE.replace(
        ".py", f".before_datetime_symbol_guard_{stamp}.py"
    )
    upload_file(session, engine_backup, previous_engine)
    if sha256(api(
        session, "GET", object_url(engine_backup),
        headers={"accept": "application/x-yaml"},
    ).content) != sha256(previous_engine):
        raise RuntimeError("Remote engine backup verification failed")
    upload_file(session, REMOTE_ENGINE, local_engine)
    verified_engine = api(
        session,
        "GET",
        object_url(REMOTE_ENGINE),
        headers={"accept": "application/x-yaml"},
    ).content
    if sha256(verified_engine) != sha256(local_engine):
        raise RuntimeError("Remote engine deployment verification failed")

    notebook = download_notebook(session, MIGRATED_NOTEBOOK)
    matches = [
        index for index, cell in enumerate(notebook.get("cells", []))
        if BAD_IMPORT in source_text(cell)
        and "curr_timestamp = date-timedelta(days=1)" in source_text(cell)
    ]
    notebook_backup = None
    if matches:
        if len(matches) != 1:
            raise RuntimeError(f"Expected one affected cell, found {matches}")
        cell_index = matches[0]
        notebook_backup = MIGRATED_NOTEBOOK.replace(
            ".ipynb", f".before_datetime_symbol_guard_{stamp}.ipynb"
        )
        upload_notebook(session, notebook_backup, notebook)
        if download_notebook(session, notebook_backup) != notebook:
            raise RuntimeError("Notebook backup verification failed")
        cell = notebook["cells"][cell_index]
        cell["source"] = source_text(cell).replace(BAD_IMPORT, "", 1)
        cell["execution_count"] = None
        cell["outputs"] = []
        upload_notebook(session, MIGRATED_NOTEBOOK, notebook)
        notebook_status = "patched"
    else:
        candidates = [
            index for index, cell in enumerate(notebook.get("cells", []))
            if "curr_timestamp = date-timedelta(days=1)" in source_text(cell)
        ]
        if len(candidates) != 1 or BAD_IMPORT in source_text(notebook["cells"][candidates[0]]):
            raise RuntimeError("Affected notebook cell was not found in a known state")
        cell_index = candidates[0]
        notebook_status = "already_patched"

    verified_notebook = download_notebook(session, MIGRATED_NOTEBOOK)
    verified_source = source_text(verified_notebook["cells"][cell_index])
    if BAD_IMPORT in verified_source:
        raise RuntimeError("Notebook still contains the shadowing import")
    if "curr_timestamp = date-timedelta(days=1)" not in verified_source:
        raise RuntimeError("Notebook business logic changed unexpectedly")

    print(json.dumps({
        "engine": {
            "path": REMOTE_ENGINE,
            "backup": engine_backup,
            "sha256": sha256(verified_engine),
            "verified": True,
        },
        "notebook": {
            "path": MIGRATED_NOTEBOOK,
            "status": notebook_status,
            "backup": notebook_backup,
            "cell_index_zero_based": cell_index,
            "cell_number_one_based": cell_index + 1,
            "verified": True,
        },
        "business_dates_or_filters_changed": False,
    }, indent=2))


if __name__ == "__main__":
    main()
