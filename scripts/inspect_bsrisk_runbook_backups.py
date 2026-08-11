#!/usr/bin/env python3
"""Read-only inventory of BSRISK runbook backups and restorable step cells."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from urllib.parse import quote

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
DIRECTORY = "testing/param"
PREFIX = "MIGRATION_RUNBOOK_"
STEP_MARKERS = {
    "export": "export_args =",
    "dag": "dag_args =",
    "data": "data_args =",
    "clone": "clone_args =",
}


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    workspace_directory = "/Workspace/" + DIRECTORY
    response = session.get(
        f"{API}/objects",
        params={"path": workspace_directory},
        timeout=60,
    )
    response.raise_for_status()
    payload = response.json()
    items = payload.get("items") or []
    result = []
    for item in items:
        name = item.get("name") or Path(item.get("path") or "").name
        if not name.startswith(PREFIX) or not name.endswith(".ipynb"):
            continue
        path = item.get("path") or f"{DIRECTORY}/{name}"
        workspace_path = "/Workspace/" + path.removeprefix("/Workspace/").removeprefix("Workspace/").lstrip("/")
        try:
            notebook = download_notebook(session, workspace_path)
        except Exception as exc:
            result.append({"path": workspace_path, "error": f"{type(exc).__name__}: {exc}"})
            continue
        cells = [source_text(cell) for cell in notebook.get("cells", [])]
        result.append({
            "path": workspace_path,
            "cells": len(cells),
            "active_steps": {
                name: next((index + 1 for index, source in enumerate(cells) if marker in source), None)
                for name, marker in STEP_MARKERS.items()
            },
            "disabled_cells": [
                index + 1 for index, source in enumerate(cells)
                if "DISABLED for managed BSRISK" in source
            ],
        })
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
