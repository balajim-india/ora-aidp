"""Back up migrated BSRISK dependency/task outputs so the job reloads them."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402
from fix_bsrisk_mlflow_and_registry import (  # noqa: E402
    MIGRATED_PATH,
    REGISTRY_PATH,
    SOURCE_PATH,
    content_url,
    get_text_file,
    put_text_file,
)


DEPENDENCY_PATH = (
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/"
    "Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/read_fl_tables.ipynb"
)


def back_up_and_remove(session: requests.Session, path: str, stamp: str) -> dict:
    notebook = download_notebook(session, path)
    backup = path.replace(".ipynb", f".before_dependency_reload_{stamp}.ipynb")
    upload_notebook(session, backup, notebook)
    verified = download_notebook(session, backup)
    if len(verified.get("cells", [])) != len(notebook.get("cells", [])):
        raise RuntimeError(f"Backup verification failed for {path}")
    response = session.delete(content_url(path), timeout=60)
    if response.status_code not in {200, 202, 204}:
        raise RuntimeError(f"Delete after backup failed for {path}: HTTP {response.status_code}")
    return {
        "path": path,
        "backup": backup,
        "cells": len(notebook.get("cells", [])),
        "delete_http": response.status_code,
    }


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    backed_up = [
        back_up_and_remove(session, DEPENDENCY_PATH, stamp),
        back_up_and_remove(session, MIGRATED_PATH, stamp),
    ]

    registry_text = get_text_file(session, REGISTRY_PATH)
    registry = json.loads(registry_text) if registry_text.strip() else {}
    registry_backup = REGISTRY_PATH + f".before_dependency_reload_{stamp}"
    put_text_file(session, registry_backup, registry_text)
    removed = registry.pop(SOURCE_PATH, None)
    put_text_file(session, REGISTRY_PATH, json.dumps(registry, indent=2) + "\n")

    print(json.dumps({
        "backed_up_and_removed": backed_up,
        "registry_backup": registry_backup,
        "registry_entry_removed": removed,
        "exported_source_touched": False,
    }, indent=2))


if __name__ == "__main__":
    main()
