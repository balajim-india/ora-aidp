"""Rename only the migrated BSRISK Scoring notebook and clear its cache entry."""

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


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    notebook = download_notebook(session, MIGRATED_PATH)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup_path = MIGRATED_PATH.replace(
        ".ipynb", f".before_manual_reconversion_{stamp}.ipynb"
    )
    upload_notebook(session, backup_path, notebook)
    verified_backup = download_notebook(session, backup_path)
    if len(verified_backup.get("cells", [])) != len(notebook.get("cells", [])):
        raise RuntimeError("Migrated notebook backup verification failed")

    registry_text = get_text_file(session, REGISTRY_PATH)
    registry = json.loads(registry_text) if registry_text.strip() else {}
    registry_backup = REGISTRY_PATH + f".before_manual_reconversion_{stamp}"
    put_text_file(session, registry_backup, registry_text)
    removed_entry = registry.pop(SOURCE_PATH, None)
    put_text_file(session, REGISTRY_PATH, json.dumps(registry, indent=2) + "\n")

    response = session.delete(content_url(MIGRATED_PATH), timeout=60)
    if response.status_code not in {200, 202, 204}:
        raise RuntimeError(
            f"Failed to remove original migrated target after backup: "
            f"HTTP {response.status_code}: {response.text[:500]}"
        )

    print(json.dumps({
        "renamed_from": MIGRATED_PATH,
        "renamed_to": backup_path,
        "cells_preserved": len(notebook.get("cells", [])),
        "registry_backup": registry_backup,
        "registry_entry_removed": removed_entry,
        "exported_source_touched": False,
        "delete_original_http": response.status_code,
    }, indent=2))


if __name__ == "__main__":
    main()
