"""Back up and remove only BSRISK's migrated read_fl_tables dependency."""

from __future__ import annotations

import hashlib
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
    REGISTRY_PATH,
    content_url,
    get_text_file,
    put_text_file,
)


EXPORTED_SOURCE = (
    "/Workspace/ai_tool_exported/notebooks/Users/kartikeya.agarwal@navi.com/"
    "auto_fl_table_generation/read_fl_tables.ipynb"
)
MIGRATED_PATH = (
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/"
    "kartikeya.agarwal@navi.com/auto_fl_table_generation/read_fl_tables.ipynb"
)
SOURCE_SUFFIX = (
    "/Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/"
    "read_fl_tables.ipynb"
)


def digest(notebook: dict) -> str:
    raw = json.dumps(notebook, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)

    exported_before = download_notebook(session, EXPORTED_SOURCE)
    migrated = download_notebook(session, MIGRATED_PATH)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup_path = MIGRATED_PATH.replace(
        ".ipynb", f".before_boto3_reconversion_{stamp}.ipynb"
    )
    upload_notebook(session, backup_path, migrated)
    if digest(download_notebook(session, backup_path)) != digest(migrated):
        raise RuntimeError("Migrated read_fl_tables backup verification failed")

    registry_text = get_text_file(session, REGISTRY_PATH)
    registry = json.loads(registry_text) if registry_text.strip() else {}
    registry_backup = REGISTRY_PATH + f".before_read_fl_tables_reset_{stamp}"
    put_text_file(session, registry_backup, registry_text)
    matching_keys = [
        key for key in registry
        if str(key).replace("\\", "/").endswith(SOURCE_SUFFIX)
    ]
    removed_entries = {key: registry.pop(key) for key in matching_keys}
    put_text_file(session, REGISTRY_PATH, json.dumps(registry, indent=2) + "\n")

    response = session.delete(content_url(MIGRATED_PATH), timeout=60)
    if response.status_code not in {200, 202, 204}:
        raise RuntimeError(
            f"Failed to delete migrated read_fl_tables: HTTP {response.status_code}: "
            f"{response.text[:500]}"
        )

    exported_after = download_notebook(session, EXPORTED_SOURCE)
    if digest(exported_before) != digest(exported_after):
        raise RuntimeError("Exported source changed unexpectedly")

    print(json.dumps({
        "removed": MIGRATED_PATH,
        "backup": backup_path,
        "cells_preserved": len(migrated.get("cells", [])),
        "registry_backup": registry_backup,
        "registry_keys_removed": list(removed_entries),
        "exported_source": EXPORTED_SOURCE,
        "exported_source_modified": False,
        "delete_http": response.status_code,
    }, indent=2))


if __name__ == "__main__":
    main()
