"""Restore the BSRISK SaveTableUtils migration artifact from OCI backup.

This is intentionally scoped to the one zero-byte migrated notebook produced by
the failed BSRISK run.  The exported source tree is never read or modified.
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import oci
import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


NAMESPACE = "bmhoofc0wv5e"
BUCKET = "oracle_ai_automation"
OBJECT_NAME = (
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/"
    "suvrat.jain@navi.com/SaveTableUtils.ipynb"
)
TARGET = "/Workspace/" + OBJECT_NAME


def canonical_bytes(notebook: dict) -> bytes:
    return json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def main() -> None:
    oci_config = oci.config.from_file(file_location=CONFIG, profile_name="DEFAULT")
    client = oci.object_storage.ObjectStorageClient(oci_config)
    response = client.get_object(NAMESPACE, BUCKET, OBJECT_NAME)
    raw = response.data.content
    if not raw:
        raise RuntimeError(f"OCI backup is empty: oci://{BUCKET}@{NAMESPACE}/{OBJECT_NAME}")

    notebook = json.loads(raw.decode("utf-8"))
    cells = notebook.get("cells")
    if not isinstance(cells, list) or not cells:
        raise RuntimeError("OCI backup is not a valid non-empty notebook")

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    upload_notebook(session, TARGET, notebook)

    restored = download_notebook(session, TARGET)
    expected = canonical_bytes(notebook)
    actual = canonical_bytes(restored)
    if expected != actual:
        raise RuntimeError("Workspace verification mismatch after restore")

    print(json.dumps({
        "restored": TARGET,
        "source": f"oci://{BUCKET}@{NAMESPACE}/{OBJECT_NAME}",
        "backup_bytes": len(raw),
        "cells": len(cells),
        "verified_bytes": len(actual),
        "sha256": hashlib.sha256(actual).hexdigest(),
        "exported_source_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
