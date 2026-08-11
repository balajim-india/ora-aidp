#!/usr/bin/env python3
"""Deploy the spark.read.table(...).display() rewrite and patch one migrated notebook."""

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
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/"
    "vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
)
OLD_ENGINE = '''            if isinstance(owner, ast.Name) and owner.id == "spark":
                return True
'''
NEW_ENGINE = OLD_ENGINE + '''            # DataFrameReader chains use spark.read.table(...), where the AST
            # owner of table is the `spark.read` attribute rather than the
            # SparkSession name directly.
            if (
                isinstance(owner, ast.Attribute)
                and owner.attr == "read"
                and isinstance(owner.value, ast.Name)
                and owner.value.id == "spark"
            ):
                return True
'''
OLD_CELL = 'spark.read.table(f"bsrisk_revamp.scoring_feats_{scoring_timestamp}").limit(10).display()'
NEW_CELL = 'display(spark.read.table(f"bsrisk_revamp.scoring_feats_{scoring_timestamp}").limit(10))'


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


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

    engine_url = f"{BASE}/objects/{quote(REMOTE_ENGINE, safe='')}"
    previous = api(
        session, "GET", engine_url, headers={"accept": "application/x-yaml"}
    ).content
    previous_text = previous.decode("utf-8")
    if NEW_ENGINE in previous_text:
        patched_engine = previous
        engine_status = "already_deployed"
        engine_backup = None
    else:
        matches = previous_text.count(OLD_ENGINE)
        if matches != 1:
            raise RuntimeError(f"Expected one engine anchor, found {matches}")
        patched_text = previous_text.replace(OLD_ENGINE, NEW_ENGINE, 1)
        compile(patched_text, REMOTE_ENGINE, "exec")
        patched_engine = patched_text.encode("utf-8")
        engine_backup = REMOTE_ENGINE.replace(
            ".py", f".before_spark_read_display_{stamp}.py"
        )
        upload_file(session, engine_backup, previous)
        upload_file(session, REMOTE_ENGINE, patched_engine)
        engine_status = "deployed"

    verified_engine = api(
        session, "GET", engine_url, headers={"accept": "application/x-yaml"}
    ).content
    if sha256(verified_engine) != sha256(patched_engine):
        raise RuntimeError("Remote engine SHA verification failed")

    notebook = download_notebook(session, MIGRATED_NOTEBOOK)
    matching_cells = [
        index for index, cell in enumerate(notebook.get("cells", []))
        if OLD_CELL in source_text(cell)
    ]
    notebook_backup = None
    changed_cell = None
    if matching_cells:
        if len(matching_cells) != 1:
            raise RuntimeError(f"Expected one notebook match, found {matching_cells}")
        changed_cell = matching_cells[0]
        notebook_backup = MIGRATED_NOTEBOOK.replace(
            ".ipynb", f".before_spark_read_display_{stamp}.ipynb"
        )
        upload_notebook(session, notebook_backup, notebook)
        cell = notebook["cells"][changed_cell]
        cell["source"] = source_text(cell).replace(OLD_CELL, NEW_CELL, 1)
        cell["execution_count"] = None
        cell["outputs"] = []
        metadata = cell.setdefault("metadata", {})
        for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
            metadata.pop(key, None)
        upload_notebook(session, MIGRATED_NOTEBOOK, notebook)
    elif any(NEW_CELL in source_text(cell) for cell in notebook.get("cells", [])):
        changed_cell = next(
            index for index, cell in enumerate(notebook["cells"])
            if NEW_CELL in source_text(cell)
        )
    else:
        raise RuntimeError("Neither old nor fixed expression exists in migrated notebook")

    verified_notebook = download_notebook(session, MIGRATED_NOTEBOOK)
    verified_source = source_text(verified_notebook["cells"][changed_cell])
    if NEW_CELL not in verified_source or OLD_CELL in verified_source:
        raise RuntimeError("Migrated notebook verification failed")

    print(json.dumps({
        "engine": {
            "path": REMOTE_ENGINE,
            "status": engine_status,
            "backup": engine_backup,
            "sha256": sha256(verified_engine),
            "verified": True,
        },
        "notebook": {
            "path": MIGRATED_NOTEBOOK,
            "backup": notebook_backup,
            "cell_index_zero_based": changed_cell,
            "cell_number_one_based": changed_cell + 1,
            "verified": True,
        },
        "exported_notebooks_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
