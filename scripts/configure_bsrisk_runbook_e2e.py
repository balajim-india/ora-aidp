#!/usr/bin/env python3
"""Back up and configure the BSRISK runbook for a full fresh E2E migration."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import (  # noqa: E402
    download_notebook,
    upload_notebook,
)


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"


def source_text(cell: dict) -> str:
    source = cell.get("source", [])
    return "".join(source) if isinstance(source, list) else str(source)


def digest(notebook: dict) -> str:
    raw = json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    notebook = download_notebook(session, RUNBOOK)
    config_index = next(
        i for i, cell in enumerate(notebook.get("cells", []))
        if "FRESH_MIGRATION" in source_text(cell)
        and "PARAM_OVERRIDES" in source_text(cell)
    )
    original = source_text(notebook["cells"][config_index])
    updated = re.sub(
        r"(?m)^FRESH_MIGRATION\s*=\s*False\s*$",
        "FRESH_MIGRATION = True",
        original,
    )
    updated = re.sub(
        r'(?m)^START_TASK\s*=\s*"[^"]*"\s*$',
        'START_TASK = ""',
        updated,
    )
    updated = re.sub(
        r'(?m)^ONLY_TASKS\s*=\s*"[^"]*"\s*$',
        'ONLY_TASKS = ""',
        updated,
    )
    updated = re.sub(
        r'(?m)^\s*"scoring_timestamp"\s*:\s*"[^"]*",?\s*\n',
        "",
        updated,
    )
    expected = (
        'FRESH_MIGRATION = True', 'START_TASK = ""', 'ONLY_TASKS = ""',
    )
    if any(value not in updated for value in expected):
        raise RuntimeError("Runbook E2E configuration replacement did not converge")
    if '"scoring_timestamp"' in updated:
        raise RuntimeError("Fixed scoring_timestamp override still remains")
    if '"decision_path"' not in updated:
        raise RuntimeError("Required decision_path override was lost")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_fresh_e2e_{stamp}.ipynb")
    upload_notebook(session, backup, notebook)
    if digest(download_notebook(session, backup)) != digest(notebook):
        raise RuntimeError("Runbook backup verification failed")

    notebook["cells"][config_index]["source"] = [updated]
    notebook["cells"][config_index]["outputs"] = []
    notebook["cells"][config_index]["execution_count"] = None
    upload_notebook(session, RUNBOOK, notebook)
    verified = download_notebook(session, RUNBOOK)
    verified_source = source_text(verified["cells"][config_index])
    if verified_source != updated:
        raise RuntimeError("Runbook read-back verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "config_cell": config_index + 1,
        "fresh_migration": True,
        "start_task": "",
        "only_tasks": "",
        "parameter_overrides": ["decision_path"],
        "fixed_scoring_timestamp_removed": True,
        "verified_sha256": digest(verified),
        "exported_notebooks_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
