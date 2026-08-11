#!/usr/bin/env python3
"""Configure a clean BSRISK conversion-only run for the full workflow DAG."""

from __future__ import annotations

import copy
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    if cell.get("cell_type") == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def semantic_digest(notebook: dict) -> str:
    payload = [
        {"cell_type": cell.get("cell_type"), "source": source_text(cell).rstrip()}
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def find_job(session: requests.Session) -> dict:
    page = None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        for item in response.json().get("items", []) or []:
            if item.get("name") == JOB_NAME:
                detail = session.get(f"{API}/jobs/{item['key']}", timeout=60)
                detail.raise_for_status()
                return detail.json()
        page = response.headers.get("opc-next-page")
        if not page:
            raise RuntimeError(f"Job not found: {JOB_NAME}")


def configure(notebook: dict) -> tuple[dict, dict]:
    updated = copy.deepcopy(notebook)
    config_matches = [
        (index, cell)
        for index, cell in enumerate(updated.get("cells", []))
        if "FRESH_MIGRATION" in source_text(cell)
        and "PARAM_OVERRIDES" in source_text(cell)
        and "def run_command" in source_text(cell)
    ]
    if len(config_matches) != 1:
        raise RuntimeError(f"Expected one runbook config cell; found {len(config_matches)}")
    config_index, config_cell = config_matches[0]
    config = source_text(config_cell)
    config, fresh_count = re.subn(
        r"(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$",
        "FRESH_MIGRATION = False",
        config,
    )
    config, start_count = re.subn(
        r'(?m)^START_TASK\s*=\s*["\'][^"\']*["\']\s*$',
        'START_TASK = ""',
        config,
    )
    config, only_count = re.subn(
        r'(?m)^ONLY_TASKS\s*=\s*["\'][^"\']*["\']\s*$',
        'ONLY_TASKS = ""',
        config,
    )
    config = re.sub(
        r'(?m)^\s*["\']scoring_timestamp["\']\s*:\s*["\'][^"\']*["\']\s*,?\s*\n',
        "",
        config,
    )
    if (fresh_count, start_count, only_count) != (1, 1, 1):
        raise RuntimeError(
            "Run-scope normalization did not match exactly once: "
            f"{(fresh_count, start_count, only_count)}"
        )
    required_config = (
        'TARGET_CLUSTER_NAME = "ai_tool_scoring"',
        "FRESH_MIGRATION = False",
        'START_TASK = ""',
        'ONLY_TASKS = ""',
        '"decision_path"',
    )
    missing = [marker for marker in required_config if marker not in config]
    if missing or '"scoring_timestamp"' in config:
        raise RuntimeError(
            f"Unsafe clean-conversion config: missing={missing}, "
            f"timestamp_override={'\"scoring_timestamp\"' in config}"
        )
    set_source(config_cell, config)

    conversion_matches = [
        (index, cell)
        for index, cell in enumerate(updated.get("cells", []))
        if "migration_args =" in source_text(cell)
        and "job_migrate_from_workflow.py" in source_text(cell)
    ]
    if len(conversion_matches) != 1:
        raise RuntimeError(
            f"Expected one conversion cell; found {len(conversion_matches)}"
        )
    conversion_index, conversion_cell = conversion_matches[0]
    conversion_source = source_text(conversion_cell)
    if '"--no-strict-preflight"' not in conversion_source:
        raise RuntimeError("Normal conversion opt-out flag is missing")
    if '"--skip-migrated"' not in conversion_source:
        raise RuntimeError("Safe skip-migrated selection is missing")

    disabled = {}
    step_specs = {
        "Step 2 export": ("export_args =", 7),
        "Step 3 DAG generation": ("dag_args =", 9),
        "Step 4 data check": ("data_args =", 11),
        "Step 6 workflow clone/execution": ("clone_args =", 15),
        "optional Spark diagnostics": ("fetch_spark_logs.py", 19),
    }
    for label, (active_marker, expected_index) in step_specs.items():
        candidates = []
        for index, cell in enumerate(updated.get("cells", [])):
            source = source_text(cell)
            if active_marker in source or (
                source.strip().startswith('print("DISABLED for ')
                and label.split()[0:2] == source.replace(":", " ").split()[-2:]
            ):
                candidates.append((index, cell))
        # Existing managed/strict labels vary, so the stable runbook cell index is
        # the final resolver after validating the notebook has the expected shape.
        if not candidates:
            if expected_index >= len(updated.get("cells", [])):
                raise RuntimeError(f"Missing runbook cell for {label}")
            candidates = [(expected_index, updated["cells"][expected_index])]
        index, cell = next(
            ((i, c) for i, c in candidates if i == expected_index), candidates[0]
        )
        set_source(cell, f'print("DISABLED for clean conversion-only run: {label}")')
        disabled[label] = index + 1

    combined = "\n".join(source_text(cell) for cell in updated.get("cells", []))
    forbidden = [
        marker
        for marker in ("export_args =", "dag_args =", "data_args =", "clone_args =")
        if marker in combined
    ]
    if forbidden:
        raise RuntimeError(f"Non-conversion steps remain active: {forbidden}")
    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    return updated, {
        "config_cell": config_index + 1,
        "conversion_cell": conversion_index + 1,
        "fresh_migration": False,
        "start_task": "",
        "only_tasks": "",
        "parameter_overrides": ["decision_path"],
        "disabled_cells": disabled,
    }


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    current = download_notebook(session, RUNBOOK)
    updated, summary = configure(current)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(
        ".ipynb", f".before_clean_conversion_only_{stamp}.ipynb"
    )
    upload_notebook(session, backup, current)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(current):
        raise RuntimeError("Runbook backup verification failed")
    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Runbook read-back verification failed")

    job = find_job(session)
    task = job["tasks"][0]
    payload = {
        "name": JOB_NAME,
        "path": job.get("path") or "/Workspace/testing/param",
        "description": (
            "Clean BSRISK conversion-only run. Uses the existing export and manifest; "
            "converts the full six-task DAG on dynamically resolved ai_tool_scoring."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [
            {
                "type": "NOTEBOOK_TASK",
                "taskKey": "Clean_BSRISK_Conversion_Only",
                "notebookPath": RUNBOOK,
                "dependsOn": [],
                "runIf": "ALL_SUCCESS",
                "maxRetries": 0,
                "minRetryIntervalMillis": 20,
                "isRetryOnTimeout": False,
                "cluster": task.get("cluster"),
                "parameters": task.get("parameters") or [],
                "timeoutSeconds": 36000,
            }
        ],
    }
    response = session.put(f"{API}/jobs/{job['key']}", json=payload, timeout=60)
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(
            f"Job update failed HTTP {response.status_code}: {response.text[:800]}"
        )

    print(
        json.dumps(
            {
                "runbook": RUNBOOK,
                "backup": backup,
                "semantic_sha256": semantic_digest(verified),
                "job_key": job["key"],
                "job_task": "Clean_BSRISK_Conversion_Only",
                "summary": summary,
                "exported_notebooks_modified": False,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
