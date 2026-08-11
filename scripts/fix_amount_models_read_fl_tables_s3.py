#!/usr/bin/env python3
"""Repair latent boto3/S3 code in Amount Models' migrated read_fl_tables."""

from __future__ import annotations

import ast
import copy
import hashlib
import json
import os
import re
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [
    str(REPO / "scripts"),
    str(CODEX_ROOT / "aidp-helpers"),
    str(CODEX_ROOT),
]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


TARGET = (
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/"
    "read_fl_tables.ipynb"
)


def _load_rewriters():
    """Load the pure production rewriters without importing runtime clients."""
    source_path = REPO / "scripts" / "job_migrate.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    wanted_functions = {
        "_ns_for_oci_bucket",
        "_apply_s3_translations",
        "_comment_out_top_level_aws_imports",
        "_rewrite_read_data_from_s3_wrapper",
        "_cell_is_python",
    }
    wanted_names = {"_DEFAULT_TENANCY_NS", "_TOP_LEVEL_AWS_IMPORT_RE"}
    kept = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted_functions:
            kept.append(node)
        elif isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in wanted_names
            for target in node.targets
        ):
            kept.append(node)

    module = types.ModuleType("job_migrate_s3_rewriters")
    module.re = re
    exec(compile(ast.Module(body=kept, type_ignores=[]), str(source_path), "exec"), module.__dict__)
    return module


def _source(cell: dict) -> str:
    value = cell.get("source", "")
    return "".join(value) if isinstance(value, list) else str(value)


def _set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    cell["execution_count"] = None
    cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def _digest(notebook: dict) -> str:
    payload = json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _semantic_digest(notebook: dict) -> str:
    payload = [
        {
            "cell_type": cell.get("cell_type"),
            "source": _source(cell).replace("\r\n", "\n").rstrip(),
        }
        for cell in notebook.get("cells", [])
    ]
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _active_code(notebook: dict) -> str:
    chunks = []
    for cell in notebook.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        chunks.extend(
            line for line in _source(cell).splitlines()
            if not line.lstrip().startswith("#")
        )
    return "\n".join(chunks)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    before = download_notebook(session, TARGET)
    updated = copy.deepcopy(before)
    rewrite = _load_rewriters()

    changes = []
    for index, cell in enumerate(updated.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        old = _source(cell)
        new = rewrite._rewrite_read_data_from_s3_wrapper(old)
        new = rewrite._comment_out_top_level_aws_imports(new)
        new = rewrite._apply_s3_translations(new)
        if new != old:
            _set_source(cell, new)
            changes.append({
                "cell": index,
                "removed_boto3_calls": old.count("boto3.") - new.count("boto3."),
                "translated_s3_paths": old.count("s3://") + old.count("s3a://"),
            })

    if not changes:
        raise RuntimeError("No latent boto3/S3 changes were found; refusing no-op upload")
    if len(updated.get("cells", [])) != len(before.get("cells", [])):
        raise RuntimeError("Cell-count invariant violated")

    active = _active_code(updated)
    blockers = [token for token in ("boto3.", "import boto3", "s3://", "s3a://") if token in active]
    if blockers:
        raise RuntimeError(f"Active AWS blockers remain after rewrite: {blockers}")
    if "from aidp_compat import read_s3_object" not in active:
        raise RuntimeError("Canonical aidp_compat reader was not installed")

    for index, cell in enumerate(updated.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        code = _source(cell)
        if code.lstrip().startswith("%") or not code.strip():
            continue
        try:
            ast.parse(code)
        except SyntaxError as exc:
            raise RuntimeError(f"Rewritten cell {index} is invalid Python: {exc}") from exc

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = TARGET.replace(".ipynb", f".before_s3_fix_{stamp}.ipynb")
    upload_notebook(session, backup, before)
    if _digest(download_notebook(session, backup)) != _digest(before):
        raise RuntimeError("Remote backup verification failed")

    upload_notebook(session, TARGET, updated)
    verified = download_notebook(session, TARGET)
    if _semantic_digest(verified) != _semantic_digest(updated):
        raise RuntimeError("Remote target semantic verification failed")

    print(json.dumps({
        "target": TARGET,
        "backup": backup,
        "cells": len(updated.get("cells", [])),
        "changed_cells": changes,
        "before_sha256": _digest(before),
        "after_sha256": _digest(updated),
        "active_boto3": "boto3." in _active_code(verified),
        "active_s3_uri": "s3://" in _active_code(verified) or "s3a://" in _active_code(verified),
        "canonical_reader": "from aidp_compat import read_s3_object" in _active_code(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
