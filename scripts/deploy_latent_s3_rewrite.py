#!/usr/bin/env python3
"""Patch the shared AIDP job_migrate.py with the latent S3 rewriters only."""

from __future__ import annotations

import ast
import hashlib
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
LOCAL = REPO / "scripts" / "job_migrate.py"
BACKUP_DIR = REPO / "reports" / "deployment_backups"


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _object_url(path: str) -> str:
    return f"{BASE}/objects/{quote(path, safe='')}"


def _upload(session: requests.Session, path: str, content: bytes) -> int:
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


def _patch(remote: str, local: str) -> str:
    if "_rewrite_read_data_from_s3_wrapper" in remote:
        raise RuntimeError("Remote job_migrate.py already contains the latent S3 rewrite")

    local_start = local.index("_TOP_LEVEL_AWS_IMPORT_RE =")
    local_end = local.index("\n# ── DBFS path translation", local_start)
    helper_block = local[local_start:local_end]

    # Insert after the whole function. The shared tool can have different section
    # comments, so use Python's syntax tree rather than a formatting-dependent anchor.
    remote_tree = ast.parse(remote)
    s3_function = next(
        node
        for node in remote_tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "_apply_s3_translations"
    )
    remote_lines = remote.splitlines(keepends=True)
    remote_insert = sum(len(line) for line in remote_lines[:s3_function.end_lineno])
    patched = remote[:remote_insert] + "\n\n" + helper_block + remote[remote_insert:]

    function_start = patched.index("def _apply_field_learned_swaps")
    marker = "    source = _rewrite_transformers_adamw(source)"
    marker_at = patched.index(marker, function_start)
    calls = '''    # Convert latent AWS wrappers before execute-verifying child definitions.
    source = _rewrite_read_data_from_s3_wrapper(source)
    source = _comment_out_top_level_aws_imports(source)
    source = _apply_s3_translations(source)
'''
    patched = patched[:marker_at] + calls + patched[marker_at:]

    compile(patched, REMOTE, "exec")
    for required in (
        "def _rewrite_read_data_from_s3_wrapper",
        "def _comment_out_top_level_aws_imports",
        "source = _apply_s3_translations(source)",
        "from aidp_compat import read_s3_object",
    ):
        if required not in patched:
            raise RuntimeError(f"Patched remote is missing required marker: {required}")
    return patched


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    previous = api(
        session, "GET", _object_url(REMOTE),
        headers={"accept": "application/x-yaml"},
    ).content
    local = LOCAL.read_text(encoding="utf-8")
    patched = _patch(previous.decode("utf-8"), local).encode("utf-8")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    local_backup = BACKUP_DIR / f"job_migrate_before_latent_s3_{stamp}.py"
    local_backup.write_bytes(previous)
    remote_backup = REMOTE.replace(".py", f".before_latent_s3_{stamp}.py")
    backup_status = _upload(session, remote_backup, previous)
    backup_verify = api(
        session, "GET", _object_url(remote_backup),
        headers={"accept": "application/x-yaml"},
    ).content
    if _sha(backup_verify) != _sha(previous):
        raise RuntimeError("Remote job_migrate backup verification failed")

    deploy_status = _upload(session, REMOTE, patched)
    verified = api(
        session, "GET", _object_url(REMOTE),
        headers={"accept": "application/x-yaml"},
    ).content
    if _sha(verified) != _sha(patched):
        raise RuntimeError("Remote job_migrate deployment verification failed")

    print(json.dumps({
        "remote": REMOTE,
        "remote_backup": remote_backup,
        "local_backup": str(local_backup),
        "backup_http": backup_status,
        "deploy_http": deploy_status,
        "previous_sha256": _sha(previous),
        "deployed_sha256": _sha(patched),
        "verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
