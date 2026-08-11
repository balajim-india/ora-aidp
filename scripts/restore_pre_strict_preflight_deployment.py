#!/usr/bin/env python3
"""Restore the deployed migrator files saved before strict preflight."""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from pathlib import Path
from urllib.parse import quote

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


STAMP = "20260806T115230Z"
BACKUP_DIR = REPO / "reports" / "deployment_backups"
FILES = (
    (
        BACKUP_DIR / f"job_migrate_before_strict_preflight_{STAMP}.py",
        "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
    ),
    (
        BACKUP_DIR / f"job_migrate_from_workflow_before_strict_preflight_{STAMP}.py",
        "/Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py",
    ),
    (
        BACKUP_DIR / f"cluster_session_before_strict_preflight_{STAMP}.py",
        "/Workspace/testing/param/AI_TOOL/scripts/cluster_session.py",
    ),
)


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    restored = []
    for backup, remote in FILES:
        content = backup.read_bytes()
        compile(content, str(backup), "exec")
        response = api(
            session,
            "POST",
            f"{BASE}/objects",
            data=content,
            headers={
                "accept": "application/x-yaml",
                "content-type": "application/x-yaml",
                "path": remote,
                "type": "FILE",
                "is-overwrite": "true",
                "is-upload-file-base64-encoded": "false",
                "opc-retry-token": uuid.uuid4().hex,
            },
        )
        response.raise_for_status()
        verified = api(
            session,
            "GET",
            f"{BASE}/objects/{quote(remote, safe='')}",
            headers={"accept": "application/x-yaml"},
        ).content
        if digest(verified) != digest(content):
            raise RuntimeError(f"SHA mismatch after restoring {remote}")
        restored.append({"remote": remote, "sha256": digest(content), "verified": True})
    print(json.dumps(restored, indent=2))


if __name__ == "__main__":
    main()
