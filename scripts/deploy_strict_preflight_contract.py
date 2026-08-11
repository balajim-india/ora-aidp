#!/usr/bin/env python3
"""Deploy and SHA-verify the strict migration preflight contract."""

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
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


FILES = (
    (REPO / "scripts" / "job_migrate.py",
     "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"),
    (REPO / "scripts" / "job_migrate_from_workflow.py",
     "/Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py"),
    (REPO / "scripts" / "cluster_session.py",
     "/Workspace/testing/param/AI_TOOL/scripts/cluster_session.py"),
)
BACKUPS = REPO / "reports" / "deployment_backups"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def upload(session: requests.Session, path: str, content: bytes) -> int:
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


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)
    results = []

    for local, remote in FILES:
        url = f"{BASE}/objects/{quote(remote, safe='')}"
        previous = api(
            session, "GET", url, headers={"accept": "application/x-yaml"}
        ).content
        local_backup = (
            BACKUPS / f"{local.stem}_before_strict_preflight_{stamp}{local.suffix}"
        )
        local_backup.write_bytes(previous)
        remote_backup = remote.replace(
            local.suffix, f".before_strict_preflight_{stamp}{local.suffix}"
        )
        upload(session, remote_backup, previous)
        backup_verified = api(
            session,
            "GET",
            f"{BASE}/objects/{quote(remote_backup, safe='')}",
            headers={"accept": "application/x-yaml"},
        ).content
        if sha256(backup_verified) != sha256(previous):
            raise RuntimeError(f"Remote backup SHA mismatch: {remote_backup}")

        content = local.read_bytes()
        compile(content, str(local), "exec")
        status = upload(session, remote, content)
        verified = api(
            session, "GET", url, headers={"accept": "application/x-yaml"}
        ).content
        if sha256(verified) != sha256(content):
            raise RuntimeError(f"Remote deployment SHA mismatch: {remote}")
        results.append({
            "remote": remote,
            "remote_backup": remote_backup,
            "local_backup": str(local_backup),
            "http": status,
            "sha256": sha256(content),
            "verified": True,
        })

    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
