#!/usr/bin/env python3
"""Deploy and SHA-verify run-scoped task-value parameter propagation."""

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


FILES = {
    REPO / "scripts" / "job_migrate.py": (
        "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
    ),
    REPO / "scripts" / "job_migrate_from_workflow.py": (
        "/Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py"
    ),
}


def digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def read_remote(session: requests.Session, path: str) -> bytes:
    response = api(
        session,
        "GET",
        f"{BASE}/objects/{quote(path, safe='')}",
        headers={"accept": "application/x-yaml"},
    )
    response.raise_for_status()
    return response.content


def upload(session: requests.Session, path: str, content: bytes) -> None:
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
    response.raise_for_status()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    results = []

    for local_path, remote_path in FILES.items():
        updated = local_path.read_bytes()
        compile(updated, str(local_path), "exec")
        original = read_remote(session, remote_path)
        backup = remote_path.replace(
            ".py", f".before_task_value_propagation_{stamp}.py"
        )
        upload(session, backup, original)
        upload(session, remote_path, updated)
        verified = read_remote(session, remote_path)
        if digest(verified) != digest(updated):
            raise RuntimeError(f"Workspace verification SHA mismatch: {remote_path}")
        results.append(
            {
                "path": remote_path,
                "backup": backup,
                "sha256": digest(verified),
                "verified": True,
            }
        )

    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
