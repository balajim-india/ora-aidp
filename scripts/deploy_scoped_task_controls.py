#!/usr/bin/env python3
"""Deploy scoped-task/backfill controls to the shared AIDP migrator."""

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
CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


FILES = ("job_migrate.py", "job_migrate_from_workflow.py")
REMOTE_DIR = "/Workspace/testing/param/AI_TOOL/scripts"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def object_url(path: str) -> str:
    return f"{BASE}/objects/{quote(path, safe='')}"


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
    deployed = []

    for name in FILES:
        remote = f"{REMOTE_DIR}/{name}"
        local = (REPO / "scripts" / name).read_bytes()
        compile(local.decode("utf-8"), remote, "exec")

        previous = api(
            session,
            "GET",
            object_url(remote),
            headers={"accept": "application/x-yaml"},
        ).content
        backup = remote.replace(".py", f".before_scoped_task_{stamp}.py")
        upload(session, backup, previous)
        if sha(api(session, "GET", object_url(backup), headers={"accept": "application/x-yaml"}).content) != sha(previous):
            raise RuntimeError(f"Backup verification failed for {remote}")

        status = upload(session, remote, local)
        verified = api(
            session,
            "GET",
            object_url(remote),
            headers={"accept": "application/x-yaml"},
        ).content
        if sha(verified) != sha(local):
            raise RuntimeError(f"Deployment verification failed for {remote}")
        deployed.append({"remote": remote, "backup": backup, "http": status, "sha256": sha(local)})

    print(json.dumps({"deployed": deployed, "verified": True}, indent=2))


if __name__ == "__main__":
    main()
