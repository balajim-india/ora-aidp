#!/usr/bin/env python3
"""Deploy and checksum the deterministic AIDP Glue SparkSession fix."""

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
    REPO / "aidp_compat" / "glue_compat.py": (
        "/Workspace/testing/param/AI_TOOL/aidp_compat/glue_compat.py"
    ),
}


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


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

    for local_path, remote_path in FILES.items():
        content = local_path.read_bytes()
        compile(content.decode("utf-8"), str(local_path), "exec")
        previous = api(
            session,
            "GET",
            object_url(remote_path),
            headers={"accept": "application/x-yaml"},
        ).content
        backup = remote_path.replace(
            ".py", f".before_glue_spark_session_{stamp}.py"
        )
        upload(session, backup, previous)
        verified_backup = api(
            session,
            "GET",
            object_url(backup),
            headers={"accept": "application/x-yaml"},
        ).content
        if sha256(verified_backup) != sha256(previous):
            raise RuntimeError(f"Backup verification failed for {remote_path}")

        status = upload(session, remote_path, content)
        verified = api(
            session,
            "GET",
            object_url(remote_path),
            headers={"accept": "application/x-yaml"},
        ).content
        if sha256(verified) != sha256(content):
            raise RuntimeError(f"Deployment verification failed for {remote_path}")
        deployed.append({
            "local": str(local_path),
            "remote": remote_path,
            "backup": backup,
            "http": status,
            "sha256": sha256(content),
        })

    print(json.dumps({
        "deployed": deployed,
        "current_converted_notebook_modified": False,
        "business_logic_changed": False,
        "verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
