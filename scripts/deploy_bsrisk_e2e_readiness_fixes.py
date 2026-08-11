#!/usr/bin/env python3
"""Deploy and SHA-verify the generic fixes required by the BSRISK E2E rerun."""

from __future__ import annotations

import hashlib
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
    (REPO / "dbx_export" / "__main__.py",
     "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py"),
    (REPO / "dbx_export" / "dbx_client.py",
     "/Workspace/testing/param/AI_TOOL/dbx_export/dbx_client.py"),
    (REPO / "dbx_export" / "cluster_converter.py",
     "/Workspace/testing/param/AI_TOOL/dbx_export/cluster_converter.py"),
    (REPO / "dbx_export" / "aidp_client.py",
     "/Workspace/testing/param/AI_TOOL/dbx_export/aidp_client.py"),
    (REPO / "scripts" / "prepare_validation_cluster.py",
     "/Workspace/testing/param/AI_TOOL/scripts/prepare_validation_cluster.py"),
)
BACKUPS = REPO / "reports" / "deployment_backups"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    session.headers.update({"accept": "application/x-yaml"})
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)

    results = []
    for local, remote in FILES:
        remote_url = f"{BASE}/objects/{quote(remote, safe='')}"
        previous_response = session.get(remote_url, timeout=120)
        backup = None
        if previous_response.status_code == 200:
            backup = BACKUPS / (
                f"{local.name.replace('.', '_')}_before_bsrisk_e2e_{stamp}.bak"
            )
            backup.write_bytes(previous_response.content)
        elif previous_response.status_code != 404:
            previous_response.raise_for_status()

        content = local.read_bytes()
        uploaded = api(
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
        verified = api(session, "GET", remote_url).content
        if sha256(verified) != sha256(content):
            raise RuntimeError(f"Remote SHA-256 verification failed: {remote}")
        results.append({
            "remote": remote,
            "status": uploaded.status_code,
            "backup": str(backup) if backup else None,
            "sha256": sha256(content),
            "verified": True,
        })

    for result in results:
        print(result)


if __name__ == "__main__":
    main()
