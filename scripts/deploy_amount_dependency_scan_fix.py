"""Deploy the Amount Models dependency-scan fix to the shared AI_TOOL tree.

Each remote file is downloaded to a timestamped local backup before upload,
then downloaded again and verified byte-for-byte by SHA-256.
"""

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


FILES = (
    (
        REPO / "dbx_export" / "dependency_resolver.py",
        "/Workspace/testing/param/AI_TOOL/dbx_export/dependency_resolver.py",
    ),
    (
        REPO / "dbx_export" / "__main__.py",
        "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py",
    ),
)
BACKUP_DIR = REPO / "reports" / "deployment_backups"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    results = []

    for local, remote in FILES:
        remote_url = f"{BASE}/objects/{quote(remote, safe='')}"
        previous = api(
            session,
            "GET",
            remote_url,
            headers={"accept": "application/x-yaml"},
        ).content
        backup = BACKUP_DIR / f"{local.stem}_before_amount_dep_scan_{timestamp}.py"
        backup.write_bytes(previous)

        content = local.read_bytes()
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
        verified = api(
            session,
            "GET",
            remote_url,
            headers={"accept": "application/x-yaml"},
        ).content
        matches = sha256(verified) == sha256(content)
        results.append(
            {
                "remote": remote,
                "status": response.status_code,
                "backup": str(backup),
                "previous_sha256": sha256(previous),
                "deployed_sha256": sha256(content),
                "verified": matches,
            }
        )

    print(json.dumps(results, indent=2))
    if not all(item["verified"] for item in results):
        raise RuntimeError("One or more remote files failed SHA-256 verification")


if __name__ == "__main__":
    main()
