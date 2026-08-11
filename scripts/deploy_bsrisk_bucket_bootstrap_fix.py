"""Deploy and verify the runtime bucket-mapping bootstrap in job_migrate.py."""

from __future__ import annotations

import hashlib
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


LOCAL = REPO / "scripts" / "job_migrate.py"
REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
BACKUPS = REPO / "reports" / "deployment_backups"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    session.headers.update({"accept": "application/x-yaml"})
    remote_url = f"{BASE}/objects/{quote(REMOTE, safe='')}"
    previous = api(session, "GET", remote_url).content
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)
    backup = BACKUPS / f"job_migrate_before_bucket_bootstrap_{stamp}.py"
    backup.write_bytes(previous)

    content = LOCAL.read_bytes()
    uploaded = api(
        session,
        "POST",
        f"{BASE}/objects",
        data=content,
        headers={
            "accept": "application/x-yaml",
            "content-type": "application/x-yaml",
            "path": REMOTE,
            "type": "FILE",
            "is-overwrite": "true",
            "is-upload-file-base64-encoded": "false",
            "opc-retry-token": uuid.uuid4().hex,
        },
    )
    verified = api(session, "GET", remote_url).content
    if sha256(verified) != sha256(content):
        raise RuntimeError("Remote job_migrate.py SHA-256 verification failed")
    print(f"REMOTE={REMOTE}")
    print(f"STATUS={uploaded.status_code}")
    print(f"BACKUP={backup}")
    print(f"SHA256={sha256(content)}")
    print("VERIFIED=True")


if __name__ == "__main__":
    main()
