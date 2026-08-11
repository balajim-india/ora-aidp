"""Deploy and verify the shared plus-to-underscore sanitizer on NAVI AI-DP."""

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


LOCAL = REPO / "dbx_export" / "sanitizer.py"
REMOTE = "/Workspace/testing/param/AI_TOOL/dbx_export/sanitizer.py"
BACKUPS = REPO / "reports" / "deployment_backups"


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    session.headers.update({"accept": "application/x-yaml"})

    remote_url = f"{BASE}/objects/{quote(REMOTE, safe='')}"
    previous = api(session, "GET", remote_url).content
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)
    backup = BACKUPS / f"sanitizer_before_plus_fix_{timestamp}.py"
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
        raise RuntimeError("Remote sanitizer SHA-256 verification failed")

    print(f"REMOTE={REMOTE}")
    print(f"STATUS={uploaded.status_code}")
    print(f"BACKUP={backup}")
    print(f"SHA256={sha256(content)}")
    print("VERIFIED=True")


if __name__ == "__main__":
    main()
