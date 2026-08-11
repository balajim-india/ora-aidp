#!/usr/bin/env python3
"""Deploy permanent run_on_cluster namespace isolation to the AIDP workspace."""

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


REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/agent_migrate.py"
BACKUPS = REPO / "reports" / "deployment_backups"
HELPER = '''def _isolate_run_on_cluster_code(code: str) -> str:
    """Execute a diagnostic against a shallow copy of the kernel namespace.

    ``run_on_cluster`` must be able to read DataFrames and other values created
    by previously executed notebook cells, so a separate stateless kernel is
    not suitable.  Executing with a copied globals dictionary preserves that
    read access while preventing diagnostic assignments/imports/definitions
    from rebinding names in the customer's live notebook namespace.

    The copy is intentionally shallow: Spark/DataFrame objects remain usable
    by identity.  Spark and filesystem mutations are handled separately by the
    read-only mutation guard.
    """
    return (
        "exec(compile("
        + repr(code)
        + ", '<aidp-run-on-cluster>', 'exec'), dict(globals()))"
    )


'''
INSERT_ANCHOR = "# ─── run_on_cluster read-only guard "
OLD_EXECUTE = "                result = await session.execute(code, timeout=1200)"
NEW_EXECUTE = '''                # Preserve read access to live notebook objects without allowing
                # diagnostic assignments to pollute the customer namespace.
                isolated_code = _isolate_run_on_cluster_code(code)
                result = await session.execute(isolated_code, timeout=1200)'''


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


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


def patch_remote(source: str) -> tuple[str, str]:
    source = source.replace("\r\n", "\n")
    helper_present = "def _isolate_run_on_cluster_code(code: str)" in source
    execute_present = "session.execute(isolated_code, timeout=1200)" in source
    if helper_present and execute_present:
        return source, "already_deployed"
    if helper_present != execute_present:
        raise RuntimeError("Remote engine contains a partial namespace-isolation fix")

    anchor_index = source.find(INSERT_ANCHOR)
    if anchor_index < 0:
        raise RuntimeError("run_on_cluster read-only guard anchor not found")
    source = source[:anchor_index] + HELPER + source[anchor_index:]

    matches = source.count(OLD_EXECUTE)
    if matches != 1:
        raise RuntimeError(f"Expected one run_on_cluster execute anchor, found {matches}")
    source = source.replace(OLD_EXECUTE, NEW_EXECUTE, 1)
    return source, "deployed"


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    url = f"{BASE}/objects/{quote(REMOTE, safe='')}"
    original = api(
        session, "GET", url, headers={"accept": "application/x-yaml"}
    ).content
    updated_text, status = patch_remote(original.decode("utf-8"))
    updated = updated_text.encode("utf-8")
    compile(updated, REMOTE, "exec")

    backup = None
    if status == "deployed":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        BACKUPS.mkdir(parents=True, exist_ok=True)
        local_backup = BACKUPS / f"agent_migrate_before_namespace_isolation_{stamp}.py"
        local_backup.write_bytes(original)
        backup = REMOTE.replace(
            ".py", f".before_namespace_isolation_{stamp}.py"
        )
        upload(session, backup, original)
        upload(session, REMOTE, updated)

    verified = api(
        session, "GET", url, headers={"accept": "application/x-yaml"}
    ).content
    if sha256(verified) != sha256(updated):
        raise RuntimeError("Workspace SHA verification failed")
    print(json.dumps({
        "path": REMOTE,
        "status": status,
        "backup": backup,
        "before_sha256": sha256(original),
        "after_sha256": sha256(verified),
        "verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
