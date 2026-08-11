#!/usr/bin/env python3
"""Deploy the explicit workflow strict-preflight opt-out to AIDP."""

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


REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py"
PARSER_ANCHOR = "    # AIDP environment\n"
PARSER_BLOCK = '''    parser.add_argument(
        "--no-strict-preflight",
        action="store_true",
        help=(
            "Do not fail the migration solely because the live bootstrap PASS "
            "marker is delayed or absent. Bootstrap still runs with an extended "
            "timeout and any failure is logged as a warning."
        ),
    )

'''
OLD_EXECUTION = '''            _bootstrap_result = await cluster.execute(snippet, timeout=30)
            if snippet is _runtime_bucket_bootstrap:
                jm.assert_strict_preflight_result(_bootstrap_result)
            cluster.register_bootstrap(snippet)'''
NEW_EXECUTION = '''            _bootstrap_timeout = 180 if args.no_strict_preflight else 30
            _bootstrap_result = await cluster.execute(
                snippet, timeout=_bootstrap_timeout
            )
            if snippet is _runtime_bucket_bootstrap and not args.no_strict_preflight:
                jm.assert_strict_preflight_result(_bootstrap_result)
            elif (
                snippet is _runtime_bucket_bootstrap
                and (_bootstrap_result or {}).get("status") != "ok"
            ):
                tprint(
                    "WARNING: runtime bucket bootstrap did not return an OK "
                    "result; continuing because --no-strict-preflight was set"
                )
            cluster.register_bootstrap(snippet)'''


def digest(content: bytes) -> str:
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


def patch(source: str) -> tuple[str, str]:
    source = source.replace("\r\n", "\n")
    if "--no-strict-preflight" in source:
        if "_bootstrap_timeout = 180 if args.no_strict_preflight else 30" not in source:
            raise RuntimeError("Remote workflow contains a partial opt-out implementation")
        return source, "already_deployed"
    if source.count(PARSER_ANCHOR) != 1:
        raise RuntimeError("AIDP environment parser anchor not found exactly once")
    if source.count(OLD_EXECUTION) != 1:
        raise RuntimeError("Strict bootstrap execution anchor not found exactly once")
    source = source.replace(PARSER_ANCHOR, PARSER_BLOCK + PARSER_ANCHOR, 1)
    source = source.replace(OLD_EXECUTION, NEW_EXECUTION, 1)
    return source, "deployed"


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    url = f"{BASE}/objects/{quote(REMOTE, safe='')}"
    original = api(
        session, "GET", url, headers={"accept": "application/x-yaml"}
    ).content
    updated_text, status = patch(original.decode("utf-8"))
    updated = updated_text.encode("utf-8")
    compile(updated, REMOTE, "exec")

    backup = None
    if status == "deployed":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup = REMOTE.replace(".py", f".before_no_strict_optout_{stamp}.py")
        upload(session, backup, original)
        upload(session, REMOTE, updated)

    verified = api(
        session, "GET", url, headers={"accept": "application/x-yaml"}
    ).content
    if digest(verified) != digest(updated):
        raise RuntimeError("Workspace verification SHA mismatch")
    print(json.dumps({
        "path": REMOTE,
        "status": status,
        "backup": backup,
        "sha256": digest(verified),
        "verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
