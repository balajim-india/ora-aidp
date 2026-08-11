#!/usr/bin/env python3
"""Remove Amount Models business rewrites while retaining CSI compatibility."""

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
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
LOCAL = REPO / "scripts" / "job_migrate.py"
BACKUP_DIR = REPO / "reports" / "deployment_backups"
REMOTE_BLOCK_START = "_AMOUNT_MODELS_CUTOFF_NAMES = ("
LOCAL_BLOCK_START = "_PANDAS2_CSI_CALC = '''def CSI_calc("
BLOCK_END = "\ndef _apply_field_learned_swaps(source: str) -> str:"
OLD_CALL_BLOCK = '''    # Amount Models fixes learned from the manually tested notebooks.  The
    # business-sensitive rules use exact fingerprints; structural pandas/PSI
    # compatibility rules can safely apply to matching notebooks elsewhere.
    source = _rewrite_amount_models_dsproxy_date_scan(source)
    source = _rewrite_amount_models_cutoff_fingerprint(source)
    source = _rewrite_observed_psi_dates(source)
    source = _rewrite_pandas2_csi_calc(source)
    source = _rewrite_current_date_csi_to_latest_observed(source)
'''
NEW_CALL_BLOCK = '''    # Compatibility-only rewrite: preserve source data selection and business logic.
    source = _rewrite_pandas2_csi_calc(source)
'''
FORBIDDEN = (
    "_rewrite_amount_models_dsproxy_date_scan",
    "_rewrite_amount_models_cutoff_fingerprint",
    "_rewrite_observed_psi_dates",
    "_rewrite_current_date_csi_to_latest_observed",
    "_aidp_dsproxy_date_prefixes",
)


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


def build_patch(remote: str, local: str) -> str:
    if not any(marker in remote for marker in FORBIDDEN):
        if "source = _rewrite_pandas2_csi_calc(source)" not in remote:
            raise RuntimeError("Remote has neither business rules nor CSI compatibility")
        return remote

    remote_start = remote.index(REMOTE_BLOCK_START)
    remote_end = remote.index(BLOCK_END, remote_start)
    local_start = local.index(LOCAL_BLOCK_START)
    local_end = local.index(BLOCK_END, local_start)
    compatibility_block = local[local_start:local_end].rstrip() + "\n\n"
    patched = remote[:remote_start] + compatibility_block + remote[remote_end:]
    if patched.count(OLD_CALL_BLOCK) != 1:
        raise RuntimeError("Expected one deployed Amount Models call block")
    patched = patched.replace(OLD_CALL_BLOCK, NEW_CALL_BLOCK, 1)
    compile(patched, REMOTE, "exec")
    for marker in FORBIDDEN:
        if marker in patched:
            raise RuntimeError(f"Business rewrite remains after patch: {marker}")
    for required in (
        "def _rewrite_pandas2_csi_calc",
        "source = _rewrite_pandas2_csi_calc(source)",
        "preserve source data selection and business logic",
    ):
        if required not in patched:
            raise RuntimeError(f"Compatibility patch is missing {required}")
    return patched


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    previous = api(
        session, "GET", object_url(REMOTE), headers={"accept": "application/x-yaml"}
    ).content
    local = LOCAL.read_text(encoding="utf-8")
    patched = build_patch(previous.decode("utf-8"), local).encode("utf-8")
    if patched == previous:
        print(json.dumps({
            "remote": REMOTE,
            "status": "already_compatibility_only",
            "sha256": sha256(previous),
            "verified": True,
        }, indent=2))
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    local_backup = BACKUP_DIR / f"job_migrate_before_business_rule_removal_{stamp}.py"
    local_backup.write_bytes(previous)
    remote_backup = REMOTE.replace(
        ".py", f".before_business_rule_removal_{stamp}.py"
    )
    backup_http = upload(session, remote_backup, previous)
    backup_verify = api(
        session, "GET", object_url(remote_backup),
        headers={"accept": "application/x-yaml"},
    ).content
    if sha256(backup_verify) != sha256(previous):
        raise RuntimeError("Remote backup verification failed")

    deploy_http = upload(session, REMOTE, patched)
    verified = api(
        session, "GET", object_url(REMOTE), headers={"accept": "application/x-yaml"}
    ).content
    if sha256(verified) != sha256(patched):
        raise RuntimeError("Remote compatibility-only deployment verification failed")

    print(json.dumps({
        "remote": REMOTE,
        "remote_backup": remote_backup,
        "local_backup": str(local_backup),
        "backup_http": backup_http,
        "deploy_http": deploy_http,
        "previous_sha256": sha256(previous),
        "deployed_sha256": sha256(verified),
        "removed_business_rules": list(FORBIDDEN),
        "retained": ["_rewrite_pandas2_csi_calc"],
        "verified": True,
    }, indent=2))


if __name__ == "__main__":
    main()
