#!/usr/bin/env python3
"""Back up and delete one exact, stopped AIDP cluster with verification."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
BACKUP_ROOT = Path(__file__).resolve().parents[1] / "reports" / "cluster_backups"


def list_jobs(session: requests.Session) -> list[dict]:
    items = []
    page = None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        items.extend(response.json().get("items", []) or [])
        page = response.headers.get("opc-next-page")
        if not page:
            return items


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--expected-name", required=True)
    parser.add_argument("--timeout", type=int, default=1200)
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    cluster_url = f"{API}/clusters/{args.cluster}"
    response = session.get(cluster_url, timeout=60)
    response.raise_for_status()
    cluster = response.json()
    if cluster.get("key") != args.cluster:
        raise RuntimeError("Cluster key read-back mismatch")
    if cluster.get("displayName") != args.expected_name:
        raise RuntimeError(
            f"Refusing deletion: expected {args.expected_name!r}, found "
            f"{cluster.get('displayName')!r}"
        )
    state = str(cluster.get("state") or cluster.get("lifecycleState") or "").upper()
    if state not in {"STOPPED", "INACTIVE"}:
        raise RuntimeError(f"Refusing deletion: cluster state is {state}, not STOPPED")
    active_sessions = [
        item for item in cluster.get("attachedSessions", []) or []
        if str(item.get("state") or "").upper() not in {"IDLE", "STOPPED", "DEAD"}
    ]
    if active_sessions:
        raise RuntimeError(f"Refusing deletion: active sessions found: {active_sessions}")

    libraries_response = session.get(f"{cluster_url}/libraries", timeout=60)
    libraries_response.raise_for_status()
    libraries = libraries_response.json().get("items", []) or []

    job_references = []
    for job in list_jobs(session):
        detail_response = session.get(f"{API}/jobs/{job['key']}", timeout=60)
        if not detail_response.ok:
            continue
        detail = detail_response.json()
        task_keys = [
            task.get("taskKey")
            for task in detail.get("tasks", []) or []
            if (task.get("cluster") or {}).get("clusterKey") == args.cluster
        ]
        if task_keys:
            job_references.append({
                "job_key": detail.get("key"),
                "job_name": detail.get("name"),
                "task_keys": task_keys,
            })

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUP_ROOT.mkdir(parents=True, exist_ok=True)
    backup_path = BACKUP_ROOT / f"{args.expected_name}_{args.cluster}_{stamp}.json"
    backup_path.write_text(
        json.dumps({
            "backed_up_at": stamp,
            "cluster": cluster,
            "libraries": libraries,
            "referencing_jobs": job_references,
        }, indent=2, default=str),
        encoding="utf-8",
    )
    verified = json.loads(backup_path.read_text(encoding="utf-8"))
    if (verified.get("cluster") or {}).get("key") != args.cluster:
        raise RuntimeError("Local cluster backup verification failed")

    delete_response = session.delete(cluster_url, timeout=60)
    if delete_response.status_code not in {200, 202, 204}:
        raise RuntimeError(
            f"Cluster delete failed HTTP {delete_response.status_code}: "
            f"{delete_response.text[:800]}"
        )

    elapsed = 0
    last_state = "DELETING"
    while elapsed <= args.timeout:
        probe = session.get(cluster_url, timeout=60)
        if probe.status_code == 404:
            last_state = "ABSENT"
            break
        probe.raise_for_status()
        last_state = str(
            probe.json().get("state") or probe.json().get("lifecycleState") or "UNKNOWN"
        ).upper()
        if last_state == "DELETED":
            break
        time.sleep(15)
        elapsed += 15
    else:
        raise RuntimeError(
            f"Cluster deletion did not finish within {args.timeout}s; state={last_state}"
        )

    clusters_response = session.get(f"{API}/clusters", timeout=60)
    clusters_response.raise_for_status()
    name_matches = [
        item for item in clusters_response.json().get("items", []) or []
        if item.get("displayName") == args.expected_name
        and str(item.get("state") or item.get("lifecycleState") or "").upper()
        not in {"DELETED", "DELETING"}
    ]
    if name_matches:
        raise RuntimeError(f"Cluster name still resolves after deletion: {name_matches}")

    print(json.dumps({
        "cluster": args.cluster,
        "name": args.expected_name,
        "original_state": state,
        "active_sessions": 0,
        "library_count": len(libraries),
        "referencing_jobs": job_references,
        "backup": str(backup_path),
        "delete_http": delete_response.status_code,
        "final_state": last_state,
        "verified_absent": True,
    }, indent=2))


if __name__ == "__main__":
    main()
