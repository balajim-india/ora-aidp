#!/usr/bin/env python3
"""Resume BSRISK GPU cluster recreation after AIDP clears a name tombstone."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from recreate_bsrisk_embedding_cluster import (  # noqa: E402
    API,
    CONFIG,
    MANIFEST,
    OciSigner,
    cluster_create_payload,
    download_workspace_file,
    upload_workspace_file,
    workflow_update_payload,
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backup", required=True)
    args = parser.parse_args()
    backup_path = Path(args.backup).resolve()
    backup = json.loads(backup_path.read_text(encoding="utf-8"))
    cluster = backup["cluster"]
    old_key = cluster["key"]
    name = cluster["displayName"]

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    old_probe = session.get(f"{API}/clusters/{old_key}", timeout=60)
    if old_probe.status_code != 404:
        raise RuntimeError(f"Old cluster is not absent: HTTP {old_probe.status_code}")
    listed = session.get(f"{API}/clusters", timeout=60)
    listed.raise_for_status()
    conflicts = [
        item for item in listed.json().get("items", []) or []
        if item.get("displayName") == name
    ]
    if conflicts:
        raise RuntimeError(f"Cluster name is still reserved: {conflicts}")

    created = session.post(
        f"{API}/clusters",
        json=cluster_create_payload(cluster),
        headers={"opc-retry-token": uuid.uuid4().hex},
        timeout=120,
    )
    if created.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Create failed: HTTP {created.status_code}: {created.text[:1200]}")
    new_key = created.json().get("key")
    if not new_key:
        raise RuntimeError("Create response did not contain a cluster key")

    install_items = []
    for lib in backup.get("libraries", []):
        item = {"operation": "INSTALL", "type": lib["type"]}
        for key in ("path", "package", "coordinates"):
            if lib.get(key):
                item[key] = lib[key]
        install_items.append(item)
    if install_items:
        installed = session.patch(
            f"{API}/clusters/{new_key}/libraries",
            json={"items": install_items},
            timeout=120,
        )
        if installed.status_code not in {200, 201, 202}:
            raise RuntimeError(f"Library attach failed: {installed.text[:1200]}")

    updated_jobs = []
    for detail in backup.get("referencing_jobs", []):
        payload = workflow_update_payload(detail, old_key, new_key)
        response = session.put(f"{API}/jobs/{detail['key']}", json=payload, timeout=120)
        if response.status_code not in {200, 201, 202}:
            raise RuntimeError(f"Workflow update failed for {detail['key']}: {response.text[:1200]}")
        updated_jobs.append({"key": detail["key"], "name": detail.get("name")})

    current_manifest = download_workspace_file(session, MANIFEST).decode("utf-8")
    if old_key not in current_manifest:
        raise RuntimeError("Current manifest no longer contains the old cluster key")
    replacement = current_manifest.replace(old_key, new_key)
    upload_workspace_file(session, MANIFEST, replacement.encode("utf-8"))
    verified = download_workspace_file(session, MANIFEST).decode("utf-8")
    if old_key in verified or new_key not in verified:
        raise RuntimeError("Manifest verification failed")

    live = session.get(f"{API}/clusters/{new_key}", timeout=60)
    live.raise_for_status()
    live_cluster = live.json()
    conf = live_cluster["clusterRuntimeConfig"]["sparkAdvancedConfigurations"]
    if conf.get("spark.executor.memoryOverheadFactor") != "0.1":
        raise RuntimeError("Replacement cluster has the wrong executor overhead")

    print(json.dumps({
        "old_cluster_key": old_key,
        "new_cluster_key": new_key,
        "name": name,
        "state": live_cluster.get("state"),
        "overhead": {
            "driver": conf.get("spark.driver.memoryOverheadFactor"),
            "executor": conf.get("spark.executor.memoryOverheadFactor"),
        },
        "libraries_submitted": len(install_items),
        "workflows_updated": updated_jobs,
        "manifest_updated": MANIFEST,
        "backup": str(backup_path),
    }, indent=2))


if __name__ == "__main__":
    main()
