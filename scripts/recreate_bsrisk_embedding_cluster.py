#!/usr/bin/env python3
"""Recreate the failed BSRISK GPU cluster with safe memory overhead settings."""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
BACKUPS = Path(__file__).resolve().parents[1] / "reports" / "cluster_backups"
MANIFEST = "/Workspace/testing/param/AI_TOOL/reports/dbx_job_908233304254603_manifest.json"


def list_jobs(session: requests.Session) -> list[dict]:
    items, page = [], None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        items.extend(response.json().get("items", []) or [])
        page = response.headers.get("opc-next-page")
        if not page:
            return items


def download_workspace_file(session: requests.Session, path: str) -> bytes:
    response = session.post(
        f"{API}/actions/downloadFileMeta",
        headers={"Content-Type": "application/json", "path": path, "type": "FILE"},
        data="",
        timeout=60,
    )
    response.raise_for_status()
    par = response.json().get("parUrl")
    if not par:
        raise RuntimeError(f"No download URL returned for {path}")
    content = requests.get(par, timeout=120)
    content.raise_for_status()
    return content.content


def upload_workspace_file(session: requests.Session, path: str, content: bytes) -> None:
    rel = path.removeprefix("/Workspace/").lstrip("/")
    url = f"{API}/notebook/api/contents/{quote(rel, safe='')}"
    try:
        body = {"type": "file", "format": "text", "content": content.decode("utf-8")}
    except UnicodeDecodeError:
        body = {
            "type": "file", "format": "base64",
            "content": base64.b64encode(content).decode("ascii"),
        }
    response = session.put(url, json=body, timeout=120)
    if response.status_code not in {200, 201}:
        raise RuntimeError(f"Upload failed for {path}: HTTP {response.status_code}: {response.text[:800]}")


def replace_cluster_key(value, old: str, new: str):
    if isinstance(value, dict):
        return {k: replace_cluster_key(v, old, new) for k, v in value.items()}
    if isinstance(value, list):
        return [replace_cluster_key(v, old, new) for v in value]
    return new if value == old else value


def workflow_update_payload(detail: dict, old: str, new: str) -> dict:
    allowed = (
        "name", "path", "description", "maxConcurrentRuns", "jobClusters",
        "tasks", "parameters", "timeoutSeconds", "schedule", "continuous",
    )
    return replace_cluster_key(
        {key: detail[key] for key in allowed if key in detail and detail[key] is not None},
        old,
        new,
    )


def cluster_create_payload(cluster: dict) -> dict:
    driver = cluster["driverConfig"]
    worker = cluster["workerConfig"]
    runtime = cluster["clusterRuntimeConfig"]
    conf = dict(runtime.get("sparkAdvancedConfigurations") or {})
    conf["spark.executor.memoryOverheadFactor"] = "0.1"
    conf["spark.driver.memoryOverheadFactor"] = "0.1"
    driver_shape_config = dict(driver["driverShapeConfig"])
    worker_shape_config = dict(worker["workerShapeConfig"])
    # AIDP's GET materializes the gpu.a10 fixed bundle as 15 OCPU / 240 GB,
    # but its CREATE API rejects those fields for GPU shapes.  CREATE accepts
    # only the requested GPU count and fills the fixed OCPU/memory bundle.
    if str(driver["driverShape"]).startswith("gpu."):
        driver_shape_config = {"gpus": int(driver_shape_config.get("gpus") or 1)}
    if str(worker["workerShape"]).startswith("gpu."):
        worker_shape_config = {"gpus": int(worker_shape_config.get("gpus") or 1)}
    return {
        "displayName": cluster["displayName"],
        "description": cluster.get("description"),
        "nodeType": driver["driverShape"],
        "driverConfig": {
            "driverNodeType": driver["driverShape"],
            "driverShape": driver["driverShape"],
            "driverShapeConfig": driver_shape_config,
        },
        "workerConfig": {
            "workerShape": worker["workerShape"],
            "workerShapeConfig": worker_shape_config,
            "minWorkerCount": worker["minWorkerCount"],
            "maxWorkerCount": worker["maxWorkerCount"],
        },
        "clusterRuntimeConfig": {
            "type": runtime.get("type", "SPARK"),
            "sparkVersion": runtime["sparkVersion"],
            "sparkAdvancedConfigurations": conf,
            "sparkEnvVariables": runtime.get("sparkEnvVariables") or {},
            "initScripts": runtime.get("initScripts") or [],
        },
        "autoTerminationMinutes": cluster["autoTerminationMinutes"],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--expected-name", required=True)
    parser.add_argument("--timeout", type=int, default=1800)
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    old_url = f"{API}/clusters/{args.cluster}"
    response = session.get(old_url, timeout=60)
    response.raise_for_status()
    cluster = response.json()
    if cluster.get("key") != args.cluster or cluster.get("displayName") != args.expected_name:
        raise RuntimeError("Exact cluster identity check failed")
    state = str(cluster.get("state") or "").upper()
    if state not in {"FAILED", "STOPPED", "INACTIVE"}:
        raise RuntimeError(f"Refusing recreation from state {state}")
    if cluster.get("attachedSessions"):
        raise RuntimeError("Refusing recreation while sessions are attached")

    libraries_response = session.get(f"{old_url}/libraries", timeout=60)
    libraries_response.raise_for_status()
    libraries = libraries_response.json().get("items", []) or []

    referenced_jobs = []
    for item in list_jobs(session):
        detail_response = session.get(f"{API}/jobs/{item['key']}", timeout=60)
        if not detail_response.ok:
            continue
        detail = detail_response.json()
        if args.cluster in json.dumps(detail):
            referenced_jobs.append(detail)

    manifest_bytes = download_workspace_file(session, MANIFEST)
    manifest_text = manifest_bytes.decode("utf-8")
    if args.cluster not in manifest_text:
        raise RuntimeError("Old cluster key was not found in the manifest")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)
    backup = BACKUPS / f"{args.expected_name}_{args.cluster}_{stamp}.json"
    backup.write_text(json.dumps({
        "backed_up_at": stamp,
        "cluster": cluster,
        "libraries": libraries,
        "referencing_jobs": referenced_jobs,
        "manifest": json.loads(manifest_text),
    }, indent=2, default=str), encoding="utf-8")
    if json.loads(backup.read_text(encoding="utf-8"))["cluster"]["key"] != args.cluster:
        raise RuntimeError("Backup verification failed")

    deleted = session.delete(old_url, timeout=60)
    if deleted.status_code not in {200, 202, 204}:
        raise RuntimeError(f"Delete failed: HTTP {deleted.status_code}: {deleted.text[:800]}")
    for _ in range(80):
        probe = session.get(old_url, timeout=60)
        if probe.status_code == 404:
            break
        probe.raise_for_status()
        time.sleep(5)
    else:
        raise RuntimeError("Old cluster did not become absent")

    created = session.post(
        f"{API}/clusters",
        json=cluster_create_payload(cluster),
        headers={"opc-retry-token": uuid.uuid4().hex},
        timeout=120,
    )
    if created.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Create failed: HTTP {created.status_code}: {created.text[:1200]}")
    new_key = created.json().get("key")
    if not new_key or new_key == args.cluster:
        raise RuntimeError(f"Invalid replacement cluster key: {new_key}")

    install_items = []
    for lib in libraries:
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
            raise RuntimeError(f"Library attach failed: HTTP {installed.status_code}: {installed.text[:1200]}")

    updated_jobs = []
    for detail in referenced_jobs:
        payload = workflow_update_payload(detail, args.cluster, new_key)
        updated = session.put(f"{API}/jobs/{detail['key']}", json=payload, timeout=120)
        if updated.status_code not in {200, 201, 202}:
            raise RuntimeError(f"Workflow update failed for {detail['key']}: {updated.text[:1200]}")
        updated_jobs.append({"key": detail["key"], "name": detail.get("name")})

    manifest_backup = MANIFEST.replace(".json", f".before_cluster_recreate_{stamp}.json")
    upload_workspace_file(session, manifest_backup, manifest_bytes)
    new_manifest = manifest_text.replace(args.cluster, new_key)
    upload_workspace_file(session, MANIFEST, new_manifest.encode("utf-8"))
    verified_manifest = download_workspace_file(session, MANIFEST).decode("utf-8")
    if args.cluster in verified_manifest or new_key not in verified_manifest:
        raise RuntimeError("Manifest cluster-key update verification failed")

    final = session.get(f"{API}/clusters/{new_key}", timeout=60)
    final.raise_for_status()
    final_cluster = final.json()
    final_conf = final_cluster["clusterRuntimeConfig"]["sparkAdvancedConfigurations"]
    if final_conf.get("spark.executor.memoryOverheadFactor") != "0.1":
        raise RuntimeError("Replacement cluster did not retain executor overhead=0.1")

    print(json.dumps({
        "old_cluster_key": args.cluster,
        "new_cluster_key": new_key,
        "name": args.expected_name,
        "backup": str(backup),
        "manifest_backup": manifest_backup,
        "overhead": {
            "driver": final_conf.get("spark.driver.memoryOverheadFactor"),
            "executor": final_conf.get("spark.executor.memoryOverheadFactor"),
        },
        "libraries_submitted": len(install_items),
        "workflows_updated": updated_jobs,
        "state": final_cluster.get("state"),
    }, indent=2))


if __name__ == "__main__":
    main()
