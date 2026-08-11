"""Validate and optionally add the missing BSRISK feature-bucket mapping."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import oci
import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from fix_bsrisk_mlflow_and_registry import get_text_file, put_text_file  # noqa: E402


REMOTE_MAPPING = "/Workspace/testing/param/AI_TOOL/config/oci_bucket_tenancy_mapping.json"
SOURCE_BUCKET = "nfs-datascience-feature-bucket"
TARGET_BUCKET = "oci-nfs-datascience-feature-bucket"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    mapping_text = get_text_file(session, REMOTE_MAPPING)
    mapping = json.loads(mapping_text)

    config = oci.config.from_file(file_location=CONFIG, profile_name="DEFAULT")
    client = oci.object_storage.ObjectStorageClient(config)
    namespace = client.get_namespace().data
    target_exists = False
    target_error = None
    try:
        bucket = client.get_bucket(namespace, TARGET_BUCKET).data
        target_exists = bucket.name == TARGET_BUCKET
    except Exception as exc:  # keep dry-run diagnostic concise
        target_error = f"{type(exc).__name__}: {exc}"

    related = {
        key: value
        for key, value in mapping.items()
        if "feature" in key.lower() or "nfs-datascience" in key.lower()
    }
    summary = {
        "mapping_path": REMOTE_MAPPING,
        "mapping_entries": len(mapping),
        "source_bucket": SOURCE_BUCKET,
        "target_bucket": TARGET_BUCKET,
        "namespace": namespace,
        "target_bucket_exists": target_exists,
        "target_bucket_error": target_error,
        "existing_source_mapping": mapping.get(SOURCE_BUCKET),
        "existing_target_mapping": mapping.get(TARGET_BUCKET),
        "related_entries": related,
        "apply": False,
    }
    if not args.apply:
        print(json.dumps(summary, indent=2))
        return
    if not target_exists:
        raise RuntimeError(f"Refusing mapping update: OCI bucket is not verified: {target_error}")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = REMOTE_MAPPING + f".before_bsrisk_feature_mapping_{stamp}"
    put_text_file(session, backup, mapping_text)
    mapping[SOURCE_BUCKET] = namespace
    # Keep the physical target bucket addressable directly as well.
    mapping[TARGET_BUCKET] = namespace
    put_text_file(session, REMOTE_MAPPING, json.dumps(mapping, indent=2, sort_keys=True) + "\n")
    verified = json.loads(get_text_file(session, REMOTE_MAPPING))
    if verified.get(SOURCE_BUCKET) != namespace or verified.get(TARGET_BUCKET) != namespace:
        raise RuntimeError("Remote bucket mapping verification failed")
    summary.update({
        "apply": True,
        "backup": backup,
        "mapping_entries_after": len(verified),
        "verified_source_mapping": verified[SOURCE_BUCKET],
        "verified_target_mapping": verified[TARGET_BUCKET],
    })
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
