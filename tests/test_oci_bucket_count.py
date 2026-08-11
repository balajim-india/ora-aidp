#!/usr/bin/env python3
"""
Count total files and folders in OCI Object Storage bucket.

Usage:
    python3 tests/test_oci_bucket_count.py
    python3 tests/test_oci_bucket_count.py --prefix sid-rao-oracle/aidp-migration-tool-output/
"""

import oci
import argparse

NAMESPACE = "bmhoofc0wv5e"
BUCKET = "navi-aidp-prod-data"
OCI_PROFILE = "NAVI"


def count_files_and_folders(namespace, bucket, profile, prefix=""):
    config = oci.config.from_file(profile_name=profile)
    client = oci.object_storage.ObjectStorageClient(config)

    all_objects = []
    next_start = None

    while True:
        kwargs = {"namespace_name": namespace, "bucket_name": bucket}
        if prefix:
            kwargs["prefix"] = prefix
        if next_start:
            kwargs["start"] = next_start

        resp = client.list_objects(**kwargs)
        all_objects.extend(resp.data.objects)

        if resp.data.next_start_with:
            next_start = resp.data.next_start_with
        else:
            break

    folders = set()
    for obj in all_objects:
        parts = obj.name.split("/")
        for i in range(1, len(parts)):
            folders.add("/".join(parts[:i]))

    return len(all_objects), len(folders)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Count files and folders in OCI bucket")
    parser.add_argument("--prefix", default="", help="Filter by prefix (e.g. sid-rao-oracle/)")
    args = parser.parse_args()

    files, folders = count_files_and_folders(NAMESPACE, BUCKET, OCI_PROFILE, args.prefix)
    print(f"Bucket:  oci://{BUCKET}@{NAMESPACE}/")
    if args.prefix:
        print(f"Prefix:  {args.prefix}")
    print(f"Files:   {files}")
    print(f"Folders: {folders}")
