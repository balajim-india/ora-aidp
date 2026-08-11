#!/usr/bin/env python3
"""Start one AIDP cluster and wait until ACTIVE."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_lifecycle as lifecycle  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--aidp-base", required=True)
    parser.add_argument("--lake-ocid", required=True)
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--oci-profile", default="DEFAULT")
    parser.add_argument("--timeout", type=int, default=1800)
    args = parser.parse_args()

    lifecycle.AIDP_BASE = args.aidp_base.rstrip("/")
    lifecycle.DATALAKE_OCID = args.lake_ocid
    lifecycle.WORKSPACE_ID = args.workspace_id
    lifecycle.OCI_PROFILE = args.oci_profile
    lifecycle._SIGNER = None
    asyncio.run(lifecycle.ensure_cluster_running(args.cluster, timeout=args.timeout))
    print(f"CLUSTER_READY={args.cluster}:{lifecycle.get_cluster_state(args.cluster)}")


if __name__ == "__main__":
    main()
