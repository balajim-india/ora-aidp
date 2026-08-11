#!/usr/bin/env python3
"""Idempotently attach verified BSRISK JARs to an AIDP cluster."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))

from install_cluster_libraries import (  # noqa: E402
    get_libraries,
    get_signer,
    install_libraries,
)


BSRISK_LIBRARIES = (
    "/Workspace/Databricks Jars/Production Jar/spade-assembly-1.6.1-fixed.jar",
    "/Workspace/migration-dependencies/jars/uw-ds-decryptor-1.0-SNAPSHOT-all.jar",
)
HEALTHY = {"INSTALLED", "RESOLVED", "INSTALL_ON_RESTART", "PENDING", "RESOLVING"}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--profile", default="NAVI")
    args = parser.parse_args()

    signer = get_signer(args.profile)
    current = get_libraries(signer, args.cluster)
    present = {
        item.get("path")
        for item in current
        if str(item.get("status") or "").upper() in HEALTHY
    }
    missing = [path for path in BSRISK_LIBRARIES if path not in present]
    if missing:
        install_libraries(signer, args.cluster, [{
            "operation": "INSTALL",
            "type": "WORKSPACE_FILE",
            "path": path,
        } for path in missing])

    verified = get_libraries(signer, args.cluster)
    status = {
        item.get("path"): item.get("status")
        for item in verified
        if item.get("path") in BSRISK_LIBRARIES
    }
    absent = [path for path in BSRISK_LIBRARIES if path not in status]
    if absent:
        raise RuntimeError(f"Library attachment missing after PATCH: {absent}")
    print(json.dumps({
        "cluster": args.cluster,
        "submitted": missing,
        "status": status,
    }, indent=2))


if __name__ == "__main__":
    main()
