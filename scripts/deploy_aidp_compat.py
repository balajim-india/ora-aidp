#!/usr/bin/env python3
"""
Build and deploy aidp_compat wheel to AIDP cluster.
====================================================
Builds the wheel, uploads via cluster libraries API, and triggers restart.

Usage:
    python3 scripts/deploy_aidp_compat.py --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89
"""

import argparse
import json
import os
import subprocess
import sys
import glob

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
DATALAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
OCI_PROFILE = "NAVI"
DEFAULT_CLUSTER = "2ff36c98-8ff5-47ae-8191-9b401b341d89"


def build_wheel():
    """Build the aidp_compat wheel."""
    print("Building wheel...")
    # Clean old builds
    for d in ["build", "dist", "aidp_compat.egg-info"]:
        path = os.path.join(PROJECT_DIR, d)
        if os.path.exists(path):
            import shutil
            shutil.rmtree(path)

    result = subprocess.run(
        [sys.executable, "-m", "pip", "wheel", ".", "--no-deps", "-w", "dist"],
        cwd=PROJECT_DIR,
        capture_output=True, text=True
    )
    if result.returncode != 0:
        print(f"Build failed: {result.stderr}")
        sys.exit(1)

    wheels = glob.glob(os.path.join(PROJECT_DIR, "dist", "aidp_compat-*.whl"))
    if not wheels:
        print("No wheel found in dist/")
        sys.exit(1)

    wheel_path = wheels[0]
    print(f"Built: {wheel_path}")
    return wheel_path


def get_signer():
    import oci
    config = oci.config.from_file(profile_name=OCI_PROFILE)
    return oci.signer.Signer(
        tenancy=config["tenancy"], user=config["user"],
        fingerprint=config["fingerprint"],
        private_key_file_location=config["key_file"],
    )


def deploy_wheel(wheel_path: str, cluster_id: str):
    """Deploy wheel to AIDP cluster via libraries API."""
    import requests
    import base64

    signer = get_signer()
    wheel_name = os.path.basename(wheel_path)

    # Step 1: Upload wheel to /Workspace
    print(f"Uploading {wheel_name} to /Workspace...")

    with open(wheel_path, "rb") as f:
        wheel_bytes = f.read()

    # Upload via AIDP file API
    upload_url = f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/{WORKSPACE_ID}/objects"
    workspace_path = f"migration-dependencies/python_libs/{wheel_name}"

    b64 = base64.b64encode(wheel_bytes).decode("ascii")
    headers = {
        "Content-Type": "application/json",
        "path": workspace_path,
        "type": "file",
    }
    body = json.dumps({"content": b64})
    resp = requests.put(upload_url, data=body, auth=signer, headers=headers)
    print(f"  Upload: {resp.status_code}")

    # Step 2: Install via cluster libraries API
    print(f"Installing on cluster {cluster_id}...")
    libs_url = f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/{WORKSPACE_ID}/clusters/{cluster_id}/libraries"

    # First uninstall old version
    uninstall_body = json.dumps({
        "uninstallLibraries": [{
            "pypi": {"package": "aidp_compat"}
        }]
    })
    resp = requests.patch(libs_url, data=uninstall_body, auth=signer,
                          headers={"Content-Type": "application/json"})
    print(f"  Uninstall old: {resp.status_code}")

    # Install new version
    install_body = json.dumps({
        "installLibraries": [{
            "whl": f"/Workspace/{workspace_path}"
        }]
    })
    resp = requests.patch(libs_url, data=install_body, auth=signer,
                          headers={"Content-Type": "application/json"})
    print(f"  Install new: {resp.status_code}")

    if resp.status_code == 200:
        print(f"Deployed {wheel_name} to cluster {cluster_id}")
        print("NOTE: Cluster may need restart for new library to take effect")
    else:
        print(f"Deploy failed: {resp.text[:200]}")


def main():
    parser = argparse.ArgumentParser(description="Build and deploy aidp_compat")
    parser.add_argument("--cluster", default=DEFAULT_CLUSTER)
    parser.add_argument("--build-only", action="store_true", help="Only build, don't deploy")
    args = parser.parse_args()

    wheel_path = build_wheel()

    if not args.build_only:
        deploy_wheel(wheel_path, args.cluster)


if __name__ == "__main__":
    main()
