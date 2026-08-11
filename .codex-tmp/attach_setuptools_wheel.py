import asyncio
import base64
import hashlib
import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import cluster_lifecycle as lifecycle
from aidp_executor import AIDPSession, format_outputs
from install_cluster_libraries import AIDP_BASE, DATALAKE_OCID, WORKSPACE_ID
from prepare_validation_cluster import _stop_cluster, _wait_for_state


CLUSTER_ID = "cd1242aa-744f-4b1d-b999-bf755e3e4760"
LOCAL_WHEEL = ROOT / ".codex-tmp" / "wheels" / "setuptools-80.10.2-py3-none-any.whl"
REMOTE_WHEEL = "/Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl"
JOB_REQUIREMENTS = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/job_requirements.txt"


def new_session():
    return AIDPSession(
        lake_ocid=DATALAKE_OCID,
        workspace_id=WORKSPACE_ID,
        cluster_id=CLUSTER_ID,
        oci_profile="NAVI",
    )


async def main():
    lifecycle.AIDP_BASE = AIDP_BASE
    lifecycle.DATALAKE_OCID = DATALAKE_OCID
    lifecycle.WORKSPACE_ID = WORKSPACE_ID
    lifecycle.OCI_PROFILE = "NAVI"
    lifecycle._SIGNER = None

    wheel = LOCAL_WHEEL.read_bytes()
    expected_sha = hashlib.sha256(wheel).hexdigest()
    encoded = base64.b64encode(wheel).decode("ascii")
    chunks = [encoded[i:i + 40000] for i in range(0, len(encoded), 40000)]

    session = new_session()
    await session.connect()
    try:
        await session.execute(
            "import base64, os\n"
            f"os.makedirs({REMOTE_WHEEL.rsplit('/', 1)[0]!r}, exist_ok=True)\n"
            f"open({REMOTE_WHEEL!r}, 'wb').write(base64.b64decode({chunks[0]!r}))",
            timeout=30,
        )
        for chunk in chunks[1:]:
            await session.execute(
                f"import base64\nopen({REMOTE_WHEEL!r}, 'ab').write(base64.b64decode({chunk!r}))",
                timeout=30,
            )
        cleanup = await session.execute(
            f"p={JOB_REQUIREMENTS!r}\n"
            "lines=[line.strip() for line in open(p) if line.strip()]\n"
            "lines=[line for line in lines if line.lower() != 'pkg_resources']\n"
            "pin='setuptools==80.10.2'\n"
            "lines=[line for line in lines if not line.lower().startswith('setuptools')] + [pin]\n"
            "open(p, 'w').write('\\n'.join(sorted(set(lines))) + '\\n')\n"
            f"import hashlib\nprint(hashlib.sha256(open({REMOTE_WHEEL!r}, 'rb').read()).hexdigest())",
            timeout=30,
        )
        cleanup_output = format_outputs(cleanup.get("outputs", []))
        if expected_sha not in cleanup_output:
            raise RuntimeError("Uploaded wheel SHA verification failed")
    finally:
        await session.close()

    lifecycle.install_library(CLUSTER_ID, REMOTE_WHEEL)
    terminal = await lifecycle._poll_library_install(CLUSTER_ID, REMOTE_WHEEL, timeout=900)
    if not terminal:
        raise RuntimeError("Setuptools wheel did not reach installed state")

    state = lifecycle.get_cluster_state(CLUSTER_ID).upper()
    if state == "ACTIVE":
        _stop_cluster(CLUSTER_ID)
    if state in {"ACTIVE", "STOPPING", "RESTARTING", "RESTARTING_LIBRARIES"}:
        await _wait_for_state(CLUSTER_ID, {"STOPPED", "INACTIVE"}, 1800)
    await lifecycle.ensure_cluster_running(CLUSTER_ID, timeout=1800)

    verify = new_session()
    await verify.connect()
    try:
        result = await verify.execute(
            "import importlib.metadata\n"
            "import pkg_resources\n"
            "import mlflow\n"
            "print('__MLFLOW_COMPAT_OK__' + importlib.metadata.version('setuptools') + ':' + mlflow.__version__)",
            timeout=120,
        )
        output = format_outputs(result.get("outputs", []))
        if "__MLFLOW_COMPAT_OK__" not in output or "ModuleNotFoundError" in output:
            raise RuntimeError(output)
    finally:
        await verify.close()

    print(json.dumps({
        "cluster": CLUSTER_ID,
        "state": lifecycle.get_cluster_state(CLUSTER_ID),
        "wheel": REMOTE_WHEEL,
        "sha256": expected_sha,
        "validation": output,
    }, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
