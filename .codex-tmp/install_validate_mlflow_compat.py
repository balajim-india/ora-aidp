import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import cluster_lifecycle as lifecycle
from aidp_executor import AIDPSession, format_outputs
from install_cluster_libraries import AIDP_BASE, DATALAKE_OCID, WORKSPACE_ID
from prepare_validation_cluster import _stop_cluster, _wait_for_state


CLUSTER_ID = "cd1242aa-744f-4b1d-b999-bf755e3e4760"
JOB_OUTPUT = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job"


async def main():
    lifecycle.AIDP_BASE = AIDP_BASE
    lifecycle.DATALAKE_OCID = DATALAKE_OCID
    lifecycle.WORKSPACE_ID = WORKSPACE_ID
    lifecycle.OCI_PROFILE = "NAVI"
    lifecycle._SIGNER = None

    initial_state = lifecycle.get_cluster_state(CLUSTER_ID).upper()
    if initial_state in {"STOPPING", "RESTARTING", "RESTARTING_LIBRARIES"}:
        await _wait_for_state(CLUSTER_ID, {"STOPPED", "INACTIVE"}, 1800)
    await lifecycle.ensure_cluster_running(CLUSTER_ID, timeout=1800)

    session = AIDPSession(
        lake_ocid=DATALAKE_OCID,
        workspace_id=WORKSPACE_ID,
        cluster_id=CLUSTER_ID,
        oci_profile="NAVI",
    )
    await session.connect()
    try:
        installed = await lifecycle.install_missing_package(
            CLUSTER_ID,
            session,
            "pkg_resources",
            JOB_OUTPUT,
            timeout=900,
        )
    finally:
        await session.close()

    state = lifecycle.get_cluster_state(CLUSTER_ID).upper()
    if state == "ACTIVE":
        _stop_cluster(CLUSTER_ID)
    if state in {"ACTIVE", "STOPPING", "RESTARTING", "RESTARTING_LIBRARIES"}:
        await _wait_for_state(CLUSTER_ID, {"STOPPED", "INACTIVE"}, 1800)
    await lifecycle.ensure_cluster_running(CLUSTER_ID, timeout=1800)

    verify = AIDPSession(
        lake_ocid=DATALAKE_OCID,
        workspace_id=WORKSPACE_ID,
        cluster_id=CLUSTER_ID,
        oci_profile="NAVI",
    )
    await verify.connect()
    try:
        result = await verify.execute(
            "import pkg_resources\n"
            "import mlflow\n"
            "print('__MLFLOW_COMPAT_OK__' + mlflow.__version__)",
            timeout=120,
        )
        output = format_outputs(result.get("outputs", []))
        if result.get("status") != "ok" or "__MLFLOW_COMPAT_OK__" not in output:
            raise RuntimeError(f"MLflow compatibility validation failed: {result}")
    finally:
        await verify.close()

    print(json.dumps({
        "cluster": CLUSTER_ID,
        "state": lifecycle.get_cluster_state(CLUSTER_ID),
        "library_install_ok": bool(installed),
        "validation": output,
        "libraries": {
            item.get("path"): item.get("status")
            for item in lifecycle.get_installed_libraries(CLUSTER_ID)
            if "job_requirements" in str(item.get("path") or "")
        },
    }, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
