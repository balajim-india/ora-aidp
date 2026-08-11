#!/usr/bin/env python3
"""Run the strict preflight contract in a clean ai_tool_scoring kernel."""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(REPO / "scripts"), str(CODEX_ROOT)]

import job_migrate as jm  # noqa: E402
from aidp_executor import AIDPSession, format_outputs  # noqa: E402
from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from fix_bsrisk_mlflow_and_registry import get_text_file  # noqa: E402


MAPPING = "/Workspace/testing/param/AI_TOOL/config/oci_bucket_tenancy_mapping.json"
CLUSTER = "cd1242aa-744f-4b1d-b999-bf755e3e4760"


async def main() -> None:
    control = requests.Session()
    control.auth = OciSigner(CONFIG)
    mapping = json.loads(get_text_file(control, MAPPING))
    code = jm._aidp_compat_bucket_bootstrap_code(mapping)
    session = AIDPSession(
        lake_ocid=LAKE,
        workspace_id=WORKSPACE,
        cluster_id=CLUSTER,
        oci_profile="DEFAULT",
        session_name=f"strict_preflight_smoke_{uuid.uuid4().hex[:8]}",
    )
    try:
        await session.connect()
        result = await session.execute(code, timeout=60)
        rendered = jm.assert_strict_preflight_result(result)
        probe = await session.execute(
            "from aidp_compat.s3_compat import _translate_bucket; "
            "print(_translate_bucket('nfs-datascience-feature-bucket'))",
            timeout=30,
        )
        probe_output = format_outputs(probe.get("outputs", []))
        if "oci-nfs-datascience-feature-bucket" not in probe_output:
            raise RuntimeError("Strict preflight translation probe failed: " + probe_output)
        print(json.dumps({
            "cluster": CLUSTER,
            "mapping_entries_source": len(mapping),
            "preflight_pass": True,
            "preflight_output": rendered[-500:],
            "translation_probe": probe_output[-500:],
        }, indent=2))
    finally:
        await session.close()


if __name__ == "__main__":
    asyncio.run(main())
