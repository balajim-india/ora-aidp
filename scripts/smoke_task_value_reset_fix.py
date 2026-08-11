#!/usr/bin/env python3
"""Exercise the deployed no-token task-value reset and reconnect behavior."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import LAKE, WORKSPACE  # noqa: E402


CONTROL_CLUSTER = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
REMOTE_SCRIPTS = "/Workspace/testing/param/AI_TOOL/scripts"


def main() -> None:
    code = f'''import json, os, shutil, sys
sys.path.insert(0, {REMOTE_SCRIPTS!r})
import job_migrate as jm
root = "/tmp/aidp_task_value_reset_smoke"
shutil.rmtree(root, ignore_errors=True)
os.makedirs(root + "/job", exist_ok=True)
with open(root + "/job/task_values.json", "w") as f:
    json.dump({{"scoring_timestamp": "stale"}}, f)
with open(root + "/job/manifest_params.json", "w") as f:
    json.dump({{"scoring_timestamp": "requested"}}, f)
jm.reset_task_value_store(root, "job")
class Params: pass
class Oidl:
    def __init__(self): self.parameters = Params()
ns = {{"oidlUtils": Oidl()}}
exec(jm.build_oidlutils_bridge_snippet(root, "job"), ns)
assert ns["oidlUtils"].parameters.getParameter("scoring_timestamp", "") == "requested"
ns["oidlUtils"].parameters.setTaskValue("scoring_timestamp", 1786000000000000)
reconnected = {{"oidlUtils": Oidl()}}
exec(jm.build_oidlutils_bridge_snippet(root, "job"), reconnected)
assert reconnected["oidlUtils"].parameters.getParameter("scoring_timestamp", "") == "1786000000000000"
shutil.rmtree(root, ignore_errors=True)
print("TASK_VALUE_RESET_SMOKE=PASS")
'''
    command = [
        sys.executable,
        str(REPO / "scripts" / "aidp_executor.py"),
        "--cluster",
        CONTROL_CLUSTER,
        "--profile",
        "DEFAULT",
        "--lake",
        LAKE,
        "--workspace",
        WORKSPACE,
        "--code",
        code,
    ]
    completed = subprocess.run(
        command, check=False, text=True, capture_output=True, timeout=180
    )
    output = completed.stdout + completed.stderr
    print(output)
    if completed.returncode != 0 or "TASK_VALUE_RESET_SMOKE=PASS" not in output:
        raise SystemExit(
            f"Deployed task-value reset smoke failed with exit code {completed.returncode}"
        )


if __name__ == "__main__":
    main()
