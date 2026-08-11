#!/usr/bin/env python3
"""Back up and simplify the live Hindsighting migration runbook."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_hindsighting.ipynb"


def source_text(cell: dict) -> str:
    source = cell.get("source", [])
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, text: str) -> None:
    cell["source"] = [text]
    cell["outputs"] = []
    cell["execution_count"] = None


def digest(notebook: dict) -> str:
    payload = json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def replace_once(text: str, pattern: str, replacement: str, label: str) -> str:
    updated, count = re.subn(pattern, replacement, text, count=1, flags=re.MULTILINE)
    if count != 1:
        raise RuntimeError(f"Expected one {label} replacement, found {count}")
    return updated


def patch_notebook(notebook: dict) -> dict:
    cells = notebook.get("cells", [])
    if len(cells) < 20:
        raise RuntimeError(f"Unexpected runbook shape: {len(cells)} cells")

    set_source(
        cells[0],
        """# Hindsighting migration — simple fixed-name runbook

This runbook uses fixed Hindsighting names and parameters. It does not generate
timestamped workflow, cluster, or migration-folder names.

## Recommended: fresh conversion only

Run the **configuration** cell and then **Step 5**. Step 5 starts the configured
ARM cluster when needed, verifies the Arrow setting, and force-converts every
notebook into the fixed target folder. Existing migrated files in that folder
are replaced; the prior runbook is backed up before any runbook change.

## Full migration

Use **Run All** only when the Databricks export, DAG, and data check must also be
rebuilt. Workflow cloning and automatic E2E execution are disabled by default.
""",
    )
    set_source(cells[1], "## 0. Configuration — fixed values; no timestamp\n")

    config = source_text(cells[2])
    config = replace_once(
        config,
        r'^JOB_NAME\s*=.*$',
        'JOB_NAME = "ai_tool_Hindsighting_raw_data_generation"',
        "JOB_NAME",
    )
    config = replace_once(
        config,
        r'^JOB_KEY\s*=.*$',
        'JOB_KEY = "6ff5388a-6c3e-438b-8e50-1d51a92eaaad"',
        "JOB_KEY",
    )
    config = replace_once(
        config,
        r'^CLUSTER_ID\s*=.*$',
        'CLUSTER_ID = "148e5a49-e85f-43d2-bc67-7beb23dcc6a2"  # Hindsighting ARM cluster',
        "CLUSTER_ID",
    )
    config = re.sub(r'^RUN_TAG\s*=.*\n', '', config, count=1, flags=re.MULTILINE)
    config = replace_once(
        config,
        r'^PREFIX\s*=.*$',
        'PREFIX = "ai_tool_hindsighting"  # Stable export/workflow prefix.',
        "PREFIX",
    )
    config = replace_once(
        config,
        r'^REGISTRY\s*=.*$',
        'REGISTRY = f"{OUTPUT_BASE}/{JOB_NAME}/migration_registry.json"',
        "REGISTRY",
    )
    config = replace_once(
        config,
        r'^JOB_REPORT\s*=.*$',
        'JOB_REPORT = f"{OUTPUT_BASE}/{JOB_NAME}/JOB_REPORT.md"',
        "JOB_REPORT",
    )
    config = replace_once(
        config,
        r'^RUN_CLONED_WORKFLOW\s*=.*$',
        'RUN_CLONED_WORKFLOW = False  # E2E remains an explicit operator action.',
        "RUN_CLONED_WORKFLOW",
    )
    config = config.replace(
        'RUN_CLONED_WORKFLOW = False  # E2E remains an explicit operator action.\n',
        'CREATE_CLONED_WORKFLOW = False  # Conversion-only default.\n'
        'RUN_CLONED_WORKFLOW = False  # E2E remains an explicit operator action.\n',
        1,
    )
    config = replace_once(
        config,
        r'^\s*global JOB_NAME, JOB_KEY, REGISTRY, JOB_REPORT\s*$',
        '    global JOB_KEY, REGISTRY, JOB_REPORT',
        "load_exported_job globals",
    )
    config = replace_once(
        config,
        r'^\s*JOB_NAME = root\["aidp_workflow_name"\]\s*$',
        '    source_workflow_name = root["aidp_workflow_name"]',
        "source workflow assignment",
    )
    config = config.replace(
        '    REGISTRY = f"{OUTPUT_BASE}/{JOB_NAME}/migration_registry.json"\n'
        '    JOB_REPORT = f"{OUTPUT_BASE}/{JOB_NAME}/JOB_REPORT.md"\n',
        '    REGISTRY = f"{OUTPUT_BASE}/{JOB_NAME}/migration_registry.json"\n'
        '    JOB_REPORT = f"{OUTPUT_BASE}/{JOB_NAME}/JOB_REPORT.md"\n',
        1,
    )
    config = replace_once(
        config,
        r'^\s*print\("AI-DP workflow  :", JOB_NAME, JOB_KEY or "\(key lookup required\)"\)\s*$',
        '    print("AI-DP workflow  :", source_workflow_name, JOB_KEY or "(key lookup required)")',
        "workflow diagnostic",
    )
    set_source(cells[2], config)

    set_source(
        cells[5],
        """## 2. Optional — rebuild the Databricks export and ARM workflow

Skip this step when only a fresh notebook conversion is required. The fixed
prefix and `--overwrite` update the same export/workflow instead of creating a
new timestamped one.
""",
    )
    step2 = source_text(cells[7]).replace(
        "# No --cluster-key override: the exporter must create a new cluster.\n"
        "# --overwrite is required to update a workflow created by an earlier run.\n",
        "# No --cluster-key override: first run creates the ARM cluster; later runs\n"
        "# update the fixed-name export/workflow because --overwrite is enabled.\n",
    )
    set_source(cells[7], step2)

    set_source(
        cells[12],
        """## 5. Fresh conversion — run this after the configuration cell

This is the only operational step needed when the export manifest already
exists. It always uses `--no-skip-migrated` and writes to the fixed migration
folder `/Workspace/ai_tool_migrated/ai_tool_Hindsighting_raw_data_generation`.
""",
    )
    step5 = source_text(cells[13])
    anchor = 'if not os.path.exists(MANIFEST):\n    raise FileNotFoundError(f"Manifest not found: {MANIFEST}")\n'
    if anchor not in step5:
        raise RuntimeError("Step 5 manifest preflight anchor not found")
    step5 = step5.replace(
        anchor,
        anchor
        + "\n# Conversion-only runs do not need Step 2. Start and verify the fixed ARM cluster.\n"
        + "start_cluster(CLUSTER_ID)\n"
        + "verify_arm_arrow_cluster(CLUSTER_ID)\n",
        1,
    )
    completion = 'run_command(migration_args, "Step 5 - migrate notebooks")\n'
    if completion not in step5:
        raise RuntimeError("Step 5 completion anchor not found")
    step5 = step5.replace(
        completion,
        completion
        + 'print("Fresh migrated notebook root:", f"{OUTPUT_BASE}/{JOB_NAME}/notebooks")\n',
        1,
    )
    set_source(cells[13], step5)

    step6 = source_text(cells[15])
    step6 = replace_once(
        step6,
        r'^if VALIDATE_ONLY:\s*$',
        'if VALIDATE_ONLY or not CREATE_CLONED_WORKFLOW:',
        "Step 6 clone gate",
    )
    step6 = step6.replace(
        '    print("Clone skipped because VALIDATE_ONLY=True")',
        '    print("Clone skipped. Set CREATE_CLONED_WORKFLOW=True to enable it.")',
        1,
    )
    set_source(cells[15], step6)

    summary = source_text(cells[19])
    summary = summary.replace(
        'print("Unique run prefix    :", PREFIX)',
        'print("Fixed run prefix     :", PREFIX)',
        1,
    )
    set_source(cells[19], summary)

    required = (
        'JOB_NAME = "ai_tool_Hindsighting_raw_data_generation"',
        'JOB_KEY = "6ff5388a-6c3e-438b-8e50-1d51a92eaaad"',
        'CLUSTER_ID = "148e5a49-e85f-43d2-bc67-7beb23dcc6a2"',
        'PREFIX = "ai_tool_hindsighting"',
        'SKIP_MIGRATED = False',
        'CREATE_CLONED_WORKFLOW = False',
    )
    joined = "\n".join(source_text(cell) for cell in cells)
    missing = [item for item in required if item not in joined]
    if missing:
        raise RuntimeError(f"Simplified runbook lost required settings: {missing}")
    if "RUN_TAG =" in joined or "{RUN_TAG}" in joined:
        raise RuntimeError("Timestamp-based naming still remains")
    return notebook


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, RUNBOOK)
    updated = patch_notebook(json.loads(json.dumps(original)))

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_simple_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    if digest(download_notebook(session, backup)) != digest(original):
        raise RuntimeError("Runbook backup verification failed")

    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if digest(verified) != digest(updated):
        raise RuntimeError("Simplified runbook read-back verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "target_job_name": "ai_tool_Hindsighting_raw_data_generation",
        "target_notebook_root": (
            "/Workspace/ai_tool_migrated/"
            "ai_tool_Hindsighting_raw_data_generation/notebooks"
        ),
        "timestamped_naming": False,
        "force_reconversion": True,
        "clone_default": False,
        "verified_sha256": digest(verified),
        "shared_engine_modified": False,
    }, indent=2))


if __name__ == "__main__":
    main()
