#!/usr/bin/env python3
"""Configure BSRISK runbook for fresh export then target-cluster validation."""

from __future__ import annotations

import copy
import argparse
import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
TEMPLATE = "/Workspace/testing/param/MIGRATION_RUNBOOK_Dsproxy_O1_FL.ipynb"
JOB_NAME = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job"
CONTROL_CLUSTER = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"
TARGET_CLUSTER_NAME = "ai_tool_scoring"
API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
STEP_MARKERS = {
    "export": "export_args =",
    "dag": "dag_args =",
    "data": "data_args =",
}
REQUIRED_LIBRARIES = [
    "/Workspace/migration-dependencies/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
    "/Workspace/migration-dependencies/jars/scala-logging_2.12-3.9.5.jar",
    "/Workspace/migration-dependencies/default_requirements.txt",
    "/Workspace/dbc/libraries/aidp_dbutils-0.3.7-py3-none-any.whl",
    "/Workspace/Databricks Jars/Production Jar/spade-assembly-1.6.1-fixed.jar",
    "/Workspace/migration-dependencies/jars/uw-ds-decryptor-1.0-SNAPSHOT-all.jar",
]


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    if cell.get("cell_type") == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def digest(notebook: dict) -> str:
    payload = json.dumps(
        notebook, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def semantic_digest(notebook: dict) -> str:
    payload = [
        {
            "cell_type": cell.get("cell_type"),
            "source": source_text(cell).replace("\r\n", "\n").rstrip(),
        }
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def verify_configured_notebook(notebook: dict) -> dict:
    sources = [source_text(cell) for cell in notebook.get("cells", [])]
    combined = "\n".join(sources)
    required = (
        'CONTROL_CLUSTER_ID = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"',
        'TARGET_CLUSTER_NAME = "ai_tool_scoring"',
        "def resolve_validation_cluster_id():",
        "prepare_validation_cluster.py",
        "export_args =",
        "dag_args =",
        "data_args =",
        '"--cluster", VALIDATION_CLUSTER_ID,',
    )
    missing = [marker for marker in required if marker not in combined]
    if missing:
        raise RuntimeError(f"Live runbook is missing configured markers: {missing}")
    disabled_required = [
        index + 1 for index, source in enumerate(sources)
        if "DISABLED for managed BSRISK resume job: Step" in source
    ]
    if disabled_required:
        raise RuntimeError(f"Required runbook steps remain disabled: {disabled_required}")
    return {
        "cells": len(sources),
        "semantic_sha256": semantic_digest(notebook),
        "disabled_required_cells": disabled_required,
    }


def find_cell(notebook: dict, marker: str) -> tuple[int, dict]:
    matches = [
        (index, cell)
        for index, cell in enumerate(notebook.get("cells", []))
        if marker in source_text(cell)
    ]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one cell containing {marker!r}; found {len(matches)}")
    return matches[0]


def resolver_source() -> str:
    return r'''
def resolve_validation_cluster_id():
    """Resolve the target task cluster created/reused by Step 2.

    Step 3 writes the authoritative AIDP cluster keys into the manifest.  We
    verify the requested display name so a multi-cluster workflow cannot
    silently validate on the wrong compute environment.
    """
    global VALIDATION_CLUSTER_ID
    if VALIDATION_CLUSTER_ID:
        return VALIDATION_CLUSTER_ID
    if not os.path.exists(MANIFEST):
        raise FileNotFoundError(
            f"Manifest not found: {MANIFEST}. Run export and DAG steps first."
        )
    with open(MANIFEST, encoding="utf-8") as handle:
        manifest = json.load(handle)
    jobs = manifest.get("jobs") or []
    if not jobs:
        raise RuntimeError(f"Manifest contains no jobs: {MANIFEST}")
    cluster_ids = sorted({
        str(task.get("cluster_id"))
        for task in jobs[0].get("tasks", [])
        if task.get("cluster_id")
    })
    if not cluster_ids:
        raise RuntimeError("No task cluster IDs were written to the manifest")

    import requests
    if SCRIPTS not in sys.path:
        sys.path.insert(0, SCRIPTS)
    from aidp_executor import get_oci_signer

    _, signer = get_oci_signer(OCI_PROFILE)
    matches = []
    observed = {}
    for cluster_id in cluster_ids:
        response = requests.get(
            f"{AIDP_BASE}/dataLakes/{LAKE_OCID}/workspaces/"
            f"{WORKSPACE_ID}/clusters/{cluster_id}",
            auth=signer,
            timeout=60,
        )
        response.raise_for_status()
        display_name = response.json().get("displayName")
        observed[cluster_id] = display_name
        if display_name == TARGET_CLUSTER_NAME:
            matches.append(cluster_id)
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected exactly one manifest cluster named {TARGET_CLUSTER_NAME!r}; "
            f"found {matches}. Manifest clusters: {observed}"
        )
    VALIDATION_CLUSTER_ID = matches[0]
    print("Validation cluster:", TARGET_CLUSTER_NAME, VALIDATION_CLUSTER_ID)
    return VALIDATION_CLUSTER_ID
'''.strip()


def configure_notebook(current: dict, template: dict) -> tuple[dict, dict]:
    updated = copy.deepcopy(current)

    restored = {}
    for name, marker in STEP_MARKERS.items():
        target_index = next(
            index for index, cell in enumerate(updated.get("cells", []))
            if f"Step { {'export': 2, 'dag': 3, 'data': 4}[name]}" in source_text(cell)
            and "DISABLED for managed BSRISK" in source_text(cell)
        )
        _, template_cell = find_cell(template, marker)
        updated["cells"][target_index] = copy.deepcopy(template_cell)
        set_source(updated["cells"][target_index], source_text(template_cell))
        restored[name] = target_index + 1

    config_matches = [
        (index, cell)
        for index, cell in enumerate(updated.get("cells", []))
        if "FRESH_MIGRATION" in source_text(cell)
        and "PARAM_OVERRIDES" in source_text(cell)
        and "def run_command" in source_text(cell)
    ]
    if len(config_matches) != 1:
        raise RuntimeError(
            f"Expected one runbook configuration cell; found {len(config_matches)}"
        )
    config_index, config_cell = config_matches[0]
    config = source_text(config_cell)
    config, count = re.subn(
        r'(?m)^CLUSTER_ID\s*=\s*["\'][^"\']+["\']\s*$',
        f'CONTROL_CLUSTER_ID = "{CONTROL_CLUSTER}"\n'
        f'TARGET_CLUSTER_NAME = "{TARGET_CLUSTER_NAME}"\n'
        'VALIDATION_CLUSTER_ID = ""',
        config,
        count=1,
    )
    if count != 1:
        raise RuntimeError("Could not replace the runbook CLUSTER_ID declaration")
    config = re.sub(
        r'(?m)^FRESH_MIGRATION\s*=\s*(?:True|False)\s*$',
        "FRESH_MIGRATION = True",
        config,
    )
    config = re.sub(r'(?m)^START_TASK\s*=.*$', 'START_TASK = ""', config)
    config = re.sub(r'(?m)^ONLY_TASKS\s*=.*$', 'ONLY_TASKS = ""', config)
    config = re.sub(
        r'(?m)^\s*["\']scoring_timestamp["\']\s*:\s*[^\n]+\n?', "", config
    )
    if "AIDP_BASE =" not in config:
        config = config.replace(
            f'LAKE_OCID = "{LAKE}"',
            'AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"\n'
            f'LAKE_OCID = "{LAKE}"',
            1,
        )
    library_block = "REQUIRED_VALIDATION_LIBRARIES = " + json.dumps(
        REQUIRED_LIBRARIES, indent=4
    )
    config = config.replace(
        'VALIDATION_CLUSTER_ID = ""',
        'VALIDATION_CLUSTER_ID = ""\n' + library_block,
        1,
    )
    config = config.replace(
        'print("Cluster        :", CLUSTER_ID)',
        'print("Control cluster:", CONTROL_CLUSTER_ID)\n'
        'print("Target cluster :", TARGET_CLUSTER_NAME, "(resolved after Step 3)")',
    )
    anchor = "\n\nload_exported_job(required=False)"
    if anchor not in config:
        raise RuntimeError("Could not locate runbook configuration initialization anchor")
    config = config.replace(anchor, "\n\n" + resolver_source() + anchor, 1)
    set_source(updated["cells"][config_index], config)

    preflight_index, preflight_cell = find_cell(updated, "Step 1 - cluster preflight")
    preflight = source_text(preflight_cell).replace("CLUSTER_ID", "CONTROL_CLUSTER_ID")
    helper_path = 'f"{SCRIPTS}/prepare_validation_cluster.py",'
    if helper_path not in preflight:
        preflight = preflight.replace(
            'f"{SCRIPTS}/job_migrate_from_workflow.py",',
            'f"{SCRIPTS}/job_migrate_from_workflow.py",\n'
            '    f"{SCRIPTS}/prepare_validation_cluster.py",',
            1,
        )
    set_source(updated["cells"][preflight_index], preflight)

    dag_index, dag_cell = find_cell(updated, "dag_args =")
    dag = source_text(dag_cell).replace("CLUSTER_ID", "CONTROL_CLUSTER_ID").rstrip() + (
        "\n\nVALIDATION_CLUSTER_ID = resolve_validation_cluster_id()\n"
        "print(\"Resolved target validation cluster:\", VALIDATION_CLUSTER_ID)"
    )
    set_source(updated["cells"][dag_index], dag)

    data_index, data_cell = find_cell(updated, "data_args =")
    data = source_text(data_cell).replace("CLUSTER_ID", "VALIDATION_CLUSTER_ID")
    if "resolve_validation_cluster_id()" not in data:
        data = "VALIDATION_CLUSTER_ID = resolve_validation_cluster_id()\n" + data
    set_source(updated["cells"][data_index], data)

    migration_index, migration_cell = find_cell(updated, "migration_args =")
    migration = source_text(migration_cell)
    migration = migration.replace(
        "migration_args = [",
        '''VALIDATION_CLUSTER_ID = resolve_validation_cluster_id()
library_gate_args = [
    f"{SCRIPTS}/prepare_validation_cluster.py",
    "--cluster", VALIDATION_CLUSTER_ID,
    "--aidp-base", AIDP_BASE,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
    "--oci-config-path", OCI_CONFIG,
]
for required_library in REQUIRED_VALIDATION_LIBRARIES:
    library_gate_args += ["--library", required_library]
run_command(library_gate_args, "Step 5a - prepare exported validation cluster")

migration_args = [''',
        1,
    )
    migration = migration.replace('"--cluster", CLUSTER_ID,', '"--cluster", VALIDATION_CLUSTER_ID,')
    set_source(updated["cells"][migration_index], migration)

    summary_index, summary_cell = find_cell(updated, "Migration summary")
    summary = source_text(summary_cell)
    if "Validation cluster" not in summary:
        summary = summary.replace(
            'print("Databricks job       :", DBX_JOB_ID)',
            'print("Databricks job       :", DBX_JOB_ID)\n'
            'print("Control cluster      :", CONTROL_CLUSTER_ID)\n'
            'print("Validation cluster   :", VALIDATION_CLUSTER_ID or "(not resolved)")',
            1,
        )
    set_source(updated["cells"][summary_index], summary)

    for cell in updated.get("cells", []):
        if cell.get("cell_type") == "code":
            cell["execution_count"] = None
            cell["outputs"] = []

    all_source = "\n".join(source_text(cell) for cell in updated.get("cells", []))
    required_markers = (
        'CONTROL_CLUSTER_ID = "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb"',
        'TARGET_CLUSTER_NAME = "ai_tool_scoring"',
        "resolve_validation_cluster_id()",
        "prepare_validation_cluster.py",
        "FRESH_MIGRATION = True",
        'START_TASK = ""',
        'ONLY_TASKS = ""',
        "export_args =",
        "dag_args =",
        "data_args =",
    )
    missing = [marker for marker in required_markers if marker not in all_source]
    if missing:
        raise RuntimeError(f"Configured runbook is missing required markers: {missing}")
    if '"scoring_timestamp"' in config:
        raise RuntimeError("Fixed scoring_timestamp override remains in configuration")
    if "DISABLED for managed BSRISK resume job: Step" in all_source:
        raise RuntimeError("A required runbook step remains disabled")
    return updated, {
        "config_cell": config_index + 1,
        "preflight_cell": preflight_index + 1,
        "restored_steps": restored,
        "dag_cell": dag_index + 1,
        "data_cell": data_index + 1,
        "migration_cell": migration_index + 1,
        "summary_cell": summary_index + 1,
    }


def find_job(session: requests.Session) -> dict:
    page = None
    while True:
        response = session.get(
            f"{API}/jobs", params={"page": page} if page else None, timeout=60
        )
        response.raise_for_status()
        for item in response.json().get("items", []) or []:
            if item.get("name") == JOB_NAME:
                detail = session.get(f"{API}/jobs/{item['key']}", timeout=60)
                detail.raise_for_status()
                return detail.json()
        page = response.headers.get("opc-next-page")
        if not page:
            raise RuntimeError(f"Runbook job not found: {JOB_NAME}")


def update_job(session: requests.Session, job: dict) -> dict:
    task = job["tasks"][0]
    payload = {
        "name": JOB_NAME,
        "path": "/Workspace/testing/param",
        "description": (
            "Fresh BSRISK migration control job. Export creates/reuses "
            "ai_tool_scoring; the runbook then resolves and prepares that "
            "cluster before Pass-2 validation."
        ),
        "maxConcurrentRuns": 1,
        "tasks": [{
            "type": "NOTEBOOK_TASK",
            "taskKey": "Fresh_BSRISK_Migration",
            "notebookPath": RUNBOOK,
            "dependsOn": [],
            "runIf": "ALL_SUCCESS",
            "maxRetries": 0,
            "minRetryIntervalMillis": 20,
            "isRetryOnTimeout": False,
            # The runbook must exist before the exported scoring cluster does.
            "cluster": {"clusterKey": CONTROL_CLUSTER},
            "parameters": task.get("parameters") or [],
            "timeoutSeconds": 36000,
        }],
    }
    response = session.put(f"{API}/jobs/{job['key']}", json=payload, timeout=60)
    if response.status_code not in {200, 201, 202}:
        raise RuntimeError(f"Job update failed HTTP {response.status_code}: {response.text[:800]}")
    verified = session.get(f"{API}/jobs/{job['key']}", timeout=60)
    verified.raise_for_status()
    return verified.json()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--finalize-existing", action="store_true")
    args = parser.parse_args()
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    current = download_notebook(session, RUNBOOK)

    if args.finalize_existing:
        verification = verify_configured_notebook(current)
        existing_job = find_job(session)
        verified_job = update_job(session, existing_job)
        task = verified_job["tasks"][0]
        print(json.dumps({
            "runbook": RUNBOOK,
            "runbook_verification": verification,
            "job_key": verified_job.get("key"),
            "job_task": task.get("taskKey"),
            "job_control_cluster": (task.get("cluster") or {}).get("clusterKey"),
            "target_cluster_name": TARGET_CLUSTER_NAME,
            "target_cluster_resolution": "dynamic after export/DAG",
            "exported_notebooks_modified": False,
        }, indent=2))
        return

    template = download_notebook(session, TEMPLATE)
    updated, summary = configure_notebook(current, template)

    if args.dry_run:
        existing_job = find_job(session)
        print(json.dumps({
            "runbook": RUNBOOK,
            "current_sha256": digest(current),
            "proposed_sha256": digest(updated),
            "job_key": existing_job.get("key"),
            "proposed_job_control_cluster": CONTROL_CLUSTER,
            "target_cluster_name": TARGET_CLUSTER_NAME,
            "target_cluster_resolution": "dynamic after export/DAG",
            "required_validation_libraries": REQUIRED_LIBRARIES,
            "exported_notebooks_modified": False,
            **summary,
        }, indent=2))
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_dynamic_cluster_{stamp}.ipynb")
    upload_notebook(session, backup, current)
    if digest(download_notebook(session, backup)) != digest(current):
        raise RuntimeError("Runbook backup verification failed")

    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Configured runbook read-back verification failed")

    existing_job = find_job(session)
    verified_job = update_job(session, existing_job)
    task = verified_job["tasks"][0]
    if (task.get("cluster") or {}).get("clusterKey") != CONTROL_CLUSTER:
        raise RuntimeError("Runbook job control-cluster verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "runbook_sha256": digest(verified),
        "job_key": verified_job.get("key"),
        "job_task": task.get("taskKey"),
        "job_control_cluster": (task.get("cluster") or {}).get("clusterKey"),
        "target_cluster_name": TARGET_CLUSTER_NAME,
        "target_cluster_resolution": "dynamic after export/DAG",
        "required_validation_libraries": REQUIRED_LIBRARIES,
        "exported_notebooks_modified": False,
        **summary,
    }, indent=2))


if __name__ == "__main__":
    main()
