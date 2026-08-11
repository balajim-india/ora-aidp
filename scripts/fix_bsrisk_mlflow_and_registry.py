"""Repair BSRISK Scoring MLflow cells and restore its migration registry."""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, LAKE, WORKSPACE, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
OUTPUT_ROOT = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job"
REGISTRY_PATH = f"{OUTPUT_ROOT}/migration_registry.json"
SOURCE_PATH = (
    "/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/"
    "BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
)
MIGRATED_PATH = (
    f"{OUTPUT_ROOT}/notebooks/Users/vaibhav.tripathi@navi.com/"
    "BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
)
OLD_RUN_ID = "064d001a474f442790645f18fb2d1ec8"
OCI_EXPERIMENT_NAME = "Users_viraj.vikas@navi.com_DREAM_Pipeline_BSRISKV2_RETRAIN"
OCI_EXPERIMENT_ID = "36"
REQUIRED_ARTIFACT = "model_files/model_folder_path.csv"


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, source: str) -> None:
    cell["source"] = source.rstrip() + "\n"
    cell["execution_count"] = None
    cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def content_url(path: str) -> str:
    relative = path.removeprefix("/Workspace/").lstrip("/")
    return f"{API}/notebook/api/contents/{quote(relative, safe='')}"


def get_text_file(session: requests.Session, path: str) -> str:
    response = session.get(
        content_url(path), params={"type": "file", "format": "text", "content": 1}, timeout=60
    )
    response.raise_for_status()
    return str(response.json().get("content") or "")


def put_text_file(session: requests.Session, path: str, text: str) -> None:
    response = session.put(
        content_url(path),
        json={"type": "file", "format": "text", "content": text},
        timeout=120,
    )
    if response.status_code not in {200, 201}:
        raise RuntimeError(f"put file failed HTTP {response.status_code}: {response.text[:800]}")


def list_output_files(session: requests.Session) -> list[dict]:
    response = session.get(
        f"{API}/objects", params={"path": OUTPUT_ROOT}, timeout=60
    )
    response.raise_for_status()
    return response.json().get("items") or []


def decode_concatenated_json(text: str) -> list[dict]:
    decoder = json.JSONDecoder()
    pos = 0
    objects = []
    while pos < len(text):
        while pos < len(text) and text[pos].isspace():
            pos += 1
        if pos >= len(text):
            break
        value, end = decoder.raw_decode(text, pos)
        if not isinstance(value, dict):
            raise RuntimeError(f"Registry object at offset {pos} is not a dictionary")
        objects.append(value)
        pos = end
    return objects


def find_quarantine(session: requests.Session) -> tuple[str, list[dict]]:
    candidates = []
    listed = list_output_files(session)
    listed_paths = []
    for item in listed:
        path = item.get("path") or item.get("name") or ""
        listed_paths.append(path)
        if not path.startswith("/"):
            path = f"{OUTPUT_ROOT}/{path.rsplit('/', 1)[-1]}"
        if "/migration_registry.json.corrupt." in path:
            candidates.append((str(item.get("last_modified") or item.get("lastModified") or ""), path))
    if not candidates:
        # The FUSE rename used by job_migrate may create a directly readable
        # file that /objects does not list. The log shows the rename at
        # 2026-08-03 16:20:33 UTC, corresponding to this narrow epoch window.
        for epoch in range(1785774028, 1785774040):
            probe = f"{REGISTRY_PATH}.corrupt.{epoch}"
            try:
                objects = decode_concatenated_json(get_text_file(session, probe))
            except Exception:
                continue
            return probe, objects
        raise RuntimeError(
            "No quarantined migration_registry.json.corrupt.* file found in listing "
            f"or timestamp probe; listed={listed_paths}"
        )
    candidates.sort()
    path = candidates[-1][1]
    return path, decode_concatenated_json(get_text_file(session, path))


def merged_registry(session: requests.Session) -> tuple[dict, dict]:
    current = json.loads(get_text_file(session, REGISTRY_PATH))
    try:
        quarantine_path, objects = find_quarantine(session)
    except RuntimeError as exc:
        return current, {
            "quarantine_path": None,
            "quarantine_recovered": False,
            "warning": str(exc),
            "concatenated_objects": 0,
            "quarantine_entries": 0,
            "current_entries": len(current),
            "merged_entries": len(current),
        }
    merged = {}
    for obj in objects:
        merged.update(obj)
    merged.update(current)
    return merged, {
        "quarantine_path": quarantine_path,
        "quarantine_recovered": True,
        "concatenated_objects": len(objects),
        "quarantine_entries": sum(len(obj) for obj in objects),
        "current_entries": len(current),
        "merged_entries": len(merged),
    }


def mlflow_cell_sources(notebook: dict) -> tuple[int, int]:
    run_cell = artifact_cell = None
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if OLD_RUN_ID in source and "mlflow.get_run" in source:
            run_cell = index
        if "download_artifacts" in source and "model_folder_path.csv" in source:
            artifact_cell = index
    if run_cell is None or artifact_cell is None:
        raise RuntimeError(
            f"Could not locate MLflow cells: run_cell={run_cell}, artifact_cell={artifact_cell}"
        )
    return run_cell, artifact_cell


def patched_notebook(notebook: dict) -> tuple[dict, dict]:
    updated = copy.deepcopy(notebook)
    run_cell, artifact_cell = mlflow_cell_sources(updated)
    run_source = f'''# Oracle tool modification: map the Databricks MLflow experiment to the migrated OCI experiment.
import mlflow
from mlflow.tracking import MlflowClient

client = MlflowClient()
experiment = mlflow.get_experiment_by_name("{OCI_EXPERIMENT_NAME}")
if experiment is None:
    experiment = client.get_experiment("{OCI_EXPERIMENT_ID}")
if experiment is None:
    raise ValueError("OCI MLflow experiment {OCI_EXPERIMENT_ID} ({OCI_EXPERIMENT_NAME}) was not found")

# Select the newest run that actually contains the required model artifact.
run_id = None
runs = mlflow.search_runs(
    experiment_ids=[experiment.experiment_id],
    order_by=["start_time DESC"],
)
for candidate_run_id in runs.get("run_id", []):
    artifact = next(
        (item for item in client.list_artifacts(candidate_run_id, "model_files")
         if item.path == "{REQUIRED_ARTIFACT}"),
        None,
    )
    if artifact is not None:
        run_id = candidate_run_id
        break
if run_id is None:
    raise ValueError(
        f"No run in OCI MLflow experiment {{experiment.experiment_id}} contains {REQUIRED_ARTIFACT}"
    )
mlflow_run = mlflow.get_run(run_id)
print(f"Using OCI MLflow experiment={{experiment.experiment_id}} run_id={{run_id}}")'''
    artifact_source = '''# Oracle tool modification: download from the dynamically resolved OCI MLflow run.
model_folder_path = client.download_artifacts(
    run_id,
    path="model_files/model_folder_path.csv",
    dst_path="/Workspace/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring Job/artifacts",
)'''
    set_source(updated["cells"][run_cell], run_source)
    set_source(updated["cells"][artifact_cell], artifact_source)
    return updated, {"run_cell": run_cell, "artifact_cell": artifact_cell}


def replay_risks(notebook: dict, start_cell: int) -> list[dict]:
    patterns = {
        "append_write": r"(?i)(?:mode\s*\(\s*['\"]append|write_mode\s*=\s*['\"]append)",
        "external_http": r"(?i)requests\.(?:post|put|patch|delete)\s*\(",
        "destructive_sql": (
            r"(?im)(?:spark\.sql\([^\n]*['\"]\s*(?:drop|truncate|delete\s+from)\b|"
            r"^\s*(?:drop\s+(?:table|view)|truncate\s+table|delete\s+from)\b)"
        ),
    }
    risks = []
    for index, cell in enumerate(notebook.get("cells", [])[start_cell:], start=start_cell):
        source = source_text(cell)
        for kind, pattern in patterns.items():
            if re.search(pattern, source):
                risks.append({"cell": index, "kind": kind, "first": source.strip().splitlines()[0][:160]})
    return risks


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    source = download_notebook(session, SOURCE_PATH)
    migrated = download_notebook(session, MIGRATED_PATH)
    patched, cells = patched_notebook(source)
    registry, registry_summary = merged_registry(session)
    risks = replay_risks(source, cells["run_cell"])

    summary = {
        "source_path": SOURCE_PATH,
        "migrated_path": MIGRATED_PATH,
        "source_cells": len(source.get("cells", [])),
        "migrated_cells": len(migrated.get("cells", [])),
        "patched_cells": cells,
        "replay_risks": risks,
        "registry": registry_summary,
        "restored_statuses": {
            status: sum(1 for entry in registry.values() if entry.get("status") == status)
            for status in sorted({entry.get("status") for entry in registry.values()})
        },
        "apply": False,
    }
    if not args.apply:
        print(json.dumps(summary, indent=2))
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    source_backup = SOURCE_PATH.replace(".ipynb", f".before_mlflow_fix_{stamp}.ipynb")
    migrated_backup = MIGRATED_PATH.replace(".ipynb", f".before_mlflow_fix_{stamp}.ipynb")
    registry_backup = REGISTRY_PATH + f".before_mlflow_fix_{stamp}"
    upload_notebook(session, source_backup, source)
    upload_notebook(session, migrated_backup, migrated)
    put_text_file(session, registry_backup, json.dumps(registry, indent=2) + "\n")

    upload_notebook(session, SOURCE_PATH, patched)
    verified = download_notebook(session, SOURCE_PATH)
    verified_cells = mlflow_cell_sources(verified) if OLD_RUN_ID in json.dumps(verified) else cells.values()
    if OLD_RUN_ID in json.dumps(verified):
        raise RuntimeError(f"Old MLflow run ID remains after upload: {verified_cells}")

    # Remove Scoring from the restored registry so --skip-migrated reprocesses
    # only this task. All dependency entries remain available for cache skips.
    registry.pop(SOURCE_PATH, None)
    put_text_file(session, REGISTRY_PATH, json.dumps(registry, indent=2) + "\n")

    delete_response = session.delete(content_url(MIGRATED_PATH), timeout=60)
    if delete_response.status_code not in {200, 202, 204, 404}:
        raise RuntimeError(
            f"Delete stale migrated Scoring notebook failed HTTP {delete_response.status_code}: "
            f"{delete_response.text[:500]}"
        )

    summary.update({
        "apply": True,
        "source_backup": source_backup,
        "migrated_backup": migrated_backup,
        "registry_backup": registry_backup,
        "registry_entries_ready_for_resume": len(registry),
        "stale_migrated_notebook_delete_http": delete_response.status_code,
    })
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
