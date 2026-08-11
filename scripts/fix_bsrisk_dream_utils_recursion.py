"""Stop the wedged BSRISK migration and patch dream_utils' recursive installer.

The script is deliberately narrow: it validates the exact offending cell,
backs up both source and migrated notebooks, deletes only the two busy BSRISK
migration sessions, applies the patch, and verifies the uploaded notebooks.
"""

from __future__ import annotations

import argparse
import copy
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


API = (
    "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831/"
    f"dataLakes/{LAKE}/workspaces/{WORKSPACE}"
)
OUTPUT_ROOT = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job"
REGISTRY_PATH = f"{OUTPUT_ROOT}/migration_registry.json"
MANIFEST_PATH = "/Workspace/testing/param/AI_TOOL/reports/dbx_job_908233304254603_manifest.json"
SOURCE_PATH = "/Workspace/Users/vaibhav.tripathi@navi.com/dream_pipeline/src/scripts/00_dream_utils.ipynb"
RUNBOOK_SESSION = "MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
WORKER_SESSION_PREFIX = "aidp_mig_ai_tool_BSRISK_Scoring_Job_"


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def download_file(session: requests.Session, path: str) -> bytes:
    response = session.post(
        f"{API}/actions/downloadFileMeta",
        headers={"Content-Type": "application/json", "path": path, "type": "FILE"},
        data="",
        timeout=60,
    )
    response.raise_for_status()
    par_url = response.json().get("parUrl")
    if not par_url:
        raise RuntimeError(f"No download URL returned for {path}")
    content = requests.get(par_url, timeout=120)
    content.raise_for_status()
    return content.content


def migrated_path(session: requests.Session) -> str:
    registry = json.loads(download_file(session, REGISTRY_PATH))
    entry = registry.get(SOURCE_PATH)
    if not entry or not entry.get("migrated_path"):
        raise RuntimeError(f"Registry has no migrated path for {SOURCE_PATH}")
    return str(entry["migrated_path"])


def patch_notebook(notebook: dict) -> tuple[dict, int]:
    patched = copy.deepcopy(notebook)
    changed = 0
    inner_call = re.compile(r"(?m)^(?P<indent>[ \t]+)import_libraries\(\)\s*$")
    replacement = (
        "\\g<indent># Oracle tool modification: cluster libraries are managed externally; "
        "do not recursively retry missing optional imports\n"
        "\\g<indent>print(\"Optional cluster libraries unavailable; continuing without "
        "recursive install retry\")\n"
        "\\g<indent>return False"
    )

    for cell in patched.get("cells", []):
        source = source_text(cell)
        if "def import_libraries" not in source:
            continue
        updated, count = inner_call.subn(replacement, source)
        if count == 0 and (
            "recursive retry" in source
            and "except ImportError" in source
            and "subprocess.check_" not in source
        ):
            # The migrator may already have persisted its safe repair while the
            # live kernel remains wedged on the older in-memory cell.
            continue
        if count != 1:
            raise RuntimeError(
                "Expected exactly one indented recursive import_libraries() call "
                f"in the target cell; found {count}; source={source[:2500]!r}"
            )
        cell["source"] = updated
        cell["execution_count"] = None
        cell["outputs"] = []
        changed += 1

    candidates = [
        source_text(cell) for cell in patched.get("cells", [])
        if "def import_libraries" in source_text(cell)
    ]
    if len(candidates) != 1:
        raise RuntimeError(f"Expected exactly one import_libraries cell; found {len(candidates)}")
    return patched, changed


def backup_path(path: str, stamp: str) -> str:
    stem = path[:-6] if path.endswith(".ipynb") else path
    return f"{stem}.before_recursion_fix_{stamp}.ipynb"


def stop_busy_sessions(session: requests.Session) -> list[dict]:
    response = session.get(f"{API}/notebook/api/sessions", timeout=60)
    response.raise_for_status()
    stopped = []
    for item in response.json().get("items", []):
        name = item.get("name") or ""
        if name != RUNBOOK_SESSION and not name.startswith(WORKER_SESSION_PREFIX):
            continue
        session_id = item.get("id")
        if not session_id:
            continue
        deleted = session.delete(
            f"{API}/notebook/api/sessions/{session_id}", timeout=60
        )
        if deleted.status_code not in {200, 202, 204, 404}:
            raise RuntimeError(
                f"Failed to stop {name} ({session_id}): "
                f"HTTP {deleted.status_code}: {deleted.text[:500]}"
            )
        stopped.append({"name": name, "session_id": session_id, "http": deleted.status_code})
    return stopped


def verify_notebook(session: requests.Session, path: str) -> None:
    notebook = download_notebook(session, path)
    candidates = [
        source_text(cell)
        for cell in notebook.get("cells", [])
        if "def import_libraries" in source_text(cell)
    ]
    if len(candidates) != 1:
        raise RuntimeError(f"Verification found {len(candidates)} target cells in {path}")
    if re.search(r"(?m)^[ \t]+import_libraries\(\)\s*$", candidates[0]):
        raise RuntimeError(f"Recursive call still present after upload: {path}")
    if "do not recursively retry" not in candidates[0] and "recursive retry" not in candidates[0]:
        raise RuntimeError(f"Fix marker missing after upload: {path}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--save-manifest", type=Path)
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    if args.save_manifest:
        content = download_file(session, MANIFEST_PATH)
        args.save_manifest.parent.mkdir(parents=True, exist_ok=True)
        args.save_manifest.write_bytes(content)
        print(json.dumps({"manifest_saved": str(args.save_manifest), "bytes": len(content)}))
        return
    target_path = migrated_path(session)
    paths = [SOURCE_PATH, target_path]
    notebooks = {path: download_notebook(session, path) for path in paths}
    patch_results = {path: patch_notebook(notebook) for path, notebook in notebooks.items()}
    patched = {path: result[0] for path, result in patch_results.items()}
    changed = {path: result[1] for path, result in patch_results.items()}

    if not args.apply:
        print(json.dumps({"validated": paths, "changed_cells": changed, "apply": False}, indent=2))
        return

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backups = {}
    for path, notebook in notebooks.items():
        destination = backup_path(path, stamp)
        upload_notebook(session, destination, notebook)
        backups[path] = destination

    stopped = stop_busy_sessions(session)
    for path, notebook in patched.items():
        upload_notebook(session, path, notebook)
        verify_notebook(session, path)

    print(json.dumps({
        "patched": paths,
        "backups": backups,
        "stopped_sessions": stopped,
        "changed_cells": changed,
        "fix": "removed recursive import_libraries retry after stripped pip install",
    }, indent=2))


if __name__ == "__main__":
    main()
