"""Clone the DSPROXY migration runbook for the BSRISK Databricks job.

The source notebook is never modified. The target is uploaded only after the
job configuration has been changed and validated locally.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import re
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
HELPERS = CODEX_ROOT / "aidp-helpers"
sys.path.insert(0, str(HELPERS))
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import (  # noqa: E402
    download_notebook,
    upload_notebook,
)


SOURCE = "/Workspace/testing/param/MIGRATION_RUNBOOK_Dsproxy_O1_FL.ipynb"
TARGET = "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb"
JOB_ID = "908233304254603"
LOCAL_COPY = Path(__file__).resolve().parents[1] / "reports" / TARGET.rsplit("/", 1)[-1]


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, value: str) -> None:
    cell["source"] = value
    if cell.get("cell_type") == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    metadata = cell.setdefault("metadata", {})
    for key in ("execution", "command_metadata", "result_type", "is_cancelled"):
        metadata.pop(key, None)


def digest(notebook: dict) -> str:
    payload = json.dumps(notebook, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def semantic_digest(notebook: dict) -> str:
    """Hash executable notebook content while ignoring server-owned metadata."""
    cells = [
        {
            "cell_type": cell.get("cell_type"),
            "source": source_text(cell).replace("\r\n", "\n"),
        }
        for cell in notebook.get("cells", [])
    ]
    payload = json.dumps(cells, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def configured_clone(source: dict) -> tuple[dict, list[str]]:
    notebook = copy.deepcopy(source)
    replacements: list[str] = []

    # Runbooks have evolved over time, so recognize the supported job selectors
    # by name rather than assuming a fixed cell index.
    assignment_patterns = (
        (r"(?m)^(\s*DBX_JOB_ID\s*=\s*)(?:[\"']?)[0-9]+(?:[\"']?)(\s*(?:#.*)?)$", "DBX_JOB_ID"),
        (r"(?m)^(\s*DATABRICKS_JOB_ID\s*=\s*)(?:[\"']?)[0-9]+(?:[\"']?)(\s*(?:#.*)?)$", "DATABRICKS_JOB_ID"),
        (r"(?m)^(\s*JOB_ID\s*=\s*)(?:[\"']?)[0-9]+(?:[\"']?)(\s*(?:#.*)?)$", "JOB_ID"),
    )
    name_patterns = (
        (r'(?m)^(\s*JOB_NAME\s*=\s*)[\"\'][^\"\']*[\"\'](\s*(?:#.*)?)$', "JOB_NAME"),
        (r'(?m)^(\s*WORKFLOW_NAME\s*=\s*)[\"\'][^\"\']*[\"\'](\s*(?:#.*)?)$', "WORKFLOW_NAME"),
    )

    for index, cell in enumerate(notebook.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        text = source_text(cell)
        updated = text
        for pattern, label in assignment_patterns:
            updated, count = re.subn(pattern, rf'\g<1>"{JOB_ID}"\g<2>', updated)
            if count:
                replacements.extend([f"cell {index}: {label}"] * count)
        for pattern, label in name_patterns:
            updated, count = re.subn(pattern, rf'\g<1>"BSRISK_Scoring_Job"\g<2>', updated)
            if count:
                replacements.extend([f"cell {index}: {label}"] * count)
        if updated != text:
            set_source(cell, updated)

    if not any(item.endswith(("DBX_JOB_ID", "DATABRICKS_JOB_ID", "JOB_ID")) for item in replacements):
        candidates = []
        for index, cell in enumerate(notebook.get("cells", [])):
            text = source_text(cell)
            if "job" in text.lower() and re.search(r"\d{12,}", text):
                candidates.append(f"cell {index}: {text[:300]!r}")
        detail = "\n".join(candidates[:10]) or "No long numeric job IDs were found."
        raise RuntimeError(f"No supported job ID assignment was found. Candidates:\n{detail}")

    joined = "\n".join(source_text(cell) for cell in notebook.get("cells", []))
    if JOB_ID not in joined:
        raise RuntimeError("Target job ID is absent after modification")
    return notebook, replacements


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--inspect", action="store_true", help="Download and report without uploading")
    parser.add_argument("--verify-only", action="store_true", help="Verify the existing target without uploading")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    source = download_notebook(session, SOURCE)
    clone, replacements = configured_clone(source)

    print(f"SOURCE={SOURCE}")
    print(f"TARGET={TARGET}")
    print(f"JOB_ID={JOB_ID}")
    print("REPLACEMENTS=" + json.dumps(replacements))
    if args.inspect:
        print("INSPECT_ONLY=True")
        return

    if args.verify_only:
        verified = download_notebook(session, TARGET)
        if semantic_digest(verified) != semantic_digest(clone):
            raise RuntimeError("Target notebook cell content verification failed")
        print(f"SEMANTIC_SHA256={semantic_digest(verified)}")
        print("VERIFIED=True")
        print("EXECUTED=False")
        return

    LOCAL_COPY.parent.mkdir(parents=True, exist_ok=True)
    LOCAL_COPY.write_text(json.dumps(clone, indent=2), encoding="utf-8")
    upload_notebook(session, TARGET, clone)
    verified = download_notebook(session, TARGET)
    if semantic_digest(verified) != semantic_digest(clone):
        raise RuntimeError("Target notebook cell content verification failed")

    print(f"LOCAL_COPY={LOCAL_COPY}")
    print(f"SHA256={digest(clone)}")
    print(f"SEMANTIC_SHA256={semantic_digest(clone)}")
    print("VERIFIED=True")
    print("EXECUTED=False")


if __name__ == "__main__":
    main()
