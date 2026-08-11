import json
import hashlib
import sys
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parents[1]
CODEX_ROOT = ROOT.parent
sys.path[:0] = [str(ROOT), str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from scripts.create_bsrisk_runbook_job import API, CONFIG, OciSigner
from create_latest_migration_runbook import download_notebook


session = requests.Session()
session.auth = OciSigner(CONFIG)
roots = [
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job",
    "ai_tool_migrated/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job",
    "workflow/users",
]


def list_objects(path):
    response = session.get(
        f"{API}/objects", params={"path": path}, timeout=60
    )
    return {
        "http": response.status_code,
        "items": (response.json().get("items", []) if response.ok else []),
        "error": (None if response.ok else response.text[:1000]),
    }


listing = {path: list_objects(path) for path in roots}

target_items = listing[roots[0]]["items"]
notebook_paths = [
    "/Workspace/" + item["path"]
    for item in target_items
    if item.get("type") == "NOTEBOOK"
    and item.get("displayName", "").startswith("bsrisk_scoring")
]


def source_text(cell):
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def output_text(cell):
    parts = []
    for output in cell.get("outputs", []) or []:
        text = output.get("text", "")
        if isinstance(text, list):
            text = "".join(text)
        if text:
            parts.append(str(text))
        data = output.get("data", {}) or {}
        plain = data.get("text/plain", "")
        if isinstance(plain, list):
            plain = "".join(plain)
        if plain:
            parts.append(str(plain))
        if output.get("ename") or output.get("evalue"):
            parts.append(f"{output.get('ename', '')}: {output.get('evalue', '')}")
    return "\n".join(parts)


comparisons = []
for path in notebook_paths:
    notebook = download_notebook(session, path)
    matching = []
    executed = 0
    output_cells = 0
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if cell.get("execution_count") is not None:
            executed += 1
        if cell.get("outputs"):
            output_cells += 1
        if "bs_fl = get_fl_table" in source or "get_spade_fl_version" in source:
            rendered = output_text(cell)
            matching.append({
                "cell": index,
                "execution_count": cell.get("execution_count"),
                "source": source,
                "output": rendered[-3000:],
            })
    run_cells = []
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if "%run" in source or "notebook.run" in source:
            run_cells.append({"cell": index, "source": source})
    all_source = "\n\n".join(source_text(cell) for cell in notebook.get("cells", []))
    comparisons.append({
        "path": path,
        "source_sha256": hashlib.sha256(all_source.encode()).hexdigest(),
        "total_cells": len(notebook.get("cells", [])),
        "executed_cells": executed,
        "output_cells": output_cells,
        "run_cells": run_cells,
        "matching_cells": matching,
    })

dep_dirs = {}
for dep_root in [
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/kartikeya.agarwal@navi.com",
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/kartikeya.agarwal@navi.com/auto_fl_table_generation",
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/dream_pipeline/src/scripts",
    "ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/deps",
]:
    dep_dirs[dep_root] = list_objects(dep_root)

by_path = {item["path"]: item for item in comparisons}
candidate_path = next(path for path in notebook_paths if "before_fresh_conversion" in path)
current_path = next(path for path in notebook_paths if path.endswith("/bsrisk_scoring.ipynb"))
candidate_nb = download_notebook(session, candidate_path)
current_nb = download_notebook(session, current_path)
cell_diffs = []
max_cells = max(len(candidate_nb.get("cells", [])), len(current_nb.get("cells", [])))
for index in range(max_cells):
    old = source_text(candidate_nb["cells"][index]) if index < len(candidate_nb["cells"]) else "<missing>"
    new = source_text(current_nb["cells"][index]) if index < len(current_nb["cells"]) else "<missing>"
    if old != new:
        cell_diffs.append({"cell": index, "backup": old[:1200], "current": new[:1200]})

dependency_notebooks = []
for item in dep_dirs["ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/kartikeya.agarwal@navi.com/auto_fl_table_generation"]["items"]:
    if item.get("type") != "NOTEBOOK" or not item.get("displayName", "").startswith("read_fl_tables"):
        continue
    path = "/Workspace/" + item["path"]
    notebook = download_notebook(session, path)
    selected = []
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if "def get_fl_table" in source or "def get_spade_fl_version" in source:
            selected.append({"cell": index, "source": source[:8000]})
    dependency_notebooks.append({"path": path, "cells": len(notebook.get("cells", [])), "selected": selected})

dream_path = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/dream_pipeline/src/scripts/00_dream_utils.ipynb"
dream_nb = download_notebook(session, dream_path)
dream_runs = [
    {"cell": index, "source": source_text(cell)}
    for index, cell in enumerate(dream_nb.get("cells", []))
    if "%run" in source_text(cell) or "read_fl_tables" in source_text(cell)
]

print(json.dumps({
    "comparisons": comparisons,
    "candidate_vs_current_cell_diffs": cell_diffs,
    "read_fl_table_versions": dependency_notebooks,
    "dream_dependency_cells": dream_runs,
    "dependency_dirs": dep_dirs,
}, indent=2, default=str))
