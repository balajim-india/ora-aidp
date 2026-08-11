import ast
import hashlib
import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
CODEX_ROOT = ROOT.parent
sys.path[:0] = [str(ROOT), str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from scripts.create_bsrisk_runbook_job import CONFIG, OciSigner
from create_latest_migration_runbook import download_notebook

BASE = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/"
PATHS = [
    BASE + "read_fl_tables.before_boto3_reconversion_20260804T150655Z.ipynb",
    BASE + "read_fl_tables.before_dependency_reload_20260804T075901Z.ipynb",
    BASE + "read_fl_tables.ipynb",
]
INIT = "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/init_util.ipynb"


def source_text(cell):
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def functions(notebook):
    found = {}
    for cell_index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        try:
            tree = ast.parse(source)
        except SyntaxError:
            continue
        lines = source.splitlines()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in {
                "read_data_from_s3", "get_spade_fl_version", "get_fl_table"
            }:
                text = "\n".join(lines[node.lineno - 1:node.end_lineno])
                found[node.name] = {
                    "cell": cell_index,
                    "sha256": hashlib.sha256(text.encode()).hexdigest(),
                    "source": text,
                }
    return found


session = requests.Session()
session.auth = OciSigner(CONFIG)
versions = []
for path in PATHS:
    notebook = download_notebook(session, path)
    versions.append({"path": path, "functions": functions(notebook)})

init_nb = download_notebook(session, INIT)
init_refs = [
    {"cell": index, "source": source_text(cell)}
    for index, cell in enumerate(init_nb.get("cells", []))
    if "%run" in source_text(cell) or "read_fl_tables" in source_text(cell)
]

print(json.dumps({"versions": versions, "init_refs": init_refs}, indent=2))
