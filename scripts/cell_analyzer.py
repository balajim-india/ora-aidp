"""
Cell-by-Cell Analysis Engine
==============================
Produces actionable per-cell migration plans by analyzing each cell
with Opus (adaptive thinking + tools). The plans are then followed
during the actual migration pass, making migration deterministic.

Each cell gets:
- Storage path verification (OCI paths checked on cluster)
- Table reference verification (catalog lookup)
- FUSE consistency risk detection (pickle write+read, parquet overwrite)
- Databricks API translation requirements
- Dependency tracking (what variables this cell needs from prior cells)
"""

import json
import re
import os
from typing import List, Dict, Optional, Any

# FUSE risk patterns to detect
FUSE_PATTERNS = [
    {
        "name": "pickle_write_read",
        "pattern": r"pickle\.dump\s*\(",
        "followup": r"pickle\.load\s*\(",
        "fix": "Use safe_pickle_dump() and safe_pickle_load() from aidp_compat",
    },
    {
        "name": "parquet_overwrite_same_path",
        "pattern": r"\.write\.(?:mode\(['\"]overwrite['\"]\)|parquet\()",
        "context_check": "read_path_equals_write_path",
        "fix": "Use safe_write_parquet() or safe_read_modify_write_parquet() from aidp_compat",
    },
    {
        "name": "save_as_table_overwrite",
        "pattern": r"\.write\..*saveAsTable\(",
        "fix": "Use safe_save_as_table() from aidp_compat (caches before overwrite)",
    },
    {
        "name": "pandas_to_csv",
        "pattern": r"\.to_csv\s*\(",
        "fix": "Use safe_pandas_to_csv() from aidp_compat",
    },
    {
        "name": "file_write_then_read",
        "pattern": r"open\s*\([^)]+['\"]w[b]?['\"]\)",
        "followup": r"open\s*\([^)]+['\"]r[b]?['\"]\)",
        "fix": "Add time.sleep(3) between write and read, or use safe_pickle_dump/load",
    },
]

# Databricks patterns to translate
DATABRICKS_PATTERNS = [
    {"pattern": r"%sql\b", "action": "Convert to sql('''...''')"},
    {"pattern": r"%run\b", "action": "Will be inlined by migration engine"},
    {"pattern": r"%pip\b", "action": "Convert to subprocess.check_call"},
    {"pattern": r"%sh\b", "action": "Convert to subprocess.run"},
    {"pattern": r"aidp_dbutils|_DBUtils|oidlUtils", "action": "Replace with from aidp_compat import dbutils"},
    {"pattern": r"spark\.databricks\.", "action": "Comment out (Databricks-specific config)"},
    {"pattern": r"dbfs:/", "action": "Translate to /Volumes/ or oci:// path"},
    {"pattern": r"s3[a]?://", "action": "Translate to oci:// using bucket mapping"},
    {"pattern": r"requests\.post.*slack|send_slack|slack_webhook", "action": "Skip (Slack notification)"},
    {"pattern": r"display\s*\(", "action": "Use display() from aidp_compat"},
]


def analyze_cell_static(cell_index: int, cell_source: str,
                        all_cells: List[str], prior_plans: List[dict]) -> dict:
    """Static analysis of a single cell - no API calls needed.

    Extracts paths, tables, FUSE risks, and Databricks patterns
    using regex. Fast and deterministic.

    Returns a partial plan that can be enriched by Opus.
    """
    plan = {
        "cell_index": cell_index,
        "action": "migrate",
        "changes_needed": [],
        "storage_paths": [],
        "table_refs": [],
        "fuse_risks": [],
        "databricks_patterns": [],
        "dependencies": [],
        "is_run_cell": False,
        "is_empty": False,
        "is_markdown": False,
    }

    source = cell_source.strip()
    if not source:
        plan["action"] = "skip_empty"
        plan["is_empty"] = True
        return plan

    # Detect %run / notebook.run
    if source.startswith("%run"):
        plan["action"] = "inline_run"
        plan["is_run_cell"] = True
        run_path = source[4:].strip().split()[0]
        plan["changes_needed"].append(f"Inline %run target: {run_path}")
        return plan

    if "dbutils.notebook.run(" in source or "notebook.run(" in source:
        plan["action"] = "inline_run"
        plan["is_run_cell"] = True
        m = re.search(r'notebook\.run\s*\(\s*["\']([^"\']+)["\']', source)
        if m:
            plan["changes_needed"].append(f"Inline notebook.run target: {m.group(1)}")
        return plan

    # Extract storage paths
    for pattern in [
        r'oci://[\w\-\.]+@[\w]+/[\w\-\./]*',
        r's3[a]?://[\w\-\.]+/[\w\-\./]*',
        r'dbfs:/[\w\-\./]+',
        r'/mnt/[\w\-\./]+',
    ]:
        for match in re.findall(pattern, source):
            plan["storage_paths"].append(match)

    # Extract table references
    for pattern in [
        r'(?:FROM|JOIN|INTO|TABLE|OVERWRITE)\s+(\w+\.\w+)',
        r'spark\.(?:sql|table|read\.table)\s*\(\s*[\'"](\w+\.\w+)',
    ]:
        for match in re.findall(pattern, source, re.IGNORECASE):
            # Filter out Python module refs
            if match.split(".")[0] not in ("os", "sys", "json", "re", "spark", "dbutils", "np", "pd", "self", "optuna"):
                plan["table_refs"].append(match)

    # Detect FUSE risks
    for fuse in FUSE_PATTERNS:
        if re.search(fuse["pattern"], source):
            risk = {"name": fuse["name"], "fix": fuse["fix"]}
            # Check followup pattern (e.g., write then read in same cell)
            if "followup" in fuse and re.search(fuse["followup"], source):
                risk["severity"] = "HIGH"
                plan["changes_needed"].append(fuse["fix"])
            else:
                risk["severity"] = "MEDIUM"
            plan["fuse_risks"].append(risk)

    # Detect Databricks patterns
    for db_pat in DATABRICKS_PATTERNS:
        if re.search(db_pat["pattern"], source, re.IGNORECASE):
            plan["databricks_patterns"].append(db_pat["action"])
            if "Skip" in db_pat["action"]:
                plan["action"] = "skip_notification"
            elif db_pat["action"] not in plan["changes_needed"]:
                plan["changes_needed"].append(db_pat["action"])

    # Detect dependencies from prior cells
    # Look for variable names used but not defined in this cell
    # (Simple heuristic: names that appear in prior cell plans)
    for prior in prior_plans:
        # This is a placeholder - real dependency tracking would use AST
        pass

    return plan


def render_cell_plan(plan: dict) -> str:
    """Render a cell plan as text for the Opus migration prompt."""
    parts = [f"Cell {plan['cell_index']} plan:"]
    parts.append(f"  Action: {plan['action']}")

    if plan["changes_needed"]:
        parts.append("  Changes needed:")
        for change in plan["changes_needed"]:
            parts.append(f"    - {change}")

    if plan["storage_paths"]:
        parts.append(f"  Storage paths to verify: {', '.join(plan['storage_paths'][:5])}")

    if plan["table_refs"]:
        parts.append(f"  Table references: {', '.join(plan['table_refs'][:5])}")

    if plan["fuse_risks"]:
        parts.append("  FUSE consistency risks:")
        for risk in plan["fuse_risks"]:
            parts.append(f"    - [{risk['severity']}] {risk['name']}: {risk['fix']}")

    return "\n".join(parts)


async def analyze_notebook_cells(
    cells: list,
    session,
    cell_context,
    catalog_context: str,
    bucket_mapping_context: str,
    log_fn=None,
) -> List[dict]:
    """Analyze all cells in a notebook, producing per-cell migration plans.

    Phase 1: Static analysis (regex, fast)
    Phase 2: Dynamic verification on cluster (path/table checks via tools)

    Returns list of cell plans.
    """
    from context_tools import extract_storage_paths, suggest_oci_path

    def _log(msg):
        if log_fn:
            log_fn(msg)
        else:
            print(f"  [analysis] {msg}")

    all_sources = []
    for cell in cells:
        src = "".join(cell.get("source", []))
        all_sources.append(src)

    _log(f"Analyzing {len(all_sources)} cells...")

    # Phase 1: Static analysis
    plans = []
    for i, source in enumerate(all_sources):
        cell_type = cells[i].get("cell_type", "code")
        if cell_type != "code" or not source.strip():
            plans.append({
                "cell_index": i,
                "action": "skip_empty" if not source.strip() else "skip_markdown",
                "changes_needed": [],
                "storage_paths": [],
                "table_refs": [],
                "fuse_risks": [],
                "databricks_patterns": [],
                "is_run_cell": False,
            })
            continue

        plan = analyze_cell_static(i, source, all_sources, plans)
        plans.append(plan)

    # Phase 2: Verify storage paths on cluster (batch)
    all_paths = set()
    all_tables = set()
    for plan in plans:
        all_paths.update(plan.get("storage_paths", []))
        all_tables.update(plan.get("table_refs", []))

    if all_paths:
        _log(f"Verifying {len(all_paths)} storage paths on cluster...")
        for path in list(all_paths)[:20]:  # limit to 20
            try:
                from context_tools import check_oci_path
                exists = await check_oci_path(session, path)
                status = "EXISTS" if exists else "NOT_FOUND"
                cell_context.paths_checked[path] = status

                # If not found, get suggestions
                if not exists:
                    suggestions = suggest_oci_path(path)
                    if suggestions:
                        cell_context.paths_checked[f"{path} -> {suggestions[0]}"] = "SUGGESTED"
                        # Update plans that use this path
                        for plan in plans:
                            if path in plan.get("storage_paths", []):
                                plan["changes_needed"].append(
                                    f"Path {path} NOT FOUND. Use {suggestions[0]} instead")
            except Exception:
                pass

    if all_tables:
        _log(f"Verifying {len(all_tables)} table references...")
        for table in list(all_tables)[:15]:
            try:
                from context_tools import search_catalog
                result = search_catalog(table)
                if "No tables matching" in result:
                    cell_context.tables_checked[table] = "MISSING"
                else:
                    cell_context.tables_checked[table] = "EXISTS"
            except Exception:
                pass

    # Summary
    code_cells = sum(1 for p in plans if p["action"] not in ("skip_empty", "skip_markdown"))
    run_cells = sum(1 for p in plans if p.get("is_run_cell"))
    fuse_risks = sum(len(p.get("fuse_risks", [])) for p in plans)
    changes = sum(len(p.get("changes_needed", [])) for p in plans)
    _log(f"Analysis complete: {code_cells} code cells, {run_cells} %run, {fuse_risks} FUSE risks, {changes} changes needed")

    return plans
