#!/usr/bin/env python3
"""
Build DAG from AIDP Workflow/Job definition.
=============================================
Fetches a job definition from the AIDP Job API, validates all notebook
paths exist on the cluster, discovers %run dependencies for each task,
and outputs a manifest compatible with job_migrate.py.

Unlike build_dag.py (which scans a directory), this script uses the
AIDP workflow structure as the source of truth for tasks and their
inter-task dependencies (dependsOn).

Usage:
    # Build manifest from an AIDP workflow job
    python3 build_dag_from_workflow.py \\
        --job-key <job-uuid> \\
        --job-name "MyJob" \\
        --output reports/my_manifest.json \\
        --cluster <cluster-uuid>

    # Just validate notebooks exist and print task graph
    python3 build_dag_from_workflow.py \\
        --job-key <job-uuid> \\
        --validate-only
"""

import argparse
import asyncio
import json
import os
import posixpath
import re
import sys
import uuid

import oci
import requests as http_requests

_scripts_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _scripts_dir)
# Also add project root so we can import dbx_export.sanitizer (single source
# of truth for path sanitization — must match what dbx_export applied at
# upload time, else lookups fail with false-positive "not found").
sys.path.insert(0, os.path.dirname(_scripts_dir))
from dbx_export.sanitizer import sanitize_path as _sanitize_path
from dbx_export.sanitizer import rewrite_embedded_workspace_ref as _rewrite_embedded_workspace_ref

# Only evict build_dag from the kernel cache — it was the one missing 'unwrap'.
# Do NOT evict context_tools / aidp_executor / cluster_session etc.: the kernel
# loaded those at start-up with correct content; forcing a disk re-read hits the
# FUSE page-cache which may still show an older file version.
import glob as _glob
sys.modules.pop('build_dag', None)
for _pyc in _glob.glob(os.path.join(_scripts_dir, "__pycache__", "build_dag.cpython-*.pyc")):
    try:
        os.remove(_pyc)
    except OSError:
        pass

from aidp_executor import AIDPSession, get_oci_signer

# Reuse helpers from build_dag
from build_dag import (
    unwrap, run, scan_external_notebook, _normalize_ws_path,
    collect_missing_external, MAX_RECURSION_DEPTH,
)

# ─── AIDP Environment Defaults ──────────────────────────────────────

# Generic — no hardcoded customer/AIDP-instance config. AIDP_BASE is derived
# from the lake-OCID region (see _get_region); lake/workspace/cluster are
# required (no default); OCI profile defaults to "DEFAULT".
AIDP_BASE = None
DEFAULT_LAKE_OCID = None
DEFAULT_WORKSPACE_ID = None
DEFAULT_OCI_PROFILE = "DEFAULT"
DEFAULT_CLUSTER = None


# ─── AIDP Job API ───────────────────────────────────────────────────

def fetch_job_definition(workspace_id, job_key, lake_ocid=DEFAULT_LAKE_OCID,
                         oci_profile=DEFAULT_OCI_PROFILE):
    """Fetch job definition from AIDP Job API.

    GET /workspaces/{ws}/jobs/{key}
    Returns the full job object including tasks[], jobClusters[], etc.
    """
    config, signer = get_oci_signer(oci_profile)

    # Build URL from lake OCID
    region = _get_region(lake_ocid)
    base_url = f"https://aidp.{region}.oci.oraclecloud.com/20240831"
    url = f"{base_url}/dataLakes/{lake_ocid}/workspaces/{workspace_id}/jobs/{job_key}"

    resp = http_requests.get(url, auth=signer, headers={"Content-Type": "application/json"})
    if resp.status_code != 200:
        print(f"ERROR: Failed to fetch job {job_key}: HTTP {resp.status_code}")
        print(f"  Response: {resp.text[:500]}")
        sys.exit(1)

    return resp.json()


def _get_region(lake_ocid):
    """Extract region from AIDP Lake OCID."""
    from aidp_executor import REGION_MAP
    parts = lake_ocid.split(".")
    region_code = parts[3] if len(parts) > 3 else "bom"
    return REGION_MAP.get(region_code, "ap-mumbai-1")


def fetch_run_parameters(workspace_id, run_key, lake_ocid=DEFAULT_LAKE_OCID,
                         oci_profile=DEFAULT_OCI_PROFILE):
    """Fetch job-run parameters from AIDP.

    GET /workspaces/{ws}/jobRuns/{run_key}
    Returns dict: {parameter_name: value_str}. Empty dict on any error
    (fail-soft — allows DAG build to continue with placeholder params).

    Fix 6 (2026-07-25) — used by --params-from-run: extract the exact
    parameter values a prior successful production run received at trigger
    time. This closes the gap identified during Navi AutoFL migration
    (2026-07-25) where the workflow spec had no static task parameters
    but the notebooks read 11 widgets that only an external orchestrator
    populated at trigger time. Without those values, migration wastes
    hours retrying widgets that can never be resolved.

    The parameters returned come from the run's top-level `parameters`
    field — same one populated by the trigger caller (Airflow /
    external notebook / API call). Task-level parameters (usually empty
    for this pattern) are NOT merged in; if you need them, they're
    already captured by extract_tasks_from_job() into task.parameters.
    """
    if not run_key:
        return {}
    config, signer = get_oci_signer(oci_profile)
    region = _get_region(lake_ocid)
    base_url = f"https://aidp.{region}.oci.oraclecloud.com/20240831"
    # NOTE: `jobRuns` endpoint (verified 2026-07-25) — the alternative
    # /jobs/{key}/runs/{run_key} returns 404 for cross-workflow runs
    # (a run may belong to a workflow different from the one you're
    # currently migrating; jobRuns is workflow-agnostic).
    url = f"{base_url}/dataLakes/{lake_ocid}/workspaces/{workspace_id}/jobRuns/{run_key}"
    try:
        resp = http_requests.get(
            url, auth=signer, headers={"Content-Type": "application/json"},
            timeout=60,
        )
    except Exception as _fetch_err:
        print(f"WARNING: fetch_run_parameters({run_key}) network error: "
              f"{type(_fetch_err).__name__}: {_fetch_err}")
        return {}
    if resp.status_code != 200:
        print(f"WARNING: fetch_run_parameters({run_key}) HTTP {resp.status_code}: "
              f"{resp.text[:200]}")
        return {}
    d = resp.json()
    params = {}
    for p in d.get("parameters", []) or []:
        if not isinstance(p, dict):
            continue
        name = p.get("name") or p.get("key")
        value = p.get("value")
        if name is not None:
            params[str(name)] = "" if value is None else str(value)
    return params


def extract_tasks_from_job(job_data):
    """Extract notebook tasks from job definition.

    Returns list of dicts with: task_key, notebook_path, depends_on, parameters, timeout, cluster_id
    Filters to NOTEBOOK_TASK type only.
    """
    tasks = []
    for task in job_data.get("tasks", []):
        if task.get("type") != "NOTEBOOK_TASK":
            print(f"  Skipping non-notebook task: {task.get('taskKey')} (type={task.get('type')})")
            continue

        notebook_path = task.get("notebookPath", "")
        if not notebook_path:
            print(f"  WARNING: Task {task.get('taskKey')} has no notebookPath, skipping")
            continue

        # Per-task cluster from workflow definition (may be None)
        task_cluster = task.get("cluster", {}).get("clusterKey") if isinstance(task.get("cluster"), dict) else None

        tasks.append({
            "task_key": task["taskKey"],
            "notebook_path": notebook_path,
            "cluster_id": task_cluster,
            "depends_on": [d.get("taskKey", d) if isinstance(d, dict) else d
                           for d in task.get("dependsOn", [])],
            "parameters": task.get("parameters", []),
            "timeout": task.get("timeoutSeconds", 3600),
            "max_retries": task.get("maxRetries", 0),
            "run_if": task.get("runIf", "ALL_SUCCESS"),
        })

    return tasks


# ─── Notebook Validation ────────────────────────────────────────────

async def validate_notebooks_exist(session, tasks):
    """Check that all task notebooks exist on the cluster.

    Returns (valid: list, missing: list) where missing contains
    {"task_key": str, "notebook_path": str} for each missing notebook.

    Fails fast — all notebooks must exist before proceeding.
    """
    # Build a single cluster call to check all paths at once
    paths = [t["notebook_path"] for t in tasks]
    paths_json = json.dumps(paths)

    result = await run(session, f"""
import json, os
paths = {paths_json}
status = {{}}
for p in paths:
    status[p] = os.path.exists(p)
print(json.dumps(status))
""", timeout=60)

    output = unwrap(result.get("outputs", []))
    try:
        status = json.loads(output)
    except Exception:
        print(f"ERROR: Could not validate notebook paths: {output[:300]}")
        sys.exit(1)

    valid = []
    missing = []
    for task in tasks:
        path = task["notebook_path"]
        if status.get(path, False):
            valid.append(task)
        else:
            missing.append(task)

    return valid, missing


# ─── %run Dependency Discovery ──────────────────────────────────────

def _infer_source_prefix(tasks):
    """Infer the source (dbx_export) base prefix from the common prefix of
    task notebook paths.

    Returns the longest prefix ending in "/notebooks" that all tasks share,
    or None if no such common prefix exists.

    Used to correctly strip the source base from resolved %run targets that
    live under the source location (before the tool prepends the target
    base). Without this, %run deps at /Workspace/<source-base>/notebooks/x
    get double-prefixed when the source ≠ target — see the Sigmoid failure
    (2026-07-28): the doubled path was
      /Workspace/<TARGET>/notebooks/<SOURCE-base>/notebooks/GIT/.../imports.ipynb
    """
    paths = [t.get("notebook_path", "") for t in (tasks or []) if t.get("notebook_path")]
    if not paths:
        return None
    # Use posixpath (not os.path) because AIDP workspace paths are always POSIX
    # (`/Workspace/...`), independent of the host running this tool. Ahmed's
    # PR-35 review (2026-07-28) caught the identical bug class that
    # commit 239f6c9 fixed in build_dag._normalize_ws_path — on Windows,
    # os.path.commonpath uses '\\' and returns garbage for POSIX inputs,
    # making source_prefix silently None and re-introducing the very path-
    # doubling this feature exists to prevent.
    common = posixpath.commonpath(paths) if len(paths) > 1 else posixpath.dirname(paths[0])
    if not common.startswith("/Workspace/"):
        return None
    # Only recognize the common prefix if it contains a "/notebooks" segment —
    # dbx_export always uploads under <export-base>/notebooks/. If tasks live
    # directly under /Workspace/foo/ (no notebooks/), we don't have a source
    # base to strip and should fall through to /Workspace/ handling.
    m = re.match(r'^(/Workspace/.*?/notebooks)(?:/|$)', common)
    if m:
        return m.group(1)
    return None


def _to_export_paths(norm_path, base_prefix, source_prefix=None):
    """Map a normalized /Workspace/... notebook path to (original_path, migrated_path).

    original_path = the raw Databricks workspace path (/Workspace/<canonical>).
    migrated_path = the same notebook under the export base
                    (<base_prefix>/<canonical>), where base_prefix is
                    "<target-base>/notebooks".

    Resolution priority (matters when source ≠ target):
      1. norm_path under `base_prefix` (already migrated / idempotent)   → strip base_prefix
      2. norm_path under `source_prefix` (came from dbx_export location) → strip source_prefix
      3. norm_path under /Workspace/ (raw Databricks path)               → strip /Workspace
      4. Anything else (bare relative)                                    → keep, prepend "/"

    `source_prefix` was added to fix path-doubling when the migration TARGET
    differs from the SOURCE: without it, %run targets resolving under the
    source location fell into the /Workspace/ branch, embedding the source
    base name inside `canonical`, which then got re-prepended by base_prefix
    → produced a path like /Workspace/<TARGET>/notebooks/<SOURCE>/notebooks/foo.

    Backward compat: source_prefix=None preserves the original 2-arg behavior
    exactly (the source_prefix branch is skipped). All existing 2-arg call
    sites work unchanged.
    """
    if base_prefix and norm_path.startswith(base_prefix + "/"):
        canonical = norm_path[len(base_prefix):]            # -> /Users/...
    elif source_prefix and source_prefix != base_prefix and norm_path.startswith(source_prefix + "/"):
        # NEW: strip source-base for %run targets resolved to dbx_export location.
        # The `source_prefix != base_prefix` guard avoids overlap with branch 1
        # (when source == target, branch 1 already handled it).
        canonical = norm_path[len(source_prefix):]
    elif norm_path.startswith("/Workspace/"):
        canonical = norm_path[len("/Workspace"):]           # -> /Users/...
    else:
        canonical = norm_path if norm_path.startswith("/") else "/" + norm_path
    original = "/Workspace" + canonical
    # Migrated form must apply the same sanitizer dbx_export uses at upload
    # time: spaces in segments → '_', mid-path segment named exactly
    # 'Workspace' → 'Workspace_' (reserved-name workaround). Otherwise raw
    # DBX paths with spaces or Workspace subfolders produce dead lookups here
    # while the file lives at its sanitized location on AIDP.
    canonical_sanitized = _sanitize_path(canonical) if base_prefix else canonical
    migrated = (base_prefix + canonical_sanitized) if base_prefix else original
    return original, migrated


async def discover_run_deps_for_tasks(session, tasks, base_prefix="", source_prefix=None):
    """For each task notebook, discover %run / notebook.run dependencies.

    Returns {task_key: [run_dep_entry, ...]}. Each entry records both the
    `original_path` (raw Databricks reference) and the migrated `path` (under
    the export base). Resolution, scanning and existence validation all happen
    against the migrated path — the raw copy is never relied upon.

    `source_prefix` (optional) is the dbx_export base where the tasks CURRENTLY
    live on the cluster. When TARGET (base_prefix) ≠ SOURCE (source_prefix),
    resolved %run paths that fall under source_prefix are stripped correctly
    to avoid double-prefixing. See `_to_export_paths` for the fallback order.
    """
    # Cache for external deps (shared across all tasks), keyed by migrated path.
    _ext_cache = {}
    all_task_paths = {t["notebook_path"] for t in tasks}  # already migrated paths

    async def _resolve_dep(ref_path, depth):
        """Recursively resolve a single notebook's deps, on the migrated path."""
        norm = _normalize_ws_path(ref_path)
        original, migrated = _to_export_paths(norm, base_prefix, source_prefix)
        if migrated in _ext_cache:
            return _ext_cache[migrated]

        if depth >= MAX_RECURSION_DEPTH:
            entry = {"original_path": original, "path": migrated,
                     "location": "external", "exists": None,
                     "nested_deps": [], "note": "max recursion depth reached"}
            _ext_cache[migrated] = entry
            return entry

        # Mark in-progress (cycle detection). `requested_key` is the key the
        # marker is stored under; if a name-variant resolve below reassigns
        # `migrated`, we must also overwrite this key with the real entry, or it
        # leaks a stale "circular dependency" marker that future lookups hit.
        requested_key = migrated
        _ext_cache[migrated] = {"original_path": original, "path": migrated,
                                "location": "external", "exists": None,
                                "nested_deps": [], "note": "circular dependency"}

        # Scan + validate the MIGRATED copy under the export base, not the raw ref.
        exists, child_runs = await scan_external_notebook(session, migrated)

        # Try name variants if not found: space↔underscore, hyphen→underscore.
        # original_path keeps the source form; migrated tracks the real file.
        if not exists:
            variants = set()
            alt = migrated.replace(" ", "_") if " " in migrated else migrated.replace("_", " ")
            variants.add(_normalize_ws_path(alt))
            if "-" in migrated:
                variants.add(_normalize_ws_path(migrated.replace("-", "_")))
            if " " in migrated or "-" in migrated:
                variants.add(_normalize_ws_path(migrated.replace(" ", "_").replace("-", "_")))
            variants.discard(migrated)
            for alt in variants:
                alt_exists, alt_runs = await scan_external_notebook(session, alt)
                if alt_exists:
                    print(f"    -> Resolved via variant: {migrated} -> {alt}")
                    migrated = alt
                    exists, child_runs = alt_exists, alt_runs
                    break

        nested = []
        seen_children = set()
        if exists and child_runs:
            for child_path in child_runs:
                child_path = _rewrite_embedded_workspace_ref(child_path)
                c_norm = _normalize_ws_path(child_path)
                c_original, c_migrated = _to_export_paths(c_norm, base_prefix, source_prefix)
                if c_migrated in seen_children:
                    continue
                seen_children.add(c_migrated)
                if c_migrated in all_task_paths:
                    nested.append({"original_path": c_original, "path": c_migrated,
                                   "location": "task", "exists": True, "nested_deps": []})
                else:
                    nested.append(await _resolve_dep(child_path, depth + 1))

        entry = {"original_path": original, "path": migrated,
                 "location": "external", "exists": exists, "nested_deps": nested}
        _ext_cache[migrated] = entry
        # If a variant resolve reassigned `migrated`, replace the stale
        # in-progress "circular dependency" marker under the original key with
        # the resolved entry so future lookups by that key don't get a ghost.
        if requested_key != migrated:
            _ext_cache[requested_key] = entry
        return entry

    run_deps = {}
    for task in tasks:
        path = task["notebook_path"]
        print(f"  Scanning %run deps: {task['task_key']} ({os.path.basename(path)})")
        exists, direct_runs = await scan_external_notebook(session, path)

        # Deduplicate %run targets by migrated path
        seen_targets = set()
        unique_runs = []
        for target in direct_runs:
            target = _rewrite_embedded_workspace_ref(target)
            _, t_migrated = _to_export_paths(_normalize_ws_path(target), base_prefix, source_prefix)
            if t_migrated not in seen_targets:
                seen_targets.add(t_migrated)
                unique_runs.append(target)

        task_deps = []
        for target in unique_runs:
            target = _rewrite_embedded_workspace_ref(target)
            t_original, t_migrated = _to_export_paths(_normalize_ws_path(target), base_prefix, source_prefix)
            if t_migrated in all_task_paths:
                task_deps.append({"original_path": t_original, "path": t_migrated,
                                  "location": "task", "exists": True, "nested_deps": []})
            else:
                print(f"    External dep: {t_migrated}")
                entry = await _resolve_dep(target, 0)
                task_deps.append(entry)

        run_deps[task["task_key"]] = task_deps

    return run_deps


# ─── Fix 4 (2026-07-25): widget/parameter observability ──────────────────
#
# Rationale: complements the runtime fail-fast in job_migrate.py's
# process_notebook (Fix 5b). Here we surface the SAME information at
# DAG-build time so operators can see BEFORE launching migration:
#   - Which widgets each task's notebook reads
#   - Which of those have call-site defaults (safe if unresolved)
#   - Which are dynamic (widgets.get(var_name) — unresolvable statically)
#   - Which have declared defaults from in-source widgets.text(K, D)
#
# Regex constants MIRROR the ones in scripts/job_migrate.py's
# extract_widget_reads_and_decls() — kept in sync manually. The
# alternative (importing job_migrate.py) drags heavy dependencies
# into the DAG builder start-up; a small duplication of ~10 regex
# lines is the pragmatic trade-off.

_WIDGET_READ_RE_QUOTED = re.compile(
    # Matches: dbutils.widgets.get("X") | .get('X')
    #          oidlUtils.notebook.get_parameters().get("X"|'X')
    #          oidlUtils.parameters.getParameter("X"|'X')
    r'''(?:dbutils\.widgets\.get|'''
    r'''oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get|'''
    r'''oidlUtils\.parameters\.getParameter)\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1'''
)
_WIDGET_READ_HAS_DEFAULT_RE = re.compile(
    # Same match + a comma after the name (2-arg form) → has default at call site
    r'''(?:oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get|'''
    r'''oidlUtils\.parameters\.getParameter)\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*,'''
)
_WIDGET_DECL_RE = re.compile(
    # dbutils.widgets.{text|dropdown|combobox|multiselect}("K", "default", ...)
    r'''dbutils\.widgets\.(?:text|dropdown|combobox|multiselect)\s*\(\s*'''
    r'''(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*,\s*(['"])([^'"]*)\3'''
)
_WIDGET_READ_DYNAMIC_RE = re.compile(
    # Matches: dbutils.widgets.get(var_name) or f"prefix_{env}" — non-quoted arg
    r'''(?:dbutils\.widgets\.get|'''
    r'''oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get|'''
    r'''oidlUtils\.parameters\.getParameter)\s*\(\s*([A-Za-z_][A-Za-z0-9_]*|f['"])'''
)


def _strip_line_comments(src):
    """Strip `#`-prefixed comment lines so a commented widget call is not
    treated as an active read. Mirrors _active_lines() in job_migrate.py."""
    if not src:
        return ""
    return "\n".join(
        ln for ln in src.splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    )


async def extract_widget_reads_from_notebook(session, aidp_path):
    """Read a notebook from the cluster, extract widget reads + declarations.

    Returns:
      {
        "reads": [{"name": str, "has_call_site_default": bool}],
        "declarations": {name: default},
        "dynamic": [str],   # unresolvable dynamic accesses
      }

    Uses the same cluster session as the rest of the DAG builder — one
    file read per notebook. Fail-soft: any error returns empty dicts so
    a bad notebook doesn't crash the whole DAG build.
    """
    try:
        code = (
            "import json, builtins\n"
            f"with builtins.open({aidp_path!r}) as _f: print(_f.read())\n"
        )
        result = await run(session, code, timeout=60)
        raw = unwrap(result.get("outputs", []))
        nb = json.loads(raw)
    except Exception as _e:
        return {"reads": [], "declarations": {}, "dynamic": [], "error": str(_e)[:120]}

    reads_names = set()             # names read WITHOUT call-site default
    reads_with_default = set()      # names read WITH call-site default
    declarations = {}
    dynamic = set()

    for cell in nb.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        src = cell.get("source", "")
        if isinstance(src, list):
            src = "".join(src)
        active = _strip_line_comments(src)
        if not active.strip():
            continue

        # Widget declarations satisfy later reads within this notebook
        for m in _WIDGET_DECL_RE.finditer(active):
            declarations[m.group(2)] = m.group(4)

        # Reads with a call-site default first (subset of all reads)
        for m in _WIDGET_READ_HAS_DEFAULT_RE.finditer(active):
            reads_with_default.add(m.group(2))

        # All reads (with or without default). Overlap handled below.
        for m in _WIDGET_READ_RE_QUOTED.finditer(active):
            reads_names.add(m.group(2))

        # Dynamic (variable / f-string arg) — unresolvable statically
        for m in _WIDGET_READ_DYNAMIC_RE.finditer(active):
            snippet = m.group(1)
            if snippet.startswith(("'", '"')):
                continue  # already handled by quoted regex
            dynamic.add(snippet)

    # Assemble reads list: distinguish those with/without call-site default
    reads_list = []
    for name in sorted(reads_names):
        reads_list.append({
            "name": name,
            "has_call_site_default": name in reads_with_default,
        })

    return {
        "reads": reads_list,
        "declarations": declarations,      # in-source widgets.text(K, D)
        "dynamic": sorted(dynamic),        # unresolvable dynamic reads
    }


async def discover_widget_reads_for_tasks(session, tasks):
    """For each task notebook, populate widget_reads via extraction.

    Runs sequentially through the tasks to keep cluster-read load
    predictable (each task = one small file read).
    Returns {task_key: widget_info_dict}.
    """
    result = {}
    for t in tasks:
        info = await extract_widget_reads_from_notebook(
            session, t["notebook_path"]
        )
        result[t["task_key"]] = info
    return result


# ─── DAG Building ───────────────────────────────────────────────────

def build_execution_layers(tasks):
    """Build execution layers from task dependencies (dependsOn).

    Layer 0 = tasks with no dependencies, Layer N = depends on Layer N-1.
    Uses hard dependencies from the AIDP workflow definition.
    """
    task_map = {t["task_key"]: t for t in tasks}
    layers = []
    assigned = set()
    remaining = set(task_map.keys())

    while remaining:
        layer = []
        for key in remaining:
            deps = set(task_map[key]["depends_on"])
            # Only count deps that are in our task set
            unmet = deps - assigned
            unmet = unmet & remaining
            if not unmet:
                layer.append(key)

        if not layer:
            # Circular dependency — break by picking one
            pick = next(iter(remaining))
            layer = [pick]
            print(f"WARNING: Circular dependency detected, breaking with {pick}")

        layers.append(sorted(layer))
        assigned.update(layer)
        remaining -= set(layer)

    return layers


def build_manifest(job_name, tasks, layers, run_deps, job_data, base_prefix="",
                   widget_reads=None, run_parameters=None, source_prefix=None):
    """Build manifest compatible with job_migrate.py.

    Uses the AIDP workflow's task structure + %run deps.

    Fix 4 (2026-07-25): if `widget_reads` (from discover_widget_reads_for_tasks)
    is provided, attach `widget_reads`, `widget_declarations`, `dynamic_widget_reads`
    to each task entry. This is purely additive: existing manifest consumers
    ignore unknown fields (all use `.get(K, default)` on task entries).

    Fix 6 (2026-07-25): if `run_parameters` (from --params-from-run) is provided,
    populate the DAG's `jobs[0].parameters` field with the union of:
      - All widget names read by any task (from widget_reads) — with values
        from run_parameters when the name matches, else empty string
      - All entries in run_parameters (some runs pass extra params not read
        as widgets — e.g. flow-control variables read by scala cells or
        used only in shell scripts we didn't parse)
    Widgets that already have a call-site default OR an in-source declaration
    with default are SKIPPED — those are already safe without a caller value.
    A parallel `parameters_meta` dict records the source of each parameter
    for audit trail (run vs empty-placeholder vs workflow-static).
    """
    task_entries = []
    for task in tasks:
        key = task["task_key"]
        path = task["notebook_path"]
        original_path, _ = _to_export_paths(_normalize_ws_path(path), base_prefix, source_prefix)

        task_entry = {
            "task_key": key,
            "notebook_path": path,
            "original_path": original_path,
            "depends_on": task["depends_on"],
            "base_parameters": {p.get("key", p.get("name", "")): p.get("value", "")
                                for p in (task.get("parameters") or [])
                                if isinstance(p, dict)},
            "resolved_path": path.replace("/Workspace/", "", 1) if path.startswith("/Workspace/") else path,
            "resolution_status": "workflow",
            "timeout": task.get("timeout", 3600),
            "source": "aidp_workflow",
        }
        # Per-task cluster from workflow definition
        if task.get("cluster_id"):
            task_entry["cluster_id"] = task["cluster_id"]

        if key in run_deps:
            task_entry["run_deps"] = run_deps[key]

        # Fix 4: attach widget info if the discovery phase ran
        if widget_reads and key in widget_reads:
            _wi = widget_reads[key]
            # Only attach non-empty fields to keep manifest tidy
            if _wi.get("reads"):
                task_entry["widget_reads"] = _wi["reads"]
            if _wi.get("declarations"):
                task_entry["widget_declarations"] = _wi["declarations"]
            if _wi.get("dynamic"):
                task_entry["dynamic_widget_reads"] = _wi["dynamic"]
            if _wi.get("error"):
                task_entry["widget_reads_error"] = _wi["error"]

        task_entries.append(task_entry)

    # Derive root from common prefix of all notebook paths
    all_paths = [t["resolved_path"] for t in task_entries]
    if all_paths:
        root = os.path.commonpath(all_paths) if len(all_paths) > 1 else os.path.dirname(all_paths[0])
    else:
        root = ""

    # Strip root to preserve Users/.../ structure
    strip_root = root
    users_idx = root.find("Users/")
    if users_idx > 0:
        strip_root = root[:users_idx].rstrip("/")

    # Job-level parameters from workflow definition
    job_params = {}
    for p in job_data.get("parameters", []):
        if isinstance(p, dict):
            job_params[p.get("key", p.get("name", ""))] = p.get("value", "")

    # ── Fix 6 (2026-07-25): auto-populate widget/run params ──────────────
    # If --params-from-run was provided (run_parameters non-empty), OR if we
    # discovered widget reads (widget_reads populated), aggregate them here.
    # Result: jobs[0].parameters contains every param name the operator MIGHT
    # need to provide, either with a real value (from the prior run) or an
    # empty-string placeholder they can override in the DAG file.
    #
    # A `parameters_meta` audit trail records the origin of each param:
    #   - "run:<run_key>"  → value came from --params-from-run
    #   - "empty:widget"   → widget name discovered but no run value; empty placeholder
    #   - "workflow"       → from the workflow spec's job.parameters (static)
    # Existing DAG consumers only read `parameters`; they never look at
    # `parameters_meta`, so this is purely additive.
    parameters_meta: Dict[str, Dict[str, Any]] = {}
    for k, v in job_params.items():
        parameters_meta[k] = {"source": "workflow", "widget": False, "value_present": True}

    _run_params = run_parameters or {}
    # Names of widgets that are ALREADY SAFE (no external value needed):
    #   - call-site default: get_parameters().get("K", default) — Python
    #     supplies its own fallback
    #   - in-source declaration: dbutils.widgets.text("K", "default")
    _widget_names_safe_without_value: set = set()
    _widget_names_needing_value: set = set()
    if widget_reads:
        for _key, _wi in widget_reads.items():
            for _r in _wi.get("reads", []) or []:
                _wname = _r.get("name")
                if not _wname:
                    continue
                if _r.get("has_call_site_default"):
                    _widget_names_safe_without_value.add(_wname)
                else:
                    _widget_names_needing_value.add(_wname)
            for _dname in (_wi.get("declarations") or {}):
                _widget_names_safe_without_value.add(_dname)
    # A widget can appear in BOTH sets across different tasks (e.g. one task
    # calls .get("K", default), another calls .get("K")). Treat it as needing
    # a value — the strict caller wins. This avoids false-safe assumptions.
    _widget_names_needing_value |= (_widget_names_needing_value - _widget_names_safe_without_value)

    # 1) Populate widget names that need a value
    for _wname in sorted(_widget_names_needing_value):
        if _wname in job_params:
            # workflow spec already provided it; leave workflow value + meta
            continue
        if _wname in _run_params:
            job_params[_wname] = _run_params[_wname]
            parameters_meta[_wname] = {"source": "run", "widget": True, "value_present": True}
        else:
            # No value known — record in parameters_meta only. Do NOT add an
            # empty placeholder to job.parameters: downstream job_migrate.py
            # merges job.parameters ON TOP of task.base_parameters, and an
            # empty placeholder would silently WIPE a per-task value the
            # operator set (e.g. a task-level dateStr). parameters_meta is
            # the audit-trail slot and is not consumed as an override, so
            # operator visibility is preserved without the wipe hazard.
            parameters_meta[_wname] = {"source": "empty:widget", "widget": True, "value_present": False}

    # 2) Include any run params that WEREN'T detected as widget reads.
    #    Reason: some params are consumed in ways we don't statically parse
    #    (Scala cells, shell scripts, spark.conf lookups). Better to include
    #    than to silently drop — extra keys in manifest_params.json are
    #    harmless if no one reads them.
    for _rname, _rvalue in _run_params.items():
        if _rname in job_params:
            continue  # already populated above
        job_params[_rname] = _rvalue
        parameters_meta[_rname] = {"source": "run", "widget": False, "value_present": True}

    # Default cluster from jobClusters (first cluster if multiple)
    job_clusters = job_data.get("jobClusters", [])
    default_cluster = None
    if job_clusters:
        default_cluster = job_clusters[0].get("clusterKey")

    job_entry = {
        "job_name": job_name,
        "job_id": job_data.get("key", 0),
        "root": strip_root,
        "source": "aidp_workflow",
        "workflow_job_key": job_data.get("key", ""),
        "workflow_job_name": job_data.get("name", ""),
        "tasks": task_entries,
        "parameters": job_params,
        "execution_layers": layers,
    }
    # Attach parameters_meta only if we actually populated any (i.e. widget
    # reads or --params-from-run gave us content). Empty dict adds noise for
    # legacy workflows with no widgets and no run params.
    if parameters_meta:
        job_entry["parameters_meta"] = parameters_meta
    if default_cluster:
        job_entry["default_cluster"] = default_cluster

    return {
        "notes": (
            "'notebook_path' and run_dep 'path' are migrated AIDP locations under "
            "the export base — this is what downstream tooling (job_migrate, data "
            "validation) should consume, and existence is validated there. "
            "'original_path' is the source Databricks path, kept for traceability. "
            "The notebooks' internal %run/notebook.run references still use the "
            "original paths and must be rewritten to the migrated paths during the "
            "actual code-migration step."
        ),
        "jobs": [job_entry],
    }


# ─── Main ───────────────────────────────────────────────────────────

async def main():
    from aidp_executor import DEFAULT_LAKE_OCID, DEFAULT_WORKSPACE_ID, DEFAULT_OCI_PROFILE

    parser = argparse.ArgumentParser(
        description="Build DAG from AIDP workflow/job definition")
    parser.add_argument("--job-key", required=True,
                        help="AIDP job key (UUID) from the workflow")
    parser.add_argument("--job-name",
                        help="Job name for manifest (default: from workflow)")
    parser.add_argument("--cluster", required=True,
                        help="AIDP cluster ID for scanning notebooks (required — no default)")
    parser.add_argument("--output",
                        help="Output file for manifest (default: stdout)")
    parser.add_argument("--validate-only", action="store_true",
                        help="Only validate notebooks exist and print task graph")
    parser.add_argument("--target-base", default=None,
                        help="AIDP export base the notebooks were migrated to. Nested "
                             "deps are re-rooted and validated under <target-base>/notebooks. "
                             "If omitted, auto-derived from the first task's notebook path "
                             "in the workflow (regex: ^(/Workspace/.*?)/notebooks/). "
                             "Fails loud if derivation fails.")
    parser.add_argument("--source-base", default=None,
                        help="Source (dbx_export) base where the task notebooks CURRENTLY "
                             "live on the cluster. Used to correctly strip the source "
                             "prefix from %%run targets that resolve under it — without "
                             "this, when --target-base ≠ source (typical when dbx_export "
                             "and migration output go to different folders), %%run "
                             "paths get double-prefixed. "
                             "If omitted, auto-derived from the common prefix of task "
                             "notebook paths ending at /notebooks. Safe to leave unset "
                             "unless auto-derivation guesses wrong.")
    parser.add_argument("--params-from-run", default=None, metavar="RUN_KEY",
                        help="Fix 6: fetch the `parameters` from a prior successful AIDP job "
                             "run and populate the DAG's jobs[0].parameters with those "
                             "values. Also adds every widget name read by any task "
                             "(from widget_reads discovery) — with an empty-string "
                             "placeholder if no matching run value — so the operator can "
                             "see the full set of overridable params directly in the DAG. "
                             "Use when the workflow trigger receives params from an "
                             "external orchestrator (Airflow / notebook.run) instead of "
                             "from static task base_parameters. RUN_KEY = the AIDP job run "
                             "UUID (GET /jobRuns/{RUN_KEY}).")
    # AIDP environment
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID, required=DEFAULT_LAKE_OCID is None,
                        help="AIDP data lake OCID (required)")
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID, required=DEFAULT_WORKSPACE_ID is None,
                        help="AIDP workspace UUID (required)")
    parser.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE,
                        help="OCI config profile (default: %(default)s)")
    args = parser.parse_args()

    # ── Step 1: Fetch job definition from AIDP API ──
    print(f"Fetching job definition: {args.job_key}")
    job_data = fetch_job_definition(
        args.workspace_id, args.job_key,
        lake_ocid=args.lake_ocid, oci_profile=args.oci_profile)

    job_name = args.job_name or job_data.get("name", "").replace(".job", "") or args.job_key
    print(f"Job: {job_data.get('name', '?')} ({job_name})")

    # ── Step 2: Extract notebook tasks ──
    tasks = extract_tasks_from_job(job_data)
    if not tasks:
        print("ERROR: No notebook tasks found in job definition")
        sys.exit(1)

    # ── Derive the export base prefix that nested deps are re-rooted under. ──
    # If --target-base was not provided, auto-derive from the first task's
    # notebook path. The path is expected to have shape
    #     /Workspace/<export-base>/notebooks/<user-tree>/<file>.ipynb
    # so we capture everything up to (but excluding) /notebooks/.
    if args.target_base is None:
        import re as _re
        _base = None
        for _t in tasks:
            _p = _t.get("notebook_path", "")
            _m = _re.match(r'^(/Workspace/.*?)/notebooks/', _p)
            if _m:
                _base = _m.group(1)
                break
        if not _base:
            print(f"ERROR: Cannot auto-derive --target-base from workflow task "
                  f"notebook paths (regex ^(/Workspace/.*?)/notebooks/ did not match). "
                  f"Pass --target-base explicitly. Sample task path: "
                  f"{tasks[0].get('notebook_path', '?')!r}")
            sys.exit(1)
        args.target_base = _base
        print(f"Auto-derived --target-base: {_base}")
    _tb = args.target_base.rstrip("/")
    if not _tb.startswith("/Workspace"):
        _tb = "/Workspace/" + _tb.lstrip("/")
    base_prefix = _tb + "/notebooks"

    # Auto-derive --source-base from task notebook paths' common prefix if not
    # provided. `source_prefix` (= <source-base>/notebooks) is passed to
    # _to_export_paths so it can strip the source location correctly when
    # target ≠ source, preventing the path-doubling bug (2026-07-28 Sigmoid
    # failure: /Workspace/<TARGET>/notebooks/<SOURCE>/notebooks/... ).
    if args.source_base is None:
        source_prefix = _infer_source_prefix(tasks)
        if source_prefix and source_prefix != base_prefix:
            print(f"Auto-derived --source-base: {source_prefix[:-len('/notebooks')]}")
    else:
        _sb = args.source_base.rstrip("/")
        if not _sb.startswith("/Workspace"):
            _sb = "/Workspace/" + _sb.lstrip("/")
        source_prefix = _sb + "/notebooks"

    print(f"Found {len(tasks)} notebook task(s):")
    for t in tasks:
        deps_str = f" (depends: {', '.join(t['depends_on'])})" if t["depends_on"] else ""
        print(f"  {t['task_key']}: {os.path.basename(t['notebook_path'])}{deps_str}")

    # ── Step 3: Connect to cluster and validate all notebooks exist ──
    print(f"\nConnecting to cluster {args.cluster}...")
    session = AIDPSession(lake_ocid=args.lake_ocid, workspace_id=args.workspace_id,
                          cluster_id=args.cluster, oci_profile=args.oci_profile, session_name=job_data.get("key") or f"dag_{uuid.uuid4().hex[:8]}")
    await session.connect()

    print("Validating notebook paths...")
    valid, missing = await validate_notebooks_exist(session, tasks)

    if missing:
        print(f"\nERROR: {len(missing)} notebook(s) NOT FOUND on cluster:")
        for m in missing:
            print(f"  ! {m['task_key']}: {m['notebook_path']}")
        print("\nJob cannot proceed — all notebooks must exist before migration.")
        print("Upload the missing notebooks to the workspace and retry.")
        await session.close()
        sys.exit(1)

    print(f"All {len(valid)} notebook(s) validated ✓")

    # ── Step 4: Discover %run dependencies ──
    print("\nScanning %run dependencies...")
    run_deps = await discover_run_deps_for_tasks(session, tasks, base_prefix, source_prefix)

    # ── Step 4b (Fix 4): scan each task notebook for widget/parameter reads ──
    # This surfaces widget dependencies BEFORE migration starts. Reads that
    # can't be resolved from base_parameters, workflow parameters, --param
    # CLI, or in-source widgets.text() defaults would otherwise cause the
    # migrated notebook to fail on eval(None) / NameError cascades at run
    # time (per Navi AutoFL 2026-07-25 root-cause analysis).
    # Attached to each task entry in the manifest; consumers use .get(...) so
    # this is a purely additive schema change.
    print("\nScanning widget parameter reads...")
    widget_reads = await discover_widget_reads_for_tasks(session, tasks)
    _total_widgets = sum(len(v.get("reads", [])) for v in widget_reads.values())
    print(f"Widget reads: {_total_widgets} total across {len(tasks)} task(s)")

    await session.close()

    # Check for missing external deps
    missing_ext = collect_missing_external(run_deps)
    if missing_ext:
        print(f"\nERROR: {len(missing_ext)} external dependency notebook(s) NOT FOUND:")
        for m in missing_ext:
            print(f"  ! {m['path']}")
            for ref in m["referenced_by"]:
                print(f"    referenced by: {ref}")
        print("\nJob cannot proceed — all %run dependencies must exist.")
        print("Upload the missing notebooks to the workspace and retry.")
        sys.exit(1)

    # ── Step 4c (Fix 6): fetch parameters from a prior successful run ──
    # Called when --params-from-run <RUN_KEY> is provided. Populates every
    # widget name (from Fix 4 extraction) with the value that run received
    # from its external trigger, closing the gap where the workflow spec
    # itself has no static params.
    run_parameters = {}
    if args.params_from_run:
        print(f"\nFetching parameters from run: {args.params_from_run}")
        run_parameters = fetch_run_parameters(
            args.workspace_id, args.params_from_run,
            lake_ocid=args.lake_ocid, oci_profile=args.oci_profile,
        )
        if run_parameters:
            print(f"Run parameters found: {len(run_parameters)} key(s): "
                  f"{sorted(run_parameters.keys())}")
        else:
            print(f"WARNING: no parameters retrieved from run "
                  f"{args.params_from_run} — the manifest's parameters will "
                  f"still be populated from widget-read names (with empty "
                  f"placeholders), but you'll need to fill in values manually.")

    # ── Step 5: Build execution layers ──
    layers = build_execution_layers(tasks)

    print(f"\nExecution Layers ({len(layers)} layers):")
    for i, layer in enumerate(layers):
        print(f"  Layer {i}: {layer}")

    if args.validate_only:
        # Print task graph with %run deps
        print(f"\n{'='*60}")
        print(f"Task Graph: {job_name}")
        print(f"{'='*60}")
        for task in tasks:
            key = task["task_key"]
            deps_str = f" → depends: [{', '.join(task['depends_on'])}]" if task["depends_on"] else ""
            print(f"  {key}{deps_str}")
            for rd in run_deps.get(key, []):
                loc = rd.get("location", "?")
                exists = "✓" if rd.get("exists") else "✗"
                print(f"    %run [{loc}] {rd['path']} {exists}")
        return

    # ── Step 6: Build and write manifest ──
    manifest = build_manifest(job_name, tasks, layers, run_deps, job_data,
                              base_prefix, widget_reads=widget_reads,
                              run_parameters=run_parameters,
                              source_prefix=source_prefix)

    total_tasks = len(manifest["jobs"][0]["tasks"])
    print(f"\nJob: {job_name}")
    print(f"Tasks: {total_tasks}")
    print(f"Layers: {len(layers)}")

    if args.output:
        os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
        with open(args.output, "w") as f:
            json.dump(manifest, f, indent=2)
        print(f"Manifest written to {args.output}")
    else:
        print(f"\n{json.dumps(manifest, indent=2)}")


if __name__ == "__main__":
    asyncio.run(main())
