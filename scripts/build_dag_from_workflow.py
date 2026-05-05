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
import sys
import uuid

import oci
import requests as http_requests

_scripts_dir = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _scripts_dir)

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

# Reuse helpers from build_dag.
# 'unwrap' was added after the initial workspace deploy — fall back to an
# inline copy so this script works against older build_dag.py on disk.
from build_dag import (
    run, scan_external_notebook, _normalize_ws_path,
    collect_missing_external, MAX_RECURSION_DEPTH,
)
try:
    from build_dag import unwrap
except ImportError:
    import json as _json_u, re as _re_u

    def unwrap(outputs):
        def _unwrap(raw):
            if not raw:
                return ""
            try:
                items = _json_u.loads(raw, strict=False)
                if isinstance(items, list):
                    parts = [i["value"] for i in items if isinstance(i, dict) and "value" in i]
                    if parts:
                        return "".join(parts)
            except Exception:
                pass
            if "][" in raw:
                extracted = []
                for chunk in _re_u.split(r'\]\s*\[', raw):
                    chunk = chunk.strip()
                    if not chunk.startswith("["):
                        chunk = "[" + chunk
                    if not chunk.endswith("]"):
                        chunk = chunk + "]"
                    try:
                        items = _json_u.loads(chunk, strict=False)
                        if isinstance(items, list):
                            for item in items:
                                if isinstance(item, dict) and "value" in item:
                                    extracted.append(item["value"])
                    except Exception:
                        pass
                if extracted:
                    deduped = []
                    for e in extracted:
                        if not deduped or e != deduped[-1]:
                            deduped.append(e)
                    return "".join(deduped)
            return raw

        text, seen = "", set()
        for o in outputs:
            if o.get("type") == "stream":
                val = _unwrap(o.get("text", ""))
            elif o.get("type") == "execute_result":
                val = _unwrap(o.get("data", {}).get("text/plain", ""))
            else:
                continue
            if val not in seen:
                text += val
                seen.add(val)
        return text

# ─── AIDP Environment Defaults ──────────────────────────────────────

AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
DEFAULT_LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_OCI_PROFILE = "NAVI"
DEFAULT_CLUSTER = "2ff36c98-8ff5-47ae-8191-9b401b341d89"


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

async def discover_run_deps_for_tasks(session, tasks):
    """For each task notebook, discover %run / notebook.run dependencies.

    Returns {task_key: [run_dep_entry, ...]} using the same recursive
    scanning logic as build_dag.py.
    """
    # Cache for external deps (shared across all tasks)
    _ext_cache = {}
    all_task_paths = {t["notebook_path"] for t in tasks}

    async def _resolve_dep(path, depth):
        """Recursively resolve a single notebook's deps."""
        norm = _normalize_ws_path(path)
        if norm in _ext_cache:
            return _ext_cache[norm]

        if depth >= MAX_RECURSION_DEPTH:
            entry = {"path": norm, "location": "external", "exists": None,
                     "nested_deps": [], "note": "max recursion depth reached"}
            _ext_cache[norm] = entry
            return entry

        # Mark in-progress (cycle detection)
        _ext_cache[norm] = {"path": norm, "location": "external", "exists": None,
                            "nested_deps": [], "note": "circular dependency"}

        exists, child_runs = await scan_external_notebook(session, path)

        # Try name variants if not found: space↔underscore, hyphen→underscore
        if not exists:
            variants = set()
            # space <-> underscore
            alt = path.replace(" ", "_") if " " in path else path.replace("_", " ")
            variants.add(_normalize_ws_path(alt))
            # hyphen -> underscore
            if "-" in path:
                variants.add(_normalize_ws_path(path.replace("-", "_")))
            # space->underscore AND hyphen->underscore combined
            if " " in path or "-" in path:
                variants.add(_normalize_ws_path(path.replace(" ", "_").replace("-", "_")))
            variants.discard(norm)  # don't retry the original
            for alt in variants:
                alt_exists, alt_runs = await scan_external_notebook(session, alt)
                if alt_exists:
                    print(f"    -> Resolved via variant: {norm} -> {alt}")
                    norm = alt
                    exists, child_runs = alt_exists, alt_runs
                    break

        nested = []
        seen_children = set()
        if exists and child_runs:
            for child_path in child_runs:
                child_norm = _normalize_ws_path(child_path)
                if child_norm in seen_children:
                    continue
                seen_children.add(child_norm)
                if child_norm in all_task_paths:
                    nested.append({"path": child_norm, "location": "task",
                                   "exists": True, "nested_deps": []})
                else:
                    child_entry = await _resolve_dep(child_path, depth + 1)
                    nested.append(child_entry)

        entry = {"path": norm, "location": "external", "exists": exists,
                 "nested_deps": nested}
        _ext_cache[norm] = entry
        return entry

    run_deps = {}
    for task in tasks:
        path = task["notebook_path"]
        print(f"  Scanning %run deps: {task['task_key']} ({os.path.basename(path)})")
        exists, direct_runs = await scan_external_notebook(session, path)

        # Deduplicate %run targets (same notebook referenced multiple times)
        seen_targets = set()
        unique_runs = []
        for target in direct_runs:
            norm = _normalize_ws_path(target)
            if norm not in seen_targets:
                seen_targets.add(norm)
                unique_runs.append(target)

        task_deps = []
        for target in unique_runs:
            target_norm = _normalize_ws_path(target)
            if target_norm in all_task_paths:
                task_deps.append({"path": target_norm, "location": "task",
                                  "exists": True, "nested_deps": []})
            else:
                print(f"    External dep: {target_norm}")
                entry = await _resolve_dep(target, 0)
                task_deps.append(entry)

        run_deps[task["task_key"]] = task_deps

    return run_deps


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


def build_manifest(job_name, tasks, layers, run_deps, job_data):
    """Build manifest compatible with job_migrate.py.

    Uses the AIDP workflow's task structure + %run deps.
    """
    task_entries = []
    for task in tasks:
        key = task["task_key"]
        path = task["notebook_path"]

        task_entry = {
            "task_key": key,
            "notebook_path": path,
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
    if default_cluster:
        job_entry["default_cluster"] = default_cluster

    return {"jobs": [job_entry]}


# ─── Main ───────────────────────────────────────────────────────────

async def main():
    from aidp_executor import DEFAULT_LAKE_OCID, DEFAULT_WORKSPACE_ID, DEFAULT_OCI_PROFILE

    parser = argparse.ArgumentParser(
        description="Build DAG from AIDP workflow/job definition")
    parser.add_argument("--job-key", required=True,
                        help="AIDP job key (UUID) from the workflow")
    parser.add_argument("--job-name",
                        help="Job name for manifest (default: from workflow)")
    parser.add_argument("--cluster", default=DEFAULT_CLUSTER,
                        help="AIDP cluster ID for scanning notebooks (default: %(default)s)")
    parser.add_argument("--output",
                        help="Output file for manifest (default: stdout)")
    parser.add_argument("--validate-only", action="store_true",
                        help="Only validate notebooks exist and print task graph")
    # AIDP environment
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID,
                        help="AIDP data lake OCID (default: %(default)s)")
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID,
                        help="AIDP workspace UUID (default: %(default)s)")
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
    run_deps = await discover_run_deps_for_tasks(session, tasks)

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
    manifest = build_manifest(job_name, tasks, layers, run_deps, job_data)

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
