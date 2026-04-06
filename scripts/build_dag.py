#!/usr/bin/env python3
"""
Build DAG from notebook %run dependencies.
=============================================
Given a root notebook or directory on AIDP, discovers all %run and
dbutils.notebook.run dependencies, builds a DAG, and outputs a
job manifest entry that job_migrate.py can consume.

Usage:
    python3 build_dag.py --root "Users/gaurav.jain@navi.com/UPI/Sigmoid_Optimizer_Realtime" \
        --entry "4_Budget_Calculation_Automated.ipynb" \
        --job-name "Sigmoid_Optimizer_Realtime" \
        --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89

    # Just print the dependency graph
    python3 build_dag.py --root "Users/gaurav.jain@navi.com/UPI/Sigmoid_Optimizer_Realtime" --graph-only
"""

import argparse
import asyncio
import json
import os
import re
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from aidp_executor import AIDPSession

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CLUSTER = "2ff36c98-8ff5-47ae-8191-9b401b341d89"


def unwrap(outputs):
    """Extract text from AIDP session outputs, handling JSON wrapping."""
    from context_tools import _unwrap_aidp_text
    text = ""
    seen = set()
    for o in outputs:
        if o.get("type") == "stream":
            raw = o.get("text", "")
            val = _unwrap_aidp_text(raw)
            if val not in seen:
                text += val
                seen.add(val)
        elif o.get("type") == "execute_result":
            data = o.get("data", {})
            raw = data.get("text/plain", "")
            val = _unwrap_aidp_text(raw)
            if val not in seen:
                text += val
                seen.add(val)
    return text


async def discover_notebooks(session, workspace_root):
    """List all .ipynb files under a workspace directory."""
    result = await session.execute(f"""
import os, json
base = "/Workspace/{workspace_root}"
nbs = []
for root, dirs, files in os.walk(base):
    for f in files:
        if f.endswith(".ipynb"):
            nbs.append(os.path.join(root, f)[len(base)+1:])
print(json.dumps(nbs))
""", timeout=60)
    output = unwrap(result.get("outputs", []))
    try:
        return json.loads(output)
    except:
        print(f"ERROR discovering notebooks: {output[:200]}")
        return []


async def extract_dependencies(session, workspace_root):
    """Extract %run and notebook.run dependencies from all notebooks."""
    result = await session.execute(f"""
import json, os, re

base = "/Workspace/{workspace_root}"
deps = {{}}

for root, dirs, files in os.walk(base):
    for f in files:
        if not f.endswith(".ipynb"):
            continue
        path = os.path.join(root, f)
        rel = path[len(base)+1:]
        try:
            with open(path) as fh:
                nb = json.load(fh)
            runs = []
            cell_count = 0
            code_cells = 0
            for cell in nb.get("cells", []):
                cell_count += 1
                src = "".join(cell.get("source", []))
                if cell.get("cell_type") == "code" and src.strip():
                    code_cells += 1

                # %run
                for m in re.findall(r'%run\\s+([^\\n#]+)', src):
                    target = m.strip()
                    if target.startswith("./"):
                        d = os.path.dirname(rel)
                        target = os.path.join(d, target[2:]) if d else target[2:]
                    elif target.startswith("/Workspace/{workspace_root}/"):
                        target = target[len("/Workspace/{workspace_root}/"):]
                    elif target.startswith("/Workspace/{workspace_root}"):
                        target = target[len("/Workspace/{workspace_root}"):]
                        if target.startswith("/"):
                            target = target[1:]
                    target = target.strip()
                    if not target.endswith(".ipynb"):
                        target += ".ipynb"
                    runs.append(target)

                # dbutils.notebook.run
                for m in re.findall(r'notebook\\.run\\s*\\(\\s*["\\'](.*?)["\\'\\)]', src):
                    target = m.strip()
                    if target.startswith("/Workspace/{workspace_root}/"):
                        target = target[len("/Workspace/{workspace_root}/"):]
                    if not target.endswith(".ipynb"):
                        target += ".ipynb"
                    runs.append(target)

            deps[rel] = {{"runs": runs, "cells": cell_count, "code_cells": code_cells}}
        except Exception as e:
            deps[rel] = {{"runs": [], "cells": 0, "code_cells": 0, "error": str(e)[:100]}}

print(json.dumps(deps))
""", timeout=120)
    output = unwrap(result.get("outputs", []))
    try:
        return json.loads(output)
    except:
        print(f"ERROR extracting deps: {output[:500]}")
        return {}


def build_layers(deps, entry_points=None):
    """Build execution layers from dependency graph.
    Layer 0 = leaves (no deps), Layer N = depends on Layer N-1."""

    all_nbs = set(deps.keys())

    # Build reverse dep map: what does each notebook depend on?
    nb_deps = {}
    for nb, info in deps.items():
        nb_deps[nb] = set(info.get("runs", []))

    # If entry points specified, only include notebooks reachable from them
    if entry_points:
        reachable = set()
        queue = list(entry_points)
        while queue:
            nb = queue.pop(0)
            if nb in reachable:
                continue
            reachable.add(nb)
            for dep in nb_deps.get(nb, []):
                if dep in all_nbs:
                    queue.append(dep)
        all_nbs = reachable

    # Topological sort into layers
    layers = []
    assigned = set()
    remaining = set(all_nbs)

    while remaining:
        # Find notebooks whose deps are all assigned
        layer = []
        for nb in remaining:
            unmet = nb_deps.get(nb, set()) - assigned
            # Only count deps that are in our set
            unmet = unmet & all_nbs
            if not unmet:
                layer.append(nb)

        if not layer:
            # Circular dependency - break by picking one
            layer = [next(iter(remaining))]
            print(f"WARNING: Circular dependency detected, breaking with {layer[0]}")

        layers.append(sorted(layer))
        assigned.update(layer)
        remaining -= set(layer)

    return layers


def build_manifest_entry(job_name, workspace_root, layers, deps, parameters=None):
    """Build a job manifest entry compatible with job_migrate.py."""
    tasks = []
    for i, layer in enumerate(layers):
        for nb in layer:
            task_key = os.path.splitext(os.path.basename(nb))[0]
            # Deduplicate task keys
            existing_keys = [t["task_key"] for t in tasks]
            if task_key in existing_keys:
                task_key = f"{task_key}_{i}"

            info = deps.get(nb, {})
            depends_on = []
            for dep in info.get("runs", []):
                dep_key = os.path.splitext(os.path.basename(dep))[0]
                if dep_key in existing_keys:
                    depends_on.append(dep_key)

            tasks.append({
                "task_key": task_key,
                "notebook_path": f"/Workspace/{workspace_root}/{nb}",
                "depends_on": depends_on,
                "base_parameters": {},
                "resolved_path": f"{workspace_root}/{nb}",
                "resolution_status": "direct",
                "cells": info.get("cells", 0),
                "code_cells": info.get("code_cells", 0),
            })

    return {
        "job_name": job_name,
        "job_id": 0,
        "tasks": tasks,
        "parameters": parameters or {},
        "layers": [sorted(layer) for layer in layers],
    }


async def main():
    from aidp_executor import DEFAULT_LAKE_OCID, DEFAULT_WORKSPACE_ID, DEFAULT_OCI_PROFILE
    parser = argparse.ArgumentParser(description="Build DAG from notebook dependencies")
    parser.add_argument("--root", required=True, help="Workspace root path (e.g. Users/gaurav.jain@navi.com/UPI/Sigmoid_Optimizer_Realtime)")
    parser.add_argument("--entry", help="Entry point notebook(s), comma-separated. If omitted, includes all.")
    parser.add_argument("--job-name", help="Job name for manifest entry")
    parser.add_argument("--cluster", default=DEFAULT_CLUSTER,
                        help="AIDP cluster ID (default: %(default)s)")
    parser.add_argument("--graph-only", action="store_true", help="Just print the dependency graph")
    parser.add_argument("--output", help="Output file for manifest entry (default: stdout)")
    # AIDP environment — override these for non-Navi deployments
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID,
                        help="AIDP data lake OCID (default: %(default)s)")
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID,
                        help="AIDP workspace UUID (default: %(default)s)")
    parser.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE,
                        help="OCI config profile name in ~/.oci/config (default: %(default)s)")
    args = parser.parse_args()

    session = AIDPSession(lake_ocid=args.lake_ocid, workspace_id=args.workspace_id,
                          cluster_id=args.cluster, oci_profile=args.oci_profile)
    await session.connect()

    print(f"Discovering notebooks in /Workspace/{args.root}/ ...")
    notebooks = await discover_notebooks(session, args.root)
    print(f"Found {len(notebooks)} notebooks")

    print("Extracting dependencies...")
    deps = await extract_dependencies(session, args.root)
    print(f"Analyzed {len(deps)} notebooks")

    await session.close()

    # Print dependency graph
    if args.graph_only or not args.job_name:
        print(f"\n{'='*60}")
        print(f"Dependency Graph: {args.root}")
        print(f"{'='*60}")
        for nb in sorted(deps.keys()):
            info = deps[nb]
            runs = info.get("runs", [])
            cells = info.get("code_cells", 0)
            prefix = f"[{cells} cells]"
            if runs:
                print(f"  {prefix:12s} {nb}")
                for r in runs:
                    exists = r in deps
                    marker = "+" if exists else "?"
                    print(f"              [{marker}] -> {r}")
            else:
                print(f"  {prefix:12s} {nb} (leaf)")

        if args.graph_only:
            return

    # Build layers
    entry_points = None
    if args.entry:
        entry_points = []
        for e in args.entry.split(","):
            e = e.strip()
            if not e.endswith(".ipynb"):
                e += ".ipynb"
            entry_points.append(e)

    layers = build_layers(deps, entry_points)

    print(f"\n{'='*60}")
    print(f"Execution Layers ({len(layers)} layers)")
    print(f"{'='*60}")
    for i, layer in enumerate(layers):
        print(f"  Layer {i}: {layer}")

    # Build manifest
    job_name = args.job_name or os.path.basename(args.root)
    entry = build_manifest_entry(job_name, args.root, layers, deps)

    print(f"\nJob: {job_name}")
    print(f"Tasks: {len(entry['tasks'])}")
    print(f"Layers: {len(layers)}")

    if args.output:
        with open(args.output, "w") as f:
            json.dump(entry, f, indent=2)
        print(f"Manifest written to {args.output}")
    else:
        print(f"\n{json.dumps(entry, indent=2)}")


if __name__ == "__main__":
    asyncio.run(main())
