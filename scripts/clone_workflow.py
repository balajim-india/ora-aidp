#!/usr/bin/env python3
"""
Clone AIDP Workflow with Migrated Notebook Paths
==================================================
Fetches an existing AIDP workflow, replaces each task's notebookPath
with the migrated path from a migration registry, and creates a new
workflow via the AIDP Job API.

Everything else (tasks, dependencies, clusters, parameters, timeouts)
is preserved exactly as the original.

Usage:
    # Dry run — see the payload without creating anything
    python3 clone_workflow.py \
        --job-key 0089e19a-dc56-46f3-932f-5e0580df456e \
        --registry reports/behavioral_registry.json \
        --dry-run

    # Create the cloned workflow
    python3 clone_workflow.py \
        --job-key 0089e19a-dc56-46f3-932f-5e0580df456e \
        --registry reports/behavioral_registry.json
"""

import argparse
import copy
import json
import os
import re
import sys
import urllib.parse
from datetime import datetime

import requests as http_requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from aidp_executor import get_oci_signer, REGION_MAP

# ─── Defaults (NAVI environment) ──────────────────────────────────────

DEFAULT_LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_OCI_PROFILE = "NAVI"


def tprint(*args, **kwargs):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}]", *args, **kwargs)


def _get_region(lake_ocid):
    parts = lake_ocid.split(".")
    region_code = parts[3] if len(parts) > 3 else "bom"
    return REGION_MAP.get(region_code, "ap-mumbai-1")


def _api_base(lake_ocid):
    region = _get_region(lake_ocid)
    return f"https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{lake_ocid}"


# ─── AIDP Job API ─────────────────────────────────────────────────────

def fetch_job(workspace_id, job_key, lake_ocid, oci_profile):
    """GET /workspaces/{ws}/jobs/{key} → full job definition."""
    _, signer = get_oci_signer(oci_profile)
    url = f"{_api_base(lake_ocid)}/workspaces/{workspace_id}/jobs/{job_key}"
    resp = http_requests.get(url, auth=signer, headers={"Content-Type": "application/json"})
    if resp.status_code != 200:
        print(f"ERROR: GET /jobs/{job_key} failed: HTTP {resp.status_code}")
        print(f"  {resp.text[:500]}")
        sys.exit(1)
    return resp.json()


def create_job(workspace_id, payload, lake_ocid, oci_profile):
    """POST /workspaces/{ws}/jobs → create job shell, return response with key."""
    _, signer = get_oci_signer(oci_profile)
    url = f"{_api_base(lake_ocid)}/workspaces/{workspace_id}/jobs"
    resp = http_requests.post(url, json=payload, auth=signer,
                              headers={"Content-Type": "application/json"})
    if resp.status_code not in (200, 201, 202):
        print(f"ERROR: POST /jobs failed: HTTP {resp.status_code}")
        print(f"  {resp.text[:500]}")
        sys.exit(1)
    return resp.json()


def update_job(workspace_id, job_key, payload, lake_ocid, oci_profile):
    """PUT /workspaces/{ws}/jobs/{key} → update job with tasks."""
    _, signer = get_oci_signer(oci_profile)
    url = f"{_api_base(lake_ocid)}/workspaces/{workspace_id}/jobs/{job_key}"
    resp = http_requests.put(url, json=payload, auth=signer,
                             headers={"Content-Type": "application/json"})
    if resp.status_code not in (200, 201, 202):
        print(f"ERROR: PUT /jobs/{job_key} failed: HTTP {resp.status_code}")
        print(f"  {resp.text[:500]}")
        sys.exit(1)
    return resp.json()


# ─── Registry ─────────────────────────────────────────────────────────

def _normalize_key(path):
    """Normalize notebook path to registry key form.
    Matches normalize_nb_path() in job_migrate.py: strip /Workspace/, strip
    Users/ prefix, strip leading /, replace spaces with underscores."""
    if path.startswith("/Workspace/"):
        path = path[len("/Workspace/"):]
    if path.startswith("Users/"):
        path = path[len("Users/"):]
    if path.startswith("/"):
        path = path[1:]
    path = path.replace(" ", "_")
    return path


def load_registry(registry_path):
    """Load migration_registry.json from local file."""
    with open(registry_path) as f:
        reg = json.load(f)
    tprint(f"Registry loaded: {len(reg)} entries from {registry_path}")
    return reg


def resolve_migrated_path(original_path, registry):
    """Look up migrated path from registry, trying normalization variants.

    Registry keys may carry the original path in several shapes:
      - relative path without prefix (e.g. GIT/foo/bar.ipynb)
      - with Users/ prefix (e.g. Users/alice@x.com/foo/bar.ipynb)
      - with /Workspace/ prefix (e.g. /Workspace/Users/alice@x.com/foo/bar.ipynb)
      - relative to a user's home, with the Users/<email>/ prefix stripped
        (e.g. .bundle/Monitoring/dev/files/x.ipynb — common for Databricks
        Asset Bundles where the registry key is the bundle-relative path).
    Try each variant against the registry so any of these encodings match.
    As a final fallback, try suffix-matching every registry key against the
    workflow path — catches the long-tail of shapes we did not anticipate.
    """
    key = _normalize_key(original_path)

    # Build candidate keys from the original path, covering all common
    # registry-key shapes. Order matters: prefer fuller matches first.
    raw = original_path.replace(" ", "_")
    stripped_ws = raw[len("/Workspace/"):] if raw.startswith("/Workspace/") else raw
    stripped_ws = stripped_ws.lstrip("/")
    # Also strip the Users/<email>/ prefix — some registry keys are stored
    # relative to the user's home directory rather than the workspace root.
    stripped_user = re.sub(r"^Users/[^/]+/", "", stripped_ws)

    candidates = []
    for c in (raw, stripped_ws, stripped_user, key):
        if c and c not in candidates:
            candidates.append(c)

    # Expand each candidate with/without .ipynb suffix variants
    expanded = []
    for c in candidates:
        if c not in expanded:
            expanded.append(c)
        if c.endswith(".ipynb"):
            stem = c[:-6]
            if stem not in expanded:
                expanded.append(stem)
        else:
            withext = c + ".ipynb"
            if withext not in expanded:
                expanded.append(withext)

    for c in expanded:
        entry = registry.get(c)
        if entry and entry.get("migrated_path"):
            return entry["migrated_path"]

    # Fallback: basename only (registry may have filename keys)
    basename = os.path.basename(key)
    for c in (basename, basename + ".ipynb" if not basename.endswith(".ipynb") else basename):
        entry = registry.get(c)
        if entry and entry.get("migrated_path"):
            return entry["migrated_path"]

    # Fallback: last 2 path segments (e.g. Early_Rewards/notebook.ipynb)
    parts = key.replace("\\", "/").split("/")
    if len(parts) >= 2:
        rel2 = "/".join(parts[-2:])
        entry = registry.get(rel2)
        if entry and entry.get("migrated_path"):
            return entry["migrated_path"]

    # Last resort: suffix-match every registry key against the workflow path.
    # Catches keys whose shape we did not anticipate above. Match by full key
    # equality at a path boundary so a key for "foo.ipynb" does not accidentally
    # resolve a path like ".../barfoo.ipynb".
    norm_path = ("/" + stripped_ws).replace("//", "/")
    for reg_key, entry in registry.items():
        if not entry or not entry.get("migrated_path"):
            continue
        if not reg_key:
            continue
        rk = reg_key.lstrip("/")
        if norm_path.endswith("/" + rk) or norm_path == "/" + rk:
            return entry["migrated_path"]

    return None


# ─── Clone Logic ──────────────────────────────────────────────────────

def clone_workflow(job_data, registry):
    """Build cloned job payload with migrated notebook paths.

    Returns (payload, resolved, unresolved) where:
      payload    — the PUT body ready for the API
      resolved   — list of (task_key, original, migrated) tuples
      unresolved — list of (task_key, original) tuples that had no registry entry
    """
    original_name = job_data.get("name", "workflow")
    clone_name = f"clone_{original_name}"

    resolved = []
    unresolved = []

    # Deep-copy tasks, swap notebookPath to the migrated location.
    cloned_tasks = []
    for task in job_data.get("tasks", []):
        if task.get("type") != "NOTEBOOK_TASK":
            cloned_tasks.append(task)
            continue

        original_path = task.get("notebookPath", "")
        migrated = resolve_migrated_path(original_path, registry)
        if migrated:
            # Collapse accidental // (an OUTPUT_BASE trailing-slash artifact,
            # e.g. /Workspace/ai_dbx_migrated//ai_tool_...): AIDP parses the path
            # into nodes and rejects the empty segment as "empty node name @27"
            # (27 = the character position of the second slash).
            migrated = re.sub(r"(?<!:)/{2,}", "/", migrated)
            resolved.append((task["taskKey"], original_path, migrated))
        else:
            unresolved.append((task["taskKey"], original_path))

        cloned_task = copy.deepcopy(task)
        if migrated:
            cloned_task["notebookPath"] = migrated
        cloned_tasks.append(cloned_task)

    # Build payload — keep everything from original, override name and tasks
    payload = {
        "name": clone_name,
        "path": job_data.get("path", "/Workspace/jobs"),
        "description": job_data.get("description", ""),
        "maxConcurrentRuns": job_data.get("maxConcurrentRuns", 1),
        "jobClusters": job_data.get("jobClusters", []),
        "tasks": cloned_tasks,
    }
    # Preserve job-level parameters if present
    if job_data.get("parameters"):
        payload["parameters"] = job_data["parameters"]

    return payload, resolved, unresolved


def parse_parameter_overrides(raw_values):
    """Parse repeatable CLI key=value strings into a validated dictionary."""
    overrides = {}
    for raw in raw_values or []:
        if "=" not in raw:
            raise ValueError(f"Invalid --param {raw!r}; expected key=value")
        key, value = raw.split("=", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"Invalid --param {raw!r}; parameter name is empty")
        overrides[key] = value
    return overrides


def apply_parameter_overrides(payload, overrides):
    """Apply runbook overrides as job parameters and matching task parameters.

    AIDP task parameters are lists of ``{"name": ..., "value": ...}``
    objects. The source workflow can declare the names with empty values;
    copying it verbatim therefore loses the concrete values used during
    migration. Every runbook override is added to the cloned workflow's
    job-level parameters so it is visible in the workflow UI and available to
    every task. Matching task declarations are also populated for compatibility
    with notebook-task parameter injection.

    Returns ``(applied, unmatched)`` where applied contains
    ``(scope, name, value)`` tuples for audit logging.
    """
    if not overrides:
        return [], []

    applied = []
    matched_names = set()

    def apply_list(parameters, scope):
        if not isinstance(parameters, list):
            return
        for parameter in parameters:
            if not isinstance(parameter, dict):
                continue
            name = parameter.get("name")
            if name not in overrides:
                continue
            value = str(overrides[name])
            parameter["value"] = value
            matched_names.add(name)
            applied.append((scope, name, value))

    job_parameters = payload.setdefault("parameters", [])
    if not isinstance(job_parameters, list):
        job_parameters = []
        payload["parameters"] = job_parameters
    job_by_name = {
        parameter.get("name"): parameter
        for parameter in job_parameters
        if isinstance(parameter, dict) and parameter.get("name")
    }
    for name, raw_value in overrides.items():
        value = str(raw_value)
        parameter = job_by_name.get(name)
        if parameter is None:
            parameter = {"name": name, "value": value}
            job_parameters.append(parameter)
            job_by_name[name] = parameter
        else:
            parameter["value"] = value
        matched_names.add(name)
        applied.append(("job", name, value))

    for task in payload.get("tasks", []):
        apply_list(task.get("parameters"), f"task:{task.get('taskKey', '?')}")

    unmatched = sorted(set(overrides) - matched_names)
    return applied, unmatched


# ─── Main ─────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Clone an AIDP workflow with migrated notebook paths")
    parser.add_argument("--job-key", required=True,
                        help="Existing workflow job key (UUID)")
    parser.add_argument("--registry", required=True,
                        help="Local path to migration_registry.json")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print payload without creating the workflow")
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID,
                        help="AIDP lake OCID (default: NAVI)")
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID,
                        help="AIDP workspace UUID (default: NAVI)")
    parser.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE,
                        help="OCI config profile (default: NAVI)")
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help=(
            "Override a matching job/task parameter value in the clone. "
            "Repeat for multiple parameters."
        ),
    )
    args = parser.parse_args()

    # Step 1: Fetch existing workflow
    tprint(f"Fetching workflow: {args.job_key}")
    job_data = fetch_job(args.workspace_id, args.job_key,
                         args.lake_ocid, args.oci_profile)
    tprint(f"Workflow: {job_data.get('name')} — {len(job_data.get('tasks', []))} tasks")

    # Step 2: Load registry
    registry = load_registry(args.registry)

    # Step 3: Build cloned payload with migrated paths
    payload, resolved, unresolved = clone_workflow(job_data, registry)
    try:
        parameter_overrides = parse_parameter_overrides(args.param)
    except ValueError as exc:
        parser.error(str(exc))
    applied_parameters, unmatched_parameters = apply_parameter_overrides(
        payload, parameter_overrides
    )

    # Print mapping summary
    tprint(f"\nPath mappings ({len(resolved)} resolved, {len(unresolved)} unresolved):")
    for task_key, orig, mig in resolved:
        print(f"  OK  {task_key}")
        print(f"      {orig}")
        print(f"   -> {mig}")
    for task_key, orig in unresolved:
        print(f"  MISSING  {task_key}")
        print(f"           {orig}")

    if parameter_overrides:
        tprint(f"\nParameter overrides ({len(applied_parameters)} applied):")
        for scope, name, value in applied_parameters:
            print(f"  OK  {scope}  {name}={value}")
        for name in unmatched_parameters:
            print(
                f"  SKIP  {name}={parameter_overrides[name]} "
                "(not declared by the source workflow)"
            )

    if unresolved:
        print(f"\nERROR: {len(unresolved)} task(s) have no migrated path in registry. Cannot clone.")
        sys.exit(1)

    # Step 4: Dry run or create
    if args.dry_run:
        tprint("\n--dry-run: payload that would be sent:\n")
        print(json.dumps(payload, indent=2))
        return

    # Step 5: Create OR update. If a workflow with this name already exists
    # (from a prior run of this script), PUT the new payload onto the existing
    # key rather than POSTing a fresh one — POST would 409 on the duplicate
    # name (AIDP enforces name uniqueness within a workspace).
    _, _signer = get_oci_signer(args.oci_profile)
    _base = _api_base(args.lake_ocid)
    _list_url = f"{_base}/workspaces/{args.workspace_id}/jobs"
    _existing_key = None
    _next = None
    while True:
        _u = _list_url if not _next else f"{_list_url}?page={urllib.parse.quote(_next)}"
        _r = http_requests.get(_u, auth=_signer)
        if _r.status_code != 200:
            break
        for _j in (_r.json().get("items") or []):
            if (_j.get("name") or "") == payload["name"]:
                _existing_key = _j.get("key")
                break
        if _existing_key:
            break
        _next = _r.headers.get("opc-next-page")
        if not _next:
            break

    if _existing_key:
        tprint(f"Workflow '{payload['name']}' already exists (key={_existing_key}) — updating in place")
        new_key = _existing_key
    else:
        shell = {
            "name": payload["name"],
            "path": payload["path"],
            "description": payload.get("description", ""),
            "maxConcurrentRuns": payload.get("maxConcurrentRuns", 1),
        }
        tprint(f"Creating job shell: {shell['name']}")
        created = create_job(args.workspace_id, shell, args.lake_ocid, args.oci_profile)
        new_key = created.get("key")
        tprint(f"Job shell created: key={new_key}")

    # Step 6: PUT to add/replace tasks
    tprint(f"{'Updating' if _existing_key else 'Adding'} {len(payload['tasks'])} tasks to {new_key}")
    update_job(args.workspace_id, new_key, payload, args.lake_ocid, args.oci_profile)

    tprint(f"\n{'='*60}")
    tprint(f"Cloned workflow created successfully!")
    tprint(f"{'='*60}")
    tprint(f"  Original Workflow Name: {job_data.get('name')}")
    tprint(f"  Original Workflow ID:   {args.job_key}")
    tprint(f"  New Workflow Name:      {payload['name']}")
    tprint(f"  New Workflow ID:        {new_key}")
    tprint(f"  Tasks:                  {len(payload['tasks'])}")
    tprint(f"{'='*60}")


if __name__ == "__main__":
    main()
