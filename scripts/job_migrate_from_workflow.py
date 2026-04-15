#!/usr/bin/env python3
"""
Workflow-based Job Migration
==============================
Single-command migration from an AIDP workflow/job definition.
Fetches the job from the AIDP Job API, validates all notebooks exist,
discovers %run dependencies, and runs the full migration pipeline.

Combines build_dag_from_workflow.py (manifest generation) with
job_migrate.py (migration execution) into one step.

Usage:
    # Full migration from workflow
    python3 job_migrate_from_workflow.py \\
        --job-key 0089e19a-dc56-46f3-932f-5e0580df456e \\
        --job-name "behavioral_workflow" \\
        --cluster d899d6c4-d53a-447f-8e68-24949eaa2a9e \\
        --output-base /Workspace/user/output

    # With parameter overrides
    python3 job_migrate_from_workflow.py \\
        --job-key <uuid> \\
        --cluster <uuid> \\
        --param "start_date=2026-01-01" \\
        --param "end_date=2026-03-31"

    # Validate only (no migration)
    python3 job_migrate_from_workflow.py \\
        --job-key <uuid> \\
        --cluster <uuid> \\
        --validate-only

    # Resume interrupted run
    python3 job_migrate_from_workflow.py \\
        --job-key <uuid> \\
        --cluster <uuid> \\
        --skip-migrated \\
        --start-task Feature_CSI

    # From pre-built manifest (skip API fetch + validation)
    python3 job_migrate_from_workflow.py \\
        --manifest reports/behavioral_workflow_manifest_1.json \\
        --cluster <uuid> \\
        --output-base /Workspace/user/output
"""

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from aidp_executor import AIDPSession

# Workflow functions (fetch, validate, build manifest)
from build_dag_from_workflow import (
    fetch_job_definition,
    extract_tasks_from_job,
    validate_notebooks_exist,
    discover_run_deps_for_tasks,
    build_execution_layers,
    build_manifest,
)
from build_dag import collect_missing_external

# ─── Defaults ───────────────────────────────────────────────────────

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
DEFAULT_LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_OCI_PROFILE = "NAVI"
DEFAULT_OUTPUT_BASE = "/Workspace/sid-rao-oracle/aidp-migration-tool-output"


def tprint(*args, **kwargs):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}]", *args, **kwargs)


async def main():
    parser = argparse.ArgumentParser(
        description="Migrate AIDP workflow job — fetch, validate, and run migration in one step")

    # Workflow identification (--job-key OR --manifest required)
    parser.add_argument("--job-key",
                        help="AIDP job key (UUID) from the workflow")
    parser.add_argument("--manifest",
                        help="Pre-built manifest JSON from build_dag_from_workflow.py (skips API fetch + validation)")
    parser.add_argument("--job-name",
                        help="Job name for output (default: from workflow/manifest)")
    parser.add_argument("--cluster", required=True,
                        help="AIDP cluster ID")

    # Parameter overrides
    parser.add_argument("--param", action="append", default=[],
                        help="Override parameter key=value (repeatable)")

    # Output
    parser.add_argument("--output-base", default=DEFAULT_OUTPUT_BASE,
                        help="Workspace path for migrated notebooks (default: %(default)s)")
    parser.add_argument("--save-manifest",
                        help="Save generated manifest to file (optional)")

    # Execution control
    parser.add_argument("--validate-only", action="store_true",
                        help="Only validate notebooks exist and print task graph")
    parser.add_argument("--skip-migrated", action="store_true", default=True,
                        help="Skip already-migrated notebooks (filesystem + registry check). Enabled by default.")
    parser.add_argument("--start-task", default="",
                        help="Resume from this task_key (substring match)")
    parser.add_argument("--direct-execute", action="store_true",
                        help="Skip AI migration, execute cells as-is")

    # AIDP environment
    parser.add_argument("--aidp-base", default=AIDP_BASE)
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID)
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID)
    parser.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE)
    parser.add_argument("--bucket-mapping",
                        default=os.path.join(PROJECT_DIR, "reports", "s3_to_oci_bucket_mapping.csv"),
                        help="Path to S3-to-OCI bucket mapping CSV")

    args = parser.parse_args()

    if not args.manifest and not args.job_key:
        parser.error("Either --job-key or --manifest is required")

    if args.manifest:
        # ── Load pre-built manifest (skip steps 1-4) ──
        tprint(f"Loading manifest from {args.manifest}")
        with open(args.manifest) as f:
            manifest = json.load(f)
        job = manifest["jobs"][0]
        job_name = args.job_name or job["job_name"]
        if args.job_name:
            job["job_name"] = job_name

        # Apply --param overrides
        param_overrides = {}
        for p in args.param:
            key, _, value = p.partition("=")
            if not key:
                print(f"WARNING: Ignoring malformed --param: {p}")
                continue
            param_overrides[key.strip()] = value.strip()
        if param_overrides:
            job.setdefault("parameters", {}).update(param_overrides)
            tprint(f"Parameter overrides applied: {param_overrides}")

        layers = job.get("execution_layers", [])
        tprint(f"Job: {job_name} ({len(job['tasks'])} tasks, {len(layers)} layers)")
        for i, layer in enumerate(layers):
            print(f"  Layer {i}: {layer}")
        tprint(f"Parameters: {json.dumps(job.get('parameters', {}))}")

    else:
        # ── Step 1: Fetch workflow definition ──
        tprint(f"Fetching workflow: {args.job_key}")
        job_data = fetch_job_definition(
            args.workspace_id, args.job_key,
            lake_ocid=args.lake_ocid, oci_profile=args.oci_profile)

        job_name = args.job_name or job_data.get("name", "").replace(".job", "") or args.job_key
        tprint(f"Workflow: {job_data.get('name', '?')} → job_name: {job_name}")

        # ── Step 2: Extract notebook tasks ──
        tasks = extract_tasks_from_job(job_data)
        if not tasks:
            print("ERROR: No notebook tasks found in workflow")
            sys.exit(1)

        tprint(f"Found {len(tasks)} notebook task(s):")
        for t in tasks:
            deps_str = f" (depends: {', '.join(t['depends_on'])})" if t["depends_on"] else ""
            print(f"  {t['task_key']}: {os.path.basename(t['notebook_path'])}{deps_str}")

        # ── Step 3: Pre-flight validation ──
        tprint(f"\nConnecting to cluster {args.cluster} for validation...")
        val_session = AIDPSession(
            lake_ocid=args.lake_ocid, workspace_id=args.workspace_id,
            cluster_id=args.cluster, oci_profile=args.oci_profile)
        await val_session.connect()

        # Validate task notebooks exist
        tprint("Validating task notebooks...")
        valid, missing = await validate_notebooks_exist(val_session, tasks)
        if missing:
            print(f"\nERROR: {len(missing)} task notebook(s) NOT FOUND:")
            for m in missing:
                print(f"  ! {m['task_key']}: {m['notebook_path']}")
            print("\nAll task notebooks must exist before migration. Upload and retry.")
            await val_session.close()
            sys.exit(1)
        tprint(f"All {len(valid)} task notebook(s) validated")

        # Discover %run dependencies
        tprint("Scanning %run dependencies...")
        run_deps = await discover_run_deps_for_tasks(val_session, tasks)
        await val_session.close()

        # Check for missing external deps
        missing_ext = collect_missing_external(run_deps)
        if missing_ext:
            print(f"\nERROR: {len(missing_ext)} external dependency notebook(s) NOT FOUND:")
            for m in missing_ext:
                print(f"  ! {m['path']}")
                for ref in m["referenced_by"]:
                    print(f"    referenced by: {ref}")
            print("\nAll %run dependencies must exist before migration. Upload and retry.")
            sys.exit(1)

        # ── Step 4: Build manifest ──
        layers = build_execution_layers(tasks)
        manifest = build_manifest(job_name, tasks, layers, run_deps, job_data)

        # Apply --param overrides
        param_overrides = {}
        for p in args.param:
            key, _, value = p.partition("=")
            if not key:
                print(f"WARNING: Ignoring malformed --param: {p}")
                continue
            param_overrides[key.strip()] = value.strip()

        if param_overrides:
            manifest["jobs"][0]["parameters"].update(param_overrides)
            tprint(f"Parameter overrides applied: {param_overrides}")

        # Save manifest if requested
        if args.save_manifest:
            os.makedirs(os.path.dirname(args.save_manifest) or ".", exist_ok=True)
            with open(args.save_manifest, "w") as f:
                json.dump(manifest, f, indent=2)
            tprint(f"Manifest saved to {args.save_manifest}")

        # Print summary
        job = manifest["jobs"][0]
        tprint(f"\nExecution Layers ({len(layers)} layers):")
        for i, layer in enumerate(layers):
            print(f"  Layer {i}: {layer}")
        tprint(f"Tasks: {len(job['tasks'])}")
        tprint(f"Parameters: {json.dumps(job.get('parameters', {}))}")

    if args.validate_only:
        tprint("\n--validate-only: pre-flight checks passed. Exiting.")
        return

    # ── Step 5: Configure job_migrate globals ──
    import job_migrate as jm
    import agent_migrate as am

    jm.AIDP_BASE = args.aidp_base
    jm.DATALAKE_OCID = args.lake_ocid
    jm.WORKSPACE_ID = args.workspace_id
    jm.OCI_PROFILE = args.oci_profile
    jm.OUTPUT_BASE = args.output_base
    jm.DOWNLOAD_META_URL = (
        f"{jm.AIDP_BASE}/dataLakes/{jm.DATALAKE_OCID}"
        f"/workspaces/{jm.WORKSPACE_ID}/actions/downloadFileMeta")
    jm._SIGNER = None
    jm.START_TASK = args.start_task.strip()
    jm.SKIP_MIGRATED = args.skip_migrated
    jm.DIRECT_EXECUTE = args.direct_execute

    am.AIDP_BASE = jm.AIDP_BASE
    am.DATALAKE_OCID = jm.DATALAKE_OCID
    am.WORKSPACE_ID = jm.WORKSPACE_ID
    am.OCI_PROFILE = jm.OCI_PROFILE
    am.DOWNLOAD_META_URL = jm.DOWNLOAD_META_URL
    am.UPLOAD_FOLDER_URL = (
        f"{jm.AIDP_BASE}/dataLakes/{jm.DATALAKE_OCID}"
        f"/workspaces/{jm.WORKSPACE_ID}/objects")
    am.SIGNER = None

    # ── Step 6: Load bucket mapping ──
    from context_tools import load_bucket_mapping
    mapping = load_bucket_mapping(args.bucket_mapping)
    tprint(f"Bucket mapping: {len(mapping)} entries loaded")

    # ── Step 7: Connect cluster & bootstrap ──
    tprint(f"\nConnecting cluster for migration...")
    from cluster_session import cluster
    await cluster.connect(cluster_id=args.cluster, session_name=f"aidp_mig_{job_name}")

    bootstrap_1 = "from aidp_compat import dbutils, displayHTML, sql, translate_path"
    await cluster.execute(bootstrap_1, timeout=30)
    cluster.register_bootstrap(bootstrap_1)

    bootstrap_2 = f"import os; os.makedirs('{args.output_base}', exist_ok=True)"
    await cluster.execute(bootstrap_2, timeout=30)
    cluster.register_bootstrap(bootstrap_2)

    # Inject file-backed oidlUtils.parameters so taskValues persist across
    # tasks and survive restarts. During normal AIDP workflow execution,
    # oidlUtils.parameters stores values at the workflow engine level (in-memory).
    # Our migration runs tasks outside the workflow engine, so we override with
    # a disk-backed implementation that reads/writes a shared JSON file.
    tv_file = f"{args.output_base}/{job_name}/task_values.json"
    bootstrap_3 = f"""
import oidlUtils, json, os

_TV_FILE = {json.dumps(tv_file)}
os.makedirs(os.path.dirname(_TV_FILE), exist_ok=True)

class _FileBackedParams:
    def setTaskValue(self, key, value):
        data = {{}}
        if os.path.exists(_TV_FILE):
            with open(_TV_FILE) as f:
                data = json.load(f)
        data[key] = value
        with open(_TV_FILE, 'w') as f:
            json.dump(data, f)

    def getParameter(self, key, default=None):
        if os.path.exists(_TV_FILE):
            with open(_TV_FILE) as f:
                data = json.load(f)
            if key in data:
                return data[key]
        return default

oidlUtils.parameters = _FileBackedParams()
"""
    await cluster.execute(bootstrap_3, timeout=30)
    cluster.register_bootstrap(bootstrap_3)

    tprint(f"Task values file: {tv_file}")
    # Brief pause — AIDP kernel can stall on rapid back-to-back requests
    await asyncio.sleep(2)
    tprint("Cluster ready.")

    session = cluster

    # ── Step 8: Run migration ──
    tprint(f"\n{'='*60}")
    tprint(f"STARTING MIGRATION: {job_name}")
    tprint(f"{'='*60}")
    tprint(f"Cluster: {args.cluster}")
    tprint(f"Output: {args.output_base}")
    tprint(f"Started: {datetime.now().isoformat()}")

    try:
        result = await jm.process_job(job, session)
    except Exception as e:
        print(f"  JOB ERROR: {job_name}: {e}")
        result = {"job_name": job_name, "error": str(e)}

    # ── Step 9: Summary ──
    tprint(f"\n{'='*60}")
    tprint(f"MIGRATION COMPLETE")
    print(f"{'='*60}")

    name = result.get("job_name", job_name)
    if "error" in result:
        print(f"  {name}: ERROR - {result['error']}")
    else:
        ok = result.get("total_ok", 0)
        fail = result.get("total_failed", 0)
        fix = result.get("total_fixed", 0)
        errored = result.get("total_errored", 0)
        skipped = result.get("total_skipped", 0)
        line = f"  {name}: Cells OK={ok} Failed={fail} Fixed={fix}"
        if errored:
            line += f" | Tasks errored={errored}"
        if skipped:
            line += f" | Tasks skipped={skipped}"
        print(line)

    await session.close()


if __name__ == "__main__":
    asyncio.run(main())
