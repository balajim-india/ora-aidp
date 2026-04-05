# CLAUDE.md - Project Instructions

## Project
AIDP Databricks Migration Toolkit - Automated migration of Databricks notebooks to OCI AIDP (Spark 3.5.0) using Claude Opus 4.6 with tool use.

## Key Commands
```bash
# Run a job migration
export ANTHROPIC_API_KEY=sk-ant-...
python3 scripts/job_migrate.py --jobs "JOB_NAME" --cluster CLUSTER_ID --bucket-mapping reports/s3_to_oci_bucket_mapping.csv --manifest reports/job_manifest.json

# Build DAG for a new job
python3 scripts/build_dag.py --root "Users/user@navi.com/path/to/job" --job-name "MyJob" --output reports/my_manifest.json

# Check data availability
python3 scripts/check_data_availability.py --root "Users/user@navi.com/path/to/job" --cluster CLUSTER_ID
```

## Architecture
- **Two-pass migration**: Pass 1 = code-only (Opus rewrites APIs, no execution). Pass 2 = inline execution in parent namespace with fix loop.
- **%run inlining**: When a parent notebook hits %run, child cells execute in the parent's kernel session (shared namespace). Recursive for nested %run chains.
- **8 Opus tools**: explore_path, suggest_oci_path, search_catalog, run_on_cluster, describe_table, list_schemas_and_tables, read_notebook_source, submit_code
- **submit_code tool**: Opus MUST return code via this tool (structured output), not as free text. Prevents prose-in-code bugs.
- **Fix log**: Each fixed cell gets a `# === AIDP MIGRATION FIX LOG ===` comment appended, tracking all changes. Opus is instructed not to revert previous fixes.
- **WebSocket keepalive**: Pings every 60s, auto-reconnects on connection drop.

## Key Files
- `scripts/job_migrate.py` - Main orchestrator (DAG ordering, inline %run, fix loops, save-back)
- `scripts/agent_migrate.py` - Opus API wrapper, 8 tools, submit_code, streaming
- `scripts/aidp_executor.py` - WebSocket execution on AIDP kernels
- `scripts/context_tools.py` - Bucket mapping, path verification, catalog search
- `scripts/build_dag.py` - Build execution DAG from %run dependencies
- `scripts/check_data_availability.py` - Verify data paths/tables before migration
- `aidp_compat/` - Drop-in dbutils replacement library (installed as cluster library)

## OCI Environment
- AIDP cluster: `2ff36c98-8ff5-47ae-8191-9b401b341d89`
- OCI Profile: NAVI (in ~/.oci/config)
- AIDP namespace: `bmhoofc0wv5e` (workspace), `bm5q8tugc2bl` (data lake - different!)
- Bucket mapping: `reports/s3_to_oci_bucket_mapping.csv` (470 S3->OCI mappings)

## Known Issues
- `/Volumes` FUSE mount has write-then-read consistency delays (fix: `time.sleep(5)` between write and read)
- `entity_decrypt` UDF requires AWS Secrets Manager keys (not available on OCI)
- PySpark `sum` can shadow Python built-in `sum` - use `builtins.sum()` explicitly
- Large notebook reads via `print(src)` can embed AIDP JSON wrapper in cell source

## Testing
No test suite. Validation is done by executing notebooks on the live AIDP cluster.
