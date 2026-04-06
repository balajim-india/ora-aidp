# AIDP Databricks Migration Toolkit

Automated migration pipeline for Databricks notebooks to OCI AIDP (Spark 3.5.0). Uses Claude Opus 4.6 with tool use to analyze, migrate, execute, verify, and fix notebooks cell-by-cell on a live AIDP cluster.

## How It Works

```
Databricks Notebook
        │
        ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  Pass 1 (code-only): Opus rewrites Databricks APIs for %run deps │
  └─────────────────────────────────────────────────────────────────┘
        │
        ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │  Pass 2: Cell-by-cell execute+verify+fix on live AIDP cluster    │
  │                                                                  │
  │  For each cell:                                                  │
  │    1. Analyze  (cell_analyzer → cell_plan)                       │
  │    2. Migrate  (Opus rewrites APIs)                              │
  │    3. Execute  (WebSocket → AIDP kernel)                         │
  │    4. Verify   (error check + Spark logs + Opus eval)            │
  │    5. Fix      (Opus with 14 tools, up to 10 attempts)           │
  └─────────────────────────────────────────────────────────────────┘
        │
        ▼
  Migrated notebook saved to /Workspace/sid-rao-oracle/...
```

`%run` dependencies are inlined: child notebook cells execute in the parent's kernel namespace (shared state), recursively.

## Architecture

### Session Layer (`cluster_session.py`)

| Component | Role |
|-----------|------|
| `ClusterSession` singleton | Stateful REPL — all cell execution, serialized with `asyncio.Lock` |
| `StatelessPool` (3 sessions) | Concurrent I/O — file checks, path exploration, catalog queries |
| Recycle loop | `asyncio.Task` that reconnects WS transport to same kernel every 5 min (no state loss) |

### Opus Tools (`agent_migrate.py`)

14 tools available to Claude Opus during migration and fixing:

**Cluster tools:** `explore_path`, `suggest_oci_path`, `search_catalog`, `run_on_cluster`, `describe_table`, `list_schemas_and_tables`, `read_notebook_source`, `inspect_package_source`, `summarize_notebook`, `submit_code`

**Cell history tools:** `make_note`, `get_cell_history`, `get_history_entry`, `fixup_cell`

### Cell History & Rewind (`fixup_cell`)

Every executed cell is recorded in a job-wide `_cell_history` list with notebook path, cell index, Sonnet-generated summary, status, output preview, and any notes. The last 100 entries are prepended to every Opus call so the model has context.

`fixup_cell(start_index, why)` lets Opus rewind to any earlier cell, replay the sequence through the full execute+verify+fix loop (with the root-cause diagnosis injected at every fix attempt), and return with clean kernel state. Useful when cell N fails because of a bug in cell K upstream — including in a different child notebook.

## Getting Started

### Prerequisites

```bash
export ANTHROPIC_API_KEY=sk-ant-...
# OCI credentials configured in ~/.oci/config under a named profile (e.g. "NAVI")
```

### 1. Check data availability

Before migrating, verify that the source notebooks' storage paths and Spark tables exist on the target AIDP cluster:

```bash
python3 scripts/check_data_availability.py \
  --root "Users/user@company.com/path/to/job" \
  --cluster <cluster-id> \
  --lake-ocid  <aidp-lake-ocid> \
  --workspace-id <workspace-uuid> \
  --oci-profile MY_PROFILE \
  --bucket-mapping reports/s3_to_oci_bucket_mapping.csv
```

### 2. Build a DAG manifest

Scan `%run` dependencies and produce an execution-ordered manifest:

```bash
python3 scripts/build_dag.py \
  --root "Users/user@company.com/path/to/job" \
  --job-name "MyJob" \
  --cluster <cluster-id> \
  --lake-ocid  <aidp-lake-ocid> \
  --workspace-id <workspace-uuid> \
  --oci-profile MY_PROFILE \
  --output reports/my_manifest.json
```

### 3. Run the migration

```bash
python3 scripts/job_migrate.py \
  --manifest reports/my_manifest.json \
  --jobs MyJob \
  --cluster <cluster-id> \
  --aidp-base   "https://aidp.<region>.oci.oraclecloud.com/20240831" \
  --datalake-ocid <aidp-lake-ocid> \
  --workspace-id  <workspace-uuid> \
  --oci-profile MY_PROFILE \
  --output-base "/Workspace/<username>/aidp-migration-output" \
  >> /tmp/migration.log 2>&1 &

tail -f /tmp/migration.log
```

All defaults are set to the original Navi AIDP environment — omit flags you don't need to override.

## CLI Reference

### `job_migrate.py` — main orchestrator

| Flag | Default | Description |
|------|---------|-------------|
| `--manifest` | `reports/job_manifest.json` | Execution-ordered job manifest produced by `build_dag.py` |
| `--jobs` | *(all)* | Comma-separated list of job names to run |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--aidp-base` | `https://aidp.ap-mumbai-1...` | AIDP REST endpoint base URL |
| `--datalake-ocid` | *(Navi OCID)* | AIDP data lake OCID |
| `--workspace-id` | *(Navi UUID)* | AIDP workspace UUID |
| `--oci-profile` | `NAVI` | OCI config profile name (`~/.oci/config`) |
| `--output-base` | `/Workspace/sid-rao-oracle/aidp-migration-tool-output` | Workspace path for migrated notebooks and reports |
| `--bucket-mapping` | `reports/s3_to_oci_bucket_mapping.csv` | S3→OCI bucket mapping CSV |
| `--parallel` | `20` | Max concurrent stateless API operations |

### `build_dag.py` — DAG manifest builder

| Flag | Default | Description |
|------|---------|-------------|
| `--root` | *(required)* | Workspace path, e.g. `Users/user@co.com/path/to/job` |
| `--job-name` | *(dirname of root)* | Job name for manifest |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--lake-ocid` | *(Navi OCID)* | AIDP data lake OCID |
| `--workspace-id` | *(Navi UUID)* | AIDP workspace UUID |
| `--oci-profile` | `NAVI` | OCI config profile name |
| `--entry` | *(all)* | Entry-point notebooks, comma-separated |
| `--output` | stdout | Output file for manifest JSON |
| `--graph-only` | false | Print dependency graph and exit |

### `check_data_availability.py` — pre-migration data check

| Flag | Default | Description |
|------|---------|-------------|
| `--root` | *(required)* | Workspace path |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--lake-ocid` | *(Navi OCID)* | AIDP data lake OCID |
| `--workspace-id` | *(Navi UUID)* | AIDP workspace UUID |
| `--oci-profile` | `NAVI` | OCI config profile name |
| `--bucket-mapping` | `reports/s3_to_oci_bucket_mapping.csv` | S3→OCI bucket mapping CSV |

## Key Files

| File | Description |
|------|-------------|
| `scripts/job_migrate.py` | Main orchestrator: DAG ordering, %run inlining, cell loop, cell history |
| `scripts/agent_migrate.py` | Opus API wrapper: 14 tools, cell history state, `call_fix`, prompts |
| `scripts/aidp_executor.py` | WebSocket execution on AIDP Jupyter kernels |
| `scripts/cluster_session.py` | Two-tier session: ClusterSession + StatelessPool, asyncio recycling |
| `scripts/context_tools.py` | S3→OCI bucket mapping, path verification, catalog search |
| `scripts/cell_analyzer.py` | Pre-migration cell-by-cell analysis (risks, actions, descriptions) |
| `scripts/build_dag.py` | Build execution DAG manifest from `%run` dependencies |
| `aidp_compat/` | Drop-in `dbutils` replacement installed as cluster library |
| `reports/s3_to_oci_bucket_mapping.csv` | 470 S3→OCI bucket/namespace mappings |

## OCI Environment

| Setting | Value |
|---------|-------|
| Cluster | `2ff36c98-8ff5-47ae-8191-9b401b341d89` (16 OCPU, 64 GB) |
| OCI Profile | `NAVI` (`~/.oci/config`, region ap-mumbai-1) |
| Workspace namespace | `bmhoofc0wv5e` |
| Data lake namespace | `bm5q8tugc2bl` (different from workspace!) |
| Output base | `/Workspace/sid-rao-oracle/aidp-migration-tool-output/` |

## Key Platform Constraints

- `spark.jars` is **immutable** at runtime — JARs must be installed via cluster libraries API before restart
- **No outbound internet** from cluster — `pip install` fails; packages go through cluster libraries API
- `/Workspace` is a local filesystem (not DBFS) — direct file I/O works
- `/Volumes` FUSE mount has write-then-read consistency delay — use `aidp_compat.safe_*` helpers
- `entity_decrypt` UDF requires AWS Secrets Manager (not available on OCI) — must be disabled
- PySpark `sum` shadows `builtins.sum` — use `builtins.sum()` explicitly in migrated code

See `CONFIGURATION.md` for full cluster setup, JAR inventory, and Python package details.

## AIDP Compatibility Layer

`aidp_compat` is a drop-in replacement for Databricks-specific APIs, installed as a cluster library:

```python
from aidp_compat import dbutils, display, displayHTML, sql, translate_path
from aidp_compat import safe_pickle_dump, safe_pickle_load, safe_write_parquet, safe_pandas_to_csv
```

Replaces: `dbutils.fs`, `dbutils.secrets`, `dbutils.widgets`, `dbutils.notebook`, `dbutils.jobs`, `display()`, `%sql`, path translation, and FUSE-safe I/O helpers.
