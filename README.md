# AIDP Notebook Migration Toolkit

Automated migration tool for notebooks on OCI AIDP (Spark 3.5.0). Notebooks originally written for Databricks are already present on the AIDP workspace — this tool reads them from AIDP, rewrites Databricks-specific APIs to AIDP equivalents, executes each cell on a live AIDP cluster, and auto-fixes failures using Claude Opus 4.8 with tool use.

---

## Table of Contents

- [How It Works](#how-it-works)
- [Prerequisites](#prerequisites)
- [Quick Start — Step by Step](#quick-start--step-by-step)
- [Two Migration Modes](#two-migration-modes)
- [Manifest Format](#manifest-format)
- [Resuming an Interrupted Run](#resuming-an-interrupted-run)
- [Monitoring a Live Run](#monitoring-a-live-run)
- [Output Structure](#output-structure)
- [Migration Registry](#migration-registry)
- [Runtime Safety Features](#runtime-safety-features)
- [CLI Reference](#cli-reference)
- [Troubleshooting](#troubleshooting)
- [Architecture](#architecture)
- [Key Files](#key-files)
- [OCI Environment Defaults](#oci-environment-defaults)
- [Platform Constraints](#platform-constraints)
- [AIDP Compatibility Layer](#aidp-compatibility-layer)

---

## How It Works

```
Source Notebook (on AIDP workspace, originally from Databricks)
        |
        v
  +---------------------------------------------------------------------+
  |  Pass 1 (code-only): Opus rewrites Databricks APIs for %run deps    |
  +---------------------------------------------------------------------+
        |
        v
  +---------------------------------------------------------------------+
  |  Pass 2: Cell-by-cell execute + verify + fix on live AIDP cluster   |
  |                                                                     |
  |  For each cell:                                                     |
  |    1. Analyze  (cell_analyzer -> cell_plan with risks/actions)      |
  |    2. Migrate  (Opus rewrites APIs, paths, imports for AIDP)        |
  |    3. Execute  (WebSocket -> AIDP kernel)                           |
  |    4. Verify   (error check + Spark logs + Opus evaluation)         |
  |    5. Fix      (Opus with 14 tools, up to 10 attempts)             |
  +---------------------------------------------------------------------+
        |
        v
  Migrated notebook + reports saved to /Workspace/{output-base}/{job}/
```

**Key behaviors:**
- All notebooks and workflows are read from the AIDP workspace — no Databricks access required
- `%run` dependencies are migrated first (Pass 1), then child cells are inlined and executed in the parent's kernel namespace (shared state)
- Each migrated line is tagged with `# Oracle tool modification:` for easy review
- Original lines are preserved as comments above the modified line
- Tables use 3-part names on AIDP: `default.schema.table`
- S3 paths are mapped to OCI: `s3://bucket/path` -> `oci://oci-bucket@namespace/path`

---

## Prerequisites

### 1. API Key

```bash
export ANTHROPIC_API_KEY=sk-ant-...
```

### 2. OCI Configuration

OCI credentials must be configured in `~/.oci/config` under a named profile:

```ini
[NAVI]
user=ocid1.user.oc1..xxxxx
fingerprint=xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx
tenancy=ocid1.tenancy.oc1..xxxxx
region=ap-mumbai-1
key_file=~/.oci/navi_api_key.pem
```

### 3. AIDP Cluster

A running AIDP compute cluster with:
- All required JARs installed (Hudi, Spade, FeatureLibrary, etc.)
- Python packages installed via cluster libraries API
- `aidp_compat` installed as a cluster library

See [CONFIGURATION.md](CONFIGURATION.md) for full cluster setup instructions.

### 4. `aidp_compat` wheel uploaded to the target workspace

Before the **first migration on a workspace**, upload the `aidp_compat` wheel to the
migration-dependencies folder so the migrator can install it as a cluster library:

```
<workspace>/Workspace/migration-dependencies/aidp_compat-<version>-py3-none-any.whl
```

The wheel is built in `aidp_compat/dist/`. The migrator resolves it
**version-agnostically** (any `aidp_compat-*.whl` in that folder), so you don't need to
match a specific version. If it's missing, the migration **fails fast at preflight** (also
under `--validate-only`) with an actionable message rather than aborting mid-run.

### 4. Python Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install anthropic oci websocket-client nbformat
```

---

## Quick Start -- Step by Step

### Step 1: Build a DAG Manifest

The manifest defines execution order based on `%run` dependencies between notebooks.

**Option A: From an AIDP workspace directory (standalone notebooks)**

```bash
python3 scripts/build_dag.py \
  --root "Users/user@navi.com/UPI/Sigmoid_Optimizer_Realtime" \
  --job-name "Sigmoid_Optimizer_Realtime" \
  --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89 \
  --output reports/sigmoid_job_manifest.json
```

**Option B: From an AIDP workflow/job definition (jobs with tasks + parameters)**

```bash
python3 scripts/build_dag_from_workflow.py \
  --job-key "0089e19a-dc56-46f3-932f-5e0580df456e" \
  --job-name "DREAM_Pipeline_V2" \
  --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89 \
  --output reports/DREAM_Pipeline_V2.json
```

The workflow mode fetches the job definition from the AIDP Job API and automatically extracts task parameters, dependencies (dependsOn), and notebook paths.

### Step 2: (Optional) Check Data Availability

Verify that source data (tables and storage paths) exists on AIDP before migrating:

```bash
python3 scripts/check_data_availability.py \
  --root "Users/user@navi.com/UPI/Sigmoid_Optimizer_Realtime" \
  --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89
```

This reports which tables are FOUND, MISSING, or EMPTY_SCHEMA on the target cluster.

### Step 3: Run the Migration

```bash
# Using the helper script (prevents macOS sleep, logs to /tmp/sigmoid.log)
./run_migration.sh --jobs Sigmoid_Optimizer_Realtime

# Or run directly
python3 -u scripts/job_migrate.py \
  --manifest reports/sigmoid_job_manifest.json \
  --jobs Sigmoid_Optimizer_Realtime \
  --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89 \
  >> /tmp/migration.log 2>&1 &

# Monitor progress
tail -f /tmp/migration.log
```

### Step 4: Review Results

After migration completes:

1. **JOB_REPORT.md** — summary of all tasks (PASS/PARTIAL/FAIL), cell counts, errors
2. **Per-task reports** — analysis, migration details, test results, execution log
3. **Migrated notebooks** — saved to `{output-base}/{job_name}/notebooks/...`
4. **REQUIRED_PACKAGES.txt** — any packages Opus installed during migration

---

## Two Migration Modes

### Mode 1: Job Migration (`job_migrate.py`)

For migrating notebooks from a DAG manifest (built from a workspace directory scan):

```bash
python3 scripts/job_migrate.py \
  --manifest reports/my_manifest.json \
  --jobs MyJob
```

### Mode 2: Workflow Migration (`job_migrate_from_workflow.py`)

For migrating AIDP workflows with task dependencies and parameters:

```bash
python3 scripts/job_migrate_from_workflow.py \
  --job-key "0089e19a-dc56-46f3-932f-5e0580df456e" \
  --job-name "My_Workflow" \
  --manifest reports/my_workflow.json \
  --param "run_date=2026-04-01" \
  --param "env=prod"
```

Key differences:
- Fetches the job definition from the AIDP Job API
- Reads task parameters from the workflow definition and injects them into the kernel
- Respects task dependency order (dependsOn) from the workflow DAG
- Supports `--param key=value` for overriding parameters at runtime
- Supports `--validate-only` to check data/notebook availability without executing

---

## Manifest Format

The manifest is a JSON file defining jobs, tasks, and their dependencies:

```json
{
  "jobs": {
    "MyJob": {
      "layers": [
        [
          {
            "task_key": "01_data_prep",
            "notebook_path": "Users/user@navi.com/MyJob/01_data_prep.ipynb",
            "run_deps": ["Utils.ipynb", "Config.ipynb"],
            "parameters": {"run_date": "2026-04-01", "env": "prod"},
            "cluster_id": "2ff36c98-8ff5-47ae-8191-9b401b341d89"
          }
        ],
        [
          {
            "task_key": "02_feature_eng",
            "notebook_path": "Users/user@navi.com/MyJob/02_feature_eng.ipynb",
            "run_deps": [],
            "parameters": {}
          }
        ]
      ]
    }
  }
}
```

- **layers**: Groups of tasks that can run in sequence. Layer 0 runs first, layer 1 after, etc.
- **task_key**: Unique identifier for the task within the job
- **notebook_path**: Workspace path to the source notebook (relative to /Workspace/)
- **run_deps**: List of `%run` dependency notebook paths (migrated in Pass 1)
- **parameters**: Key-value pairs injected as `dbutils.widgets` values
- **cluster_id**: (Optional) Per-task cluster ID override

---

## Resuming an Interrupted Run

If a migration is interrupted (Ctrl+C, network drop, machine sleep), resume from where it left off:

```bash
# Resume from a specific task
python3 scripts/job_migrate.py \
  --manifest reports/my_manifest.json \
  --jobs MyJob \
  --start-task 02_feature_eng

# --skip-migrated is ON by default — already-migrated notebooks are skipped automatically
```

The migration registry tracks which notebooks have been successfully migrated. On resume:
1. Tasks before `--start-task` are skipped entirely
2. Already-migrated notebooks (in the registry) are skipped
3. The registry is validated on-cluster — if the migrated file doesn't exist, it re-migrates

---

## Monitoring a Live Run

```bash
# Watch live output
tail -f /tmp/migration.log

# Check if process is alive
ps aux | grep job_migrate

# Kill cleanly (SIGTERM — lets current cell finish)
pkill -f job_migrate.py
```

### Log Patterns to Watch

| Pattern | Meaning |
|---------|---------|
| `Cell N/M: OK` | Cell migrated and executed successfully |
| `Cell N/M: OK (fixed attempt K)` | Opus fixed the cell after K attempts |
| `Cell N/M: VERIFY FAIL (attempt K/10)` | Verification failed, retrying |
| `[child:X.ipynb] Cell N/M: OK` | Child notebook cell executed |
| `[fixup_cell] Rewinding to index K` | Opus rewinding to fix an upstream cell |
| `[note] ...` | Opus recorded a migration concern |
| `RESULT: PASS` | All cells in the notebook passed |
| `RESULT: PARTIAL` | Some cells failed (review needed) |
| `RESULT: FAIL` | Job-stopping failure |
| `[AIDP] toPandas() on N rows x M cols...` | toPandas safety limit triggered (OOM prevention) |

---

## Output Structure

```
/Workspace/{output-base}/{job_name}/
  notebooks/
    Users/.../notebook.ipynb          <- migrated notebook (canonical)
  deps/
    dep_{name}/                       <- dependency artifacts
  tasks/
    {numbered_task_key}/
      analysis_report.md              <- pre-migration cell analysis
      migration_report.md             <- what was changed and why
      test_report.md                  <- execution results per cell
      final.ipynb                     <- final migrated notebook
      execution_log.txt               <- full execution log
  reports/
  migration_registry.json             <- tracks migrated notebooks
  JOB_REPORT.md                       <- job-level summary
  REQUIRED_PACKAGES.txt               <- packages installed during migration
```

---

## Migration Registry

Each job maintains a `migration_registry.json` file that tracks successfully migrated notebooks:

```json
{
  "Users/user@navi.com/Utils.ipynb": {
    "migrated_path": "/Workspace/.../notebooks/Users/user@navi.com/Utils.ipynb",
    "timestamp": "2026-04-20T15:30:00",
    "job_name": "MyJob"
  }
}
```

**Behavior:**
- On resume, the registry is checked first — notebooks in the registry are skipped
- Before skipping, the tool validates the migrated file exists on-cluster
- If the file is missing (e.g., cluster was reset), the notebook is re-migrated
- The registry is append-only — new entries are added, old ones are never removed
- Registry is per-job (stored in `{output-base}/{job_name}/migration_registry.json`)

---

## Runtime Safety Features

These protections run during migration execution only and are NOT saved in the migrated notebook:

### toPandas() OOM Guard

Monkey-patches `DataFrame.toPandas()` to prevent driver out-of-memory crashes:

- **Row limit**: DataFrames > 500K rows are auto-limited
- **Cell limit**: `rows x columns > 100M` triggers dynamic row limiting (prevents OOM on wide DataFrames with 1000+ columns)
- Example: 7060-column DataFrame auto-limited to ~14K rows instead of crashing the driver

### Parameter Re-injection

After `%run` child notebooks that overwrite `dbutils` (e.g., `00_dream_utils.ipynb` does `dbutils = _DBUtils(oidlUtils)`), job parameters are automatically re-injected into `dbutils.widgets` from the `AIDP_PARAMS` environment variable.

### Relative Path Resolution

`%run SaveTable` (bare name without `./` or `/` prefix) is resolved relative to the calling notebook's directory. This handles nested transitive dependencies correctly.

---

## CLI Reference

### `job_migrate.py` -- Main Orchestrator

```bash
python3 scripts/job_migrate.py [OPTIONS]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--manifest` | `reports/job_manifest.json` | Execution-ordered job manifest (from `build_dag.py`) |
| `--jobs` | *(all)* | Comma-separated job names to process |
| `--cluster` | *(from manifest)* | AIDP cluster ID (overrides manifest per-task cluster_id) |
| `--start-task` | *(none)* | Resume from this task_key (substring match) |
| `--skip-migrated` | `true` | Skip already-migrated notebooks (via registry) |
| `--direct-execute` | `false` | Execute cells as-is without AI migration (for testing) |
| `--output-base` | `/Workspace/sid-rao-oracle/...` | Workspace path for output |
| `--aidp-base` | `https://aidp.ap-mumbai-1...` | AIDP REST endpoint |
| `--datalake-ocid` | *(Navi OCID)* | AIDP data lake OCID |
| `--workspace-id` | *(Navi UUID)* | AIDP workspace UUID |
| `--oci-profile` | `NAVI` | OCI config profile name |
| `--bucket-mapping` | `reports/s3_to_oci_bucket_mapping.csv` | S3-to-OCI bucket mapping CSV |
| `--parallel` | `20` | Max concurrent stateless API operations |

### `job_migrate_from_workflow.py` -- Workflow Migration

```bash
python3 scripts/job_migrate_from_workflow.py [OPTIONS]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--job-key` | *(required)* | AIDP workflow/job UUID |
| `--manifest` | *(required)* | Workflow manifest JSON |
| `--job-name` | *(from job-key)* | Job name for output directory |
| `--param` | *(none)* | Override parameters (`key=value`, repeatable) |
| `--validate-only` | `false` | Check availability without executing |
| `--start-task` | *(none)* | Resume from this task |
| `--skip-migrated` | `true` | Skip already-migrated notebooks |
| `--direct-execute` | `false` | Execute without AI migration |
| `--cluster` | *(from manifest)* | AIDP cluster ID |
| `--output-base` | `/Workspace/testing/...` | Workspace output path |
| `--save-manifest` | *(none)* | Save resolved manifest to file |

### `build_dag.py` -- DAG Manifest Builder

```bash
python3 scripts/build_dag.py [OPTIONS]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--root` | *(required)* | Workspace path (e.g., `Users/user@co.com/path/to/job`) |
| `--job-name` | *(dirname of root)* | Job name for manifest |
| `--entry` | *(all)* | Entry-point notebooks, comma-separated |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--graph-only` | `false` | Print dependency graph and exit |
| `--output` | *(stdout)* | Output file for manifest JSON |

### `build_dag_from_workflow.py` -- Workflow DAG Builder

```bash
python3 scripts/build_dag_from_workflow.py [OPTIONS]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--job-key` | *(required)* | AIDP workflow/job UUID |
| `--job-name` | *(from job-key)* | Job name |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--output` | *(stdout)* | Output file for manifest JSON |
| `--validate-only` | `false` | Validate notebook existence without building DAG |

### `check_data_availability.py` -- Pre-Migration Data Check

```bash
python3 scripts/check_data_availability.py [OPTIONS]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--root` | *(required)* | Workspace path to scan |
| `--cluster` | `2ff36c98-...` | AIDP cluster ID |
| `--bucket-mapping` | `reports/s3_to_oci_bucket_mapping.csv` | S3-to-OCI mapping CSV |

### `fetch_spark_logs.py` -- Spark Driver Log Download

```bash
python3 scripts/fetch_spark_logs.py --cluster <cluster-id> [--last 60]
```

Downloads Spark driver logs from the AIDP cluster. Useful for diagnosing OOM errors or Spark-level failures.

| Flag | Default | Description |
|------|---------|-------------|
| `--cluster` | *(required)* | AIDP cluster ID |
| `--last` | `60` | Minutes of logs to fetch |

---

## Troubleshooting

### Common Issues

**"ANTHROPIC_API_KEY not set"**
```bash
export ANTHROPIC_API_KEY=sk-ant-...
```

**"Connection refused" or WebSocket errors**
- Check if the AIDP cluster is running
- Verify cluster ID is correct
- Check OCI credentials: `python3 -c "import oci; oci.config.from_file(profile_name='NAVI')"`

**"Python Repl crashed" / OOM**
- The toPandas safety guard prevents most OOM. If it still happens:
  - Check `AIDP_TOPANDAS_SAFETY` limits in `job_migrate.py`
  - Look for `.collect()` on large DataFrames in the source notebook
  - Check Spark driver logs: `python3 scripts/fetch_spark_logs.py --cluster <id>`

**Notebook cells failing with "Table not found"**
- Tables use 3-part names on AIDP: `default.schema.table`
- Run `check_data_availability.py` to see which tables are missing
- Missing tables need to be added to `/Workspace/dbc/datafiles/tables_to_migrate.csv`

**`%run` dependency not found**
- Verify the dependency is in the manifest's `run_deps` list
- Check if the notebook exists on the cluster: the tool falls back to MIGRATED_BASE path
- Relative `%run` paths (bare names like `%run SaveTable`) are resolved relative to the calling notebook's directory

**Migration stuck on a cell (many fix attempts)**
- Opus limits to 10 fix attempts per cell, then moves on
- For missing tables/data, Opus now stops after 5 tool calls
- Check the execution log for `[note]` entries — these explain what Opus found

**OCI Object Storage backup**
- If workspace upload fails, artifacts are automatically backed up to OCI Object Storage bucket `oracle_ai_automation` in namespace `bmhoofc0wv5e`
- Check the log for "OCI Object Storage backup succeeded"

### Checking Migration Status

```bash
# List all migrated notebooks for a job
cat /Workspace/{output-base}/{job_name}/migration_registry.json | python3 -m json.tool

# Check if a specific notebook was migrated
grep "notebook_name" /tmp/migration.log

# Count PASS/PARTIAL/FAIL tasks
grep "RESULT:" /tmp/migration.log
```

---

## Architecture

### Two-Pass Migration

**Pass 1 (code-only):** `ensure_migrated()` discovers `%run` dependency trees and migrates each dependency with Opus (API rewrites only, no execution). Results cached in `_migration_cache` and on-cluster via `os.path.exists()`.

**Pass 2 (execute + verify + fix):** For each task notebook, every code cell goes through the analyze -> migrate -> execute -> verify -> fix pipeline. `%run` cells are inlined: child notebook cells execute in the parent's kernel namespace.

### Session Layer

| Component | Role |
|-----------|------|
| `ClusterSession` singleton | Stateful REPL -- all cell execution, serialized with `asyncio.Lock` |
| `StatelessPool` (3 sessions) | Concurrent I/O -- file checks, path exploration, catalog queries |
| Recycle loop | `asyncio.Task` -- reconnects WS transport every 5 min, preserves kernel state |

### Opus Tools (14 available during migration)

**Cluster tools:** `explore_path`, `suggest_oci_path`, `search_catalog`, `run_on_cluster`, `describe_table`, `list_schemas_and_tables`, `read_notebook_source`, `inspect_package_source`, `summarize_notebook`, `submit_code`

**History tools:** `make_note`, `get_cell_history`, `get_history_entry`, `fixup_cell`

### Cell History and Rewind

Every executed cell is recorded in a job-wide history with notebook path, cell index, summary, status, and output preview. The last 100 entries are included in every Opus call for context.

`fixup_cell(start_index, why)` lets Opus rewind to an earlier cell, replay the sequence through execute+verify+fix, and return with clean state. Useful when cell N fails due to a bug in cell K upstream.

---

## Key Files

| File | Description |
|------|-------------|
| `scripts/job_migrate.py` | Main orchestrator: DAG ordering, %run inlining, cell loop, cell history |
| `scripts/job_migrate_from_workflow.py` | Workflow migration: task deps, parameters, workflow DAG |
| `scripts/agent_migrate.py` | Opus API wrapper: 14 tools, cell history, `call_fix`, prompts |
| `scripts/aidp_executor.py` | WebSocket execution on AIDP Jupyter kernels |
| `scripts/cluster_session.py` | Two-tier session: ClusterSession + StatelessPool, asyncio recycling |
| `scripts/context_tools.py` | OCI bucket mapping, path verification, catalog search |
| `scripts/cell_analyzer.py` | Pre-migration cell analysis (risks, actions, table verification) |
| `scripts/build_dag.py` | Build execution DAG from workspace directory |
| `scripts/build_dag_from_workflow.py` | Build execution DAG from AIDP workflow/job definition |
| `scripts/check_data_availability.py` | Pre-migration data/table availability check |
| `scripts/fetch_spark_logs.py` | Download Spark driver logs from cluster |
| `scripts/install_cluster_libraries.py` | Install JARs and pip packages via AIDP API |
| `scripts/test_jar_functionality.py` | Verify JARs are loaded and classes accessible |
| `aidp_compat/` | Drop-in `dbutils` replacement (installed as cluster library) |
| `reports/oci_bucket_namespace.json` | OCI bucket -> namespace mapping |
| `run_migration.sh` | Helper script: caffeinate + logging + background execution |
| `CONFIGURATION.md` | Full cluster setup: JARs, packages, network, APIs |

---

## OCI Environment Defaults

These defaults are for the Navi AIDP environment. Override with CLI flags for other deployments.

| Setting | Value |
|---------|-------|
| Cluster | `2ff36c98-8ff5-47ae-8191-9b401b341d89` |
| Workspace ID | `e186bf66-f1d4-4f2f-9523-7be9cd714982` |
| Lake OCID | `ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaa...` |
| OCI Profile | `NAVI` (in `~/.oci/config`, region ap-mumbai-1) |
| Workspace namespace | `bmhoofc0wv5e` |
| Data lake namespace | `bm5q8tugc2bl` |
| NFS namespace | `bmowxc3o7dxz` |
| Collections namespace | `bm3ajfgrgk6k` |
| Output base | `/Workspace/sid-rao-oracle/aidp-migration-tool-output/` |

---

## Platform Constraints

- `spark.jars` is **immutable** at runtime -- JARs must be installed via cluster libraries API before restart
- **No outbound internet** from cluster -- `pip install` fails; packages go through cluster libraries API
- `/Workspace` is a local filesystem (not DBFS) -- direct file I/O works
- `/Volumes` FUSE mount has write-then-read consistency delay
- `entity_decrypt` UDF requires AWS Secrets Manager (not available on OCI) -- must be disabled
- PySpark `from pyspark.sql.functions import *` shadows `builtins.sum` -- use `builtins.sum()` explicitly
- AIDP uses 3-part table names: `default.schema.table` (catalog is always `default`)
- Cross-tenancy OCI buckets require a registered table for access (direct `oci://` read fails)

---

## AIDP Compatibility Layer

`aidp_compat` is a drop-in replacement for Databricks-specific APIs, installed as a cluster library:

```python
from aidp_compat import dbutils, display, displayHTML, sql, translate_path
```

| Module | Replaces | Description |
|--------|----------|-------------|
| `dbutils.fs` | Databricks `dbutils.fs` | File operations via Hadoop FS (OCI Object Storage) |
| `dbutils.secrets` | Databricks `dbutils.secrets` | Secret management via OCI Vault |
| `dbutils.widgets` | Databricks `dbutils.widgets` | Notebook parameters via env vars |
| `dbutils.notebook` | Databricks `dbutils.notebook` | Notebook execution via `exec()` |
| `dbutils.jobs` | Databricks `dbutils.jobs` | Task values via file-based store |
| `display()` | Databricks `display()` | Smart DataFrame/plot display |
| `sql()` | `%sql` magic | Execute SQL and display results |
| `translate_path()` | N/A | DBFS/S3/mount path translation to OCI |
