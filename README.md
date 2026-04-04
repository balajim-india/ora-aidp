# AIDP Databricks Migration Toolkit

Automated migration pipeline for Databricks notebooks to OCI AIDP (AI Data Platform, Spark 3.5.0). Uses Claude Opus 4.6 with tool use to analyze, migrate, execute, verify, and fix notebooks cell-by-cell on a live AIDP cluster.

## Architecture

```
Databricks Notebook
        │
        ▼
  ┌─────────────┐     ┌──────────────────────────────────┐
  │  Opus Agent  │◄───►│  7 Tools (run on AIDP cluster)    │
  │  (analyze,   │     │  - explore_path                   │
  │   migrate,   │     │  - suggest_oci_path               │
  │   verify,    │     │  - search_catalog                 │
  │   fix)       │     │  - run_on_cluster                 │
  │              │     │  - describe_table                  │
  │              │     │  - list_schemas_and_tables         │
  │              │     │  - read_notebook_source            │
  └──────┬──────┘     └──────────────────────────────────┘
         │
         ▼
  AIDP Cluster (WebSocket execution)
         │
         ▼
  Migrated Notebook + Reports
```

## Components

| Component | Description |
|-----------|-------------|
| `aidp_compat/` | Drop-in replacement for Databricks `dbutils` (fs, widgets, notebook, secrets, display, sql) |
| `scripts/job_migrate.py` | Main orchestrator — DAG-ordered job execution, circuit breaker, artifact upload |
| `scripts/agent_migrate.py` | Claude Opus API wrapper with 7-tool loop for path exploration and cluster execution |
| `scripts/aidp_executor.py` | WebSocket-based code execution on AIDP Jupyter kernels |
| `scripts/context_tools.py` | S3-to-OCI bucket mapping, path verification, catalog search, Spark log fetching |
| `scripts/job_preflight.py` | Pre-flight: parse job CSV, resolve paths, discover child notebooks, inspect init scripts |

## Usage

```bash
# Set API key
export ANTHROPIC_API_KEY=sk-ant-...

# Run a single job
python3 scripts/job_migrate.py \
  --jobs "FS JOB" \
  --cluster <cluster-id> \
  --bucket-mapping reports/s3_to_oci_bucket_mapping.csv

# Run all 23 jobs
python3 scripts/job_migrate.py \
  --cluster <cluster-id> \
  --bucket-mapping reports/s3_to_oci_bucket_mapping.csv
```

## Key Features

- **Tool-augmented migration**: Opus verifies paths, checks data availability, and tests code on the cluster *before* writing the migration
- **S3-to-OCI path resolution**: Bucket mapping CSV translates S3/DBFS paths to correct OCI `oci://bucket@namespace/` paths across multiple tenancies
- **Recursive dependency migration**: `%run` targets are discovered, migrated leaf-first, and paths are rewritten deterministically
- **Cell-by-cell execution**: Every cell is executed on the AIDP cluster with up to 10 fix attempts per cell
- **Circuit breaker**: Stops job on cascading failures, asks Opus to diagnose systemic vs notebook-specific issues

## Environment

- **AIDP**: Spark 3.5.0, Scala 2.12.18, Python 3.11.13, Java 17 (GraalVM)
- **OCI Auth**: Resource principal (cross-tenancy access supported)
- **Required**: `ANTHROPIC_API_KEY`, OCI CLI profile `NAVI` in `~/.oci/config`
