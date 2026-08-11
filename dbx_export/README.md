# Databricks → AIDP Exporter (`dbx_export`)

Exports a Databricks Job — notebooks, JARs, init scripts, workflow + cluster
specs — into an AIDP workspace for later migration. Does **not** rewrite code
(`dbutils.*`, S3 paths, DBFS calls, etc. stay exactly as they were on DBX);
code-level migration is a separate next-stage tool. Think of this as
`dbx → aidp` *replication*.

---

## Table of Contents

- [How It Works](#how-it-works)
- [Prerequisites](#prerequisites)
- [Quick Start — Step by Step](#quick-start--step-by-step)
- [CLI Reference](#cli-reference)
- [Output Structure](#output-structure)
- [Notebook Detection &amp; Extension Preservation](#notebook-detection--extension-preservation)
- [Cross-Validation](#cross-validation)
- [Placeholders for Failed Exports](#placeholders-for-failed-exports)
- [Soft-Fail Behavior](#soft-fail-behavior)
- [Isolation Guarantees](#isolation-guarantees)
- [Module Map](#module-map)
- [Troubleshooting](#troubleshooting)

---

## How It Works

Three-phase commit:

| Phase | What happens | AIDP writes? |
|---|---|---|
| **1. Discover + download** | Fetch DBX job, recurse `%run` / `dbutils.notebook.run` / `dbutils.jobs.runNow(...)`, download every notebook + library + init script. Cross-validate SOURCE vs JUPYTER for every notebook. | no |
| **PRE-FLIGHT gate** | Print a summary: notebook counts (real vs placeholder), files, child jobs, cluster/workflow names. Failed support-files become warnings; failed task notebooks become placeholders so the workflow stays runnable. | no |
| **2. Upload** | Upload notebooks (`PUT /notebook/api/contents`) + jars/init scripts/wheels. Each one is read back and SHA / fingerprint-validated. | yes (only under `<target-base>`) |
| **3. Cluster + workflow** | Create/reuse `<prefix>_<name>` cluster, install file-backed libs via cluster libraries API, create `<prefix>_<name>` workflow pointing at the uploaded notebooks. | yes (only objects with the prefix) |

If Phase 2 fails partway, partial uploads stay under `<target-base>` (script
never deletes anything). Re-runs are idempotent — already-uploaded notebooks
are skipped, placeholders are auto-replaced when their DBX export succeeds.

---

## Prerequisites

### 1. Network access to DBX

- **From inside AIDP** (recommended): the pilot-job-migration proxy is the
  only DBX endpoint reachable from AIDP clusters. Pass via
  `--dbx-proxy host:port`.
- **From laptop**: direct Databricks workspace URL + a PAT. Pass
  `--dbx-host https://...` + `--dbx-token <pat>` (or set
  `DATABRICKS_HOST` / `DATABRICKS_TOKEN`).

### 2. OCI access to AIDP

Standard OCI API-key config. Set `OCI_CONFIG_FILE` env var or pass
`--oci-config-path` to point at a config file with the matching profile.

### 3. Deployment location

Upload this package to a directory on AIDP that you can `%run` from. The
demo uses `/Workspace/testing/<you>/ai_notebook_migration_code/dbx_export/`.

### 4. Target paths

| Setting | Default | Notes |
|---|---|---|
| `--target-base` | `/Workspace/ai_dbx_exported` | All exported artifacts land under this directory. Must be a `/Workspace/` subdirectory, not under reserved roots (`Users`, `Shared`, `Repos`). |
| `--prefix` | `ai_tool` | Applied to workflow + cluster `displayName`. Both isolation guarantees use this. |

---

## Quick Start — Step by Step

### Step 1: Connectivity probe

Read-only check that the DBX proxy and AIDP REST are reachable:

```python
%run $CODE_BASE/dbx_export/run.py --probe \
  --dbx-proxy $DBX_PROXY \
  --target-base $TARGET_BASE \
  --oci-config-path $OCI_CONFIG --oci-profile $OCI_PROFILE
```

Expected: `[OK] DBX reachable (HTTP 200)`.

### Step 2: Dry run

Phase 1 + pre-flight summary only. No AIDP writes. Use this to inspect
what *would* happen — notebook counts, child jobs discovered, cluster
names, any pre-existing failures:

```python
%run $CODE_BASE/dbx_export/run.py \
  --job-id $JOB_ID \
  --dbx-proxy $DBX_PROXY \
  --target-base $TARGET_BASE --prefix $PREFIX \
  --cluster-key $CLUSTER_KEY \
  --oci-config-path $OCI_CONFIG --oci-profile $OCI_PROFILE \
  --dry-run
```

### Step 3: Full export

Same call without `--dry-run`. Uploads to `<target-base>`, creates
cluster + workflow.

```python
%run $CODE_BASE/dbx_export/run.py \
  --job-id $JOB_ID \
  --dbx-proxy $DBX_PROXY \
  --target-base $TARGET_BASE --prefix $PREFIX \
  --cluster-key $CLUSTER_KEY \
  --oci-config-path $OCI_CONFIG --oci-profile $OCI_PROFILE
```

### Step 4: Review the report

Each run writes `reports/dbx_export/export_dbx_job_<id>_<run-id>.json`
with per-notebook status (`VALIDATED` / `PLACEHOLDER` / `SKIPPED_EXISTS`),
fingerprints, file SHAs, cluster/workflow IDs created, and any
warnings.

### Step 5: Re-run idempotently

If anything failed (e.g. transient 429 on a JAR), just re-run. Already
uploaded notebooks are skipped, placeholders are replaced when the
underlying DBX export succeeds, libraries / init scripts re-attempt.

Pass `--overwrite` if you want to refresh already-exported notebook bytes
or update the existing AIDP workflow definition in place.

---

## CLI Reference

```
--job-id ID              Databricks job_id to export (required unless --probe)
--probe                  Connectivity check only — hits jobs/list?limit=1 and exits
--target-base PATH       AIDP path under which everything lands.
                         Default: /Workspace/ai_dbx_exported
--prefix PREFIX          Prefix for workflow + cluster names. Default: ai_tool

--dbx-host URL           DBX host (env: DATABRICKS_HOST). Laptop / direct use.
--dbx-token PAT          DBX PAT (env: DATABRICKS_TOKEN). Pair with --dbx-host.
--dbx-proxy HOST:PORT    DBX proxy (env: DBX_PROXY). From inside AIDP.

--lake-ocid OCID         AIDP data lake OCID (default: NAVI tenant)
--workspace-id UUID      AIDP workspace ID (default: NAVI workspace)
--oci-profile NAME       Profile inside OCI config (default: NAVI)
--oci-config-path PATH   Path to OCI config file (default: ~/.oci/config
                         or $OCI_CONFIG_FILE)

--cluster-key UUID       Reuse an existing AIDP cluster for ALL tasks
                         instead of creating new ones.
--overwrite              Re-upload existing artifacts under <target-base>
                         and update the existing workflow in place.
--no-placeholder         Don't upload placeholders for failed notebook exports.
--strict                 Fail the export if any task notebook fails.
--strict-deps            Fail the export if any %run dep or child job fails.
--max-depth N            BFS depth cap for child-job recursion (default 10).
--dry-run                Phase 1 + pre-flight only — no AIDP writes.
--report-dir PATH        Where to write the JSON report.
                         Default: reports/dbx_export
```

---

## Output Structure

```
<target-base>/                              # default: /Workspace/ai_dbx_exported
├── notebooks/
│   ├── Users/<email>/<rel>/<name>.ipynb    # workspace-source notebooks
│   ├── Users/<email>/<rel>/<name>.py       # plain Python utilities
│   ├── Users/<email>/<rel>/<name>.scala    # plain Scala utilities
│   └── GIT/<repo-rel-path>.ipynb           # git-source notebooks (job.git_source)
├── jars/<file>.jar                         # cluster + task libraries
├── python_dependencies/<file>.whl          # wheels / eggs / requirements.txt
└── init_scripts/<file>.sh                  # cluster init scripts (rewritten if needed)
```

On the AIDP side: a cluster gets created (or reused if `--cluster-key` is
passed) for each `job_clusters[]` entry, plus the workflow itself with
all of its tasks pointing at the uploaded notebook paths.

---

## Notebook Detection & Extension Preservation

For each fetched file the exporter inspects the first non-blank line:

| File | Header `# Databricks notebook source`? | Treatment |
|---|---|---|
| `.ipynb` | n/a | Notebook → uploaded as `.ipynb` |
| `.py` | yes | Notebook stored as SOURCE → convert to `.ipynb` + validate |
| `.py` | no | Utility module → uploaded as `.py` (no conversion) |
| `.scala` | yes / no | Same: notebook if header, otherwise preserve `.scala` |

This matters for git-backed jobs especially — `from utils.helpers import …`
references plain `.py` files that aren't notebooks and shouldn't be wrapped
in `.ipynb` shells.

---

## Cross-Validation

For every notebook (workspace AND git):

1. **Pre-upload**: parse the SOURCE-format cells independently from the
   converter, then compare against the converter's `.ipynb` output. Catches
   cell-drop / type-misclassification / content-truncation bugs.
   Mismatch → `placeholder_reason: conversion_validation_failed` /
   `jupyter_source_mismatch`.
2. **Post-upload**: GET the just-uploaded `.ipynb` from AIDP and compare
   cell fingerprints against the local pre-upload version. Catches upload
   corruption. Mismatch → `placeholder_reason: fingerprint_mismatch`.

**Cosmetic differences are tolerated**: trailing empty cells, leading blank
lines inside a cell, per-line trailing whitespace.

**Semantic differences are NOT tolerated**: cell-type flips (code ↔
markdown), indentation changes, real text changes.

---

## Placeholders for Failed Exports

When a notebook can't be exported (DBX 404, unsupported format,
SOURCE≠JUPYTER mismatch, etc.) the exporter uploads a stand-in `.ipynb` at
the target path. The placeholder has:

- A markdown cell explaining why with the original DBX path
- A code cell that does `raise RuntimeError(...)` so the workflow fails
  loudly if anyone runs it
- A sentinel metadata key (`metadata.ai_dbx_migration.placeholder = true`)
  so subsequent runs auto-replace it when the export finally succeeds —
  no `--overwrite` needed

Use `--strict` to fail the export instead of uploading task-notebook
placeholders, or `--no-placeholder` to disable placeholders entirely.

---

## Soft-Fail Behavior

Failures during file fetch (jar / wheel / init script) or file upload are
**non-fatal**. They're logged as warnings, recorded in the report
(`report.errors[]`), and the export continues. The cluster will then start
without that library attached — a runtime concern for the user to handle.

Task-notebook + `%run` dep failures still create placeholders by default.
Use `--strict` / `--strict-deps` to override.

---

## Isolation Guarantees

Every AIDP write goes through one of two assertions in
[`sanitizer.py`](sanitizer.py):

- `assert_under_target_base(path, target_base)` — for notebooks + files
- `assert_has_prefix(name, prefix)` — for workflows + clusters

If either assertion fails the script raises before any HTTP call goes out.
This guarantees the exporter cannot touch:

- Notebooks outside `<target-base>` (default `/Workspace/ai_dbx_exported`)
- Workflows without the `<prefix>_` namespace (default `ai_tool_`)
- Clusters without the `<prefix>_` namespace

The exporter also never deletes anything on AIDP. Use `--overwrite` to
re-upload existing artifacts in-place.

---

## Module Map

| File | Role |
|---|---|
| [`__main__.py`](__main__.py) | CLI + 3-phase orchestrator |
| [`auth.py`](auth.py) | OCI signer (API key + token) |
| [`sanitizer.py`](sanitizer.py) | Path sanitization + isolation guardrails |
| [`dbx_client.py`](dbx_client.py) | DBX REST (GET only): workspace/export, dbfs/read, GitHub proxy |
| [`aidp_client.py`](aidp_client.py) | AIDP REST (writes go through guardrails) |
| [`dependency_resolver.py`](dependency_resolver.py) | BFS over notebooks + libs + child jobs |
| [`cluster_converter.py`](cluster_converter.py) | DBX cluster → AIDP cluster; init-script rewriter; spark conf filter |
| [`job_converter.py`](job_converter.py) | DBX job → AIDP workflow payload |
| [`validator.py`](validator.py) | Cell fingerprint + file SHA + read-back diff |
| [`placeholder.py`](placeholder.py) | Failed-export placeholder + sentinel marker |
| [`report.py`](report.py) | Run report + pre-flight summary |
| [`run.py`](run.py) | `%run`-friendly entry point for AIDP notebooks |

---

## Troubleshooting

### `ERROR: --target-base ... starts with reserved root`

`/Workspace/Users/...`, `/Workspace/Shared/...`, `/Workspace/Repos/...`
are user-home/shared-tree roots and would risk colliding with real work.
Pick a dedicated path under `/Workspace/` (default
`/Workspace/ai_dbx_exported`).

### `bad_request` for every task notebook

DBX returned 400 for the export path. Modern DBX returns notebook paths
with `/Workspace/...ipynb`; the `workspace/export` endpoint requires the
canonical REST form. The exporter strips the prefix internally — this
error usually means you're pointing at a path that doesn't exist on DBX.

### `jupyter_source_mismatch`

DBX's SOURCE and JUPYTER exports disagree for a notebook. Often a real
DBX bug (a cell silently became markdown during JUPYTER export). The
report's `placeholder_detail` shows the first cell that differs — open
the notebook in DBX UI and inspect that cell.

### `workspace_export_failed: HTTP 429`

The proxy is rate-limiting. The export now soft-fails on JARs/init
scripts (warns + continues). Re-run later for retry; cluster will start
without the library and you may need to install it manually.

### Re-running after deleting AIDP artifacts

Safe. Delete the workflow / cluster / notebook tree manually on AIDP,
then re-run without `--overwrite`. The exporter creates everything fresh.

### Detecting a notebook vs a utility .py file

Check the first non-blank line of the file. If it starts with
`# Databricks notebook source` it's a notebook (will be converted to
`.ipynb`). Otherwise it's a utility module (preserved as `.py`).
