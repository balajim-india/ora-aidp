# CLAUDE.md - Project Instructions

## Project
AIDP Databricks Migration Toolkit — automated migration of Databricks notebooks to OCI AIDP (Spark 3.5.0) using Claude Opus 4.8 with tool use. Migrates Navi's ~50,000 notebooks from AWS Databricks to Oracle AIDP by executing and fixing them cell-by-cell on a live AIDP cluster.

---

## Quick Start

```bash
export ANTHROPIC_API_KEY=sk-ant-...

# Run a job (caffeinate prevents macOS sleep, -u unbuffers output, logs to /tmp/sigmoid.log)
./run_migration.sh --jobs Sigmoid_Optimizer_Realtime

# Resume from a specific task (after interruption)
./run_migration.sh --jobs Sigmoid_Optimizer_Realtime \
  --start-task Campaign_Ratio_Estimation_scratched_V2_Early

# Build a DAG manifest for a new job
python3 scripts/build_dag.py \
  --root "Users/user@navi.com/path/to/job" \
  --job-name "MyJob" \
  --output reports/my_manifest.json

# Check data availability before migrating
python3 scripts/check_data_availability.py \
  --root "Users/user@navi.com/path/to/job" \
  --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89

# Tail a running migration
tail -f /tmp/sigmoid.log
```

---

## Architecture

### Two-Pass Migration

**Pass 1 — Code-only (deps):** `ensure_migrated()` in `job_migrate.py` discovers `%run` dependency trees and migrates each dep notebook with Opus (API rewrites only, no execution). Results cached in `_migration_cache` dict + checked on-cluster via `os.path.exists()`. Previously-migrated notebooks are skipped automatically on restart.

**Pass 2 — Inline execution:** For each task notebook, every code cell goes through:
1. **Analyze** — `analyze_notebook_cells()` produces a `cell_plan` (description, action, risks) per cell
2. **Migrate** — Opus rewrites Databricks-specific APIs via `call_opus_with_tools(CELL_MIGRATE_PROMPT, ...)`
3. **Execute** — `session.execute(code, timeout=14400)` on the AIDP cluster
4. **Verify** — 4 checks: execution error, error patterns in stdout, Spark logs, Opus evaluation
5. **Fix** — up to 10 attempts via `call_fix()` with Opus + full tool access

`%run` cells are handled before reaching the main loop: `_inline_child_notebook()` executes child cells in the parent's kernel namespace (shared state). Recursive for nested `%run` chains.

### Two-Tier WebSocket Architecture (`cluster_session.py`)

- **`ClusterSession` singleton** (`asyncio.Lock`): all kernel code execution — serialized, one WS round-trip at a time. Holds the stateful REPL.
- **`StatelessPool`** (3 independent sessions, no lock): file I/O, path checks, catalog queries — concurrent.
- **Recycle**: `asyncio.Task` (cooperative, no threading). Calls `reconnect_ws()` to reconnect WS transport to the **same kernel**, preserving all variables/imports. Ping every 30s, full recycle every 5 min.
- **No `threading.Lock`**: replaced with `asyncio.Lock` throughout. Event loop never freezes during Opus API calls.

### 14 Opus Tools (`agent_migrate.py`)

| Tool | Purpose |
|------|---------|
| `explore_path` | Check if OCI/S3/HDFS path exists, list contents, expand globs |
| `suggest_oci_path` | Look up S3/DBFS → OCI path from bucket mapping CSV |
| `search_catalog` | Search Spark catalog for registered tables |
| `run_on_cluster` | Execute arbitrary PySpark on cluster for debugging/verification |
| `describe_table` | Get schema of a Spark table |
| `list_schemas_and_tables` | Discover what's in the Spark catalog |
| `read_notebook_source` | Read a notebook from AIDP workspace |
| `inspect_package_source` | Get source of installed package functions |
| `summarize_notebook` | Fast Sonnet summary of a notebook's purpose |
| `submit_code` | **Required** — Opus MUST return code via this tool, never as text |
| `make_note` | Record migration concern (≤500 chars) in fix log + cell history |
| `get_cell_history` | Scan job-wide execution history (summaries, status, output preview) |
| `get_history_entry` | Get full code + output for a specific history entry |
| `fixup_cell` | Rewind to a history index, replay cells through execute+verify+fix loop |

### Cell History & fixup_cell (`agent_migrate.py`, `job_migrate.py`)

Every executed cell (parent and child) is appended to `_cell_history: list` in `agent_migrate.py`:
```python
{
    "index": int,           # position in list
    "notebook_path": str,   # absolute cluster path
    "cell_idx": int,        # 0-based code cell index
    "summary": str,         # 1-2 sentence description (Sonnet for child cells)
    "final_code": str,      # code that executed (3000 char cap)
    "output_preview": str,  # first 300 chars of output
    "status": str,          # "ok" or "error"
    "is_child": bool,       # True if from %run-inlined notebook
    "last_note": str,       # last make_note content (empty if none)
}
```

- **Cleared once per job** in `process_job()` — NOT per notebook. Spans all tasks.
- **Last 100 entries prepended** to every `call_opus_with_tools()` call as `=== JOB EXECUTION HISTORY ===`.
- **`fixup_cell` flow**: prune `_cell_history[start_idx:]`, replay each old entry through `_replay_cell_entry()` (execute+verify+fix with `why` injected), append new entries, return change summary.
- **Circular import avoidance**: `_replay_cell_fn` callback registered from `job_migrate.py` via `register_replay_fn()`.
- **Idempotency**: replay re-executes all cells from `start_index` forward — only safe if cells are idempotent.

### Output Directory Structure

```
/Workspace/sid-rao-oracle/aidp-migration-tool-output/{job_name}/
  notebooks/Users/.../notebook.ipynb   ← canonical for inline execution
  deps/dep_{name}/                     ← dep artifacts (cosmetic)
  tasks/{numbered_key}/               ← per-task reports
  reports/
  JOB_REPORT.md
```

`MIGRATED_BASE = {OUTPUT_BASE}/{job_name}/notebooks` — set per-job in `process_job()`.

---

## Key Files

| File | Role |
|------|------|
| `scripts/job_migrate.py` | Main orchestrator: DAG ordering, `_inline_child_notebook`, cell execute+verify+fix loop, save-back, cell history appending |
| `scripts/agent_migrate.py` | Opus API wrapper: 14 tools, `_cell_history`, `_current_cell_notes`, `_replay_cell_fn`, `call_opus_with_tools`, `call_fix`, `FIX_PROMPT` |
| `scripts/aidp_executor.py` | WebSocket execution: `AIDPSession.execute()`, `_ws_alive` poll-loop check, `format_outputs()` |
| `scripts/cluster_session.py` | `ClusterSession` singleton + `StatelessPool`: asyncio.Lock, recycle loop, `reconnect_ws()` |
| `scripts/context_tools.py` | Bucket mapping (S3→OCI), `explore_oci_path`, `search_catalog`, Spark log fetch |
| `scripts/build_dag.py` | Build execution DAG manifest from `%run` dependencies |
| `scripts/cell_analyzer.py` | Pre-migration cell-by-cell analysis (produces `cell_plan` dicts) |
| `scripts/check_data_availability.py` | Verify data paths/tables before migration |
| `aidp_compat/` | Drop-in `dbutils` replacement (fs, secrets, widgets, notebook, display, sql) installed as cluster library |
| `config/oci_bucket_tenancy_mapping.json` | S3→OCI bucket/namespace mappings (authoritative; replaced the old `reports/s3_to_oci_bucket_mapping.csv`) |
| `reports/sigmoid_job_manifest.json` | DAG manifest for Sigmoid_Optimizer_Realtime (63 tasks) |

---

## OCI Environment

| Setting | Value |
|---------|-------|
| Cluster ID | `2ff36c98-8ff5-47ae-8191-9b401b341d89` |
| Workspace ID | `e186bf66-f1d4-4f2f-9523-7be9cd714982` |
| Lake OCID | `ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq` |
| OCI Profile | `NAVI` (in `~/.oci/config`, region ap-mumbai-1) |
| Workspace namespace | `bmhoofc0wv5e` |
| Data lake namespace | `bm5q8tugc2bl` (different from workspace!) |
| NFS namespace | `bmowxc3o7dxz` |
| Collections namespace | `bm3ajfgrgk6k` |

---

## Known Issues & Gotchas

- **`/Volumes` FUSE mount**: write-then-read consistency delay — use `time.sleep(5)` or `aidp_compat.safe_*` helpers.
- **`entity_decrypt` UDF**: requires AWS Secrets Manager keys, not available on OCI — comment out.
- **PySpark `sum` shadowing**: `from pyspark.sql.functions import *` shadows `builtins.sum` — use `builtins.sum()` explicitly.
- **AIDP JSON output wrapper**: cluster outputs come as `[{"type":"TEXT_PLAIN","value":"..."}]` — `_unwrap_aidp_text()` handles this, but large reads via `print(src)` can re-wrap cell source.
- **`ip`/`spark.jars` immutable**: cannot add JARs at runtime; must use cluster libraries API before restart.
- **No outbound internet from cluster**: `pip install` fails; use cluster libraries API.
- **WS-dead poll loop**: if WebSocket drops mid-execution after `got_first_byte=True`, the poll loop now checks `_ws_alive` and returns immediately (fixed in `aidp_executor.py`). Previously would hang for 4 hours.
- **Dep dedup**: `_migration_cache` dict (module-level in `job_migrate.py`) deduplicates within a run; `os.path.exists()` on cluster handles cross-run dedup.
- **`is_child` Sonnet summarize cost**: each child cell makes a cheap Sonnet call (80 max_tokens) for history summaries. For large jobs with many child cells this adds up but is intentional.

---

## Prompts

- `CELL_MIGRATE_PROMPT` — in `job_migrate.py` (~line 200). Instructs Opus on migration rules + execution context + history tools.
- `FIX_PROMPT` — in `agent_migrate.py` (~line 280). Fix rules + idempotency/rewind guidance.
- `ANALYSIS_PROMPT`, `MIGRATION_PROMPT` — in `agent_migrate.py`. Used for pass-1 dep migration.
- Eval prompt — inline in `process_notebook()` (~line 980). PASS/ISSUE verdict with tool access.

All prompts include the `=== JOB EXECUTION HISTORY ===` block (prepended by `call_opus_with_tools`) so Opus has context before it starts reasoning.

---

## Monitoring a Live Run

```bash
# Watch live output
tail -f /tmp/sigmoid.log

# Check if process is alive
ps aux | grep job_migrate

# Kill cleanly (SIGTERM, lets current cell finish)
pkill -f job_migrate.py
```

Log format: `[HH:MM:SS]   [job_name/task_key] message`

Key log patterns to watch for:
- `Cell N/M: OK` — clean pass
- `Cell N/M: OK (fixed attempt K)` — Opus fixed it
- `Cell N/M: VERIFY FAIL (attempt K/10)` — failure, retrying
- `[child:X.ipynb] Cell N/M: OK` — child notebook cell pass
- `[fixup_cell] Rewinding to index K` — Opus triggered a rewind
- `[note] ...` — Opus made a note about the cell
- `RESULT: PASS` — notebook complete, all cells OK
- `RESULT: PARTIAL` — some cells failed (stop and investigate)
- `RESULT: FAIL` — job-stopping failure

---

## Testing

No automated test suite. Validation is live execution on the AIDP cluster. A PASS result on a task means all cells executed correctly on the cluster.
