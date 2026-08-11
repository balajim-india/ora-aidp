#!/usr/bin/env python3
"""
Job Migration Orchestrator
============================
Migrates 23 Databricks jobs to AIDP with:
- DAG-ordered execution within each job
- Claude Opus 4.8 for analysis, migration, and fixing
- Real execution on AIDP cluster (ALL cells including writes)
- Circuit breaker monitoring to stop on cascading failures
- Parallel processing across jobs (20 concurrent notebooks)
- No local storage - download, process, upload, delete

Usage:
    python3 job_migrate.py --parallel 20
    python3 job_migrate.py --jobs Collection_FS_Job --parallel 1  # smoke test
"""

import anthropic
import ast
import asyncio
import json
import os
import sys
import re
import copy
import time
import base64
import hashlib
import tempfile
import shutil
import argparse
from datetime import datetime, date
from typing import List, Dict, Optional, Tuple, Set, Any
from collections import defaultdict

# Timestamped print for all migration output
_original_print = print
def tprint(*args, **kwargs):
    """Print with timestamp prefix."""
    ts = datetime.now().strftime("%H:%M:%S")
    _original_print(f"[{ts}]", *args, **kwargs)

import oci
import requests as http_requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from aidp_executor import AIDPSession, format_outputs, get_oci_signer
import dbfs_oci  # deterministic large-DBFS-single-file spark.read -> oci:// redirect (Fix A)
from context_tools import (
    load_catalog_snapshot, get_dependent_notebook_context,
    build_cell_context, extract_notebook_dependencies,
    fetch_recent_spark_errors,
    build_catalog_cache,
)

# ─── Output compaction for LLM prompts ───────────────────────────────

def _compact_output_for_llm(text: str, max_chars: int = 6000) -> str:
    """Collapse repeated/similar lines in execution output before sending to LLM.
    Spark progress lines like '[Stage 42: ====> (150 + 8) / 200]' repeat thousands
    of times during long jobs — useless for LLM evaluation but blow up token count.
    """
    if not text or len(text) <= max_chars:
        return text
    lines = text.split("\n")
    result = []
    prev_prefix = None
    repeat_count = 0
    for line in lines:
        # Signature: first 20 chars identifies repeated patterns
        prefix = line[:20].strip()
        if prefix == prev_prefix and prefix:
            repeat_count += 1
        else:
            if repeat_count > 0:
                result.append(f"  ... [{repeat_count} similar lines collapsed]")
            result.append(line)
            repeat_count = 0
            prev_prefix = prefix
    if repeat_count > 0:
        result.append(f"  ... [{repeat_count} similar lines collapsed]")
    compacted = "\n".join(result)
    # Final safety cap — keep first half + last half
    if len(compacted) > max_chars:
        half = max_chars // 2
        compacted = (compacted[:half]
                     + f"\n\n... [{len(compacted) - max_chars} chars truncated] ...\n\n"
                     + compacted[-half:])
    return compacted


# ─── Config ───────────────────────────────────────────────────────────

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Generic tool — no hardcoded customer/AIDP-instance config. These are provided
# at runtime via CLI args (required) or derived; main() applies them before use.
# AIDP_BASE is derived from the datalake OCID region; OCI profile defaults to "DEFAULT".
AIDP_BASE = None
DATALAKE_OCID = None
WORKSPACE_ID = None
DOWNLOAD_META_URL = None  # recomputed in main() once DATALAKE_OCID/WORKSPACE_ID are set
OCI_PROFILE = "DEFAULT"
DEFAULT_CLUSTER = None
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
OUTPUT_BASE = None

# ─── Fix 7f (2026-07-25): auto-install budget ──────────────────────────
# Max number of distinct missing Python modules the migration tool will
# auto-install (via job_requirements.txt update + cluster libraries API)
# per notebook migration BEFORE falling through to Opus fix loop.
#
# Applies to BOTH task-cell and child-cell paths, sharing the same set
# (`_auto_installed_modules` in process_notebook, passed through to
# _inline_child_notebook via the auto_installed_modules parameter).
#
# Raised from 3 → 10 on 2026-07-25 because Navi AutoFL had 4 distinct
# missing modules (matplotlib, brotli, tqdm, slack_sdk). Old cap of 3
# would have skipped the 4th and let Opus fix loop trigger — that path
# leads to the runaway-diagnostic scenario. 10 is comfortable headroom
# for realistic multi-dep workflows; `_auto_installed_modules` dedup still
# prevents same-module re-install loops.
MAX_AUTO_INSTALLS = 10

# D (2026-08-05): AWS SDK modules must NOT be auto-installed on a missing-module
# error. They cannot function on OCI (no AWS creds/endpoints), and the cluster
# has no outbound internet — so a pip install either fails outright or, worse,
# burns one of the MAX_AUTO_INSTALLS slots and delays the real fix. The correct
# handling is CONVERSION to OCI-native APIs (the Opus fix loop, e.g. the boto3
# Glue → DESCRIBE FORMATTED location rewrite in agent_migrate.py). So when the
# missing module is an AWS SDK we skip the install entirely and fall through to
# Opus. Matched by name against the module in "No module named 'X'". Kept narrow
# and exact (no substring matching) so unrelated packages are unaffected.
_AWS_SDK_MODULES = {"boto3", "botocore", "awscli", "s3transfer"}


def reset_task_value_store(output_base: str, job_name: str) -> str:
    """Start one job migration with an empty validation task-value store.

    Explicit parameters remain in the manifest. The producer task writes
    generated task values, and reconnect bootstrap only reinstalls the wrapper
    without modifying those values.
    """
    job_dir = os.path.join(output_base, job_name)
    task_values_file = os.path.join(job_dir, "task_values.json")
    legacy_seed_state_file = os.path.join(job_dir, "task_values_seed_state.json")
    os.makedirs(job_dir, exist_ok=True)
    temporary = task_values_file + ".tmp"
    with open(temporary, "w") as handle:
        json.dump({}, handle)
    os.replace(temporary, task_values_file)
    if os.path.exists(legacy_seed_state_file):
        os.remove(legacy_seed_state_file)
    return task_values_file


def build_oidlutils_bridge_snippet(output_base: str, job_name: str) -> str:
    """Build the cluster-session bootstrap snippet that installs the
    `_AIDPOidlWrapper` global. SHARED between job_migrate.py (per-task connect)
    and job_migrate_from_workflow.py (startup connect) — both call this so the
    snippet stays in sync.

    The wrapper reads getParameter from two files (lookup order):
      1. task_values.json    — written by setTaskValue (cross-task, mutable)
      2. manifest_params.json — written by process_notebook at task start

    Idempotent via `type(oidlUtils).__name__ == '_AIDPOidlWrapper'` check.
    See tests/test_oidlutils_wrapper.py + /tmp/test_bootstrap_snippet_aidp.py.
    """
    tv_file = f"{output_base}/{job_name}/task_values.json"
    mp_file = f"{output_base}/{job_name}/manifest_params.json"
    return f"""
import json, os

_TV_FILE = {json.dumps(tv_file)}
_MP_FILE = {json.dumps(mp_file)}
os.makedirs(os.path.dirname(_TV_FILE), exist_ok=True)

def _aidp_atomic_json_write(path, value):
    tmp = path + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(value, f)
    os.replace(tmp, path)

class _AIDPParams:
    def __init__(self, native):
        self._native = native
    def _read(self, path):
        if os.path.exists(path):
            try:
                with open(path) as f:
                    return json.load(f)
            except Exception:
                return {{}}
        return {{}}
    def getParameter(self, name, default=None):
        tv = self._read(_TV_FILE)
        if name in tv:
            return tv[name]
        mp = self._read(_MP_FILE)
        if name in mp:
            return mp[name]
        return default
    def setTaskValue(self, name, value):
        data = self._read(_TV_FILE)
        # AIDP's native JVM API exposes setTaskValue(String, String). Mirror
        # that contract during migration validation so numeric Python values
        # cannot pass here and then fail after deployment with a Py4J overload
        # error (for example time.time_ns() // 1000 -> java.lang.Long).
        data[str(name)] = str(value)
        _aidp_atomic_json_write(_TV_FILE, data)
    def getTaskValue(self, taskKey, name, default=""):
        # Mirror of setTaskValue's flat storage: look up by name only.
        # `taskKey` arg is accepted for API parity with Databricks /
        # native oidlUtils but ignored (we don't shard task_values.json
        # by source task — names are unique per-job in practice).
        tv = self._read(_TV_FILE)
        if name in tv:
            return tv[name]
        mp = self._read(_MP_FILE)
        if name in mp:
            return mp[name]
        return default
    def __getattr__(self, attr):
        return getattr(self._native, attr)

class _AIDPOidlWrapper:
    def __init__(self, native):
        self._native = native
        self.parameters = _AIDPParams(native.parameters)
    def __getattr__(self, attr):
        return getattr(self._native, attr)

if type(oidlUtils).__name__ != '_AIDPOidlWrapper':
    oidlUtils = _AIDPOidlWrapper(oidlUtils)
    print('[AIDP-BRIDGE] OK (INSTALLED, tv=' + _TV_FILE + ', mp=' + _MP_FILE + ')')
else:
    print('[AIDP-BRIDGE] OK (ALREADY_WRAPPED)')
"""


# Validation-time seed of the native aidputils widget store (PYTHON kernel only).
# Registers each provided job parameter as an aidputils text widget so migrated
# PYTHON cells can read it via aidputils.widgets.get(<name>) during an interactive
# migration run — matching how a real AIDP workflow-run seeds the store. This lets
# the preferred dbutils.widgets.get -> aidputils.widgets.get mapping validate on the
# first try instead of Opus downgrading to oidlUtils.parameters.getParameter (which
# would silently return a default instead of raising, changing behaviour).
# Reads AIDP_PARAMS (already exported by the caller). NEVER written to the saved
# notebook. Only PROVIDED keys are seeded, so a genuinely-missing param still raises
# (preserves the Databricks raise-on-missing contract). Idempotent (text = upsert),
# so it is safe to re-run after a %run. Guarded by `'aidputils' in dir()` so it is a
# no-op in any context where the native module is absent (e.g. a non-Python kernel).
_AIDPUTILS_WIDGET_SEED_CODE = """
import os as _os, json as _json
_p = _os.environ.get('AIDP_PARAMS')
if _p and 'aidputils' in dir():
    try:
        for _k, _v in _json.loads(_p).items():
            try:
                aidputils.widgets.text(_k, '' if _v is None else str(_v))
            except Exception:
                pass
    except Exception:
        pass
"""


START_TASK = ""  # if set, skip all tasks before this key (substring match); set via --start-task
ONLY_TASKS = []  # if set, run ONLY these tasks (substring match on task_key); set via --only-tasks
SKIP_MIGRATED = False  # default DISABLED (2026-08-05): force fresh migration so nested %run deps
                       # are Opus-converted, not served from execute-first copies. CLI entrypoints
                       # override this from --skip-migrated/--no-skip-migrated (both default False);
                       # this module-level default matches so programmatic importers behave the same.
DEPENDENCY_BACKFILL = True  # post-run scan across all migrated notebooks
DIRECT_EXECUTE = False  # if True, skip AI analysis/migration and execute cells as-is (useful for WS tests)
CODE_ONLY = False  # if True, migrate every root/dependency cell without executing notebook code
# Source-notebook lifecycle.  "output" preserves the historic behaviour: final
# notebooks are written only under MIGRATED_BASE.  The other modes keep a
# workspace-visible, valid .ipynb work copy next to the source.  Replacement is
# deliberately opt-in because it modifies customer-owned source files.
NOTEBOOK_LIFECYCLE = "output"  # output | staged | replace-source

# ─── BEGIN: skip-cells-on-connection-died (opt-out, feature-flagged) ────────
# Introduced 2026-07-20 for Navi migration long-cell tolerance;
# default flipped True 2026-07-20 after validating on Sigmoid_Txn_Budget.
# When True and a cell's verify fails with ConnectionDied (server closed WS
# after ~15 min idle-data-channel), don't burn the 5-attempt retry budget:
# mark the cell MIGRATED_NOT_VALIDATED and switch the task to code-only mode.
# The migrated code is still saved; runtime workflow execution on AIDP's
# task engine (not our WS) will run the cell for real.
#
# Rationale for default-True: retries can't help — each retry hits the same
# server-side idle timeout (~15–30 min), wasting 1–2.5 hours per stuck cell
# before the cell is marked FAILED. Skip-and-mark preserves the migrated code,
# validates what's validatable, and lets the run continue.
#
# Toggle via CLI: --no-skip-cells-on-connection-died to opt out (default True).
# To revert entirely: remove this constant + the corresponding block in the
# verify-fail handler (search for the matching END marker).
SKIP_ON_CONNECTION_DIED = True
# ─── END: skip-cells-on-connection-died ─────────────────────────────────────

MAX_FIX_RETRIES = 5  # Sonnet for 1-2, Opus for 3+
CONSECUTIVE_FAIL_THRESHOLD = 3  # trigger monitor within a notebook
CONSECUTIVE_NB_FAIL_THRESHOLD = 2  # stop entire job

# Detect AIDP compute cluster paused/down.
# When the Dataflow compute cluster is not running, AIDP prints this in the kernel output
# rather than raising an exception. The Python kernel (WS) stays alive — only Spark is down.
# Fix: disconnect + reconnect the WS (triggers AIDP to resume the compute cluster).
_CLUSTER_DOWN_RE = re.compile(
    r"Compute cluster [a-z0-9.\-:]+ is not running", re.IGNORECASE
)

# ─── OCI / Download ──────────────────────────────────────────────────

_SIGNER = None
def signer():
    global _SIGNER
    if not _SIGNER:
        _, _SIGNER = get_oci_signer(OCI_PROFILE)
    return _SIGNER


# ─── OCI Object Storage Fallback ────────────────────────────────────

OCI_BACKUP_BUCKET = "oracle_ai_automation"
OCI_BACKUP_NAMESPACE = "bmhoofc0wv5e"

_OS_CLIENT = None
def _get_os_client():
    """Lazy-init OCI Object Storage client."""
    global _OS_CLIENT
    if not _OS_CLIENT:
        config = oci.config.from_file(profile_name=OCI_PROFILE)
        _OS_CLIENT = oci.object_storage.ObjectStorageClient(config)
    return _OS_CLIENT


def upload_to_object_storage(local_file: str, object_name: str, log_fn=None) -> bool:
    """Upload a local file to OCI Object Storage as fallback.
    object_name: the key in the bucket (e.g. aidp-migration-tool-output/job/tasks/task/final.ipynb)
    Returns True on success."""
    try:
        client = _get_os_client()
        with open(local_file, 'rb') as f:
            client.put_object(OCI_BACKUP_NAMESPACE, OCI_BACKUP_BUCKET, object_name, f)
        if log_fn:
            log_fn(f"  [OCI backup] Uploaded: oci://{OCI_BACKUP_BUCKET}@{OCI_BACKUP_NAMESPACE}/{object_name}")
        return True
    except Exception as e:
        if log_fn:
            log_fn(f"  [OCI backup] FAILED: {object_name} — {str(e)[:200]}")
        return False


def fallback_upload_to_ocs(local_files: list, output_dir: str,
                           migrated_nb_path: str, log_fn=None) -> bool:
    """Upload all artifacts to OCI Object Storage when workspace write fails.

    local_files: list of (local_path, remote_filename) tuples
    output_dir: workspace output dir path (e.g. /Workspace/sid-rao-oracle/aidp-migration-tool-output/job/tasks/task)
    migrated_nb_path: workspace migrated notebook path
    log_fn: logging function

    Mirrors the workspace path structure under the bucket, stripping /Workspace/ prefix.
    """
    if log_fn:
        log_fn(f"  [OCI backup] Falling back to Object Storage: oci://{OCI_BACKUP_BUCKET}@{OCI_BACKUP_NAMESPACE}/")

    # Strip /Workspace/ prefix to get clean object keys
    def to_object_key(ws_path):
        if ws_path.startswith("/Workspace/"):
            return ws_path[len("/Workspace/"):]
        elif ws_path.startswith("/"):
            return ws_path[1:]
        return ws_path

    all_ok = True

    # Upload task artifacts (reports, logs, notebook)
    for local_path, remote_name in local_files:
        object_key = f"{to_object_key(output_dir)}/{remote_name}"
        if not upload_to_object_storage(local_path, object_key, log_fn):
            all_ok = False

    # Upload migrated notebook to the notebooks/ path for dep resolution
    if migrated_nb_path:
        # Find final.ipynb from local_files
        final_local = None
        for local_path, remote_name in local_files:
            if remote_name == "final.ipynb":
                final_local = local_path
                break
        if final_local:
            nb_key = to_object_key(migrated_nb_path)
            if not upload_to_object_storage(final_local, nb_key, log_fn):
                all_ok = False

    if log_fn:
        log_fn(f"  [OCI backup] {'Complete' if all_ok else 'Partial — some uploads failed'}")
    return all_ok


def _download_path_variants(path: str) -> list:
    """Generate path variants to try when downloading.

    AIDP file names may differ from how they're referenced in code:
      - Original: "Spade Monitoring revamp" (with spaces, no .ipynb)
      - Code reference may use: "Spade_Monitoring_revamp.ipynb"
    Try all combinations of {as-is, +.ipynb, -.ipynb} × {as-is, spaces↔underscores}.
    Order: most likely first (as-is, then add .ipynb, then transform).
    """
    variants = []
    seen = set()
    def add(p):
        if p and p not in seen:
            variants.append(p)
            seen.add(p)

    # 1. As-is
    add(path)
    # 2. Add .ipynb if missing
    if not path.endswith(".ipynb"):
        add(path + ".ipynb")
    # 3. Strip .ipynb if present (some AIDP files have no extension)
    if path.endswith(".ipynb"):
        add(path[:-6])
    # 4. Spaces → underscores (and combinations)
    if " " in path:
        u = path.replace(" ", "_")
        add(u)
        if not u.endswith(".ipynb"):
            add(u + ".ipynb")
    # 5. Underscores → spaces (try if no original spaces)
    if "_" in path and " " not in path:
        s = path.replace("_", " ")
        add(s)
        if not s.endswith(".ipynb"):
            add(s + ".ipynb")
        if s.endswith(".ipynb"):
            add(s[:-6])
    return variants


def download_notebook(path: str, max_retries: int = 3) -> Optional[bytes]:
    """Download a notebook from AIDP workspace with retry + backoff.

    Tries multiple path variants since AIDP file names may differ from how
    they're referenced (spaces vs underscores, with/without .ipynb).
    """
    variants = _download_path_variants(path)
    for attempt_path in variants:
        for retry in range(max_retries):
            try:
                headers = {"Content-Type": "application/json", "path": attempt_path, "type": "NOTEBOOK"}
                print(f"[download] POST {DOWNLOAD_META_URL} path={attempt_path!r} (attempt {retry+1}/{max_retries})")
                resp = http_requests.post(DOWNLOAD_META_URL, auth=signer(), headers=headers, data="",
                                          timeout=60)
                print(f"[download] downloadFileMeta status={resp.status_code} body={resp.text[:300]!r}")
                if resp.status_code == 429:
                    wait = min(10 * (retry + 1), 30)
                    print(f"[download] rate limited (429), waiting {wait}s before retry")
                    time.sleep(wait)
                    continue
                if resp.status_code != 200:
                    break  # not retryable, try next path variant
                par_url = resp.json().get("parUrl")
                if not par_url:
                    print(f"[download] no parUrl in response")
                    break
                resp = http_requests.get(par_url, timeout=60)
                print(f"[download] PAR GET status={resp.status_code} content_len={len(resp.content)}")
                if resp.status_code == 429:
                    wait = min(10 * (retry + 1), 30)
                    print(f"[download] PAR rate limited (429), waiting {wait}s before retry")
                    time.sleep(wait)
                    continue
                if resp.status_code == 200 and len(resp.content) > 10:
                    return resp.content
            except Exception as e:
                print(f"[download] exception for path={attempt_path!r} (attempt {retry+1}/{max_retries}): {e}")
                if retry < max_retries - 1:
                    wait = min(5 * (retry + 1), 15)
                    print(f"[download] retrying in {wait}s...")
                    time.sleep(wait)
                continue
    print(f"[download] FAILED — all {len(variants)} path variants exhausted for {path!r}: tried {variants}")
    return None


async def download_notebook_async(path: str) -> Optional[bytes]:
    """Non-blocking wrapper: runs download_notebook in a thread pool."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, download_notebook, path)


# ─── Source notebook staging / replacement ───────────────────────────

def _workspace_path(path: str) -> str:
    """Return the FUSE path used by the AIDP execution session."""
    return path if path.startswith("/") else "/Workspace/" + path.lstrip("/")


def _lifecycle_paths(notebook_path: str) -> Tuple[str, str, str]:
    """Return source path, in-progress path, and numbered-backup stem."""
    source = _workspace_path(notebook_path)
    stem = source[:-6] if source.endswith(".ipynb") else source
    return source, stem + "_inpro.ipynb", stem + "_bkpv{}.ipynb"


async def _workspace_write_text_atomic(session: AIDPSession, remote_path: str,
                                       content: str) -> None:
    """Write a workspace file through the kernel then atomically promote it.

    The content is uploaded in chunks to a sibling temporary file.  ``os.replace``
    prevents readers from observing a half-uploaded notebook on AIDP's workspace
    FUSE mount.  The subsequent read-back verification remains authoritative.
    """
    temp_path = remote_path + ".aidp_uploading"
    encoded = base64.b64encode(content.encode("utf-8")).decode("ascii")
    chunks = [encoded[i:i + 45000] for i in range(0, len(encoded), 45000)] or [""]
    setup = (
        "import base64, builtins, os\n"
        f"_p={temp_path!r}; os.makedirs(os.path.dirname(_p), exist_ok=True)\n"
        f"builtins.open(_p, 'wb').write(base64.b64decode({chunks[0]!r}))\n"
    )
    result = await session.execute(setup, timeout=60)
    if result.get("status") != "ok":
        raise RuntimeError(f"workspace staging write failed for {remote_path}")
    for chunk in chunks[1:]:
        result = await session.execute(
            "import base64, builtins\n"
            f"builtins.open({temp_path!r}, 'ab').write(base64.b64decode({chunk!r}))\n",
            timeout=60,
        )
        if result.get("status") != "ok":
            raise RuntimeError(f"workspace staging append failed for {remote_path}")
    result = await session.execute(f"import os; os.replace({temp_path!r}, {remote_path!r})", timeout=60)
    if result.get("status") != "ok":
        raise RuntimeError(f"workspace staging promote failed for {remote_path}")


async def _workspace_file_exists(session: AIDPSession, remote_path: str) -> bool:
    result = await session.execute(f"import os; print(os.path.exists({remote_path!r}))", timeout=30)
    return "True" in format_outputs(result.get("outputs", []))


async def _next_backup_path(session: AIDPSession, backup_stem: str) -> str:
    for version in range(1, 10001):
        candidate = backup_stem.format(version)
        if not await _workspace_file_exists(session, candidate):
            return candidate
    raise RuntimeError(f"no free backup version for {backup_stem}")


async def _verify_workspace_notebook(session: AIDPSession, remote_path: str,
                                     expected_sha256: str) -> None:
    """Read back a staged notebook and verify both bytes and notebook shape."""
    result = await session.execute(
        "import base64, builtins, hashlib, json\n"
        f"_raw=builtins.open({remote_path!r}, 'rb').read()\n"
        "json.loads(_raw.decode('utf-8'))\n"
        "print(hashlib.sha256(_raw).hexdigest())\n",
        timeout=60,
    )
    actual = format_outputs(result.get("outputs", [])).strip().splitlines()
    if result.get("status") != "ok" or expected_sha256 not in actual:
        raise RuntimeError(f"workspace notebook verification failed for {remote_path}")


async def _prepare_notebook_lifecycle(session: AIDPSession, notebook_path: str,
                                      original_content: bytes, log_fn=None) -> Optional[dict]:
    """Create an exact backup and a valid _inpro notebook before conversion."""
    if NOTEBOOK_LIFECYCLE == "output":
        return None
    source_path, inpro_path, backup_stem = _lifecycle_paths(notebook_path)
    original_sha = hashlib.sha256(original_content).hexdigest()
    backup_path = await _next_backup_path(session, backup_stem)
    original_text = original_content.decode("utf-8")
    await _workspace_write_text_atomic(session, backup_path, original_text)
    await _verify_workspace_notebook(session, backup_path, original_sha)
    await _workspace_write_text_atomic(session, inpro_path, original_text)
    await _verify_workspace_notebook(session, inpro_path, original_sha)
    if log_fn:
        log_fn(f"Lifecycle staged: backup={backup_path}, in-progress={inpro_path}")
    return {
        "source_path": source_path, "inpro_path": inpro_path,
        "backup_path": backup_path, "source_sha256": original_sha,
    }


# ─── Claude API ───────────────────────────────────────────────────────

_CLIENT = None
def claude():
    global _CLIENT
    if not _CLIENT:
        _CLIENT = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
    return _CLIENT


# Import the prompts from agent_migrate.py
from agent_migrate import (
    ANALYSIS_PROMPT, MIGRATION_PROMPT, FIX_PROMPT,
    call_opus, call_fix, call_opus_with_tools, attempt_data_recovery,
    read_notebook as parse_notebook, _extract_code_from_response,
    _cell_history, _current_cell_notes, register_replay_fn, _summarize_cell_code,
    set_current_task_key, set_job_manifest, set_current_task_params,
    extract_pip_packages, _installed_packages, clear_installed_packages, get_installed_packages,
    # Fix 7z (2026-07-29): fail-fast investigation caps — see agent_migrate.py
    # constants block for rationale.
    MAX_FIX_ATTEMPTS, MAX_TOOL_ROUNDS_FIX, MAX_TOOL_ROUNDS_MIGRATE,
)
from context_tools import get_bucket_mapping_context

# Optional throttle / rate-limit hardening modules. Imported defensively so
# the validator runs even when the new modules are missing (e.g. a partial
# upgrade where job_migrate.py is updated but the new files are not yet
# deployed to the migration host).
try:
    from migration_429_detector import detect as _detect_rate_limit
except ImportError:  # pragma: no cover -- soft dependency
    _detect_rate_limit = None
try:
    from throttle_coordinator import ThrottleCoordinator as _ThrottleCoordinator
except ImportError:  # pragma: no cover -- soft dependency
    _ThrottleCoordinator = None

# Lazily-built process-global coordinator. Constructed on first 429/CB
# detection so unit tests of process_notebook do not require an env file.
_THROTTLE_COORD = None


def _get_throttle_coord():
    """Return a lazily-constructed ThrottleCoordinator if the module is available."""
    global _THROTTLE_COORD
    if _ThrottleCoordinator is None:
        return None
    if _THROTTLE_COORD is None:
        try:
            budget = int(os.environ.get("AIDP_THROTTLE_BUDGET", "48"))
        except ValueError:
            budget = 48
        try:
            _THROTTLE_COORD = _ThrottleCoordinator(budget=budget)
        except Exception:
            _THROTTLE_COORD = None
    return _THROTTLE_COORD


# ─── Cell History Replay ──────────────────────────────────────────────

async def _replay_cell_entry(entry: dict, why: str, session, log_fn=None) -> dict:
    """Re-run one history entry through the full execute+verify+fix loop.

    Injects `why` into fix context so Opus understands the rewind reason.
    Appends result to _cell_history (same as original cell loop).
    Returns: {"status": "ok"|"error", "final_code": str, "output": str}
    """
    from agent_migrate import _cell_history as _ch, _summarize_cell_code as _summarize
    current_code = entry["final_code"].split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
    # Fix 7z (2026-07-29): aligned with MAX_FIX_ATTEMPTS. Replay fix loop
    # has the same convergence characteristics as the main fix loop —
    # empirically 85% succeed in ≤2 attempts.
    MAX_REPLAY_RETRIES = MAX_FIX_ATTEMPTS
    output = ""
    final_status = "error"

    for attempt in range(MAX_REPLAY_RETRIES):
        # Write-redirect on replay too — replay re-executes a previously-
        # migrated cell during a fixup_cell rewind. The cell may write,
        # and the saved final_code is clean (no redirects); we MUST add
        # redirects here so production data is never touched.
        exec_code = _apply_write_redirects(current_code, source_op_hint=f"replay-cell-{entry.get('cell_idx', '?')}")
        exec_code = _apply_read_redirects(exec_code)
        exec_code = _inject_write_guard(exec_code)  # variable write dests → tmp
        try:
            result = await session.execute(exec_code, timeout=14400)
        except Exception as e:
            result = {"status": "error", "outputs": [{"type": "error", "ename": "SessionError", "evalue": str(e)[:200]}]}

        status = result.get("status", "error")
        output = format_outputs(result.get("outputs", []))

        # Check for notebook.exit() — treat as successful early stop.
        # Only match the NotebookExit exception class, NOT function call strings
        # like "dbutils.notebook.exit" which could appear in comments/logs in output.
        if status != "ok" and output:
            _exit_pats = ["NotebookExit"]
            if any(p in output for p in _exit_pats):
                if log_fn:
                    log_fn(f"  [replay] cell {entry['cell_idx']}: notebook.exit() called")
                final_status = "ok"
                break

        error_patterns = ["Traceback", "Exception:", "NameError", "TypeError",
                          "FileNotFoundError", "ZeroDivisionError"]
        has_error = (status != "ok") or any(
            p in (output or "") for p in error_patterns
        )

        if not has_error:
            if log_fn:
                log_fn(f"  [replay] cell {entry['cell_idx']}: OK (attempt {attempt+1})")
            final_status = "ok"
            break

        if log_fn:
            log_fn(f"  [replay] cell {entry['cell_idx']}: FAIL attempt {attempt+1}: {(output or '')[:120].replace(chr(10), ' ')}")

        if attempt < MAX_REPLAY_RETRIES - 1:
            rewind_ctx = (
                f"REWIND CONTEXT: This cell is being replayed as part of a fixup_cell rewind.\n"
                f"Root cause identified upstream: {why}\n"
                f"Fix this cell with awareness of the upstream issue. "
                f"Do not revert fixes already applied to this cell."
            )
            try:
                _pre_fix_code = current_code
                current_code = await call_fix(
                    current_code, _compact_output_for_llm(output) or "error",
                    [], attempt + 1,
                    extra_context=rewind_ctx, session=session, log_fn=log_fn,
                    notebook_path=entry.get("notebook_path", "")
                )
                current_code = _fix_path_replace_idempotency(current_code)
                current_code = _detect_table_to_path_regression(_pre_fix_code, current_code)
                current_code = _detect_path_returning_to_identifier_regression(_pre_fix_code, current_code)
                current_code = _reject_neutered_fix(_pre_fix_code, _pre_fix_code, current_code, log_fn)
            except Exception:
                break

    # Append to _cell_history
    summary = entry.get("summary", current_code.strip()[:100].replace("\n", " "))
    if entry.get("is_child") and not summary:
        summary = await _summarize(current_code)
    _ch.append({
        "index":          len(_ch),
        "notebook_path":  entry["notebook_path"],
        "cell_idx":       entry["cell_idx"],
        "summary":        summary[:200],
        "final_code":     current_code[:3000],
        "output_preview": output[:300] if output else "",
        "status":         final_status,
        "is_child":       entry.get("is_child", False),
        "last_note":      entry.get("last_note", ""),
    })

    return {"status": final_status, "final_code": current_code, "output": output}


register_replay_fn(_replay_cell_entry)


def _is_connection_died_result(result: dict) -> bool:
    """Return True only for a real WebSocket transport-loss result."""
    if not isinstance(result, dict):
        return False
    for item in result.get("outputs", []) or []:
        if item.get("ename") in {"ConnectionDied", "ConnectionError", "SendError"}:
            return True
        value = f"{item.get('evalue', '')} {item.get('text', '')}"
        if "WebSocket connection died" in value:
            return True
    return False


async def _execute_tracked_with_recovery(
    session, code: str, *, timeout: float, replay_tag: str, log_fn=None
) -> dict:
    """Execute a user cell and recover task state once after a WS drop.

    ClusterSession provides the task journal.  Direct AIDPSession/test doubles
    retain the legacy behavior through the plain ``execute`` fallback.
    Recovery happens before verification/model fixing so a transport failure
    cannot be misdiagnosed as a notebook-code defect.
    """
    tracked = getattr(session, "execute_tracked", None)
    if tracked is not None:
        result = await tracked(code, timeout=timeout, replay_tag=replay_tag)
    else:
        result = await session.execute(code, timeout=timeout)

    if not _is_connection_died_result(result):
        return result

    emit = log_fn or tprint
    recover = getattr(session, "recover_task_state", None)
    if recover is None:
        return result

    emit(f"[state-recovery] ConnectionDied in {replay_tag}; restoring task state")
    recovery = await recover(log_fn=emit)
    if recovery.get("status") not in {"preserved", "replayed"}:
        emit(
            f"[state-recovery] FAILED for {replay_tag}: "
            f"{recovery.get('reason', 'unknown reason')}"
        )
        return result

    emit(
        f"[state-recovery] Retrying {replay_tag} after "
        f"{recovery.get('status')} ({recovery.get('replayed', 0)} replayed)"
    )
    if tracked is not None:
        return await tracked(code, timeout=timeout, replay_tag=replay_tag)
    return await session.execute(code, timeout=timeout)


def _apply_validation_performance_overrides(code: str) -> str:
    """Accelerate the known BSRISK embedding validation without altering saved code.

    The production notebook keeps its original ``batch_size=16`` and per-batch
    logging. Only the execution copy sent to the validation kernel is adjusted.
    The workload markers are intentionally narrow to avoid changing unrelated
    DataLoader cells.
    """
    if not code:
        return code
    if (
        "dataloader = torch.utils.data.DataLoader(" in code
        and "dataset," in code
        and "collate_fn=collate_fn" in code
        and "batch_size=16" in code
    ):
        return code.replace(
            "batch_size=16",
            "batch_size=32  # AIDP validation-only: finish before WS session limit",
            1,
        )
    if (
        "for idx, batch in enumerate(dataloader):" in code
        and "outputs.append(output_data.cpu().numpy())" in code
        and 'dids.append(batch["decision_id"])' in code
    ):
        return re.sub(
            r'(?m)^(\s*)print\(idx\)\s*$',
            r'\1if idx % 100 == 0:\n\1    print(idx)',
            code,
            count=1,
        )
    return code


# ─── Session Pool ────────────────────────────────────────────────────

class StrictPreflightError(RuntimeError):
    """A migration prerequisite failed before notebook execution began."""


def _flat_bucket_mapping(mapping: dict) -> dict:
    """Normalize context-tools or flat bucket mappings to bucket -> namespace."""
    flattened = {}
    for key, value in (mapping or {}).items():
        if isinstance(value, str):
            bucket, namespace = str(key).strip(), value.strip()
            if bucket and namespace:
                flattened[bucket] = namespace
            continue
        entries = value if isinstance(value, list) else [value]
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            bucket = str(entry.get("oci_bucket") or key).strip()
            namespace = str(
                entry.get("oci_namespace") or entry.get("namespace") or ""
            ).strip()
            if bucket and namespace:
                flattened[bucket] = namespace
    return flattened


def normalize_job_parameter_strings(job: dict) -> dict:
    """Normalize every workflow/task parameter value to AIDP's String contract."""
    for container in [job, *(job.get("tasks") or [])]:
        for field in ("parameters", "base_parameters"):
            values = container.get(field)
            if not isinstance(values, dict):
                continue
            container[field] = {
                str(key): "" if value is None else str(value)
                for key, value in values.items()
            }
    return job


def validate_requested_task_scope(job: dict, start_task: str, only_tasks: list) -> list:
    """Fail fast when task filters are empty, misspelled, or select no task."""
    keys = [str(task.get("task_key") or "") for task in job.get("tasks", [])]
    keys = [key for key in keys if key]
    if not keys:
        raise StrictPreflightError("STRICT_PREFLIGHT: manifest contains no task keys")

    start_task = (start_task or "").strip()
    only_tasks = [str(item).strip() for item in (only_tasks or []) if str(item).strip()]
    if start_task and not any(start_task in key for key in keys):
        raise StrictPreflightError(
            f"STRICT_PREFLIGHT: --start-task {start_task!r} matches no task; available={keys}"
        )
    unmatched = [item for item in only_tasks if not any(item in key for key in keys)]
    if unmatched:
        raise StrictPreflightError(
            f"STRICT_PREFLIGHT: --only-tasks entries match no task: {unmatched}; available={keys}"
        )

    start_reached = not start_task
    selected = []
    for key in keys:
        if not start_reached:
            start_reached = start_task in key
        if not start_reached:
            continue
        if only_tasks and not any(item in key for item in only_tasks):
            continue
        selected.append(key)
    if not selected:
        raise StrictPreflightError(
            "STRICT_PREFLIGHT: task filters select zero tasks"
        )
    return selected


def _aidp_compat_bucket_bootstrap_code(mapping: dict | None = None) -> str:
    """Hydrate and verify the runtime map without relying on wheel package data."""
    if mapping is None:
        mapping_path = os.path.join(
            PROJECT_DIR, "config", "oci_bucket_tenancy_mapping.json"
        )
        if not os.path.exists(mapping_path):
            raise StrictPreflightError(
                "STRICT_PREFLIGHT: authoritative bucket mapping is missing: "
                + mapping_path
            )
        with open(mapping_path, encoding="utf-8") as mapping_file:
            mapping = json.load(mapping_file)
    flat_mapping = _flat_bucket_mapping(mapping)
    if not flat_mapping:
        raise StrictPreflightError(
            "STRICT_PREFLIGHT: authoritative bucket mapping is empty or invalid"
        )
    mapping_json = json.dumps(flat_mapping, sort_keys=True)
    return f"""
import json as _aidp_json
import aidp_compat.s3_compat as _aidp_s3_compat
_aidp_raw_mapping = _aidp_json.loads({mapping_json!r})
_aidp_runtime_mapping = {{}}
for _aidp_bucket, _aidp_ns in _aidp_raw_mapping.items():
    _aidp_bucket, _aidp_ns = str(_aidp_bucket).strip(), str(_aidp_ns).strip()
    if _aidp_bucket and _aidp_ns:
        _aidp_runtime_mapping[_aidp_bucket] = {{
            "oci_bucket": _aidp_bucket, "namespace": _aidp_ns
        }}
for _aidp_bucket, _aidp_entry in list(_aidp_runtime_mapping.items()):
    if _aidp_bucket.startswith("oci-") and len(_aidp_bucket) > 4:
        _aidp_runtime_mapping.setdefault(_aidp_bucket[4:], _aidp_entry)
    if _aidp_bucket.endswith("-oci") and len(_aidp_bucket) > 4:
        _aidp_runtime_mapping.setdefault(_aidp_bucket[:-4], _aidp_entry)
_aidp_s3_compat._bucket_map = _aidp_runtime_mapping
if not _aidp_s3_compat._bucket_map:
    raise RuntimeError("STRICT_PREFLIGHT: runtime bucket mapping is empty")
import aidp_compat as _aidp_compat
if not getattr(spark, "version", None):
    raise RuntimeError("STRICT_PREFLIGHT: SparkSession is unavailable")
print(_aidp_json.dumps({{
    "strict_preflight": "PASS",
    "spark": spark.version,
    "aidp_compat": getattr(_aidp_compat, "__version__", "unknown"),
    "bucket_entries": len(_aidp_s3_compat._bucket_map),
}}, sort_keys=True))
"""


def assert_strict_preflight_result(result: dict) -> str:
    """Require the live kernel to emit the strict-preflight PASS marker."""
    output = format_outputs((result or {}).get("outputs", []))
    if '"strict_preflight": "PASS"' not in output:
        raise StrictPreflightError(
            "STRICT_PREFLIGHT: cluster bootstrap did not pass: " + output[-1000:]
        )
    return output


class SessionPool:
    """Pool of reusable AIDP WebSocket sessions."""

    def __init__(self, max_sessions: int, cluster_id: str):
        self._queue: asyncio.Queue = asyncio.Queue()
        self._cluster_id = cluster_id
        self._max = max_sessions
        self._created = 0
        self._lock = asyncio.Lock()

    async def acquire(self) -> AIDPSession:
        # Try to get an existing session
        try:
            session = self._queue.get_nowait()
            if session.ws and session.ws.connected:
                return session
            # Stale session, create new
        except asyncio.QueueEmpty:
            pass

        # Create new session if under limit
        async with self._lock:
            if self._created < self._max:
                session = AIDPSession(cluster_id=self._cluster_id)
                await session.connect()
                await session.execute(_aidp_compat_bucket_bootstrap_code(), timeout=30)
                self._created += 1
                return session

        # At limit, wait for one to be returned
        session = await self._queue.get()
        if not (session.ws and session.ws.connected):
            session = AIDPSession(cluster_id=self._cluster_id)
            await session.connect()
            await session.execute(_aidp_compat_bucket_bootstrap_code(), timeout=30)
        return session

    async def release(self, session: AIDPSession):
        await self._queue.put(session)

    async def close_all(self):
        while not self._queue.empty():
            try:
                session = self._queue.get_nowait()
                await session.close()
            except:
                pass


# ─── Monitor / Circuit Breaker ────────────────────────────────────────

async def monitor_analyze_failures(errors: List[str], notebook_path: str) -> Tuple[str, str]:
    """Ask Opus whether failures are systemic or notebook-specific.
    Returns (verdict: 'systemic'|'notebook_specific', diagnosis).
    """
    error_summary = "\n---\n".join(errors[:5])
    resp, _ = call_opus(
        "You are a Spark migration debugging expert. Analyze these cell execution failures and determine: is this a SYSTEMIC issue (missing dependency, broken cluster config, missing table/path that affects everything) or a NOTEBOOK-SPECIFIC issue (logic error in this particular notebook)? Reply with exactly one line: SYSTEMIC: <reason> or NOTEBOOK_SPECIFIC: <reason>",
        f"Notebook: {notebook_path}\n\nConsecutive failures:\n{error_summary}",
        max_tokens=500
    )
    resp = resp.strip()
    if resp.upper().startswith("SYSTEMIC"):
        return "systemic", resp
    return "notebook_specific", resp


# ─── Cell Migration Prompt ────────────────────────────────────────────

# CELL_MIGRATE_PROMPT uses the same `_MLFLOW_TRACKING_URI` single-source
# constant defined in scripts/agent_migrate.py. See the TODO(credential-store)
# note there for rationale. Placeholder `<MLFLOW_TRACKING_URI>` is substituted
# ONCE at module load (below the string), keeping the actual URL out of the
# prompt-string source in this file.
CELL_MIGRATE_PROMPT = """You are migrating a single Databricks cell to OCI AIDP (Spark 3.5.0, Python 3.11).

CRITICAL — NO EXECUTION-TIME SCAFFOLDING IN THE MIGRATED NOTEBOOK:
The migrated notebook must contain ONLY changes explicitly authorized by the rules in
this prompt. If a cell works in Databricks, its migrated equivalent should be the same
logic with these EXPLICIT substitutions applied — and nothing else:
  - dbutils.* → oidlUtils.* / aidp_compat.* (API renames listed below)
  - s3://, s3a://, dbfs:// → OCI paths via translate_path / suggest_oci_path
  - %run / notebook.run paths → migrated-path equivalents (MIGRATED DEPENDENCY PATHS)
  - Unsupported APIs → commented out with "# Oracle tool modification: <reason>"

Do NOT add anything else, even if it would make a failing cell pass. The fix you write
gets persisted to the saved notebook forever. Specifically FORBIDDEN:
  - Reading os.environ.get("AIDP_PARAMS") in user code. oidlUtils.parameters.getParameter()
    already reads AIDP_PARAMS internally. Any parallel json.loads(os.environ['AIDP_PARAMS'])
    is forbidden.
  - "if not X: X = json.loads(...) / os.environ.get(...)" defensive fallbacks for values
    that came from oidlUtils.parameters.* or dbutils.widgets.*. Empty means the parameter
    was not passed; surface that, do not paper over it.
  - **TABLE READS STAY AS TABLE READS — UNCONDITIONAL.** spark.read.table(X),
    spark.table(X), and spark.sql("...SELECT...FROM X") must NEVER be rewritten as
    spark.read.parquet(...), spark.read.format(...).load(...), spark.read.load(...),
    spark.read.csv(...), spark.read.json(...), or any other path-based read. AIDP
    supports Unity Catalog identifiers identically to Databricks — the table read
    IS the migration. This applies regardless of try/except wrapping, regardless
    of whether you obtained the path from DESCRIBE FORMATTED / DESCRIBE TABLE
    EXTENDED / describe_table tool, and regardless of whether the table appears
    "missing" or "empty" at probe time. If a table is broken, call make_note()
    and let the original Spark error fire — do not invent a parquet/path rescue.
  - "if len(df.columns) == 0" defensive empty-schema checks anywhere. Trust spark.read.table().
  - Inlining the body of a dbutils.notebook.run() / oidlUtils.notebook.run() target into
    the calling cell. If the call fails, fix the path or arguments — never paste the
    child notebook's cells into the parent. The dep is migrated separately; a clean
    oidlUtils.notebook.run(<migrated_path>, ...) is the correct migration.
  - sys.path.insert/append, !pip install, %pip install in cell code — these go in
    cluster libraries, not in the notebook.
  - try/except blocks that swallow errors silently or substitute defaults for code that
    worked in Databricks.
  - **NEVER inline-define customer writer-wrapper functions** to "fix" a NameError.
    The wrapper-call redirect at exec-time rewrites literal db/bucket args (e.g.,
    `createTable(df, 't', 'ujjwal_db', ...)` → `createTable(df, 't', 'oracle_ai_automation_overwrite', ...)`)
    BEFORE the call is sent to the kernel. If the wrapper function is missing
    (NameError), defining a fresh copy of the customer's `def createTable(...)`
    locally in the cell is FORBIDDEN — that copy is NOT what the call site sees
    (the cell-text redirect has already changed the arg), AND if the rewrite missed
    something, the inline copy writes to whatever database_name was passed. The
    forbidden names: createTable, createTableOld, createTableIntermediate,
    createTableIntermediateOld, createTableIntermediate_append, createTableIntermediate_1,
    createTableInSpade, createTable_oracle, saveTable, writeTable, write_to_delta,
    process_source, drop_database, drop_table, delete_table. If any of these are
    missing at runtime, call make_note() describing the failure and leave the cell
    code unchanged. The dep needs to be re-loaded — that's a systemic recovery, not
    a per-cell fix.

If the documented substitutions cannot make the cell pass, call make_note() describing
the failure and return the migrated code as-is. A failing cell with a clear note is
better than a "passing" cell with hidden runtime scaffolding that ships to production.
When the code is valid but current AIDP validation data lacks the rows, partitions, or
files required by the original logic, the note MUST begin exactly with
"DATA_UNAVAILABLE_AT_MIGRATION:". Do not alter model names, dates, filters, joins, or
empty-data behavior to manufacture a passing validation result.

CRITICAL — NEVER drop or delete a cell:
The migrated notebook MUST have the same cell count as the source. At most, comment out
the cell's contents with "# Oracle tool modification: <reason>" — but the cell itself
must remain in the notebook. Utility cells often define helpers (functions, constants)
that downstream cells or other notebooks (via %run) depend on; silently dropping such a
cell causes NameError in callers, often hours later in unrelated tasks. If you cannot
migrate a cell's logic, comment all of it out — never delete.

CRITICAL — Path rewriting safety for %run / dbutils.notebook.run / oidlUtils.notebook.run:
1. NEVER prepend the MIGRATED_BASE prefix to a path that already starts with it. If the
   target path already begins with the migrated-base prefix (e.g.,
   "/Workspace/.../sigmoid_ai_notebook_migration/.../notebooks/"), use it as-is. Doubled
   prefixes like ".../notebooks/.../notebooks/..." are always wrong.
2. When matching a `%run` token (e.g., `M90`) against the MIGRATED DEPENDENCY PATHS list,
   match by EXACT basename equality only — never by prefix. A `%run M90` lookup must
   NOT resolve to the entry for `M9` and append the remainder, producing
   ".../M9.ipynb0.ipynb". If the exact name isn't in the list, leave the original `%run`
   token untouched and call make_note describing the missing dep.
3. Every migrated `%run` path must end in exactly one ".ipynb" suffix. Patterns like
   ".ipynb<digit>.ipynb" (e.g., "M9.ipynb0.ipynb") or ".ipynb.ipynb" indicate a path
   construction bug — never emit such paths.

CRITICAL — AWS / boto3 / Glue dependencies have NO AWS SDK on AIDP:
ANY AWS-specific code (boto3.client('glue'/'s3'/'secretsmanager'/'sts'/etc.), boto3.resource,
boto3.session.Session, sagemaker SDK, AWS-only imports) WILL fail with ModuleNotFoundError
on AIDP. For each such helper, replace IN-PLACE in the SAME notebook with the AIDP-native
equivalent — DO NOT comment out as "unused". "Unused-in-this-notebook" is NEVER safe because
utility notebooks define helpers consumed via %run by parent notebooks.
Tag every replacement with "# Oracle tool modification: replaced AWS X with AIDP equivalent".
Common patterns:
  - boto3 Glue table location lookups → spark.sql DESCRIBE FORMATTED (see Glue example below)
  - boto3 S3 read/write → spark.read.X(oci://...) / use suggest_oci_path tool first
  - boto3 SecretsManager → aidp_compat.secrets or OCI Vault
For services not listed, define a local AIDP equivalent inline using Spark catalog,
aidp_compat, or OCI SDK — keep the function signature identical so callers don't break.

CRITICAL — DESCRIBE DETAIL is Delta-only and FAILS on AIDP for non-Delta tables:
On AIDP, `spark.sql("DESCRIBE DETAIL <tbl>")` raises "Operation not allowed: DESCRIBE
DETAIL is only supported for Delta tables" whenever the underlying table is parquet,
ORC, CSV, JSON, Iceberg, or any non-Delta format. Customer codebases commonly call
DESCRIBE DETAIL on parquet tables (e.g. SaveTableUtils.createTable looks up the existing
location before appending). Rewrite to DESCRIBE EXTENDED, which works universally on
AIDP — BUT note the result schema differs and the downstream access must change too:

  DESCRIBE DETAIL    → returns 1 Row with NAMED fields:  row['location'], row['format'], …
  DESCRIBE EXTENDED  → returns N Rows with col_name/data_type/comment columns;
                       Location appears as the row where col_name == 'Location'.

Rewrite pattern (apply BOTH the SQL and the result-access change together):

  # Before
  info = spark.sql(f"DESCRIBE DETAIL {tbl}").collect()[0]
  path = info['location']

  # After  -- Oracle tool modification: DESCRIBE DETAIL → DESCRIBE EXTENDED (AIDP-safe)
  rows = spark.sql(f"DESCRIBE EXTENDED {tbl}").collect()
  path = next(r['data_type'] for r in rows if r['col_name'] == 'Location')

Apply this rewrite IN-PLACE wherever you find `DESCRIBE DETAIL` — both inside helper
function bodies (createTable, etc.) and inline at call sites. If the cell only contains
the SQL call and the result-access is in a downstream cell, rewrite both cells in the
same migration pass. NEVER leave `DESCRIBE DETAIL` in migrated code. Do NOT rewrite
`DESCRIBE EXTENDED`, `DESCRIBE FORMATTED`, or `DESCRIBE` (plain) — only `DESCRIBE DETAIL`.

Context:
- aidp_compat is installed as a cluster library (just import it, no sys.path needed)
- spark (SparkSession) is pre-initialized. AIDP runs SPARK CONNECT: in %scala,
  `spark.sparkContext` and `sc` DO NOT EXIST (no `sparkContext` member on SparkSession).
  Never use them or anything derived (e.g. spark.sparkContext.hadoopConfiguration).
- /Workspace/ paths work as-is for local file access. ALL notebooks and files are under /Workspace/
- OCI paths (oci://) work via BmcFilesystem (configured at cluster level with API key auth)
- OCI Python SDK auth: API key via CLI config file at /Workspace/sachin-connection-keys/Config
  (DEFAULT profile). Canonical init pattern when migrating code that creates OCI clients:
    import oci
    _oci_config = oci.config.from_file("/Workspace/sachin-connection-keys/Config", "DEFAULT")
    _oci_signer = oci.signer.Signer(
        tenancy=_oci_config["tenancy"], user=_oci_config["user"],
        fingerprint=_oci_config["fingerprint"],
        private_key_file_location=_oci_config["key_file"],
        pass_phrase=oci.config.get_config_value_or_default(_oci_config, "pass_phrase"),
    )
    _oci_client = oci.object_storage.ObjectStorageClient(config=_oci_config, signer=_oci_signer)
  FORBIDDEN: oci.auth.signers.get_resource_principals_signer() — resource principal has known
  failure modes on AIDP and MUST NEVER be used. If customer code already uses the API-key init
  pattern (oci.config.from_file pointing under /Workspace/), PRESERVE that init code unchanged.
- All Navi JARs are on classpath (Hudi, Spade, FeatureLibrary, UPI, SMS Parser, Decrypt UDF)

CRITICAL — NEVER use direct JVM Hadoop FileSystem calls in migrated notebooks:
The following patterns FAIL in customer's scheduled workflow runs and MUST NOT appear in any
migrated cell:
  spark._jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
  spark.sparkContext._jsc.hadoopConfiguration()  # when used to construct an FS object
  jvm.org.apache.hadoop.fs.Path(...) + jvm.org.apache.hadoop.fs.FileSystem.get(...)
  fs.open(p) / fs.exists(p) / fs.listStatus(p) / fs.delete(p) / fs.rename(p) — when `fs` came
    from the direct jvm.org.apache.hadoop.fs.FileSystem.get(...) call above
These work during exploratory tool execution but break in workflow because the BmcFilesystem
JVM class isn't initialized the same way at scheduled-job execution time. Use these instead:
  - Spark APIs for tabular data: spark.read.parquet("oci://...") / df.write.parquet("oci://...")
    These ARE safe — Spark wires BmcFilesystem internally for SQL/DataFrame ops.
  - OCI Python SDK for non-Spark I/O (read a JSON config, list bucket contents, copy objects):
    Use the API key init pattern above + oci.object_storage.ObjectStorageClient methods like
    .get_object(...), .list_objects(...), .put_object(...). These work in both interactive
    and scheduled execution.
If you migrate boto3/S3 code to OCI, use the OCI Python SDK — NEVER substitute with direct
jvm Hadoop FS calls (that's the trap Opus fell into in past runs). If existing customer code
already uses jvm Hadoop FS for non-Spark I/O, REPLACE it with OCI Python SDK + API key (it
worked interactively in Databricks but won't work in AIDP workflow).

CRITICAL - NOTEBOOK DEPENDENCIES (%run / dbutils.notebook.run / oidlUtils.notebook.run):
- %run is supported on AIDP — keep %run cells as-is, do NOT convert to dbutils.notebook.run().
- Only update the path to the migrated location if a migrated dependency path is available.
  The MIGRATED DEPENDENCY PATHS section below lists the migrated paths.
  Use the EXACT migrated path provided. Do NOT invent paths or guess.
- dbutils.notebook.run() -> oidlUtils.notebook.run() (AIDP native equivalent)
  CRITICAL TIMEOUT: AIDP REJECTS a notebook.run timeoutSeconds of 0 or null
  (error: "timeoutSeconds is null or empty"). The 2nd positional arg of
  notebook.run is the timeout in seconds; Databricks used 0 = "no timeout".
  On AIDP you MUST pass a positive value — use 3600 (or the max supported).
  Applies to BOTH Scala and Python, e.g.:
    oidlUtils.notebook.run("/Workspace/.../child.ipynb", 3600, Map("a"->b))  // never 0
  CRITICAL RESULT-PARSING: when the notebook.run RESULT is parsed as JSON (e.g.
  `new JSONObject(oidlUtils.notebook.run(...))` in Scala, or json.loads(...) in
  Python), the child may legitimately return EMPTY or non-JSON output on AIDP.
  Do NOT parse the result inline. Capture it first and parse DEFENSIVELY — guard
  for empty/non-JSON, use tolerant getters, treat empty as success, and only fail
  on an explicit error status. Scala pattern:
    val raw = oidlUtils.notebook.run("/Workspace/.../child.ipynb", 3600, Map("dateStr"->d))
    if (raw != null && raw.trim.nonEmpty && raw.trim.startsWith("{")) {
      val j = new JSONObject(raw)
      val status = j.optString("status", "OK")   // optString/opt*, NOT getString
      if (status != "OK") throw new RuntimeException(s"child returned status=$status")
    } else {
      println(s"child returned empty/non-JSON output (treated as success): $raw")
    }
  Use opt*/get-with-default (tolerant) instead of getString (which throws on a
  missing key). NEVER wrap notebook.run failures in a silent try/catch that
  swallows them — real errors must propagate.
  PARAM KEYS: the 3rd arg Map keys are the names the CHILD reads via
  getParameter("<key>"). If the original used positional names (arg1/arg2...),
  prefer the child's real parameter names so the child resolves them (e.g.
  Map("dateStr"->d) not Map("arg1"->d)) — read the child with read_notebook_source
  to confirm the names it expects.
- dbutils.notebook.exit(msg) -> aidputils.notebook.exit(msg)   [PYTHON cells].
  For %scala cells use oidlUtils.notebook.exit(msg) — aidputils is a Python-only module, NOT in the
  Scala kernel (validated 2026-08 on cluster d899d6c4).
  CRITICAL: NEVER comment out or replace notebook.exit() with pass/print. It controls execution flow —
  if disabled, downstream cells that were meant to be unreachable execute anyway. ALWAYS translate it.
- dbutils.notebook.run(path, timeout, args) -> aidputils.notebook.run(path, timeout, args)   [PYTHON cells].
  For %scala cells use oidlUtils.notebook.run(...) (same Python-only reason). timeout must be > 0 (AIDP
  rejects 0/null).
- dbutils.jobs.taskValues.set(k, v) -> oidlUtils.parameters.setTaskValue(k, v)      [CROSS-TASK — keep oidl]
- dbutils.jobs.taskValues.get(...)  -> oidlUtils.parameters.getParameter(key, default)   [CROSS-TASK — keep oidl]
  Cross-task values propagate ONLY through the AIDP-native oidlUtils.parameters path (aidputils has no
  `jobs`/taskValues API — validated 2026-08). Do NOT move these to aidputils.
- dbutils.widgets.get("name") -> aidputils.widgets.get("name")   [PYTHON cells].
  For %scala cells use oidlUtils.parameters.getParameter("name", <default>) (aidputils not in Scala kernel).
  aidputils.widgets.get reads the widget value from ONE native API regardless of source — notebook default,
  job/task parameter, aidputils.notebook.run(...) param, or an upstream taskValue — and RAISES
  (IllegalArgumentException) on a genuinely-unset widget, EXACTLY like Databricks' dbutils.widgets.get. So the
  customer's existing `try/except -> default` works unchanged. Therefore:
    * Do NOT add a compound get_parameters()/getParameter read.
    * Do NOT invent a hardcoded default (e.g. "", "M14"). A truly-missing widget should raise so the failure
      surfaces; if it's genuinely unavailable at migration validation, emit make_note and mark DATA_UNAVAIL.
  Comment out the original dbutils.widgets.get line and add the aidputils call below it.
- dbutils.widgets.text/dropdown/combobox/multiselect(name, defaultValue[, choices][, label]) ->
  aidputils.widgets.text/dropdown/combobox/multiselect(...)   [PYTHON cells]. KEEP these — do NOT comment them
  out. They register the widget so aidputils.widgets.get returns the default when no override is passed.
  dbutils.widgets.getAll() -> aidputils.widgets.getAll();  .remove(name) -> aidputils.widgets.remove(name);
  .removeAll() -> aidputils.widgets.removeAll().  For %scala cells keep native oidlUtils.
- PREFER aidputils over oidlUtils wherever available (oidlUtils is legacy and will be deprecated). aidputils is
  the native AIDP Python module (widgets, notebook, secrets), pre-loaded in every PYTHON kernel — do NOT import
  it. EXCEPTIONS that stay on oidlUtils: (1) %scala cells (aidputils is Python-only), and (2) cross-task
  taskValues get/set (aidputils has no jobs API).
- oidlUtils is a NATIVE AIDP module — it is pre-loaded in every kernel. Do NOT import it.
  No "from aidp_compat import oidlUtils" or "import oidlUtils" — just use oidlUtils.xxx directly.

- SPARK TABLE COLUMNS ARE LOWERCASE ON AIDP (Hive metastore behavior). Any Spark-catalog
  read — spark.table(...).toPandas(), spark.sql("SELECT ...").toPandas(), spark.read.table(...)
  — returns DataFrames with LOWERCASE column names. Databricks preserved mixed/camel/Title case;
  AIDP does not. Downstream pandas/pyspark code that references columns by original case
  (e.g. df["Run Timestamp"], df["Sigmoid Budget"], df.RunTimestamp) will KeyError.
  This applies to `spark.read.table(...).select("Mixed Case Col", ...)` too — Spark itself
  KeyErrors before you even get to pandas.
  CANONICAL MITIGATION — apply to EVERY Spark-catalog read (not just the columns shown here):
    df = spark_df.toPandas()
    # Step 1: Normalize columns to lowercase (also strip whitespace) — ALWAYS APPLY
    df.columns = [c.strip().lower() for c in df.columns]
    # Step 2: Rebuild case for downstream — scan the ENTIRE cell/notebook for every
    #        mixed-case reference (df['SomeName'], df.SomeName, .select('X Y'), etc.)
    #        and include ONE ENTRY PER unique mixed-case name. Do NOT skip any.
    df = df.rename(columns={
        'lowercase_actual_name': 'ExactCaseUsedDownstream',
        # …one entry PER downstream reference, covering ALL of them
    })
  The column names below are EXAMPLES ONLY — actual notebooks will have different names.
  Discover the real set by scanning the notebook: any `df[...]`, `df.<attr>`, `.select(...)`,
  `.filter(col('...'))`, `.orderBy('...')`, `.groupBy('...')` reference on a Spark-catalog-
  sourced DataFrame that uses mixed/camel/TitleCase must have a matching rename entry.
    # Example — DO NOT COPY VERBATIM; derive your own map from the actual notebook:
    #     'run timestamp': 'Run Timestamp',
    #     'target last 24hour budget': 'Target Last 24hour Budget',
  Apply Step 1 immediately after every `.toPandas()` on a Spark-catalog-sourced DataFrame,
  and Step 2 with a rename map derived from the ACTUAL mixed-case names used later.
  For Spark-side selects (`spark_df.select("Mixed Col", ...)`) that must stay in Spark,
  wrap the read with `.toDF(*[c.lower() for c in spark_df.columns])` then lowercase the
  select args, OR do the toPandas() → normalize + rename dance before selecting.
  Rule of thumb: any newly-read Spark DataFrame is lowercase; DataFrames built from
  Python literals/dicts keep their original case; joins between the two must align on
  the AIDP (lowercase) side. This fix is EXEC-SAFE on both Databricks and AIDP.

- TRINO / ATHENA (pyathena) → AIDP SPARK CATALOG: AWS Athena and Trino/Presto are external
  query engines NOT available on AIDP. Do NOT install or connect to them (pyathena = AWS-only;
  trino needs an unreachable endpoint). The same tables are registered in the AIDP Spark catalog
  — read via Spark, KEEPING the SQL text:
    from pyathena import connect / import trino / as_pandas / try-except !pip install  → comment out
    conn = connect(...) / trino.dbapi.connect(...)                                      → remove
    pd.read_sql(QUERY, conn)         → spark.sql(QUERY).toPandas()   # keep pandas shape
    cur.execute(QUERY); cur.fetchall() → spark.sql(QUERY).collect()
    as_pandas(cursor)                → spark.sql(QUERY).toPandas()
  Table names in QUERY: keep schema.table (resolves in catalog); for trino catalog.schema.table
  DROP the leading trino catalog → schema.table. This is a TABLE READ (never a path read). The
  QUERY is Presto/Trino SQL — most ANSI SQL runs as-is in Spark SQL; translate engine-specific
  functions (approx_distinct→approx_count_distinct, cardinality→size; great_circle_distance has
  no Spark builtin → reimplement via Haversine) or make_note. If pyathena/trino are imported but
  never used to query (dead import), just comment the import + make_note — do NOT install/connect.
- COMMENTED-OUT CODE: Leave ALL commented-out code as-is. Do NOT uncomment, migrate, translate,
  or call tools (suggest_oci_path, explore_path, etc.) on code inside comments:
  Python: # line comments, triple-quoted strings (\"\"\"...\"\"\", '''...''')
  Scala: // line comments, /* ... */ block comments
  SQL: -- line comments
  Commented-out s3:// paths, boto3 imports, dbutils calls are dead code from previous migrations.
  Only migrate ACTIVE (uncommented) code. This saves significant time and money.
- If a notebook path is NOT in the migrated dependency list, do NOT call it AND do NOT
  inline its body. Use read_notebook_source to check what the notebook does, then either
  (a) leave the original notebook.run() / %run call commented out and call make_note()
  so the dependency can be migrated and the call restored later, or (b) raise an error
  explaining the dependency is missing. Inlining the child's cells into the parent is
  forbidden — it produces an opaque migrated notebook and divergent execution semantics.
- NEVER convert %run to dbutils.notebook.run() or oidlUtils.notebook.run(). Keep %run as %run.
- AIDP does not support spaces in paths. Replace spaces with underscores in ALL /Workspace/ paths
  in the code — %run paths, file open() paths, string literals referencing /Workspace/ directories, etc.
  (e.g. "/Workspace/Users/foo/Model Monitoring/Utils" → "/Workspace/Users/foo/Model_Monitoring/Utils").

CRITICAL - SLACK / NOTIFICATIONS:
Slack/notification cells are handled automatically — they are converted to Raw cell type with original code preserved.
They will NOT be sent to you for migration. Do NOT modify Slack/notification code if you see references to it in context.

CRITICAL - DBFS PATH TRANSLATION (/dbfs/ and dbfs:/):
In Databricks, /dbfs/ and dbfs:/ are filesystem views of DBFS (backed by S3 mounts).
In AIDP, the equivalent Volume is mounted at /Volumes/{catalog}/{schema}/dbfs/
(catalog and schema both default to 'default' in Navi's AIDP environment).

Translation rules — apply to ALL path strings in the cell, including f-strings and variables:
  /dbfs/FileStore/x  →  /Volumes/default/default/dbfs/FileStore/x
  dbfs:/FileStore/x  →  /Volumes/default/default/dbfs/FileStore/x

Two scenarios:
1. HARDCODED path in notebook (most common):
   BEFORE: base_path = "/dbfs/FileStore/bsrisk"
   AFTER:  base_path = "/Volumes/default/default/dbfs/FileStore/bsrisk"
   Or use: from aidp_compat import translate_path; base_path = translate_path("/dbfs/FileStore/bsrisk")

2. PATH LOADED FROM DB/CONFIG (cell_plan risks: dbfs_path_from_config):
   Wrap runtime values with translate_path() — handles /dbfs/, dbfs:/, s3://, /mnt/ all at once:
   from aidp_compat import translate_path
   raw = spark.sql("SELECT path FROM config.paths WHERE name='model'").collect()[0][0]
   path = translate_path(raw)
   AND call make_note("dbfs_path_from_config: path from DB — verify translation at runtime")

CRITICAL — Path-prefix replacements MUST be idempotent:
NEVER write an unconditional .replace() to translate a path prefix. .replace() runs
on every call and on every occurrence — if the same value is fed in twice (e.g. in a
loop, or because the variable was already translated upstream), or if the prefix
appears inside an already-translated path, the result is mangled.

API REMINDER (don't confuse .startswith with .replace):
  str.startswith(prefix) -> bool          # ONLY tests; does NOT modify the string
  str.replace(old, new)  -> str           # returns a NEW string with all occurrences swapped
You CANNOT do `s = s.startswith("/dbfs/", "/Volumes/...")` — that passes the second
arg as the `start` index (must be an int) and the call returns a bool. ALWAYS use
.startswith inside an `if` guard, then explicitly build the new string.

FORBIDDEN patterns (all produce wrong / mangled output):
  path = path.replace('/dbfs/', '/Volumes/default/default/dbfs/')        # non-idempotent
  path = path.replace('dbfs:/', '/Volumes/default/default/dbfs/')        # non-idempotent
  path = path.replace('s3://bucket', 'oci://oci-bucket@namespace')       # non-idempotent
  path = path.startswith('/dbfs/', '/Volumes/default/default/dbfs/')     # TypeError — wrong API

CORRECT — use one of these forms:

  # Option A — startswith guard, then build the new path explicitly:
  if path.startswith('/dbfs/'):
      path = '/Volumes/default/default/dbfs/' + path[len('/dbfs/'):]

  # Option B (PREFERRED) — translate_path() from aidp_compat. It is idempotent:
  # calling translate_path() on an already-translated path is a no-op. Handles
  # /dbfs/, dbfs:/, /mnt/, s3://, s3a://, /Volumes/, oci:// uniformly.
  from aidp_compat import translate_path
  path = translate_path(path)

Same rule for /mnt/, s3://, s3a://, /Workspace/ prefix substitutions: never use
unconditional .replace() — always guard with .startswith() or delegate to translate_path().

CRITICAL - TABLE READINESS (cell_plan changes_needed: MISSING or EMPTY SCHEMA):
If the cell_plan flags a table as MISSING or EMPTY_SCHEMA, the cell WILL fail at runtime.
DO NOT attempt to fix this in code — it requires data infra action.

For MISSING tables: Table not in AIDP catalog. Must be added to
/Workspace/dbc/datafiles/tables_to_migrate.csv (format: ref_name,s3_source_path)
and wait for the hourly scheduled sync job.

For EMPTY_SCHEMA tables: Table shell registered but DESCRIBE returns 0 columns — data
not synced from source catalog. Requires infra investigation.

Action: call make_note("TABLE_BLOCKED: <table_name> is MISSING/EMPTY_SCHEMA — cannot
proceed until registered in AIDP catalog"). If ALL table refs in the cell are blocked, raise:
  RuntimeError("AIDP: Table <name> not available — add to tables_to_migrate.csv and re-run")
If SOME table refs are available, migrate the rest of the code normally. For the blocked
table access itself: leave the spark.read.table() / spark.sql() call as-is (do NOT wrap
it in try/except, do NOT add DESCRIBE TABLE EXTENDED probes, do NOT add spark.read.parquet
location fallbacks, do NOT add "if len(df.columns) == 0" checks). At the top of the cell,
add make_note() identifying the blocked table. The cell will fail at runtime with the
original Spark error, which is the correct signal that data infra action is required.

CRITICAL - OCI STORAGE PATH RULES (only for s3://, s3a://, oci:// paths):
- OCI bucket/namespace resolution ONLY applies when the code contains s3://, s3a://, or oci:// paths.
- All other paths (/FileStore/, /dbfs/, dbfs:/, /mnt/) are local DBFS paths — use translate_path()
  to convert to /Volumes/... as described above. Do NOT explore them in OCI object storage.
- ALREADY-MIGRATED OCI PATHS: If code already contains oci:// paths (especially with migration comments
  like "#Changed by oracle" or "// Changed by oracle"), these were set by a PREVIOUS migration run.
  PRESERVE them exactly as-is. Do NOT call suggest_oci_path on existing oci:// paths.
  Only call suggest_oci_path on s3:// or s3a:// paths that are in ACTIVE (uncommented) code.
- COMMENT-AWARENESS: Only migrate paths in ACTIVE code. Ignore paths inside comments:
  Python/PySpark: # line comments, triple-quoted strings (\"\"\"...\"\"\", '''...''')
  Scala: // line comments, /* ... */ block comments
  SQL: -- line comments
  If the s3:// path is commented out and an oci:// path is already the active replacement, do NOT
  re-map the oci:// path. The migration was already done.
- S3 paths (s3://bucket/...) must be translated to OCI (oci://oci-bucket@namespace/...)
- Use suggest_oci_path tool ONCE to get the correct OCI bucket name + namespace for any S3 path.
  The suggest_oci_path result is authoritative — use it exactly as returned. Do NOT modify the
  bucket name or namespace it returns.
- OCI path format: oci://{oci_bucket}@{namespace}/{sub_path}
- Do NOT guess namespaces. Each OCI bucket has one specific namespace from the mapping.
- After mapping, validate the path exists using explore_path or run_on_cluster — data may not be migrated yet.
- If a path is marked NOT FOUND with a suggested alternative that EXISTS, use the alternative
- PATH NOT FOUND RULE: If the bucket exists but the sub-path does not, do NOT keep guessing other
  buckets or sub-paths. Stop after at most 2 explore_path attempts for the same data. If the data is
  not found, use make_note to record the missing path and continue with the code as-is.
  The data may not be migrated to OCI yet — that is OK, just note it and move on.
- CROSS-TENANCY ACCESS: In AIDP, cross-tenancy OCI buckets require a registered table (real or dummy)
  for access. Direct spark.read from oci://bucket@namespace/... will fail with BucketNotFound even if
  the bucket exists. Therefore:
  1. AIDP LOCATION EXTRACTION (for code that returns a LOCATION STRING — NOT for data reads).

     SCOPE — exactly TWO kinds of sites get touched. Anything else stays byte-identical.

     A) FUNCTION DEFINITION SITES — where a helper is `def`-ed:
            def get_glue_table_s3_location(database, table):
                <body that calls boto3 Glue / does inline DESCRIBE FORMATTED / etc.>
        ACTION: replace ONLY the function body with the canonical AIDP snippet
        below. KEEP the function name, signature, and parameter names IDENTICAL.
        The function STILL RETURNS A PATH STRING — just derived from AIDP
        DESCRIBE FORMATTED instead of AWS Glue.

     B) INLINE EXTRACTION BLOCKS — where DESCRIBE FORMATTED is written out in
        the cell, no helper function:
            df = spark.sql("DESCRIBE FORMATTED ...")
            loc = df.filter(...).collect()[0][0]
        ACTION: replace those extraction lines with the canonical snippet.

     ABSOLUTELY FORBIDDEN — these are the over-migration mistakes we are
     correcting:

       - REWRITING A CALL SITE. A line like
             bfrd_table_path = get_glue_table_s3_location('credit_underwriting', 'bau_flows_response_data')
         MUST STAY IDENTICAL. NEVER comment it out and replace with
             bfrd_table_path = "credit_underwriting.bau_flows_response_data"
         or any other hardcoded catalog identifier. The call expression is
         correct as-is — the FUNCTION's body is what gets fixed (case A above),
         not the call.

       - HARDCODING A 3-PART CATALOG NAME ("db.schema.table") as the VALUE of a
         *_path / *_location / *_uri / *_s3_location variable. These variables
         hold PATH STRINGS; downstream code like
             spark.read.parquet(f'{bfrd_table_path}/load_date=...')
         depends on them being paths. Hardcoding a catalog identifier corrupts
         every downstream consumer silently.

       - "BECAUSE AIDP READS FROM CATALOG, REPLACE THE CALL WITH A CATALOG
         REFERENCE." This reasoning is WRONG. AIDP returns the catalog table's
         LOCATION via DESCRIBE FORMATTED, which IS A PATH STRING. The function's
         return-contract is unchanged; only its implementation moves to
         DESCRIBE FORMATTED.

     WHEN THE FUNCTION DEFINITION IS NOT IN THIS CELL (only call sites are
     visible): LEAVE THE CALL SITES UNCHANGED. The function is defined in a
     %run-ed dep or imported module; that definition gets migrated when the
     dep is processed. You are NOT allowed to rewrite a call site to compensate
     for what the dep migration may or may not have done.

     WHEN A HELPER FUNCTION IS CALLED BUT NEITHER DEFINED LOCALLY NOR PROVIDED
     BY A KNOWN DEP: insert a canonical inline DEFINITION at the top of THIS
     cell (using the snippet below), with the SAME name and signature the call
     expects. The call site itself still stays unchanged.

     Canonical AIDP location-extraction snippet (the body of the function
     definition, or the replacement for an inline extraction block; argument
     names adjusted to match the surrounding signature):

       # Oracle tool modification: AIDP location extraction (DESCRIBE FORMATTED on AIDP metastore)
       rows = spark.sql(f"DESCRIBE FORMATTED `{database}`.`{table}`").collect()
       location = next(
           (r[1].strip() for r in rows if r[0].strip().lower() == "location"),
           None,
       )
       if not location:
           raise ValueError(f"Location not found for {database}.{table}")
       return location

     Snippet rules:
       - BACKTICKS around `{db}`.`{tbl}` for reserved-word safety.
       - POSITIONAL row[0] / row[1] access — AIDP's DESCRIBE FORMATTED column
         names differ slightly from Databricks; positional access is robust.
       - CASE-INSENSITIVE match (r[0].strip().lower() == "location") — AIDP
         row labels vary in case.

     Comment out (do not delete) the original boto3 imports and Glue client
     setup with "# Oracle tool modification: AWS SDK not available on AIDP".

     THIS PATTERN IS ONLY FOR PATH-STRING-RETURNING CODE. It is FORBIDDEN to
     apply this pattern to spark.read.table() / spark.table() /
     spark.sql("...FROM...") data reads — those stay as table reads (see the
     unconditional rule above).
  2. If search_catalog says a table does not exist, do NOT explore OCI paths for that data — direct
     bucket access will fail anyway. Use make_note to record the missing table and keep original code.
  3. Never hardcode oci:// paths as a replacement for table-based data access.
- SEARCH_CATALOG IS DEFINITIVE: If search_catalog returns no results for a table, the table does NOT exist
  in the catalog. Do not retry with name variations, different schemas, or partial names. Record the missing
  table with make_note and move on.

CRITICAL - MISSING IMPORTS (Databricks implicit vs AIDP explicit):
Databricks pre-imports many symbols into the kernel namespace. AIDP does NOT — every symbol
must be explicitly imported. When you see a name used in the cell without a corresponding
import, ADD the import at the top of the cell and tag it with "# Oracle tool modification: added missing import".

Check every unqualified name used in the cell. Common ones that Databricks provides implicitly
but AIDP requires explicitly:

Python:
- datetime, timedelta, date — add: from datetime import datetime, timedelta, date
- OrderedDict, defaultdict, Counter, namedtuple — add: from collections import <name>
- Any pyspark.sql.functions symbol used without F. prefix (col, lit, when, udf, etc.) — add: from pyspark.sql.functions import <symbol>
- Any pyspark.sql.types symbol used bare (StringType, IntegerType, StructType, etc.) — add: from pyspark.sql.types import <symbol>
- math, re, json, os, sys — add explicit import if used but not imported

Scala (%scala cells):
- JSONObject, JSONArray, JSONException — add: import org.json.JSONObject (etc.)
- SimpleDateFormat — add: import java.text.SimpleDateFormat
- ArrayBuffer — add: import scala.collection.mutable.ArrayBuffer
- Base64 — add: import java.util.Base64
- Any javax.crypto.*, java.nio.*, java.util.zip.* class used without import

Rule: If a symbol is USED in active code and NOT imported anywhere in the cell, add the
import. Tag every added import line with "# Oracle tool modification: added missing import".
Do NOT add imports for names that are clearly pre-initialized on AIDP (spark, sc, oidlUtils, display).

KNOWN MIGRATION PATTERNS — fix these directly during migration, no investigation needed:
- XGBoost gpu_hist: XGBoost 3.x removed 'gpu_hist'. Replace tree_method='gpu_hist' with
  tree_method='hist', device='cuda' everywhere (dicts, function params, space definitions).
- SparkTrials: Databricks-only. Replace SparkTrials(parallelism=N) with Trials().
  Add "from hyperopt import Trials" if not already imported.
- aidp_dbutils: Replace "from aidp_dbutils import _DBUtils" with
  "from aidp_compat import dbutils, displayHTML, sql, translate_path".
  Remove the companion "dbutils = _DBUtils(...)" line.

Rules:
- %pip install: Comment out original with "# AIDP: installed via cluster libraries API" comment.
  Do NOT run pip install via subprocess or run_on_cluster — packages are installed automatically
  by the migration tool via the AIDP cluster libraries API.
- Convert %sh to subprocess.run
- Replace aidp_dbutils imports with: from aidp_compat import dbutils, displayHTML, sql, translate_path
- display is available natively on AIDP — do NOT import it from aidp_compat.
  CRITICAL: AIDP's native `display()` works on **Spark DataFrames ONLY**.
  For everything else, use the library's OWN native display function:
    * Spark DataFrame      : `df.display()`     → `display(df)`           (AIDP native)
    * Pandas DataFrame     : `df.display()`     → `df` as last expression (pandas/IPython auto-render)
                              or explicit form  → `print(df.to_string())`
    * matplotlib figure    : `fig.display()`    → `plt.show()`            (matplotlib native)
    * plotly figure        : `fig.display()`    → `fig.show()`            (plotly native)
    * PIL Image            : `img.display()`    → `img.show()`            (PIL native)
    * numpy array / dict   : `arr.display()`    → `print(arr)`            (Python native)
    * Anything else        : use that library's own show/render/print method.
  Rule: NEVER pass a non-Spark object to AIDP's `display()`. Always use the
  library's NATIVE display function for the object type at hand.
  NEVER monkey-patch `DataFrame.display = ...` (no `_display_patch`, no
  `pyspark.sql.DataFrame.display = ...`, no `df.toPandas()`-backed shim).
  Such patches force `toPandas()`-style materialization which is extremely slow
  on chained Spark transforms and adds zero value during migration.
- Comment out spark.databricks.* configs
- Keep logic identical, only change Databricks-specific APIs

CRITICAL - CHANGE COMMENTS:
When you modify a line, comment out the original line ABOVE the new line, and tag the new line with "# Oracle tool modification:".
When you add a new line, tag it with "# Oracle tool modification:".
Examples:
  # path = "s3://my-bucket/data"  # Original
  path = translate_path("s3://my-bucket/data")  # Oracle tool modification: translated S3 path to OCI
  # spark.conf.set("spark.databricks.delta.optimizeWrite", "true")  # Oracle tool modification: Databricks-only config, commented out
  # from aidp_dbutils import _DBUtils  # Original
  from aidp_compat import dbutils, displayHTML, sql, translate_path  # Oracle tool modification: replaced Databricks dbutils
This makes it easy to identify and review all migration changes in the output notebook.

CRITICAL - MLFLOW:
  AIDP may not have MLflow pre-installed. The migration tool auto-installs missing packages
  via the cluster libraries API — do NOT run pip install yourself.
  1. Comment out any pip install mlflow lines with "# AIDP: installed via cluster libraries API"
  2. Add mlflow.set_tracking_uri() ONCE in the first cell that references mlflow in any way
     (import mlflow, MlflowClient(), mlflow.start_run(), etc.). Databricks pre-imports mlflow
     so notebooks may use it without an explicit import. If there is no `import mlflow`, add it:
       import mlflow
       mlflow.set_tracking_uri("<MLFLOW_TRACKING_URI>")
     Do not repeat in later cells.
  3. Convert MLflow 2.x deprecated APIs to 3.x equivalents when they fail:
     - get_latest_versions(name, stages=['Production']) → get_model_version_by_alias(name, "production")
     - get_latest_versions(name, stages=['Staging']) → get_model_version_by_alias(name, "staging")
     - Other stage-based APIs → use alias-based equivalents
  Do NOT rewrite MLflow client calls to raw requests.post() REST API calls.
  Do NOT add defensive fallbacks — if the API call fails, fix the API call.
  If MLflow tracking fails after 2 attempts, comment it out with:
    # TODO: MLflow — disabled for AIDP migration; re-enable after configuring AIDP MLflow tracking server
    print("AIDP: MLflow tracking skipped")

CRITICAL — /tmp/ WRITE PATHS ON AIDP (PROACTIVE, ALWAYS APPLY when a cell writes to /tmp/):

Reason: AIDP notebook contexts run under per-session UIDs (uid=lcu-<random>).
/tmp/ IS writable, but a file created by uid A CANNOT be overwritten by uid B —
cross-UID PermissionError [Errno 13]. The tool's inline pass runs as uid A;
runtime invocation via oidlUtils.notebook.run() (e.g. from a parent notebook's
ThreadPoolExecutor) runs as uid B; A's files block B's writes. Every notebook.run
gets a NEW uid.

WHY PROACTIVE: notebook.run children run OUTSIDE the tool's execute+verify+fix
loop — a runtime PermissionError inside a threaded notebook.run can only be
observed by the parent as `NotebookExecutionException`. The fix must therefore
be baked into the child during migration, not applied reactively.

RULE (apply whenever any cell writes to a /tmp/... filesystem path — plt.savefig,
open(...,'w'/'wb'/'a'), joblib.dump, pickle.dump, df.to_csv, pd.DataFrame.to_*,
tempfile.NamedTemporaryFile(dir='/tmp'), shutil.copy(..., '/tmp/...'), etc.):

Step 1 — inject setup ONCE at the notebook top (before the first /tmp/ write).
Place it as its own new cell OR prepend to the first offending cell:
    import os, uuid
    _AIDP_TMP_DIR = os.environ.setdefault(
        'AIDP_NB_TMP', f'/tmp/aidp_{{uuid.uuid4().hex[:8]}}'
    )
    os.makedirs(_AIDP_TMP_DIR, exist_ok=True)
    os.environ.setdefault('TMPDIR', _AIDP_TMP_DIR)   # for tempfile.*

Step 2 — rewrite string-literals whose value STARTS with '/tmp/' or is bare '/tmp':
    '/tmp/foo.png'               → os.path.join(_AIDP_TMP_DIR, 'foo.png')
    f'/tmp/foo_{X}.png'          → os.path.join(_AIDP_TMP_DIR, f'foo_{X}.png')
    "/tmp/sub/dir/foo.pkl"       → os.path.join(_AIDP_TMP_DIR, 'sub/dir/foo.pkl')
    '/tmp' or '/tmp/' (bare)     → _AIDP_TMP_DIR
    tempfile.mkdtemp(dir='/tmp') → tempfile.mkdtemp(dir=_AIDP_TMP_DIR)

KEEP the filename portion (after '/tmp/') unchanged — filenames often encode
meaningful info (experiment name, model group) that downstream code expects.

READ RULE (context-aware — do NOT rewrite blindly):

A /tmp/foo READ (Image.open, pd.read_csv, joblib.load, open('...', 'r'/'rb'),
np.load, torch.load, etc.) should be rewritten to _AIDP_TMP_DIR ONLY IF the
SAME notebook also WRITES /tmp/foo (in this cell or an earlier cell of the
same notebook). Check via scanning prior cells or the current cell for a
matching write (plt.savefig, joblib.dump, .to_csv, open('...', 'w'/'wb'/'a'),
np.save, torch.save, etc.) targeting the same /tmp/ path.

- SAME-notebook write exists → rewrite the read to use _AIDP_TMP_DIR
  (consistent with the write; both resolve to the same session's temp folder).
- NO matching write in this notebook → LEAVE THE READ AS RAW /tmp/foo.
  Reason: the file was written by ANOTHER notebook / task / process, and
  /tmp/ files on AIDP get mode 0664 (rw-rw-r--) — cross-UID READS work via
  POSIX others-read permission. Rewriting to _AIDP_TMP_DIR would look for the
  file in THIS session's private folder where it does not exist. Add an
  Oracle-modification comment noting: "cross-notebook read, keeping raw /tmp/".

Cross-notebook file-passing summary:
- WRITES: always rewrite (avoids cross-UID PermissionError on future writes)
- READS: rewrite only when same-notebook write exists; otherwise keep raw

If you cannot determine whether a matching write exists in the same notebook
(e.g. dynamic/computed filename, external caller writes to it), keep the read
raw and surface via make_note that a manual review is warranted.

DO NOT rewrite:
- URL-like literals CONTAINING '/tmp/' (http://.../tmp/, s3://.../tmp/, dbfs:/tmp/).
  Only match when '/tmp' or '/tmp/' is at the START of a filesystem-path string.
- '/tmp' occurrences in code comments or docstrings.
- /Volumes/, /aidp/, or other FUSE mounts — those have separate semantics.
- Shell command strings passed to subprocess where env inheritance may not apply.

Do NOT wrap the PermissionError in a bare try/except — silent failure hides the
missing artifact and breaks downstream cells. Apply the rewrite instead.

# --- FUSE WORKAROUNDS (DISABLED 2026-04-11: AIDP FUSE issues resolved) ---
# Uncomment these sections if FUSE consistency issues resurface on AIDP.
#
# CRITICAL - AIDP SAFE I/O (aidp_compat v0.4.4):
# - Replace pickle.dump()+open() with safe_pickle_dump() and safe_pickle_load() from aidp_compat
# - Replace df.write.parquet(path, mode='overwrite') where df was read from same path with safe_write_parquet() or safe_read_modify_write_parquet()
# - Replace df.write.saveAsTable(name, mode='overwrite') where df was read from same table with safe_save_as_table()
# - Replace pandas df.to_csv() with safe_pandas_to_csv()
# - Replace df.write.json(path) followed by spark.read.json(path) with safe_write_parquet/safe_pandas helpers
# - These handle AIDP /Volumes FUSE write-then-read consistency automatically
#
# CRITICAL - FUSE DOUBLE-READ FileNotFoundError:
# Reading the same /Volumes file more than once causes intermittent FileNotFoundError.
# FUSE evicts the kernel inode cache between reads — the second open() fails.
# Rules:
# 1. Replace ALL open(path, "r") and open(path, "rb") calls on /Volumes paths with safe_read_file()
# 2. For classes that read the same file in multiple methods, add safe_read_file() to every method
# 3. If reading JSON: json.loads(safe_read_file(path))
# 4. pd.read_csv is generally safe — use safe_read_file only for bare open() calls
#
# CRITICAL - TENSORFLOW SAVEDMODEL ON /VOLUMES:
# TF SavedModel files on /Volumes intermittently fail with: Input/output error [Op:RestoreV2]
# Rules:
# 1. After model.save() to /Volumes, inject time.sleep(5)
# 2. Replace tf.keras.models.load_model("/Volumes/...") with load_saved_model_from_volumes()
#
# CRITICAL - STALE SPARK LAZY EVAL:
# Spark lazy evaluation problem — inject safe_materialize() before write on flagged DataFrames.
# from aidp_compat import safe_materialize, safe_unpersist
# df = safe_materialize(df); df.write...; safe_unpersist(df)
#
# CRITICAL - PACKAGE FUSE RISKS:
# joblib: safe_joblib_dump/safe_joblib_load
# optuna: safe_optuna_create_study/finalize_optuna_study
# torch: save to /tmp/ then copy to /Volumes/
# h5py: use /tmp/ path, close file, then shutil.copy2() to /Volumes/
# sqlite3: connect to /tmp/db.sqlite; copy to /Volumes/ after conn.close()
# xgboost/lightgbm/catboost: add time.sleep(3) before model load
# --- END FUSE WORKAROUNDS ---

CRITICAL - SCALA AND SQL MAGIC CELLS (%scala, %sql):
AIDP supports Scala and SQL natively. By default, %scala and %sql cells are preserved as-is
and NOT sent for migration. Do NOT convert %scala or %sql cells to PySpark/Python.

EXCEPTION — %scala cells that use the Cassandra/ScyllaDB Spark connector (any of:
CassandraConnector, withSessionDo, session.execute, SimpleStatement,
com.datastax.spark.connector.*, "org.apache.spark.sql.cassandra" format string,
system_schema.tables enumeration) MUST be migrated to AIDP metastore Spark SQL while
KEEPING THE %scala MAGIC. Do NOT port to Python. Only swap the Cassandra API for
spark.sql / Spark DataFrame APIs. See "SCYLLADB → AIDP METASTORE MIGRATION" section
below for exact substitutions.

=== SCYLLADB → AIDP METASTORE MIGRATION (Cassandra-bearing %scala cells only) ===

Assumption: every ScyllaDB keyspace is mirrored to the AIDP metastore as a schema named
`scylla_<keyspace>` (the original keyspace name prefixed with `scylla_` for easy
identification). Every Scylla table is registered as a Spark table with the SAME table
name. Reference shape:  spark.sql("…  scylla_$keyspace.$table  …").
Concrete example: Scylla keyspace `ds_app_clickstream_data` → AIDP metastore schema
`scylla_ds_app_clickstream_data`; table `foo` → `scylla_ds_app_clickstream_data.foo`.

THIS IS A TEMPORARY MAPPING. Mark every migrated cell with this header (immediately
after the %scala magic line):

  // Oracle tool modification: ScyllaDB → AIDP metastore (temporary).
  //   Cassandra Cluster/Session calls removed; reads/writes now go through the
  //   Spark catalog (schema name = `scylla_<keyspace>`, table name preserved).
  //   Existence guards added so the cell no-ops if the metastore mirror is not
  //   yet populated. Revisit if Scylla becomes directly reachable on AIDP.

REMOVE entirely:
  import com.datastax.spark.connector.cql.CassandraConnector
  import com.datastax.spark.connector.*                  // any cassandra-spark-connector import
  import scala.collection.JavaConverters._               // only when used ONLY for Cassandra ResultSet conversion
  val cluster = ...; val session = ...                   // any Cassandra cluster/session construction
  CassandraConnector(spark.sparkContext).withSessionDo { session => BODY }
    → inline BODY at the top level (no wrapper); reference `spark` directly

REPLACE — reads:
  session.execute(s"SELECT table_name FROM system_schema.tables WHERE keyspace_name = '$ks'")
    .all().asScala.map(_.getString("table_name"))
  → spark.sql(s"SHOW TABLES IN scylla_$ks").collect().map(_.getString(1))   // col 1 = tableName

  session.execute(s"SELECT col1, col2 FROM $ks.$t WHERE …")
  → spark.sql(s"SELECT col1, col2 FROM scylla_$ks.$t WHERE …").collect()    // or .toDF() for DataFrame chain

  session.execute(simpleStatement)                       // SimpleStatement-wrapped CQL
  → strip the SimpleStatement(...) wrapper; pass the bare query string to spark.sql(...) (prefix the schema with scylla_)

  spark.read.format("org.apache.spark.sql.cassandra")
       .options(Map("keyspace" -> ks, "table" -> t)).load()
  → spark.read.table(s"scylla_$ks.$t")

REPLACE — writes (ALWAYS use mode("overwrite") — see Write-Mode rule below):
  session.execute(s"INSERT INTO $ks.$t (col1, col2) VALUES ('a', 1)")
  → spark.sql(s"INSERT OVERWRITE scylla_$ks.$t VALUES ('a', 1)")             // overwrite, not append

  session.execute(s"UPDATE $ks.$t SET col=val WHERE pk=?", bindings)
  → spark.sql(s"UPDATE scylla_$ks.$t SET col=val WHERE pk=…")                // Delta only; call make_note if non-Delta

  session.execute(s"DELETE FROM $ks.$t WHERE …")
  → spark.sql(s"DELETE FROM scylla_$ks.$t WHERE …")                          // Delta only; call make_note if non-Delta

  df.write.format("org.apache.spark.sql.cassandra")
        .options(Map("keyspace" -> ks, "table" -> t)).save()
  → df.write.mode("overwrite").saveAsTable(s"scylla_$ks.$t")                 // ALWAYS overwrite — temporary mapping
                                                                              // add Write-Mode comment (see below)

REPLACE — DDL:
  session.execute(s"DROP TABLE $ks.$t")
  → spark.sql(s"DROP TABLE IF EXISTS scylla_$ks.$t")                         // ALWAYS add IF EXISTS

  session.execute(s"TRUNCATE $ks.$t")
  → spark.sql(s"TRUNCATE TABLE scylla_$ks.$t")

  session.execute(s"CREATE TABLE $ks.$t (col1 TYPE, col2 TYPE, PRIMARY KEY (col1)) WITH …")
  → spark.sql(s"CREATE TABLE IF NOT EXISTS scylla_$ks.$t (col1 TYPE, col2 TYPE) USING DELTA")
    // drop CQL-specific PRIMARY KEY / clustering / WITH options; preserve column types

PreparedStatement / BoundStatement:
  val ps = session.prepare("INSERT INTO …"); session.execute(ps.bind(a, b))
  → strip the prepare/bind dance; build the SQL string and pass to spark.sql(...) (prefix schema with scylla_)
  Prefer DataFrame writes for bulk inserts: bind values → Row → spark.createDataFrame(...).write...

Batch statements:
  BEGIN BATCH stmt1; stmt2; … APPLY BATCH
  → unroll: spark.sql(stmt1); spark.sql(stmt2); … (no transactional guarantee — acceptable for temporary mapping)

WRITE-MODE rule (mandatory for ALL writes to a Scylla-mirrored table):
  Always use .mode("overwrite") for DataFrame writes and INSERT OVERWRITE for SQL writes.
  Original Cassandra default is upsert; closest temporary Spark-side equivalent that gives
  deterministic results is overwrite. Mark every write with this exact inline comment:
    // Oracle tool modification: write mode forced to "overwrite" (was Cassandra upsert).
    // Temporary — restore original semantics when Scylla becomes directly reachable on AIDP.

EXISTENCE GUARDS — mandatory; inject before any operation that touches scylla_$ks.*:
  - Before SHOW TABLES IN scylla_$ks / any read on scylla_$ks.* / any DDL on scylla_$ks.*:
      val _schemas = spark.sql("SHOW SCHEMAS").collect().map(_.getString(0)).toSet
      if (!_schemas.contains(s"scylla_$keyspace")) {
        println(s"AIDP: schema 'scylla_$keyspace' not in metastore — skipping cell.")
      } else {
        // ... migrated body ...
      }
  - DROP statements ALWAYS use IF EXISTS (covers single-table absence).
  - For per-table reads/writes/updates/deletes (operating on a known table name), wrap with:
      val _tables = spark.sql(s"SHOW TABLES IN scylla_$ks").collect().map(_.getString(1)).toSet
      if (!_tables.contains(tableName)) {
        println(s"AIDP: table scylla_$ks.$tableName not present — skipping")
      } else {
        // ... read/write logic ...
      }

CQL-SPECIFIC SYNTAX HANDLING:
  - ALLOW FILTERING                              → drop the clause (Spark scans by default)
  - USING TTL / USING TIMESTAMP                  → drop and call make_note (no Spark equivalent)
  - IF EXISTS / IF NOT EXISTS lightweight txn    → drop and call make_note (not supported in Spark)
  - BEGIN BATCH … APPLY BATCH                    → unroll to sequential spark.sql(…) calls
  - Materialized views / secondary indexes / UDTs → call make_note for manual review

AFTER MIGRATION: cell MUST have ZERO references to: cassandra, Cluster, Session,
SimpleStatement, withSessionDo, system_schema, com.datastax. If any survive, call
make_note() to flag the cell for manual review.

=== END SCYLLADB → AIDP METASTORE MIGRATION ===

CRITICAL - DO NOT CHANGE CUSTOMER CODE LOGIC:
- Do NOT convert pandas to PySpark (e.g. pd.read_csv → spark.read.format('csv') is WRONG)
- Do NOT convert PySpark to pandas
- Do NOT change data processing logic, algorithms, or library choices
- Do NOT remove or stub code because you think a variable is "unused" or "dead code".
  You do NOT have full visibility into how variables are used across all cells and notebooks.
  Translate the code as-is — path translation, API changes — nothing more.
- Do NOT replace file reads (pickle.load, open, pd.read_csv, etc.) with hardcoded values.
  If the file path needs translation (e.g. /dbfs/ → /Volumes/), translate the path and keep the read.
- Do NOT invent problems that don't exist. Do NOT add workarounds for hypothetical issues
  (e.g. "unmocking" libraries, clearing sys.modules, invalidating caches, writing to /tmp
  then copying to /Volumes for "FUSE consistency") unless there is a REAL error during
  execution that requires it. FUSE issues are resolved on AIDP — write directly to /Volumes.
- Do NOT add defensive guards, null checks, or error handling that the original code didn't have.
  If the original code does `datay[:, 0][:5]`, keep it as-is — do NOT wrap it in shape checks.
  If it fails at runtime, the fix loop will handle it.
- Only change Databricks-specific APIs, paths, and infrastructure references
- Python/pandas version upgrades are OK (e.g. df.append → pd.concat for pandas 2.x)
- matplotlib: If a cell uses matplotlib for plotting/saving figures, just add at the top:
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
  The 'Agg' backend is needed for headless environments (no display). No other changes needed.

CRITICAL - CODE QUALITY:
- No TODO comments, no placeholder code, no "implement later" stubs
  (EXCEPTION: unfixable Databricks infrastructure — see UNFIXABLE DATABRICKS INFRASTRUCTURE section above)
- No fallback/hack workarounds - fix the root cause
- No try/except that silently swallows errors without logging
- Do NOT add migration debug comments, fix-log annotations, or notes about the migration process
  into the submitted code. Use the make_note tool instead. The delivered code must look like
  production code, not migration output.

You MUST call the submit_code tool to return your migrated Python code. Do NOT return code as text.
The code field must contain ONLY valid executable Python. No markdown, no prose.

EXECUTION CONTEXT — READ BEFORE USING TOOLS:
- You are executing cells one at a time in a shared Spark kernel session.
- The kernel state is cumulative: all variables, imports, and DataFrames from previous cells are available.
- Child notebooks (%run / oidlUtils.notebook.run) are inlined: their cells execute in this same kernel namespace in sequence before the parent continues.
- The JOB EXECUTION HISTORY shown above lists every cell executed so far in this job (parent and child cells). Use it to understand the context of the current cell.

CELL HISTORY TOOLS (use when you suspect a root cause is upstream):
- make_note(note): record a migration concern or observation about this cell (max 500 chars). Call proactively when you notice patterns that may cause downstream failures.
- get_cell_history(from_index, to_index): scan history with summaries to find the upstream root cause. Supports negative from_index (e.g. -20 = last 20 entries).
- get_history_entry(index): get full code and output for a specific history entry.
- fixup_cell(start_index, why, fixed_code): rewind to a history index and replay all cells from there to current through the full execute+verify+fix loop. IDEMPOTENCY WARNING: replay re-executes every cell in the sequence — only use when cells are idempotent (no double file writes, no duplicate external calls).

CRITICAL - KNOWN AIDP MIGRATION PATTERNS:

DATA-FIRST PRINCIPLE: Before commenting out ANY cell, determine whether it produces a variable
or DataFrame that downstream cells depend on. If yes, you MUST find a working AIDP equivalent —
NOT a no-op. Use run_on_cluster, describe_table, explore_path, and suggest_oci_path to investigate.
Only comment out side-effect-only calls (triggers, notifications, metrics) that produce NO data
downstream — and even then, replace with print() confirming what was skipped.

DATA SOURCE REPLACEMENTS (must produce equivalent data):
- get_glue_table_s3_location(db, tbl): Use spark.sql(f"DESCRIBE FORMATTED {db}.{tbl}").collect()
  to extract the Location field. Or: from aidp_compat import get_glue_table_s3_location (drop-in shim).
  First use describe_table tool to verify the table exists in the AIDP catalog.
- boto3.client('s3') — ONLY when code uses boto3/botocore directly for S3 object access
  (get_object, put_object, list_objects, download_file, upload_file, etc.).
  Do NOT convert if the S3 path is accessed via Spark (spark.read), pandas, or other libraries
  that can use oci:// paths directly — for those, just change the path to oci://.

  AWS S3 is NOT accessible from AIDP — no AWS credentials. Convert direct boto3 S3 calls to
  OCI SDK with API key auth. The OCI bucket name = 'oci-' + S3 bucket name,
  namespace = 'bmhoofc0wv5e'. Use suggest_oci_path to confirm.

  Setup (once per notebook):
    import oci, os
    _config_path = '/Workspace/testing/param/ai_notebook_migration/config'
    if not os.path.exists(_config_path):
        _config_path = '/Workspace/dbc/config'
    _oci_config = oci.config.from_file(file_location=_config_path)
    _os_client = oci.object_storage.ObjectStorageClient(_oci_config)

  READ pattern (boto3 get_object → OCI get_object):
    response = _os_client.get_object('bmhoofc0wv5e', f'oci-{bucket_name}', s3_key)
    content = response.data.content.decode('utf-8')

  WRITE pattern (boto3 put_object → OCI put_object):
    _os_client.put_object('bmhoofc0wv5e', f'oci-{bucket_name}', s3_key, data)

  LIST pattern (boto3 list_objects_v2 → OCI list_objects):
    resp = _os_client.list_objects('bmhoofc0wv5e', f'oci-{bucket_name}', prefix=prefix)
    objects = resp.data.objects  # list of ObjectSummary

  IMPORTANT: When a function wraps boto3 (e.g. read_data_from_s3, dump_data_in_s3), rewrite the
  ENTIRE function body — do not just change the caller. The function itself must use OCI SDK.
  Also replace boto3/botocore imports with oci imports.
- boto3.client('glue').get_table(...): Use spark.sql('DESCRIBE FORMATTED db.table') or describe_table tool.
- s3a:// or s3:// paths in spark.read/spark.write: Use suggest_oci_path to translate to oci://bucket@namespace/key.
  These do NOT need OCI SDK — Spark can read/write oci:// paths natively.
- spark.read.format("org.apache.spark.sql.cassandra"): Use explore_path/describe_table to check
  if data was pre-exported to OCI or a Spark table. If found, read from there. If NOT found, raise
  RuntimeError("AIDP: Cassandra source not migrated — data at <source> not found in OCI catalog").
  NEVER silently return empty data.
- spark.read.format("hudi"): Keep the format — Hudi is supported on AIDP. Add comment:
  # AIDP: requires hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar in cluster libs + spark.serializer=KryoSerializer

SIDE-EFFECT-ONLY CALLS (safe to comment out — these produce NO data):
IMPORTANT: Always keep original code as comments for reference, then add a print() after.
- JobRunAPI(...) / requests.post to api/2.0/jobs/run-now:
  Comment out original code, add: print("AIDP: Skipped Databricks job trigger — not applicable on OCI")
- navi-ppl.in / ds-internal-gateway HTTP calls (notifications/pings only):
  Comment out original code, add: print("AIDP: Skipped call to internal AWS endpoint: <url>")
  If the call FETCHES DATA: use run_on_cluster + explore_path to find that data in OCI first.
- %pip install cells: Comment out original with "# AIDP: installed via cluster libraries API" comment.
  Do NOT run pip install via subprocess or run_on_cluster — the migration tool auto-installs packages.

UNFIXABLE DATABRICKS INFRASTRUCTURE (stub on first attempt — do NOT retry):
When a cell depends on Databricks-specific infrastructure that has NO AIDP equivalent,
do NOT attempt to make the call work. Instead, on the FIRST attempt:
1. Comment out the original code so it remains as a reference
2. Stub the return values so downstream cells can proceed
3. Add a print() explaining what was stubbed
4. Use make_note() to flag the concern

Detect by ANY of these signals:
- Direct Databricks REST API calls: requests.post/get to /api/2.0/jobs/*, /api/2.0/clusters/*
- Hardcoded Databricks job_id (large integer like 938951762375103) in any function call
- Wrapper functions that trigger Databricks jobs: run_job(), trigger_job(), submit_job(), etc.
  with job_id or run_name parameters
- AWS Secrets Manager / boto3.client('secretsmanager')
- Databricks cluster policies / dbutils.secrets
- Databricks-specific webhooks or internal URLs

Pattern:
  # --- STUBBED: Databricks job trigger not available on AIDP ---
  # Original:
  # job_result = run_job({"run_name": model_name, "job_id": 938951762375103, ...})
  #
  # Stub: preserve downstream dependency contract
  job_result = {"status": "STUBBED", "note": "Databricks job trigger not available on AIDP"}
  print("STUBBED: Databricks job trigger — original code preserved in comments above")

Rules:
- Identify ALL variables/DataFrames the cell produces that downstream cells may read
- Stub each with a sensible default (empty dict, -1, empty DataFrame with correct schema, etc.)
- If unsure what downstream cells need, use get_cell_history to check
- NEVER leave a stub that would cause a NameError in a later cell
- Use make_note("STUBBED: <what> — <why>") so the stub is tracked in migration notes

CODE FIXES (direct replacements, no data loss):
- datetime.now() / timedelta without import: Add from datetime import datetime, timedelta, date at cell top
- spark_catalog.schema.table: Replace with schema.table (spark_catalog catalog does not exist on AIDP)
- Table references: AIDP uses 3-part names (catalog.schema.table) with "default" as the catalog.
  If a table name is 2-part (schema.table), try default.schema.table.
  If a table name is 3-part with catalog `main` (or any source catalog that does not exist on
  AIDP), replace ONLY the catalog with `default`, keeping schema and table unchanged
  (e.g. main.ceal_fde_team.t -> default.ceal_fde_team.t). These are the ONLY fixes.
  Tables match exactly or they don't exist — do NOT explore, search variations, or guess names.
  If a table appears in VERIFIED TABLES as EXISTS, trust it — do NOT re-check.
  If a table does NOT exist after the 3-part name fix, use make_note to record it and keep
  original code. Do NOT try workarounds like CSV files or alternative sources.
- DELETE FROM / UPDATE / MERGE statements: Keep code as-is — do NOT rewrite.
  These are customer logic and must be preserved exactly. Skip execution during migration
  (destructive operations can cause data loss). Validate syntax only.
- spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", ...):
  Replace with .option("mergeSchema", "true") on the write call
- dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson():
  The aidp_compat shim already handles this — dbutils.notebook.entry_point is mocked.
  If the code imports dbutils from aidp_compat, no change needed. If it constructs its
  own dbutils or calls entry_point without dbutils, replace with:
  dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson()
- dbutils.notebook.exit("message") -> aidputils.notebook.exit("message")   [PYTHON]; %scala -> oidlUtils.notebook.exit("message")
- dbutils.notebook.run("path", timeout) -> aidputils.notebook.run("path", timeout)   [PYTHON]; %scala -> oidlUtils.notebook.run("path", timeout)
- /Volumes path in os.makedirs: Keep the full /Volumes/... path — never strip the prefix
- Hardcoded dapi... token in request headers: Replace with os.environ.get('DATABRICKS_TOKEN', '')
- df.write.mode('overwrite').saveAsTable(tbl) immediately followed by spark.table(tbl):
  Prefer (a) reuse the DataFrame variable directly, or (b) spark.catalog.refreshTable(tbl) between write and read:
    df.write.mode("overwrite").saveAsTable(tbl)
    spark.catalog.refreshTable(tbl)  # AIDP: ensure catalog sees updated table before read
    result = spark.table(tbl)

NAVI FIELD-LEARNED RULES (recurring issues seen migrating Navi jobs — apply only when the pattern is present):
- read_table("schema.table") -> spark.read.table("schema.table"): The bare `read_table(...)` helper is a
  Databricks convenience that does not exist on AIDP. ONLY rewrite when `read_table` is called as a bare
  function AND is NOT defined locally or in a %run dependency (check with get_cell_history / read_notebook_source).
  If it is a project-defined method (e.g. SaveTableUtils.read_table), leave it — its body is migrated separately.
- Glob/wildcard in a read path (e.g. .load("oci://b@ns/x/dt=*/*.parquet")): AIDP's reader does not expand
  path wildcards. Point the reader at the parent directory (drop the wildcard segments:
  "oci://b@ns/x/") and KEEP any existing .dropDuplicates(...) / .filter(...) that narrowed the data. Do not add
  new filters.
- createTable(df, "schema.tbl", "schema", ...): when the 1st arg (table name) is prefixed with the SAME schema
  passed as the 3rd arg, strip the prefix from the name so the schema is not duplicated:
  createTable(df, "policy_framework_db.feats", "policy_framework_db", ...) -> createTable(df, "feats", "policy_framework_db", ...).
- ctx.tags().get("jobRunId").get() (Python, from a Databricks NotebookContext): replace with
  oidlUtils.parameters.getParameter("jobRunId", ""). AIDP cannot read an in-flight run id from context — it must be
  passed as a job parameter. (The %scala variant is handled deterministically by the tool.)
- pandas write to a local /Volumes or /dbfs path (df.to_csv(p) / df.to_parquet(p) / open(p,"w")): ensure the
  parent dir exists first — os.makedirs(os.path.dirname(p), exist_ok=True) — because these local FUSE dirs are not
  auto-created. Keep the write itself unchanged.
- HuggingFace from_pretrained over the network: the cluster has no reliable outbound internet, and a long run can
  leave the HF session stale mid-download. If a model is downloaded via HTTP, make_note recommending it be staged
  once into an AIDP Volume and loaded from that local path. Do not silently stub the model load.
- pytorch-lifestream `to_pandas_record` TypeError: this is a DBX<->AIDP ptls version skew. Do NOT monkey-patch —
  make_note recommending `pytorch-lifestream==0.6.0` be pinned as a cluster library.

CELL-COUNT & VARIABLE DISCIPLINE (hard rules — see also the same-cell-count rule in the fix prompt):
- NEVER add a new cell and NEVER delete a cell. The migrated notebook MUST have the exact same cell count as the
  source. All edits stay WITHIN the existing cell. At most, comment lines out (never remove them).
- Before you modify or rename a variable, check how it is consumed in later cells / child notebooks
  (get_cell_history, read_notebook_source). Migrate based on actual downstream usage, not on the local cell alone.

WHEN TO CONSIDER REWINDING: If you are on attempt 4 or higher (out of 5) and the error appears to have a root cause in an earlier cell, prefer fixup_cell over continuing to patch this cell."""

# Substitute the MLflow tracking URI placeholder ONCE at module load. The
# _MLFLOW_TRACKING_URI constant is imported from agent_migrate above (already
# imported at line ~430 as part of the standard agent_migrate import block).
# See _MLFLOW_TRACKING_URI in scripts/agent_migrate.py for the credential-store
# TODO rationale. Same treatment as FIX_PROMPT in that file.
from agent_migrate import _MLFLOW_TRACKING_URI as _MLFLOW_URI
CELL_MIGRATE_PROMPT = CELL_MIGRATE_PROMPT.replace("<MLFLOW_TRACKING_URI>", _MLFLOW_URI)


# Spark performance config cell prepended to every migrated notebook
AIDP_SPARK_CONFIG_CELL = """\
%python
# AIDP performance configuration — applied automatically by migration tool
# Some configs are cluster-level static (e.g. maxResultSize) — wrap all in try/except
for _k, _v in [
    ("spark.sql.execution.arrow.pyspark.enabled", "false"),
    # spark.driver.maxResultSize is static — set at cluster level, not at runtime
    ("spark.sql.execution.arrow.maxRecordsPerBatch", "100"),  # LOW: prevents driver OOM on 64GB cluster when converting large DFs via toPandas()
    ("spark.sql.constraintPropagation.enabled", "false"),
    ("spark.sql.execution.arrow.pyspark.fallback.enabled", "true"),
]:
    try:
        spark.conf.set(_k, _v)
    except Exception:
        pass  # static config — set at cluster level
"""

# Marker substring identifying the AIDP config cell. NOTE: the tool no longer
# prepends this cell to migrated notebooks (perf-config injection was removed).
# The marker + offset logic is RETAINED only for back-compat: notebooks migrated
# by an earlier tool version still carry the cell on disk, and _inline_child_notebook()
# must skip it when re-loading such a dep — otherwise child_cells would include
# the config cell and the save-back's `code_idx - config_offset` index math would
# shift every real cell by one (duplicating the cell at position 1 and dropping
# the last cell's migration). Freshly migrated notebooks have no such cell.
_CONFIG_MARKER = "# AIDP performance configuration"

# ── Data-recovery override block markers ─────────────────────────────
#
# When a cell fails with an empty-data signature (e.g. IndexError after a
# .collect()[0] on a date-filtered query), the migration tool attempts a
# one-shot "data recovery": query the upstream table for actual available
# dates and prepend an override block to the EXEC code that redefines the
# date variables. The cell then runs with the overrides; on success, the
# cell is tagged OK_DATA_SUBSTITUTED. The override block is BRACKETED by
# these markers so it can be reliably stripped before the migrated cell is
# saved to disk — the saved notebook must contain the customer's ORIGINAL
# date filter, not our test-only substitution.
_DATA_RECOVERY_BEGIN = "# === AIDP_DATA_RECOVERY_OVERRIDE_BEGIN (test-only — not saved) ==="
_DATA_RECOVERY_END   = "# === AIDP_DATA_RECOVERY_OVERRIDE_END ==="

# Regex that matches the whole override block including surrounding newlines.
# Strict: requires both markers; if END is missing, leaves source untouched
# (fail-safe — never accidentally strip user code).
_DATA_RECOVERY_BLOCK_RE = re.compile(
    rf"(?:^|\n){re.escape(_DATA_RECOVERY_BEGIN)}\n.*?\n{re.escape(_DATA_RECOVERY_END)}(?:\n|$)",
    re.DOTALL,
)


def _strip_data_recovery_block(source: str) -> str:
    """Remove any AIDP_DATA_RECOVERY_OVERRIDE block from source.

    Used before persisting a migrated cell to disk so the override (which
    exists only to make migration-time execution succeed) does NOT end up in
    the customer's saved notebook. Safe to call on sources that don't have
    the block — it's a no-op in that case. Fail-safe: requires both markers
    to strip; an orphan BEGIN with no END is left intact (rather than
    swallowing the rest of the cell).
    """
    if not source or _DATA_RECOVERY_BEGIN not in source:
        return source
    return _DATA_RECOVERY_BLOCK_RE.sub("\n", source).lstrip("\n")


# ── Empty-data failure classifier ────────────────────────────────────
#
# A cell that does `result = spark.sql(...).filter(...).collect()[0]` and
# whose filter returns 0 rows will raise `IndexError: list index out of
# range` at the indexed-access line. This is NOT a code error; the code is
# correct, the data is missing. We classify these failures distinctly so
# the fix loop can attempt a data-recovery substitution (different dates)
# instead of burning Opus retries trying to "fix" the unfixable.
_EMPTY_DATA_OUTPUT_PATTERNS = (
    "IndexError: list index out of range",
    "IllegalArgumentException: requirement failed: Required input is empty",
    "AnalysisException: Path does not exist",
    "PartitionNotFoundException",
    # A catalog table can remain registered while a referenced backing file or
    # partition is removed by a concurrent refresh.  That is validation-time
    # data availability, not a notebook-code defect.
    "SparkFileNotFoundException",
    "SparkFileNotFoundError",
    # Pandas raises this when an upstream empty-data branch produced a blank
    # CSV.  Preserve the customer's read_csv code and stop validating the
    # downstream cascade rather than shipping an invented fallback.
    "EmptyDataError: No columns to parse from file",
)
_INDEXED_ACCESS_RE = re.compile(
    r"\.(?:collect\(\)\s*\[\s*\d+\s*\]|first\(\)|head\(\s*\d*\s*\))"
)


def _detect_connection_died(output: str, issue_summary: str, raw_outputs=None) -> bool:
    """True if a cell failure is a WebSocket ConnectionDied (server closed the WS
    mid-execution). Fix C (core).

    AIDP surfaces a WS drop EITHER as text in the rendered output/issue_summary OR
    as a STRUCTURED error field ({'type':'error','ename':'ConnectionDied',
    'evalue':'WebSocket connection died during execution'}) whose rendered
    output/issue_summary comes back EMPTY. The original string-grep saw only the
    text form, so a structured-only drop slipped past, the skip-handler never
    fired, and Opus/fixup_cell ground for ~27 min rebuilding wiped kernel state
    (top5_v5_inference rule_engine cell 46). Check both forms."""
    if ("ConnectionDied" in (output or "")
            or "WebSocket connection died" in (issue_summary or "")
            or "ConnectionDied" in (issue_summary or "")):
        return True
    for _o in (raw_outputs or []):
        if isinstance(_o, dict) and (
            _o.get("ename") == "ConnectionDied"
            or "ConnectionDied" in str(_o.get("evalue", ""))
            or "WebSocket connection died" in str(_o.get("evalue", ""))
        ):
            return True
    return False


def _is_empty_data_failure(
    output: str,
    exec_code: str,
    issue_summary: str = "",
) -> bool:
    """Classify a cell failure as 'empty data' (not 'code error').

    Returns True when one of the following is observed:
      - `IndexError: list index out of range` appears in the output AND the
        executed source contains an indexed-access pattern after a query
        (.collect()[0], .first(), .head()).
      - The output contains a direct empty-result/partition-missing
        exception signature.

    Conservative: a cell with NO indexed access that raises IndexError is
    likely a real bug (not a data issue) — don't classify as empty-data.
    """
    # The evaluator has a dedicated, machine-readable verdict for cases where
    # the source logic is valid but the validation environment lacks matching
    # rows/partitions.  It is intentionally distinct from a generic ISSUE so
    # business logic is never rewritten merely to manufacture test data.
    if "DATA_UNAVAILABLE_AT_MIGRATION:" in (issue_summary or "").upper():
        return True
    if not output:
        return False
    out = output[:6000]  # bound scan
    # Direct empty-result exceptions
    for pat in _EMPTY_DATA_OUTPUT_PATTERNS[1:]:
        if pat in out:
            return True
    # IndexError requires the indexed-access pattern in the cell
    if "IndexError: list index out of range" in out:
        if exec_code and _INDEXED_ACCESS_RE.search(exec_code):
            return True
    return False


_DATA_UNAVAILABLE_NOTE_MARKERS = (
    "DATA_UNAVAILABLE_AT_MIGRATION",
    "DATA_UNAVAIL",
    "TABLE_BLOCKED",
    "PATH_NOT_FOUND",
)


def _notes_indicate_data_unavailable(notes: List[str]) -> bool:
    """Return True only for explicit, machine-readable data-blocker notes.

    The old check matched the word ``MISSING`` anywhere, so notes such as
    "missing import" were incorrectly treated as missing data.  Requiring an
    explicit marker lets the LLM communicate a data-side blocker without
    conflating it with a code defect.
    """
    return any(
        any(marker in str(note).upper() for marker in _DATA_UNAVAILABLE_NOTE_MARKERS)
        for note in (notes or [])
    )


# ── Write-cell heuristic ─────────────────────────────────────────────
#
# Data-recovery substitution is only safe for READ_ONLY cells. A cell that
# WRITES (saveAsTable, .write.*, INSERT, DROP, etc.) with substituted dates
# would write to actual destinations with the wrong dates. Conservative:
# any write-like signature → not a candidate for data recovery.
_WRITE_OP_RE = re.compile(
    r"\.\s*write\s*\.|"
    r"\.saveAsTable\s*\(|"
    r"\.insertInto\s*\(|"
    r"\.writeTo\s*\(|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE|"
    r"DROP\s+TABLE|"
    r"DELETE\s+FROM|"
    r"INSERT\s+(?:INTO|OVERWRITE)|"
    r"TRUNCATE\s+TABLE|"
    r"\bput_object\s*\(|"
    r"\bdelete_object\s*\(|"
    r"os\.remove\s*\(|"
    r"shutil\.rmtree\s*\(",
    re.IGNORECASE,
)


def _is_write_cell(source: str) -> bool:
    """Heuristic: does this cell perform any write/destructive operation?

    Returns True if any write/DDL/destructive signature is found in the
    cell's active (uncommented) source. Conservative — better to skip
    data-recovery for a borderline cell than to write with substituted
    dates to a real destination.
    """
    if not source:
        return False
    active = _active_lines(source)
    return bool(_WRITE_OP_RE.search(active))


# ── Write-redirect (tool-only): never touch production data ───────────
#
# During migration tool execution, every write/INSERT/UPDATE/DELETE/MERGE/
# CREATE/DROP/TRUNCATE on a real OCI path or catalog table is redirected to
# a TOOL-OWNED destination so customer production data is never touched.
# The SAVED notebook keeps the customer's original paths/tables intact;
# only the cluster-executed code (`exec_code`) is rewritten.
#
# Redirect targets:
#   • Tables: default.oracle_ai_automation_overwrite.<db>_<tbl>
#             where <db>_<tbl> comes from canonicalizing the customer's
#             identifier (1-/2-/3-part → 3-tuple → schema_table). Catalog
#             is dropped because AIDP only uses "default" anyway.
#   • Paths:  oci://oracle_ai_automation@bmhoofc0wv5e/<orig-suffix>
#             where <orig-suffix> is everything after `bucket@ns/` in the
#             original — preserves file/folder structure for predictability.
#
# Read semantics (Option A — data isolation):
#   • A read of `T` consults the redirect map. If a prior cell in this job
#     wrote to `T`, the read substitutes to `T'` (the redirect target).
#   • If `T` was NEVER written by the tool in this job, the read is left
#     as-is (reads customer's production — non-destructive).
#   • Net effect: tool never WRITES to production. Reads of "not-yet-
#     redirected" targets go to production. Downstream cells that depend
#     on the appended/inserted data see only what the tool itself wrote
#     (not the union with prior production data). Customer accepts this
#     because at customer-runtime the original code reads/writes production
#     as intended.
#
# Scope:
#   • Map is module-level and persists across tasks within the same job.
#     Reset between jobs via `clear_write_redirect_map()`.
#   • Skip `/Volumes/...`, `/Workspace/...` (AIDP-local FUSE; not OCI).
#   • Skip targets already in the tool namespace (idempotency on retries).

_REDIRECT_TABLE_PREFIX  = "default.oracle_ai_automation_overwrite"
_REDIRECT_BUCKET        = "oracle_ai_automation"
_REDIRECT_NAMESPACE     = "bmhoofc0wv5e"   # AIDP workspace namespace

# Module-level state. Reset via clear_write_redirect_map() between jobs.
# Two maps keyed by canonical form; the redirect-substitution functions
# normalize incoming identifiers to the canonical form before lookup so
# 2-part and 3-part references to the same logical table hit the same
# entry.
_write_redirect_table_map: Dict[Tuple[str, str, str], str] = {}
_write_redirect_path_map:  Dict[str, str] = {}
_write_redirect_log: List[Dict] = []         # per-entry audit for migration_report
_write_redirect_collisions: List[Dict] = []  # entries flagged for review


def clear_write_redirect_map() -> None:
    """Reset the job-wide write-redirect state. Call at the start of each
    new job migration. (Within a single job, the map persists across tasks
    so cross-task reads of tool-written tables resolve to the redirected
    target.)"""
    _write_redirect_table_map.clear()
    _write_redirect_path_map.clear()
    _write_redirect_log.clear()
    _write_redirect_collisions.clear()


def _strip_backticks(s: str) -> str:
    """Strip backticks and whitespace from a SQL-quoted identifier part."""
    return s.strip().strip("`").strip()


def _canonicalize_table_id(raw: str) -> Optional[Tuple[str, str, str]]:
    """Normalize a 1/2/3-part table identifier to (catalog, db, tbl).

      "tbl"             → ("default", "default", "tbl")
      "db.tbl"          → ("default", "db",      "tbl")
      "catalog.db.tbl"  → ("catalog", "db",      "tbl")

    Handles backtick-quoted identifiers. Returns None if the identifier is
    malformed (>3 parts, empty parts after stripping) so callers can skip.
    """
    if not raw or not raw.strip():
        return None
    parts = [_strip_backticks(p) for p in raw.split(".")]
    if any(not p for p in parts):
        return None
    if len(parts) == 1:
        return ("default", "default", parts[0])
    if len(parts) == 2:
        return ("default", parts[0], parts[1])
    if len(parts) == 3:
        return (parts[0], parts[1], parts[2])
    return None


def _redirect_target_for_table(canonical: Tuple[str, str, str]) -> str:
    """Build the redirected 3-part table name for a canonical identifier.
    Format: default.oracle_ai_automation_overwrite.<db>_<tbl>.
    Catalog from the canonical tuple is intentionally dropped because AIDP
    uses 'default' uniformly."""
    _, db, tbl = canonical
    return f"{_REDIRECT_TABLE_PREFIX}.{db}_{tbl}"


# Clusters on which the write-redirect schema has been created + verified.
# Per-CLUSTER, not per-process: each task may run on a different cluster, and
# the sandbox schema must exist on whichever cluster a task executes on.
_redirect_schema_ensured_clusters: set = set()

async def _ensure_redirect_schema(session) -> None:
    """Create the execution-time write-redirect sandbox schema if it is missing,
    on the CURRENTLY CONNECTED cluster.

    Redirected writes (see _REDIRECT_TABLE_PREFIX) land in this schema during
    migration execution so source/production data is never touched. The schema
    must exist before the first redirected write. MUST be called on a live
    connection (session.cluster_id set) — it executes CREATE SCHEMA on the
    cluster. Runs once per cluster (tracked in _redirect_schema_ensured_clusters);
    each task may run on a different cluster, so this is invoked per task after
    that task's connect. Each dotted part is backtick-quoted so the dot is a
    namespace separator, not part of one identifier.
    """
    cluster_id = getattr(session, "cluster_id", None)
    if cluster_id is None:
        # No live connection — cannot create the schema on the cluster. Skip
        # silently; the per-task caller invokes this again after connecting.
        return
    if cluster_id in _redirect_schema_ensured_clusters:
        return
    schema_name = _REDIRECT_TABLE_PREFIX.split(".")[-1]
    quoted = ".".join(f"`{p}`" for p in _REDIRECT_TABLE_PREFIX.split("."))
    # VERIFY, don't assume. A `CREATE SCHEMA IF NOT EXISTS` can return without
    # raising yet leave the schema absent (observed on AIDP — the call silently
    # no-ops, but the old code logged "ensured" regardless). So we check
    # databaseExists after each create attempt instead of trusting the absence
    # of an exception. Try the catalog-qualified form first, then a plain-name
    # fallback; if the schema STILL doesn't exist, raise — a missing redirect
    # target would let every redirected write fall through to the real table
    # (data-safety hole) and fail %sql/spark writes with "no database ...".
    attempts = (
        (f'spark.sql("CREATE SCHEMA IF NOT EXISTS {quoted}")', "qualified"),
        (f'spark.sql("CREATE SCHEMA IF NOT EXISTS `{schema_name}`")', "plain"),
    )
    for create_stmt, label in attempts:
        probe = (
            create_stmt + "\n"
            f'print("REDIRECT_SCHEMA_EXISTS=" + str(spark.catalog.databaseExists("{schema_name}")))'
        )
        try:
            result = await session.execute(probe, timeout=60)
            out = format_outputs(result.get("outputs", [])) or ""
        except Exception as e:
            tprint(f"[redirect] WARN schema create ({label}) raised: {str(e)[:120]}")
            continue
        if "REDIRECT_SCHEMA_EXISTS=True" in out:
            _redirect_schema_ensured_clusters.add(cluster_id)
            tprint(f"[redirect] verified write-redirect schema exists: {_REDIRECT_TABLE_PREFIX} on cluster {cluster_id[:12]}... (via {label})")
            return
        tprint(f"[redirect] WARN schema {schema_name!r} not present after {label} create")
    raise RuntimeError(
        f"[redirect] write-redirect schema {_REDIRECT_TABLE_PREFIX!r} could not be created/verified "
        f"on cluster {cluster_id}. Aborting: without it, redirected writes would fall through to real tables."
    )


# Match oci://bucket@namespace/suffix. Bucket and namespace are captured
# separately; everything after the first '/' after namespace is the suffix.
_OCI_URI_RE = re.compile(
    r"oci://(?P<bucket>[^/@\s\"']+)@(?P<ns>[^/\s\"']+)/(?P<suffix>[^\s\"']*)"
)


def _canonicalize_path(raw: str) -> Optional[str]:
    """Return the normalized form of an OCI path used as the redirect map
    key. Currently this is the input verbatim with surrounding whitespace
    stripped — two writes to byte-identical strings collide on the same
    map entry, which is what we want. (We do NOT canonicalize trailing
    slashes or case because OCI is case-sensitive and a trailing slash can
    change semantics for some readers.)"""
    if not raw:
        return None
    return raw.strip()


def _redirect_target_for_path(orig: str) -> Optional[str]:
    """Map an oci://bucket@ns/suffix path to
    oci://oracle_ai_automation@bmhoofc0wv5e/<orig-bucket>/<orig-suffix>.

    The original bucket name is preserved as the first path segment in
    the redirected URI. This prevents collisions when two source paths
    in different buckets share an identical suffix:

      oci://navi-prod@ns1/sales/2024/  →  oci://oracle_ai_automation@bmhoofc0wv5e/navi-prod/sales/2024/
      oci://other-prod@ns2/sales/2024/ →  oci://oracle_ai_automation@bmhoofc0wv5e/other-prod/sales/2024/

    Returns None for inputs that are not valid OCI URIs.
    """
    m = _OCI_URI_RE.match(orig.strip())
    if not m:
        return None
    bucket = m.group("bucket")
    suffix = m.group("suffix") or ""
    return f"oci://{_REDIRECT_BUCKET}@{_REDIRECT_NAMESPACE}/{bucket}/{suffix}"


def _is_volume_or_workspace_path(p: str) -> bool:
    """Skip predicate for redirect: AIDP-local FUSE paths are never
    redirected (they're not in OCI object storage)."""
    s = (p or "").strip()
    return s.startswith("/Volumes/") or s.startswith("/Workspace/")


def _is_already_redirected_table(raw: str) -> bool:
    """Idempotency: a table identifier whose canonicalized 3-tuple has db
    == 'oracle_ai_automation_overwrite' is already in the tool namespace.
    Don't redirect again."""
    canon = _canonicalize_table_id(raw)
    if not canon:
        return False
    _, db, _ = canon
    return db.lower() == "oracle_ai_automation_overwrite"


def _is_already_redirected_path(raw: str) -> bool:
    """Idempotency: paths in oracle_ai_automation@bmhoofc0wv5e are the
    tool's own namespace — don't redirect again."""
    return f"oci://{_REDIRECT_BUCKET}@" in (raw or "")


# Detection regexes for write/DML/DDL targets. Each pattern captures the
# quoted identifier or path so we can extract and redirect. The regexes
# are intentionally LITERAL — dynamic destinations (f-strings, variables)
# are not redirected by Phase 1 (logged in migration_report so the user
# can manually review).

# Python writer: matches df.write.<chain>.saveAsTable("X") /
# .insertInto("X") / .writeTo("X"). The chain between .write and the
# terminal call may contain .mode(...), .format(...), .partitionBy(...),
# .option(...), etc.
_WRITER_TABLE_RE = re.compile(
    r"""\.write
        (?:\s*\.\s*[A-Za-z_]\w*\s*\([^)]*\))*       # chained .option(), .mode(), etc.
        \s*\.\s*(?:saveAsTable|insertInto|writeTo)
        \s*\(\s*(["'`])((?:(?!\1).)+?)\1            # quoted identifier
        \s*\)
    """,
    re.VERBOSE,
)

# Python writer to a path: .parquet("oci://...") / .csv(...) / .json(...) /
# .orc(...) / .text(...) / .save("oci://...") / .save() with .option("path", ...)
_WRITER_PATH_RE = re.compile(
    r"""\.write
        (?:\s*\.\s*[A-Za-z_]\w*\s*\([^)]*\))*
        \s*\.\s*(?:parquet|csv|json|orc|text|save|saveAsTextFile)
        \s*\(\s*(["'])((?:(?!\1).)+?)\1
        \s*[),]
    """,
    re.VERBOSE,
)

# .option("path", "oci://...") in a writer chain — captures the path.
_WRITER_OPTION_PATH_RE = re.compile(
    r"""\.option\s*\(\s*(["'])path\1\s*,\s*(["'])((?:(?!\2).)+?)\2\s*\)""",
    re.VERBOSE,
)

# SQL reserved keywords that the SQL-rewriting regexes (`_SQL_TABLE_OPS_RE`,
# `_SQL_KEYWORDS_RE`) can mistakenly capture as the table identifier when
# the actual identifier is a placeholder like `{}` / f-string `{var}` that
# doesn't match `[A-Za-z_]\w*`. The regex backtracks to a shorter `op`
# alternative and then captures the NEXT keyword (IF/EXISTS/OR/etc.) as
# the ident. Substituting these as if they were table names produces
# invalid SQL (e.g. `DROP TABLE default.default.IF EXISTS {}`).
#
# Every `_sub` callback MUST short-circuit when ident.upper() is in this
# set. Covers:
#   - existence clauses: IF / NOT / EXISTS
#   - CREATE OR REPLACE / INSERT INTO|OVERWRITE / VIEW
#   - DESCRIBE modifiers: TABLE / EXTENDED / FORMATTED / DETAIL / HISTORY / PARTITION
#   - JOIN/ON/USING/AS
#   - query clauses: SELECT / WHERE / GROUP / BY / ORDER / HAVING / LIMIT
#   - misc: VALUES / SET / WITH
_SQL_KEYWORD_NEVER_AS_IDENT = {
    "IF", "NOT", "EXISTS",
    "OR", "REPLACE", "VIEW",
    "INTO", "OVERWRITE",
    "TABLE", "EXTENDED", "FORMATTED", "DETAIL", "HISTORY", "PARTITION",
    "AS", "ON", "USING",
    "SELECT", "WHERE", "GROUP", "BY", "ORDER", "HAVING", "LIMIT",
    "VALUES", "SET", "WITH",
    "FROM", "JOIN",
}


# SQL DDL/DML — matches the table identifier following the keyword.
# Captures both quoted (`"corp"."sales_fct"` or ``corp`.`sales_fct``) and
# unquoted (`corp.sales_fct`) forms. The identifier-capturing group is
# non-greedy and stops at whitespace, parentheses, commas, or end of line.
_SQL_TABLE_OPS_RE = re.compile(
    r"""\b(?P<op>CREATE\s+(?:OR\s+REPLACE\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?
            |INSERT\s+INTO
            |INSERT\s+OVERWRITE(?:\s+TABLE)?
            |UPDATE
            |DELETE\s+FROM
            |MERGE\s+INTO
            |TRUNCATE\s+TABLE
            |DROP\s+TABLE(?:\s+IF\s+EXISTS)?
            |ALTER\s+TABLE
        )\s+
        (?P<ident>`[^`]+`(?:\.`[^`]+`){0,2}      # all-backticked 1/2/3-part
                |[A-Za-z_]\w*(?:\.\w+){0,2})     # bareword 1/2/3-part
    """,
    re.IGNORECASE | re.VERBOSE,
)

_SQL_LOCATION_RE = re.compile(
    r"""\bLOCATION\s+
        (?P<quote>["'])
        (?P<path>oci://[^"'\s]+)
        (?P=quote)
    """,
    re.IGNORECASE | re.VERBOSE,
)

# SQL FROM <table>, JOIN <table>, INTO <table> (for SELECT side of MERGE) —
# captures reads.
_SQL_READ_RE = re.compile(
    r"""\b(?P<op>FROM|JOIN|USING)\s+
        (?P<ident>`[^`]+`(?:\.`[^`]+`){0,2}
                |[A-Za-z_]\w*(?:\.\w+){0,2})
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Python reader: spark.read.<chain>.table("X") / .parquet("oci://...") / etc.
_READER_TABLE_RE = re.compile(
    r"""(?:spark|\w+)\s*\.\s*(?:read\s*\.\s*table|table)
        \s*\(\s*(["'`])((?:(?!\1).)+?)\1\s*\)
    """,
    re.VERBOSE,
)

_READER_PATH_RE = re.compile(
    r"""(?:spark|\w+)\s*\.\s*read
        (?:\s*\.\s*[A-Za-z_]\w*\s*\([^)]*\))*
        \s*\.\s*(?:parquet|csv|json|orc|text|load)
        \s*\(\s*(["'])((?:(?!\1).)+?)\1\s*[),]
    """,
    re.VERBOSE,
)


def _record_redirect(kind: str, original: str, redirected: str, source_op: str) -> None:
    """Audit log + collision detection for the migration_report. Called
    every time a NEW entry is added to the redirect map."""
    if kind == "table":
        # Check if any prior entry maps to the same redirected target —
        # that's the cross-catalog/cross-schema collision case.
        collisions = [k for k, v in _write_redirect_table_map.items() if v == redirected]
        if len(collisions) > 1:
            _write_redirect_collisions.append({
                "kind": "table",
                "redirected": redirected,
                "originals": [".".join(c) for c in collisions],
                "note": "Multiple source tables redirect to the same target — last writer wins.",
            })
    elif kind == "path":
        collisions = [k for k, v in _write_redirect_path_map.items() if v == redirected]
        if len(collisions) > 1:
            _write_redirect_collisions.append({
                "kind": "path",
                "redirected": redirected,
                "originals": collisions,
                "note": "Multiple source paths redirect to the same target — last writer wins.",
            })
    _write_redirect_log.append({
        "kind": kind, "original": original, "redirected": redirected, "op": source_op,
    })
    # Live signal: one line per NEW redirect entry so the migration log
    # shows redirect activity as it happens (not just at task end).
    tprint(f"  [write-redirect] {kind}: {original!r} -> {redirected!r} ({source_op})")


def _apply_wrapper_call_redirect(exec_code: str, source_op_hint: str = "") -> str:
    """AST-based cell-text rewrite of customer writer-wrapper function calls.

    Reads reports/writer_wrappers.json — for every Call node whose function
    name is in the actionable catalog, redirect literal-string args at the
    declared db/bucket/path/full_id positions or matching kwargs to the
    tool's temp schema/bucket. Variable / non-literal args are left untouched
    (we cannot safely rewrite them; the runtime value is unknown at
    code-rewrite time).

    Why this exists (and replaces the older runtime monkey-patch approach):
      - Pure cell-text transform: no kernel-namespace state dependency.
      - Survives session restart / kernel re-creation transparently.
      - Saved customer code is NOT modified — rewrite is applied only to
        the exec_code sent to the kernel, NOT the cell source written back.

    Behaviour:
      - Unparseable code → return unchanged (don't crash the cell).
      - No catalog → return unchanged (graceful degradation).
      - Method calls (`is_method: true` in catalog): positions in the call
        are offset by -1 relative to the def (self is implicit).
      - Idempotent: if a literal is already the redirect target, it's left
        alone — no double rewrite.
    """
    if not exec_code:
        return exec_code
    catalog = _load_writer_wrappers_catalog()
    if not catalog.get("actionable"):
        return exec_code

    # Build lookup: function_name -> {is_method, positional_args, args}
    actionable: Dict[str, dict] = {}
    for entry in catalog.get("actionable", []):
        if isinstance(entry, dict) and entry.get("name"):
            actionable[entry["name"]] = {
                "is_method": entry.get("is_method", False),
                "positional_args": entry.get("positional_args", []),
                "args": entry.get("args", {}),
            }
    if not actionable:
        return exec_code

    try:
        tree = ast.parse(exec_code)
    except SyntaxError:
        # Cell isn't valid Python at this stage (probably a magic command or
        # mid-transform state). Skip silently.
        return exec_code

    _AIDP_REDIRECT_DB = _REDIRECT_TABLE_PREFIX.split(".", 1)[1]
    _AIDP_REDIRECT_BUCKET_NAME = _REDIRECT_BUCKET

    def _resolve_role(spec: dict, kw_name: Optional[str], pos_index: Optional[int]) -> Optional[str]:
        """Given a Call arg (kwarg name OR positional index), return the
        declared role from the catalog, or None if no role applies."""
        roles = spec["args"]
        if kw_name is not None:
            return roles.get(kw_name)
        positional = spec["positional_args"]
        offset = 1 if spec["is_method"] else 0
        def_idx = pos_index + offset
        if def_idx < 0 or def_idx >= len(positional):
            return None
        return roles.get(positional[def_idx])

    def _redirect_for_role(role: str, current: str, orig_db: Optional[str] = None) -> Optional[str]:
        """Compute the redirected value for `current` given the role.
        Returns None if no redirect applies (current already redirected,
        local path, etc.).

        `orig_db` is the ORIGINAL (pre-redirect) value of the sibling
        `db`-role argument in the same call, when it is a known literal. It is
        used by the `table` role to build the collision-safe `<db>_<tbl>`
        sandbox table name (see below)."""
        if role == "db":
            if current == _AIDP_REDIRECT_DB:
                return None  # idempotent
            return _AIDP_REDIRECT_DB
        if role == "bucket":
            if current == _AIDP_REDIRECT_BUCKET_NAME:
                return None
            return _AIDP_REDIRECT_BUCKET_NAME
        if role == "path":
            # Leave Volume/Workspace paths and non-OCI paths alone.
            if _is_volume_or_workspace_path(current):
                return None
            if not current.startswith("oci://"):
                return None
            redirected = _redirect_target_for_path(current)
            return redirected if redirected != current else None
        if role == "table":
            # The table-NAME arg of a split-arg writer (createTable family:
            # createTable(df, table_name, database_name, ...)). The sibling
            # `database_name` arg is swapped to the sandbox schema by the `db`
            # role; here we rename the table to the collision-safe
            # `<orig_db>_<tbl>` form so two source schemas that share a table
            # name can't clobber each other in the single sandbox schema. This
            # mirrors _redirect_target_for_table (<db>_<tbl>). PREVIOUSLY THIS
            # ROLE WAS DECLARED IN THE CATALOG BUT NOT IMPLEMENTED (silent
            # no-op) — that is the bug this restores.
            parts = [_strip_backticks(p) for p in current.split(".")]
            if any(not p for p in parts):
                return None
            if len(parts) >= 2:
                # table arg already carries its own schema (db.tbl / cat.db.tbl)
                cdb, ctbl = parts[-2], parts[-1]
                if cdb == _AIDP_REDIRECT_DB:
                    return None  # already redirected (idempotent)
                merged = f"{cdb}_{ctbl}"
            else:
                # bare table name → prefix with the sibling db arg, but only if
                # that db is a KNOWN LITERAL. When db is passed as a variable we
                # cannot compute the prefix statically; leave it untouched and
                # let the runtime kernel wrapper (which sees resolved values)
                # handle it. This keeps the driver path correct for literals and
                # never emits a wrong prefix for variables.
                if not (orig_db and orig_db != _AIDP_REDIRECT_DB
                        and re.match(r"^[A-Za-z0-9_]+$", orig_db)):
                    return None
                if current.startswith(f"{orig_db}_"):
                    return None  # already prefixed (idempotent)
                merged = f"{orig_db}_{current}"
            return merged if merged != current else None
        if role == "full_id":
            # 'tbl' / 'db.tbl' / 'cat.db.tbl' single-arg writer target.
            canon = _canonicalize_table_id(current)
            if not canon:
                return None
            cat, db, tbl = canon
            if db == _AIDP_REDIRECT_DB:
                return None  # idempotent
            # Collision-safe `<temp_db>.<orig_db>_<tbl>` — matches
            # _redirect_target_for_table (was previously `<temp_db>.<tbl>`,
            # dropping the schema and losing uniqueness — the same bug).
            return f"{_AIDP_REDIRECT_DB}.{db}_{tbl}"
        return None

    changed: List[str] = []  # for logging

    def _maybe_rewrite_constant(node: ast.AST, role: str, fn_name: str,
                                orig_db: Optional[str] = None) -> bool:
        """If `node` is a string Constant whose value should be redirected
        per `role`, replace its value in-place. Returns True if changed."""
        if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
            return False
        current = node.value
        new_value = _redirect_for_role(role, current, orig_db)
        if new_value is None:
            return False
        node.value = new_value
        changed.append(f"{fn_name}:{role} {current!r}->{new_value!r}")
        return True

    def _find_orig_db_literal(call_node: ast.Call, spec: dict) -> Optional[str]:
        """Return the ORIGINAL string value of the call's `db`-role argument if
        it is a literal, else None (variable/absent → the `table` role can't
        build a static prefix and defers to the runtime wrapper)."""
        for i, arg in enumerate(call_node.args):
            if (_resolve_role(spec, None, i) == "db"
                    and isinstance(arg, ast.Constant) and isinstance(arg.value, str)):
                return arg.value
        for kw in call_node.keywords:
            if (kw.arg and _resolve_role(spec, kw.arg, None) == "db"
                    and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str)):
                return kw.value.value
        return None

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        # Determine the function name being called.
        fn = node.func
        if isinstance(fn, ast.Name):
            fn_name = fn.id
        elif isinstance(fn, ast.Attribute):
            fn_name = fn.attr
        else:
            continue
        spec = actionable.get(fn_name)
        if spec is None:
            continue
        # Capture the ORIGINAL db-role literal (before any rewrite) so a sibling
        # `table` role can build the collision-safe <db>_<tbl> sandbox name.
        # NOTE (data-safety): each arg is redirected independently. If the db
        # arg is a literal it is ALWAYS swapped to the sandbox schema (so the
        # write can never escape to production), even when the table arg is a
        # variable — in that case the table keeps its bare name in the sandbox
        # (still safe, just not collision-unique). We deliberately do NOT skip
        # the whole call on a variable table arg: there is no live kernel-side
        # wrapper to finish the job (that path is dormant — see
        # _build_writer_interceptor_install_code), so skipping would let the
        # write land in the real schema.
        orig_db = _find_orig_db_literal(node, spec)
        # Positional args
        for i, arg in enumerate(node.args):
            role = _resolve_role(spec, None, i)
            if role is None:
                continue
            _maybe_rewrite_constant(arg, role, fn_name, orig_db)
        # Keyword args
        for kw in node.keywords:
            if kw.arg is None:  # **kwargs splat
                continue
            role = _resolve_role(spec, kw.arg, None)
            if role is None:
                continue
            _maybe_rewrite_constant(kw.value, role, fn_name, orig_db)

    if not changed:
        return exec_code  # no-op
    try:
        new_code = ast.unparse(tree)
    except Exception:
        # ast.unparse failure on some pathological tree — skip rewrite
        # silently rather than emitting broken code.
        return exec_code
    # Live signal: one line per cell that had any wrapper-arg rewritten.
    op = source_op_hint or "wrapper-call"
    tprint(f"  [wrapper-redirect] ({op}): {', '.join(changed[:6])}"
           + ("..." if len(changed) > 6 else ""))
    # Best-effort: also record the redirected destinations in the
    # write-redirect map so subsequent _apply_read_redirects calls in the
    # same job see them. Walk the rewritten args.
    # (Detailed per-arg recording is complex; the cell-text SQL redirect
    # below will capture saveAsTable / INSERT / spark.sql DDL targets
    # — which is the read-side requirement.)
    return new_code


# ── Runtime write-destination guard (catches VARIABLE write targets) ──────
# _apply_write_redirects only rewrites quoted oci:// / table LITERALS. Writes
# whose destination is a VARIABLE (e.g. df.write.json(coverageDump)) slip
# through. To GUARANTEE no write ever touches a real bucket, inject a tiny
# runtime helper that maps any oci://bucket@ns/suffix →
# oci://oracle_ai_automation@bmhoofc0wv5e/bucket/suffix (same convention as
# _redirect_target_for_path) and WRAP every write-terminal argument with it at
# EXEC time. Works for literals AND variables, in Scala and Python. EXEC-only —
# never saved.
_SCALA_WRITE_GUARD_FN = (
    'def _aidp__write_guard__(p: String): String = '
    'if (p != null && p.startsWith("oci://") && !p.startsWith("oci://' + _REDIRECT_BUCKET + '@")) '
    '{ val r = p.substring(6); val a = r.indexOf("@"); val s = r.indexOf("/", a); '
    'val b = if (a < 0) r else r.substring(0, a); '
    'val suf = if (s < 0) "" else r.substring(s + 1); '
    '"oci://' + _REDIRECT_BUCKET + '@' + _REDIRECT_NAMESPACE + '/" + b + "/" + suf } else p'
)
_PY_WRITE_GUARD_FN = (
    "def _aidp__write_guard__(p):\n"
    "    if isinstance(p, str) and p.startswith('oci://') and not p.startswith('oci://" + _REDIRECT_BUCKET + "@'):\n"
    "        r = p[6:]; a = r.find('@'); s = r.find('/', a); b = r if a < 0 else r[:a]; suf = '' if s < 0 else r[s+1:]\n"
    "        return 'oci://" + _REDIRECT_BUCKET + "@" + _REDIRECT_NAMESPACE + "/' + b + '/' + suf\n"
    "    return p"
)
_WRITE_PATH_TERMINALS = ("json", "parquet", "csv", "orc", "text", "save", "saveAsTextFile")


def _balance_arg(code: str, open_idx: int):
    """code[open_idx] must be '('. Return (inner_arg_str, close_paren_idx),
    string- and nest-aware. (None, -1) if unbalanced."""
    depth = 0
    i = open_idx
    n = len(code)
    in_str = None
    while i < n:
        c = code[i]
        if in_str is not None:
            if c == "\\":
                i += 2
                continue
            if c == in_str:
                in_str = None
        elif c in ("'", '"'):
            in_str = c
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return code[open_idx + 1:i], i
        i += 1
    return None, -1


def _wrap_write_dests(code: str, is_scala: bool) -> str:
    """Wrap every WRITE-terminal destination arg (df.write[.chain].<term>(ARG))
    with the runtime guard so VARIABLE destinations are redirected to tmp too.
    Only wraps terminals that follow a `.write` (never `.read`). Returns the
    rewritten code (unchanged if nothing to wrap)."""
    pw = "_aidp__write_guard__"  # low-collision name so customer code can't shadow it
    term_alt = "|".join(_WRITE_PATH_TERMINALS)
    term_re = re.compile(r'\.(?:' + term_alt + r')\s*\(')
    # Collect the '(' index of each write-terminal call that follows a `.write`.
    opens = []
    for wm in re.finditer(r'\.write\b', code):
        tm = term_re.search(code, wm.end())
        if tm:
            opens.append(tm.end() - 1)  # index of '('
    # Also wrap `.option("path", ARG)` arguments inside a writer chain.
    for om in re.finditer(r'\.option\s*\(\s*["\']path["\']\s*,', code):
        # only if a real `.write` (word-boundary, so NOT `.writeStream` /
        # `.write_metadata`) appears before it; widen the lookback so long
        # Scala writer chains aren't truncated.
        if re.search(r'\.write\b', code[max(0, om.start() - 1500):om.start()]):
            # the 2nd-arg open is the same paren; we wrap the whole option value
            opens.append(om.start() + code[om.start():].index("(") )
    # Process right-to-left so indices stay valid.
    for open_idx in sorted(set(opens), reverse=True):
        inner, close_idx = _balance_arg(code, open_idx)
        if inner is None:
            continue
        s = inner.strip()
        if not s or pw + "(" in inner:
            continue
        # For .option("path", X): inner == '"path", X' — wrap only the value.
        if s.lower().startswith('"path"') or s.lower().startswith("'path'"):
            comma = inner.find(",")
            if comma < 0:
                continue
            val = inner[comma + 1:]
            new_inner = inner[:comma + 1] + " " + pw + "(" + val.strip() + ")"
        else:
            new_inner = pw + "(" + s + ")"
        code = code[:open_idx + 1] + new_inner + code[close_idx:]
    return code


def _inject_write_guard(exec_code: str) -> str:
    """EXEC-only: redirect VARIABLE write destinations to the tmp bucket by
    wrapping write-terminal args with a runtime guard (+ injecting the guard
    def). Complements _apply_write_redirects (which handles literals)."""
    if not exec_code or ".write" not in exec_code:
        return exec_code
    is_scala = exec_code.lstrip().startswith("%scala")
    wrapped = _wrap_write_dests(exec_code, is_scala)
    if wrapped == exec_code:
        return exec_code
    if is_scala:
        lines = wrapped.split("\n")
        ins = 1 if (lines and lines[0].strip().startswith("%scala")) else 0
        lines.insert(ins, _SCALA_WRITE_GUARD_FN)
        return "\n".join(lines)
    # python (handle a leading %python magic line)
    lines = wrapped.split("\n")
    ins = 1 if (lines and lines[0].strip().startswith("%python")) else 0
    lines.insert(ins, _PY_WRITE_GUARD_FN)
    return "\n".join(lines)


def _apply_write_redirects(exec_code: str, source_op_hint: str = "") -> str:
    """Detect every write/DDL/DML target in `exec_code`, register a
    redirect entry for it, and substitute the redirected destination in
    the EXEC code. Idempotent: targets already in the tool namespace are
    skipped. Returns the modified exec_code (the saved cell is unchanged
    — callers pass exec_code, not current_code).
    """
    if not exec_code:
        return exec_code

    # Wrapper-call redirect runs FIRST: rewrites customer-wrapper call
    # args (createTable, drop_table, etc.) at literal-string positions.
    # The subsequent SQL/path regex passes then catch any inline writes
    # in the wrapper-rewritten code (e.g., spark.sql calls that quote
    # the now-redirected db name from a downstream f-string).
    exec_code = _apply_wrapper_call_redirect(exec_code, source_op_hint)

    modified = exec_code

    # ── Python writer → table ──
    for m in list(_WRITER_TABLE_RE.finditer(exec_code)):
        ident = m.group(2)
        if _is_already_redirected_table(ident):
            continue
        canon = _canonicalize_table_id(ident)
        if not canon:
            continue
        redirected = _redirect_target_for_table(canon)
        if canon not in _write_redirect_table_map:
            _write_redirect_table_map[canon] = redirected
            _record_redirect("table", ident, redirected, source_op_hint or "py-writer")
        # Substitute the literal identifier in the code. Match the same
        # quote style. Use string replace (safe — ident is captured from
        # the source, exists verbatim).
        quote = m.group(1)
        old_lit = f"{quote}{ident}{quote}"
        new_lit = f"{quote}{redirected}{quote}"
        modified = modified.replace(old_lit, new_lit)

    # ── Python writer → path ──
    for m in list(_WRITER_PATH_RE.finditer(exec_code)):
        path = m.group(2)
        if _is_volume_or_workspace_path(path) or _is_already_redirected_path(path):
            continue
        if not path.startswith("oci://"):
            # Phase 1: only redirect OCI URIs. Other path styles (s3://,
            # dbfs:/) should already be translated to OCI by upstream
            # _apply_s3_translations before we see them here.
            continue
        redirected = _redirect_target_for_path(path)
        if not redirected:
            continue
        canon = _canonicalize_path(path)
        if canon and canon not in _write_redirect_path_map:
            _write_redirect_path_map[canon] = redirected
            _record_redirect("path", path, redirected, source_op_hint or "py-writer-path")
        quote = m.group(1)
        old_lit = f"{quote}{path}{quote}"
        new_lit = f"{quote}{redirected}{quote}"
        modified = modified.replace(old_lit, new_lit)

    # ── Python writer .option("path", "...") ──
    for m in list(_WRITER_OPTION_PATH_RE.finditer(exec_code)):
        path = m.group(3)
        if _is_volume_or_workspace_path(path) or _is_already_redirected_path(path):
            continue
        if not path.startswith("oci://"):
            continue
        redirected = _redirect_target_for_path(path)
        if not redirected:
            continue
        canon = _canonicalize_path(path)
        if canon and canon not in _write_redirect_path_map:
            _write_redirect_path_map[canon] = redirected
            _record_redirect("path", path, redirected, "py-writer-option-path")
        quote = m.group(2)
        old_lit = f"{quote}{path}{quote}"
        new_lit = f"{quote}{redirected}{quote}"
        modified = modified.replace(old_lit, new_lit)

    # ── SQL DDL/DML ──
    # All DDL/DML ops (CREATE/INSERT/UPDATE/DELETE/MERGE/DROP/ALTER/TRUNCATE)
    # go through the same identifier-substitution path: redirect the table
    # identifier to oracle_ai_automation_overwrite.<db>_<tbl>. Customer data
    # is never touched because the SQL now references the tool's temp schema.
    #
    # Why DROP TABLE no longer gets replaced with a no-op comment:
    #   Comment-only suppression broke `spark.sql("DROP TABLE ...")` calls —
    #   spark.sql() can't parse a string that is *only* a comment, raising
    #   RuntimeException. Substitution is safer: the DROP still executes,
    #   but against our temp table (which the tool created earlier), so
    #   customer's real table is untouched and our temp table cleans up.
    #   The writer-wrapper interceptor (drop_database/drop_table/delete_table)
    #   already provides an additional layer for wrapper-form DROPs.
    redirected_create_table = False

    def _sql_op_sub(match):
        nonlocal modified
        nonlocal redirected_create_table
        # Idempotency guard: skip matches inside a SQL line-comment.
        full_text = match.string
        line_start = full_text.rfind("\n", 0, match.start()) + 1
        line_prefix = full_text[line_start:match.start()]
        if "--" in line_prefix:
            return match.group(0)

        op = match.group("op").strip().upper()
        ident = match.group("ident")
        # Regex-backtrack guard: when the SQL has a `.format()` / f-string
        # placeholder like `DROP TABLE IF EXISTS {}`, the `{}` does not
        # match the ident pattern, so the regex backtracks and treats `IF`
        # (or `NOT`, `EXISTS`, etc.) as the table identifier. Reject any
        # ident that is a SQL keyword reserved by the surrounding op clauses.
        if ident.upper() in _SQL_KEYWORD_NEVER_AS_IDENT:
            return match.group(0)
        if _is_already_redirected_table(ident):
            if op.startswith("CREATE"):
                redirected_create_table = True
            return match.group(0)
        canon = _canonicalize_table_id(ident)
        if not canon:
            return match.group(0)

        redirected = _redirect_target_for_table(canon)
        if canon not in _write_redirect_table_map:
            _write_redirect_table_map[canon] = redirected
            _record_redirect("table", ident, redirected, f"sql-{op.lower().split()[0]}")
        if op.startswith("CREATE"):
            redirected_create_table = True
        # Reconstruct the matched substring with the redirected identifier
        return match.group(0).replace(ident, redirected, 1)

    modified = _SQL_TABLE_OPS_RE.sub(_sql_op_sub, modified)

    # A redirected CREATE TABLE must not retain its explicit production OCI
    # LOCATION. Redirect it to the same isolated object-storage bucket used by
    # DataFrameWriter paths. This changes execution code only; saved notebook
    # source retains the original LOCATION for its intended production runtime.
    if redirected_create_table:
        def _sql_location_sub(match):
            path = match.group("path")
            if _is_already_redirected_path(path):
                return match.group(0)
            redirected = _redirect_target_for_path(path)
            if not redirected:
                return match.group(0)
            canon = _canonicalize_path(path)
            if canon and canon not in _write_redirect_path_map:
                _write_redirect_path_map[canon] = redirected
                _record_redirect(
                    "path", path, redirected, "sql-create-table-location"
                )
            return match.group(0).replace(path, redirected, 1)

        modified = _SQL_LOCATION_RE.sub(_sql_location_sub, modified)

    return modified


def _apply_read_redirects(exec_code: str) -> str:
    """For every read target in `exec_code`, if it's in the redirect map
    (because a prior write registered it), substitute the redirect.
    Targets NOT in the map are left as-is — they read from the customer's
    production (read-only, non-destructive)."""
    if not exec_code or (not _write_redirect_table_map and not _write_redirect_path_map):
        return exec_code

    modified = exec_code

    # Python reader → table
    for m in list(_READER_TABLE_RE.finditer(exec_code)):
        ident = m.group(2)
        if _is_already_redirected_table(ident):
            continue
        canon = _canonicalize_table_id(ident)
        if not canon or canon not in _write_redirect_table_map:
            continue
        redirected = _write_redirect_table_map[canon]
        quote = m.group(1)
        old_lit = f"{quote}{ident}{quote}"
        new_lit = f"{quote}{redirected}{quote}"
        modified = modified.replace(old_lit, new_lit)

    # Python reader → path
    for m in list(_READER_PATH_RE.finditer(exec_code)):
        path = m.group(2)
        if _is_volume_or_workspace_path(path) or _is_already_redirected_path(path):
            continue
        canon = _canonicalize_path(path)
        if not canon or canon not in _write_redirect_path_map:
            continue
        redirected = _write_redirect_path_map[canon]
        quote = m.group(1)
        old_lit = f"{quote}{path}{quote}"
        new_lit = f"{quote}{redirected}{quote}"
        modified = modified.replace(old_lit, new_lit)

    # SQL FROM/JOIN — substitute identifiers that have a redirect entry.
    def _sql_read_sub(match):
        ident = match.group("ident")
        if _is_already_redirected_table(ident):
            return match.group(0)
        canon = _canonicalize_table_id(ident)
        if not canon or canon not in _write_redirect_table_map:
            return match.group(0)
        redirected = _write_redirect_table_map[canon]
        return match.group(0).replace(ident, redirected, 1)

    modified = _SQL_READ_RE.sub(_sql_read_sub, modified)

    # SQL table-qualified column references must follow the same redirect as
    # their FROM/JOIN relation.  Rewriting only
    #
    #   FROM db.tbl  -> FROM default.oracle_ai_automation_overwrite.db_tbl
    #
    # while leaving ``db.tbl.column`` later in the predicate produces an
    # unresolved qualifier.  This is common in correlated NOT EXISTS queries.
    # Replace only 2/3-part qualifiers followed by a column-access dot; avoid
    # one-part names because the surrounding text can be ordinary Python
    # attribute access.  The optional {...} segment supports f-string table
    # suffixes such as ``db.tbl_v{fl_version}.decision_id``.
    for (catalog, db, tbl), redirected in _write_redirect_table_map.items():
        qualifiers = [f"{db}.{tbl}"]
        if catalog and catalog.lower() != "default":
            qualifiers.insert(0, f"{catalog}.{db}.{tbl}")
        for qualifier in qualifiers:
            qualifier_re = re.compile(
                r"(?<![\w.`])"
                + re.escape(qualifier)
                + r"(?=(?:\{[^{}\r\n]+\})?\.)",
                re.IGNORECASE,
            )
            modified = qualifier_re.sub(redirected, modified)

    return modified


def get_write_redirect_summary() -> Dict:
    """Snapshot of the current redirect map for migration_report rendering."""
    return {
        "tables": dict(_write_redirect_table_map),
        "paths": dict(_write_redirect_path_map),
        "log": list(_write_redirect_log),
        "collisions": list(_write_redirect_collisions),
    }


# ============================================================
# Customer Writer-Wrapper Interceptors (runtime, kernel-side)
# ============================================================
#
# Cell-text write redirects (above) catch inline writes like
#   df.write.saveAsTable("real_db.tbl") / spark.sql("INSERT INTO ...")
# but DO NOT catch customer utility wrappers like
#   createTable(df, table_name="x", database_name="real_db", ...)
# because the actual write is hidden inside the function body.
#
# This block installs **runtime monkey-patches** on the customer's
# wrapper functions in the kernel namespace. After a dep notebook
# defines `createTable`, we replace `globals()["createTable"]` with a
# thin wrapper that rewrites `database_name`/`bucket_name`/path args
# before invoking the original. Saved customer code is NOT modified —
# this is in-kernel only, for the duration of tool execution.
#
# The catalog lives in reports/writer_wrappers.json and lists:
#   - actionable: wrappers with explicit (arg_name → role) mapping
#                 where role ∈ {table, db, bucket, path, full_id, mode}
#   - refuse:     wrappers that write to hardcoded targets and CANNOT
#                 be safely redirected — the interceptor raises if any
#                 of these are called.
#
# Roles redirected by the interceptor:
#   - db    → "oracle_ai_automation_overwrite"
#   - bucket→ "oracle_ai_automation"
#   - path  → oci://oracle_ai_automation@bmhoofc0wv5e/<orig-bucket>/<suffix>
#   - full_id (e.g. "db.tbl") → "oracle_ai_automation_overwrite.tbl"
# The interceptor leaves `table`, `mode`, and unknown roles alone.
#
# Idempotency:
#   - Install can be called many times; wrappers already in place are
#     detected via __aidp_redirected__ / __aidp_refused__ flags and skipped.
#   - Catalog is loaded once per process (cached at module level).

_WRITER_WRAPPER_CATALOG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "reports", "writer_wrappers.json",
)
_writer_wrapper_catalog_cache: Optional[dict] = None


def _load_writer_wrappers_catalog() -> dict:
    """Load and cache reports/writer_wrappers.json. Returns the parsed JSON.
    On missing file or parse failure, returns an empty {actionable:[], refuse:[]}
    so callers degrade gracefully (cell-text redirects still apply)."""
    global _writer_wrapper_catalog_cache
    if _writer_wrapper_catalog_cache is not None:
        return _writer_wrapper_catalog_cache
    try:
        with open(_WRITER_WRAPPER_CATALOG_PATH) as f:
            doc = json.load(f)
        if not isinstance(doc, dict):
            raise ValueError("catalog root is not a dict")
        doc.setdefault("actionable", [])
        doc.setdefault("refuse", [])
        _writer_wrapper_catalog_cache = doc
    except (FileNotFoundError, json.JSONDecodeError, ValueError) as e:
        tprint(f"  [writer-wrappers] catalog unavailable ({type(e).__name__}: {e}) — "
               f"cell-text redirects still apply; runtime wrapper interception disabled.")
        _writer_wrapper_catalog_cache = {"actionable": [], "refuse": []}
    return _writer_wrapper_catalog_cache


def _build_writer_interceptor_install_code(catalog: dict) -> str:
    """Render the kernel-side Python that installs the interceptors.
    The returned string is self-contained — it imports only stdlib `re`/`inspect`
    and references no symbols from this Python package, because it runs in the
    AIDP cluster kernel, not in this process."""
    actionable_dict = {
        a["name"]: a.get("args", {})
        for a in catalog.get("actionable", [])
        if isinstance(a, dict) and a.get("name")
    }
    refuse_list = []
    for r in catalog.get("refuse", []):
        if isinstance(r, str):
            refuse_list.append({"name": r, "reason": "no-redirectable-arg"})
        elif isinstance(r, dict) and r.get("name"):
            refuse_list.append({"name": r["name"], "reason": r.get("reason", "no-redirectable-arg")})

    return (
        "# === AIDP runtime writer-wrapper interceptor (auto-installed by tool) ===\n"
        "import re as _aidp_re\n"
        "import inspect as _aidp_inspect\n"
        "import json as _aidp_json\n"
        "\n"
        f"_AIDP_REDIRECT_DB = {_REDIRECT_TABLE_PREFIX.split('.', 1)[1]!r}\n"
        f"_AIDP_REDIRECT_BUCKET = {_REDIRECT_BUCKET!r}\n"
        f"_AIDP_REDIRECT_NAMESPACE = {_REDIRECT_NAMESPACE!r}\n"
        "_AIDP_OCI_URI_RE = _aidp_re.compile(\n"
        "    r\"oci://(?P<bucket>[^/@\\s\\\"']+)@(?P<ns>[^/\\s\\\"']+)/(?P<suffix>[^\\s\\\"']*)\"\n"
        ")\n"
        "\n"
        "def _aidp_redirect_db(name):\n"
        "    if not isinstance(name, str) or not name.strip():\n"
        "        return name\n"
        "    if name == _AIDP_REDIRECT_DB:\n"
        "        return name\n"
        "    return _AIDP_REDIRECT_DB\n"
        "\n"
        "def _aidp_redirect_bucket(name):\n"
        "    if not isinstance(name, str) or not name.strip():\n"
        "        return name\n"
        "    if name == _AIDP_REDIRECT_BUCKET:\n"
        "        return name\n"
        "    return _AIDP_REDIRECT_BUCKET\n"
        "\n"
        "def _aidp_redirect_path(p):\n"
        "    # Only redirect OCI URIs. Leave /Volumes/, /Workspace/, relative paths,\n"
        "    # bare filenames, and non-OCI URIs unchanged (the customer's wrapper may\n"
        "    # treat these specially and our rewrite would change semantics).\n"
        "    if not isinstance(p, str) or not p.strip():\n"
        "        return p\n"
        "    if p.startswith('/Volumes/') or p.startswith('/Workspace/'):\n"
        "        return p\n"
        "    m = _AIDP_OCI_URI_RE.match(p.strip())\n"
        "    if not m:\n"
        "        return p\n"
        "    bucket = m.group('bucket')\n"
        "    if bucket == _AIDP_REDIRECT_BUCKET:\n"
        "        return p\n"
        "    suffix = m.group('suffix') or ''\n"
        "    return f'oci://{_AIDP_REDIRECT_BUCKET}@{_AIDP_REDIRECT_NAMESPACE}/{bucket}/{suffix}'\n"
        "\n"
        "def _aidp_redirect_full_id(s):\n"
        "    # 'tbl' / 'db.tbl' / 'catalog.db.tbl' → db slot replaced.\n"
        "    if not isinstance(s, str) or not s.strip():\n"
        "        return s\n"
        "    parts = [p.strip().strip('`') for p in s.split('.')]\n"
        "    if any(not p for p in parts):\n"
        "        return s\n"
        "    if len(parts) == 1:\n"
        "        return f'{_AIDP_REDIRECT_DB}.{parts[0]}'\n"
        "    if len(parts) == 2:\n"
        "        if parts[0] == _AIDP_REDIRECT_DB:\n"
        "            return s\n"
        "        return f'{_AIDP_REDIRECT_DB}.{parts[1]}'\n"
        "    if len(parts) == 3:\n"
        "        if parts[1] == _AIDP_REDIRECT_DB:\n"
        "            return s\n"
        "        return f'{parts[0]}.{_AIDP_REDIRECT_DB}.{parts[2]}'\n"
        "    return s\n"
        "\n"
        "class _AidpWriterRefused(Exception):\n"
        "    pass\n"
        "\n"
        "def _aidp_make_wrapper(orig, arg_roles, fn_name):\n"
        "    try:\n"
        "        sig = _aidp_inspect.signature(orig)\n"
        "    except (ValueError, TypeError):\n"
        "        sig = None\n"
        "    def wrapper(*args, **kwargs):\n"
        "        if sig is None:\n"
        "            return orig(*args, **kwargs)\n"
        "        try:\n"
        "            bound = sig.bind(*args, **kwargs)\n"
        "        except TypeError:\n"
        "            return orig(*args, **kwargs)\n"
        "        bound.apply_defaults()\n"
        "        replaced = {}\n"
        "        for arg_name, role in arg_roles.items():\n"
        "            if arg_name not in bound.arguments:\n"
        "                continue\n"
        "            val = bound.arguments[arg_name]\n"
        "            if role == 'db':\n"
        "                new = _aidp_redirect_db(val)\n"
        "            elif role == 'bucket':\n"
        "                new = _aidp_redirect_bucket(val)\n"
        "            elif role == 'path':\n"
        "                new = _aidp_redirect_path(val)\n"
        "            elif role == 'full_id':\n"
        "                new = _aidp_redirect_full_id(val)\n"
        "            else:\n"
        "                continue\n"
        "            if new != val:\n"
        "                bound.arguments[arg_name] = new\n"
        "                replaced[arg_name] = [val, new]\n"
        "        if replaced:\n"
        "            print(f'[AIDP redirect] {fn_name}: ' + _aidp_json.dumps(replaced))\n"
        "        return orig(*bound.args, **bound.kwargs)\n"
        "    wrapper.__name__ = fn_name\n"
        "    wrapper.__wrapped__ = orig\n"
        "    wrapper.__aidp_redirected__ = True\n"
        "    wrapper.__aidp_arg_roles__ = dict(arg_roles)\n"
        "    return wrapper\n"
        "\n"
        "def _aidp_make_refusal(fn_name, reason):\n"
        "    def refused(*args, **kwargs):\n"
        "        raise _AidpWriterRefused(\n"
        "            f'AIDP tool refuses to invoke {fn_name!r} during migration: ' + reason + '. '\n"
        "            f'This function writes to a hardcoded target that cannot be auto-redirected. '\n"
        "            f'Add it to reports/writer_wrappers.json with explicit arg roles, '\n"
        "            f'or run the original job outside the tool.'\n"
        "        )\n"
        "    refused.__name__ = fn_name\n"
        "    refused.__aidp_refused__ = True\n"
        "    return refused\n"
        "\n"
        f"_AIDP_WRITER_CATALOG = {actionable_dict!r}\n"
        f"_AIDP_REFUSE_LIST = {refuse_list!r}\n"
        "\n"
        "def _aidp_install_writer_interceptors():\n"
        "    g = globals()\n"
        "    installed, refused, skipped = [], [], []\n"
        "    for fn_name, arg_roles in _AIDP_WRITER_CATALOG.items():\n"
        "        orig = g.get(fn_name)\n"
        "        if orig is None:\n"
        "            skipped.append(fn_name)\n"
        "            continue\n"
        "        if getattr(orig, '__aidp_redirected__', False):\n"
        "            continue\n"
        "        g[fn_name] = _aidp_make_wrapper(orig, arg_roles, fn_name)\n"
        "        installed.append(fn_name)\n"
        "    for item in _AIDP_REFUSE_LIST:\n"
        "        fn_name, reason = item['name'], item['reason']\n"
        "        orig = g.get(fn_name)\n"
        "        if orig is None:\n"
        "            continue\n"
        "        if getattr(orig, '__aidp_refused__', False):\n"
        "            continue\n"
        "        g[fn_name] = _aidp_make_refusal(fn_name, reason)\n"
        "        refused.append(fn_name)\n"
        "    if installed or refused:\n"
        "        print(f'[AIDP writer-wrappers] installed={installed} refused={refused}')\n"
        "    return {'installed': installed, 'refused': refused, 'skipped': skipped}\n"
        "\n"
        "_aidp_install_writer_interceptors()\n"
    )


async def _install_writer_interceptors(session, log_fn=None) -> dict:
    """Run the install code in the kernel. Idempotent and cheap (~50ms).
    Returns a dict with installed/refused/skipped lists, or empty on failure.
    Safe to call after every dep notebook inline."""
    catalog = _load_writer_wrappers_catalog()
    if not catalog.get("actionable") and not catalog.get("refuse"):
        return {}
    code = _build_writer_interceptor_install_code(catalog)
    try:
        result = await session.execute(code, timeout=30)
    except Exception as e:
        if log_fn:
            log_fn(f"  [writer-wrappers] install failed: {e}")
        return {}
    status = result.get("status", "error")
    if status != "ok":
        if log_fn:
            from context_tools import _unwrap_aidp_text
            log_fn(f"  [writer-wrappers] install non-ok status: "
                   f"{_unwrap_aidp_text(format_outputs(result.get('outputs', [])))[:300]}")
        return {}
    return {"status": "ok"}

# Load-time invariant: AIDP_SPARK_CONFIG_CELL MUST contain _CONFIG_MARKER.
# _inline_child_notebook() filters cells by marker substring to skip the config
# cell when re-loading previously migrated dep notebooks. If a future edit ever
# drops the marker from AIDP_SPARK_CONFIG_CELL, the filter silently no-ops, the
# config cell is treated as a real cell, and the save-back's off-by-one shift
# bug returns (one cell duplicated, one cell lost). Fail loud at import.
assert _CONFIG_MARKER in AIDP_SPARK_CONFIG_CELL, (
    f"AIDP_SPARK_CONFIG_CELL must contain the marker substring "
    f"{_CONFIG_MARKER!r} — _inline_child_notebook() relies on it to filter "
    f"the config cell when loading dep notebooks from disk."
)

# Object Storage hardening cell — applies CircuitBreaker + retry tuning to the
# active SparkSession so OCI Object Storage 429 bursts during bulk migration
# do not cascade to a 30-second total stall. The wave size is read from the
# AIDP_WAVE_SIZE env var and dictates which throttle profile is selected
# (conservative <=8, balanced 9-200, aggressive >200). Failures are swallowed
# silently so notebooks still run on clusters where aidp_compat is older.
AIDP_THROTTLE_HARDENING_CELL = """\
# AIDP Object Storage hardening — applied automatically by migration tool
try:
    import os as _os
    _wave = int(_os.environ.get("AIDP_WAVE_SIZE", "48"))
    from aidp_compat.oci_throttle import tune_for_parallel_migration as _tpm
    _tpm(spark, concurrent_jobs=_wave, verbose=False)
except Exception as _e:
    # aidp_compat<0.5.0 or other init failure -- fall back to no-op so cells
    # still run. The Spark cluster's default CB will still trip on 429 bursts;
    # log so operators see the gap.
    print(f"[AIDP] OCI throttle hardening unavailable ({type(_e).__name__}): {_e}")
"""

# Runtime-only toPandas() safety limit — prevents driver OOM during migration execution.
# NOT saved in the migrated notebook. Monkey-patches DataFrame.toPandas() to auto-limit
# rows when the DataFrame exceeds TOPANDAS_ROW_LIMIT.
AIDP_TOPANDAS_SAFETY = """\
try:
    import pyspark.sql as _ps
    if not getattr(_ps.DataFrame, '_aidp_topandas_patched', False):
        _TOPANDAS_ROW_LIMIT = 500000
        _TOPANDAS_MAX_CELLS = 100_000_000  # rows x cols — ~800MB at 8 bytes/cell, safe for 64GB driver
        _original_toPandas = _ps.DataFrame.toPandas
        def _safe_toPandas(self, *args, **kwargs):
            try:
                from pyspark.sql.types import ArrayType, MapType
                _cnt = self.count()
                # Array/map/vector columns hold many values per row; counting them
                # as one column (len(self.columns)) undercounts payload so the guard
                # never fires on e.g. array<double> feature columns. Sample ONE row
                # to measure real width. Scalar-only frames keep the old cheap path
                # (byte-identical -> no regression).
                _complex_cols = [f.name for f in self.schema.fields
                                 if isinstance(f.dataType, (ArrayType, MapType))
                                 or type(f.dataType).__name__ in ('VectorUDT', 'MatrixUDT')]
                if _complex_cols:
                    _srows = self.take(1)
                    _s = _srows[0] if _srows else None
                    _eff = 0
                    for _f in self.schema.fields:
                        _v = _s[_f.name] if (_s is not None and _f.name in _complex_cols) else None
                        _eff += len(_v) if (_v is not None and hasattr(_v, '__len__')) else 1
                    _eff = max(_eff, 1)
                else:
                    _eff = len(self.columns)
                _cells = _cnt * _eff
                if _cells > _TOPANDAS_MAX_CELLS:
                    _safe_rows = max(1000, _TOPANDAS_MAX_CELLS // _eff)
                    print(f"[AIDP] toPandas() on {_cnt:,} rows x {_eff:,} eff-width ({_cells:,} cells) exceeds limit. Limiting to {_safe_rows:,} rows.")
                    return _original_toPandas(self.limit(_safe_rows), *args, **kwargs)
                if _cnt > _TOPANDAS_ROW_LIMIT:
                    print(f"[AIDP] toPandas() on {_cnt:,} rows exceeds limit ({_TOPANDAS_ROW_LIMIT:,}). Auto-limiting to avoid OOM.")
                    return _original_toPandas(self.limit(_TOPANDAS_ROW_LIMIT), *args, **kwargs)
            except Exception:
                pass
            return _original_toPandas(self, *args, **kwargs)
        _ps.DataFrame.toPandas = _safe_toPandas
        _ps.DataFrame._aidp_topandas_patched = True
except Exception:
    pass
"""


# ─── Runtime READ-redirect (existence-based) ─────────────────────────
#
# The write-redirect (driver-side _apply_wrapper_call_redirect) sends tool-run
# writes to the sandbox schema `oracle_ai_automation_overwrite` under the
# collision-safe name `<db>_<tbl>`. A downstream READ that names its table
# through a RUNTIME VARIABLE — e.g. `spark.table(base_table)`,
# `spark.sql(f"... FROM {base_table}")`, `REFRESH TABLE {base_table}` — cannot
# be rewritten by the static cell-text redirect, because the identifier only
# exists as a string at execution time. This kernel shim resolves the name at
# call time and, ONLY IF the sandbox copy actually exists, points the read at
# it. Every other read falls through byte-for-byte, so for any table the tool
# never redirected — and for any job that triggered no write-redirect at all —
# this is a pure no-op (existence-gated; positive results cached, negatives
# always re-checked so a table written later this run is still picked up).
#
# It is EXECUTION-ONLY: the saved/delivered notebook keeps the real schema.
# Installed by appending to AIDP_TOPANDAS_SAFETY so it rides the same per-session
# (re)connect bootstrap and can't desync across the setup call sites. Idempotent
# (guarded by spark._aidp_read_redirected). READ contexts only (FROM / JOIN /
# REFRESH TABLE) — never INSERT INTO / CREATE TABLE (those are writes).
AIDP_READ_REDIRECT_CELL = '''\
try:
    import re as _aidp_rr_re
    _aidp_rr_spark = spark
    if _aidp_rr_spark is not None and not getattr(_aidp_rr_spark, "_aidp_read_redirected", False):
        _AIDP_RR_DB = "__AIDP_RR_SANDBOX__"
        _aidp_rr_pos_cache = set()
        def _aidp_rr_candidates(ident):
            # Ordered sandbox candidates for a read target, most-specific first:
            #   1) '<sandbox>.<db>_<tbl>'  collision-safe prefixed name (how a
            #      write with LITERAL table+db lands — the normal case).
            #   2) '<sandbox>.<tbl>'       bare table name (how a write whose
            #      table arg was a VARIABLE lands, since the static rewrite
            #      cannot prefix a variable; also matches older tool runs).
            # Trying both means a naming-format difference never causes a
            # spurious miss. The read uses whichever EXISTS; if none exists it
            # reads the real table unchanged. Prefixed is checked first so the
            # collision-safe name always wins when present.
            if not isinstance(ident, str) or not ident.strip():
                return []
            parts = [p.strip().strip("`") for p in ident.split(".")]
            if any(not p for p in parts) or len(parts) < 2:
                return []
            db, tbl = parts[-2], parts[-1]
            if db == _AIDP_RR_DB:
                return []
            return [_AIDP_RR_DB + "." + db + "_" + tbl, _AIDP_RR_DB + "." + tbl]
        def _aidp_rr_exists(name):
            if name in _aidp_rr_pos_cache:
                return True
            try:
                ok = bool(_aidp_rr_spark.catalog.tableExists(name))
            except Exception:
                ok = False
            if ok:
                _aidp_rr_pos_cache.add(name)
            return ok
        def _aidp_rr_resolve(ident):
            for c in _aidp_rr_candidates(ident):
                if _aidp_rr_exists(c):
                    return c
            return ident
        _AIDP_RR_SQL_RE = _aidp_rr_re.compile(
            r"(?i)(\\bFROM\\s+|\\bJOIN\\s+|\\bREFRESH\\s+TABLE\\s+)`?([A-Za-z0-9_]+(?:`?\\.`?[A-Za-z0-9_]+){1,2})`?"
        )
        def _aidp_rr_sql_rewrite(q):
            if not isinstance(q, str) or "." not in q:
                return q
            def _sub(m):
                ident = m.group(2).replace("`", "")
                r = _aidp_rr_resolve(ident)
                return m.group(1) + r if r != ident else m.group(0)
            return _AIDP_RR_SQL_RE.sub(_sub, q)
        _aidp_rr_orig_table = _aidp_rr_spark.table
        def _aidp_rr_table(name, *a, **k):
            # SAFETY: redirect logic must never make a read fail. Any error here
            # falls back to the ORIGINAL name, so worst case is a plain passthrough.
            try:
                r = _aidp_rr_resolve(name) if isinstance(name, str) else name
                if isinstance(name, str) and r != name:
                    print("[AIDP read-redirect] spark.table: " + repr(name) + " -> " + repr(r))
            except Exception:
                r = name
            return _aidp_rr_orig_table(r, *a, **k)
        _aidp_rr_spark.table = _aidp_rr_table
        _aidp_rr_orig_sql = _aidp_rr_spark.sql
        def _aidp_rr_sql_call(query, *a, **k):
            # SAFETY: on any rewrite error, run the ORIGINAL query unchanged.
            try:
                nq = _aidp_rr_sql_rewrite(query) if isinstance(query, str) else query
                if isinstance(query, str) and nq != query:
                    print("[AIDP read-redirect] spark.sql rewrite applied")
            except Exception:
                nq = query
            return _aidp_rr_orig_sql(nq, *a, **k)
        _aidp_rr_spark.sql = _aidp_rr_sql_call
        try:
            from pyspark.sql.readwriter import DataFrameReader as _AidpDFR
            if not getattr(_AidpDFR.table, "__aidp_rr__", False):
                _aidp_rr_orig_dfr = _AidpDFR.table
                def _aidp_rr_dfr_table(self, name, *a, **k):
                    try:
                        r = _aidp_rr_resolve(name) if isinstance(name, str) else name
                        if isinstance(name, str) and r != name:
                            print("[AIDP read-redirect] spark.read.table: " + repr(name) + " -> " + repr(r))
                    except Exception:
                        r = name
                    return _aidp_rr_orig_dfr(self, r, *a, **k)
                _aidp_rr_dfr_table.__aidp_rr__ = True
                _AidpDFR.table = _aidp_rr_dfr_table
        except Exception:
            pass
        # ---- WRITE redirect: send EVERY table write to the sandbox SCHEMA. ----
        # For a MANAGED table the storage location follows the schema, so a
        # correct (sandbox) schema puts both the catalog entry AND the data in
        # the sandbox — never production. (External/path writes are separately
        # guarded to the sandbox bucket by _aidp__write_guard__.) This patches
        # the universal write sinks at the class level, so it catches VARIABLE
        # targets (resolved at call time) and Opus-inlined writers that the
        # static cell-text rewrite cannot. Execution-only; saved code untouched.
        # NOTE: unlike reads, a redirect error is NOT swallowed — for a write we
        # must never silently fall back to the real target. _aidp_rr_write_target
        # is pure string logic and cannot raise for a valid identifier.
        def _aidp_rr_write_target(name):
            if not isinstance(name, str) or not name.strip():
                return name
            parts = [p.strip().strip("`") for p in name.split(".")]
            if any(not p for p in parts):
                return name
            if len(parts) >= 2:
                if parts[-2] == _AIDP_RR_DB:
                    return name  # already sandbox
                return _AIDP_RR_DB + "." + parts[-2] + "_" + parts[-1]
            return _AIDP_RR_DB + "." + parts[-1]  # bare table -> sandbox schema
        try:
            from pyspark.sql.readwriter import DataFrameWriter as _AidpDFW
            if not getattr(_AidpDFW.saveAsTable, "__aidp_rr__", False):
                _aidp_rr_orig_sat = _AidpDFW.saveAsTable
                def _aidp_rr_saveAsTable(self, name, *a, **k):
                    nn = _aidp_rr_write_target(name) if isinstance(name, str) else name
                    if isinstance(name, str) and nn != name:
                        print("[AIDP write-redirect] saveAsTable: " + repr(name) + " -> " + repr(nn))
                    return _aidp_rr_orig_sat(self, nn, *a, **k)
                _aidp_rr_saveAsTable.__aidp_rr__ = True
                _AidpDFW.saveAsTable = _aidp_rr_saveAsTable
            if not getattr(_AidpDFW.insertInto, "__aidp_rr__", False):
                _aidp_rr_orig_ii = _AidpDFW.insertInto
                def _aidp_rr_insertInto(self, name, *a, **k):
                    nn = _aidp_rr_write_target(name) if isinstance(name, str) else name
                    if isinstance(name, str) and nn != name:
                        print("[AIDP write-redirect] insertInto: " + repr(name) + " -> " + repr(nn))
                    return _aidp_rr_orig_ii(self, nn, *a, **k)
                _aidp_rr_insertInto.__aidp_rr__ = True
                _AidpDFW.insertInto = _aidp_rr_insertInto
        except Exception:
            pass
        _aidp_rr_spark._aidp_read_redirected = True
        print("[AIDP table-redirect] installed (sandbox schema=" + _AIDP_RR_DB + ")")
except Exception as _aidp_rr_err:
    print("[AIDP table-redirect] install skipped: " + str(_aidp_rr_err)[:150])
'''.replace("__AIDP_RR_SANDBOX__", _REDIRECT_TABLE_PREFIX.split(".", 1)[1])

# Ride the per-session bootstrap: one execute installs the toPandas guard and
# the table read+write redirect at every (re)connect point (no separate sites).
AIDP_TOPANDAS_SAFETY = AIDP_TOPANDAS_SAFETY + "\n" + AIDP_READ_REDIRECT_CELL


# ─── Per-Notebook Logger ──────────────────────────────────────────────

class NotebookLog:
    """Per-notebook log that captures all output for the report."""
    def __init__(self, notebook_path: str, job_name: str, task_key: str):
        self.lines = []
        self.notebook_path = notebook_path
        self.job_name = job_name
        self.task_key = task_key

    def log(self, msg: str):
        ts = datetime.now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}"
        self.lines.append(line)
        # Also print to stdout with job/task prefix for visibility
        tprint(f"  [{self.job_name}/{self.task_key}] {msg}")

    def text(self) -> str:
        return "\n".join(self.lines)


# ─── Deterministic Pre/Post Migration Transforms ─────────────────────
#
# These run outside Opus to make critical transformations reliable.
# All three are additive: they never delete or reorder existing code.

# ── crossJoin → broadcast (Rule 4) ───────────────────────────────────
# Broadcast the RHS of a .crossJoin(X) ONLY when X is a small DataFrame built
# inline from a Python literal via spark.createDataFrame(<list/comprehension>, ...).
# Result-identical (broadcast is a physical-plan hint); guarded so it can never
# fire on a large / read-derived frame. Idempotent; safe on unparseable input.
# Mode via AIDP_CROSSJOIN_BROADCAST env: "report" (default, log only) | "apply" | "off".
# User-facing doc: CONFIGURATION.md §11 (Migration Behavior Flags).
_CROSSJOIN_TOOL_TAG = "# Oracle tool modification: broadcast small literal dimension to avoid cartesian crossJoin (AIDP perf)"


def _cj_find_createdataframe_call(node):
    import ast as _ast
    for sub in _ast.walk(node):
        if (isinstance(sub, _ast.Call) and isinstance(sub.func, _ast.Attribute)
                and sub.func.attr == "createDataFrame"):
            return sub
    return None


def _cj_first_arg_is_literal(call):
    import ast as _ast
    if not call.args:
        return False
    return isinstance(call.args[0], (_ast.List, _ast.Tuple, _ast.ListComp, _ast.GeneratorExp))


def _apply_crossjoin_broadcast(source):
    """Return (new_source, changes). Deterministic Rule 4 — see header comment."""
    import ast as _ast, re as _re
    try:
        tree = _ast.parse(source)
    except SyntaxError:
        return source, []
    # F (pyspark.sql.functions) must be in scope, else F.broadcast NameErrors.
    if not _re.search(r'\bF\.', source):
        return source, []
    # vars used as the single bare-Name arg of a .crossJoin(...)
    crossjoin_vars = set()
    for n in _ast.walk(tree):
        if (isinstance(n, _ast.Call) and isinstance(n.func, _ast.Attribute)
                and n.func.attr == "crossJoin" and len(n.args) == 1
                and isinstance(n.args[0], _ast.Name)):
            crossjoin_vars.add(n.args[0].id)
    if not crossjoin_vars:
        return source, []
    # of those, which are assigned from spark.createDataFrame(<literal>, ...)
    dim_calls = {}
    for n in _ast.walk(tree):
        if (isinstance(n, _ast.Assign) and len(n.targets) == 1
                and isinstance(n.targets[0], _ast.Name)
                and n.targets[0].id in crossjoin_vars):
            cdf = _cj_find_createdataframe_call(n.value)
            if cdf is not None and _cj_first_arg_is_literal(cdf):
                dim_calls[n.targets[0].id] = cdf
    if not dim_calls:
        return source, []
    new = source
    changes = []
    for var, cdf in dim_calls.items():
        old_cj, new_cj = f".crossJoin({var})", f".crossJoin(F.broadcast({var}))"
        if old_cj in new and new_cj not in new:
            new = new.replace(old_cj, new_cj)
            changes.append(f"crossJoin({var})->F.broadcast({var})")
        seg = _ast.get_source_segment(source, cdf)
        if seg and ".coalesce(" not in seg and seg in new and (seg + ".coalesce(1)") not in new:
            new = new.replace(seg, seg + ".coalesce(1)", 1)
            changes.append(f"{var}: +.coalesce(1)")
    if changes and _CROSSJOIN_TOOL_TAG not in new:
        new = _CROSSJOIN_TOOL_TAG + "\n" + new
    return new, changes


def _maybe_broadcast_crossjoin(code, log_fn=None, label=""):
    """Apply Rule 4 per AIDP_CROSSJOIN_BROADCAST mode. Report-only by default:
    logs what it WOULD change and returns code unchanged (no flow/behavior change)."""
    import os as _os
    mode = _os.environ.get("AIDP_CROSSJOIN_BROADCAST", "report").lower()
    if mode == "off":
        return code
    try:
        new, changes = _apply_crossjoin_broadcast(code)
    except Exception:
        return code  # never break the migration loop
    if not changes:
        return code
    if mode == "apply":
        if log_fn:
            log_fn(f"{label}crossJoin-broadcast APPLIED: {'; '.join(changes)}")
        return new
    if log_fn:
        log_fn(f"{label}crossJoin-broadcast REPORT-ONLY (would apply): {'; '.join(changes)}")
    return code


# ── config.ini fallback (Rule 1) ─────────────────────────────────────
# Add fallback=None to configparser .get/.getint/.getfloat/.getboolean calls that
# lack it, so a missing config.ini/section/key returns None on AIDP instead of
# raising (which sent Opus into a long grind). STRICTLY scoped to ConfigParser()-
# family objects created in the SAME cell -> never touches dict.get /
# os.environ.get / requests.get. Idempotent; safe on unparseable input.
# Mode via AIDP_CONFIG_FALLBACK env: "apply" (default) | "report" (log only) | "off".
# User-facing doc: CONFIGURATION.md §11 (Migration Behavior Flags).
# Rule 3 note: with creds read via fallback, an unused Databricks JobRunAPI client
# instantiates harmlessly — no code-commenting needed; this rule leaves it alone.
_CONFIGPARSER_CTORS = {"ConfigParser", "RawConfigParser", "SafeConfigParser"}
_CONFIG_GET_METHODS = {"get", "getint", "getfloat", "getboolean"}


def _cfg_instance_vars(tree):
    import ast as _ast
    out = set()
    for n in _ast.walk(tree):
        if isinstance(n, _ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], _ast.Name):
            v = n.value
            if isinstance(v, _ast.Call):
                f = v.func
                if (isinstance(f, _ast.Attribute) and f.attr in _CONFIGPARSER_CTORS) or \
                   (isinstance(f, _ast.Name) and f.id in _CONFIGPARSER_CTORS):
                    out.add(n.targets[0].id)
    return out


def _apply_configparser_fallback(source):
    """Return (new_source, changes). Deterministic Rule 1 — see header comment."""
    import ast as _ast
    try:
        tree = _ast.parse(source)
    except SyntaxError:
        return source, []
    cfg_vars = _cfg_instance_vars(tree)
    if not cfg_vars:
        return source, []
    targets = []
    for n in _ast.walk(tree):
        if (isinstance(n, _ast.Call) and isinstance(n.func, _ast.Attribute)
                and n.func.attr in _CONFIG_GET_METHODS
                and isinstance(n.func.value, _ast.Name) and n.func.value.id in cfg_vars):
            if not any(kw.arg == "fallback" for kw in n.keywords) and len(n.args) >= 2:
                targets.append(n)
    if not targets:
        return source, []
    segs = {_ast.get_source_segment(source, n) for n in targets}
    segs.discard(None)
    new, changes = source, []
    for seg in sorted(segs, key=len, reverse=True):   # longest-first: no substring clobber
        if "fallback" in seg or not seg.endswith(")"):
            continue
        head = seg[:-1].rstrip()
        if head.endswith(","):
            head = head[:-1].rstrip()
        new_seg = head + ", fallback=None)"
        if seg in new and new_seg not in new:
            new = new.replace(seg, new_seg)
            changes.append(seg.split("(")[0] + "(...) +fallback=None")
    return new, changes


def _maybe_config_fallback(code, log_fn=None, label=""):
    """Apply Rule 1 per AIDP_CONFIG_FALLBACK mode. APPLY by default (2026-08-05):
    rewrites configparser .get(sec,key) -> .get(sec,key,fallback=None) so a missing
    Databricks config.ini (common on AIDP — DBX secrets configs aren't staged) returns
    None instead of raising NoOptionError/NoSectionError and cascading through the
    dependent cells. Every applied change is logged ('config-fallback APPLIED: ...')
    so it stays auditable; a genuinely-required missing value still surfaces downstream
    as a None error. AIDP_CONFIG_FALLBACK=report -> log only; =off -> disable."""
    import os as _os
    mode = _os.environ.get("AIDP_CONFIG_FALLBACK", "apply").lower()
    if mode == "off":
        return code
    try:
        new, changes = _apply_configparser_fallback(code)
    except Exception:
        return code  # never break the migration loop
    if not changes:
        return code
    if mode == "apply":
        if log_fn:
            log_fn(f"{label}config-fallback APPLIED: {'; '.join(changes)}")
        return new
    if log_fn:
        log_fn(f"{label}config-fallback REPORT-ONLY (would apply): {'; '.join(changes)}")
    return code


# ── S3 → OCI Path Translation ────────────────────────────────────────

# Default tenancy namespace — used ONLY as a last resort when a bucket is not
# in the bucket→tenancy mapping. The mapping (config/oci_bucket_tenancy_mapping.json)
# is the authoritative source; this default should rarely be hit. It is the
# WORKSPACE/default tenancy namespace (NOT the data-lake bm5q8tugc2bl).
_DEFAULT_TENANCY_NS = "bmhoofc0wv5e"

def _validate_migrated_run_paths(source: str, migrated_base: str) -> list:
    """Detect malformed `%run` / notebook.run paths produced by buggy migration.

    Catches three specific patterns observed in real failures, none of which can
    arise from a legitimate path:
      1. MIGRATED_BASE prepended twice (e.g. ".../notebooks/.../notebooks/...").
         The migrated_base string is a long unique prefix; appearing twice in a
         single path always indicates a doubling bug.
      2. ".ipynb<digit>.ipynb" mangling (e.g. "M9.ipynb0.ipynb") — when a `%run`
         basename was prefix-matched against dep_path_map and the remainder was
         appended verbatim.
      3. Doubled ".ipynb.ipynb" suffix (e.g. "foo.ipynb.ipynb") — basename was
         already suffixed, then re-suffixed.

    Returns a list of issue strings (empty when the source is clean).
    Pure inspection — does not modify source. Intended for logging/warning
    after Opus produces a migrated cell.
    """
    issues: list = []
    if not source or not migrated_base:
        return issues
    # Match %run, dbutils.notebook.run, oidlUtils.notebook.run target paths.
    # Capture: argument up to whitespace or quote close.
    patterns = [
        r'%run\s+(\S+)',
        r'dbutils\.notebook\.run\s*\(\s*["\']([^"\']+)',
        r'oidlUtils\.notebook\.run\s*\(\s*["\']([^"\']+)',
    ]
    for pat in patterns:
        for m in re.finditer(pat, source):
            path = m.group(1)
            if migrated_base and path.count(migrated_base) > 1:
                issues.append(f"MIGRATED_BASE doubled in path: {path}")
            if re.search(r'\.ipynb\d+\.ipynb$', path):
                issues.append(f"Mangled basename (digit between .ipynb suffixes): {path}")
            if path.endswith(".ipynb.ipynb"):
                issues.append(f"Doubled .ipynb suffix: {path}")
    return issues


def _ns_for_oci_bucket(oci_bucket: str):
    """Return the authoritative namespace for an OCI bucket from the
    bucket→tenancy mapping (config/oci_bucket_tenancy_mapping.json), or None if
    the bucket isn't in the mapping. The mapping is the single source of truth
    for namespaces (user rule)."""
    try:
        import context_tools as _ct
        if not _ct._BUCKET_NS_INDEX:
            _ct.load_bucket_mapping()  # populates _ct._BUCKET_NS_INDEX from JSON
        return _ct._BUCKET_NS_INDEX.get(oci_bucket)
    except Exception:
        return None


def _apply_s3_translations(source: str) -> str:
    """Deterministically replace s3[a]://bucket/path → oci://oci-bucket@namespace/path.

    Rule (per Navi convention):
      - OCI bucket name = oci-<s3_bucket>
      - Namespace ALWAYS from the bucket→tenancy mapping
        (config/oci_bucket_tenancy_mapping.json) — the single source of truth.
      - If the bucket isn't in the mapping, fall back to the default TENANCY
        namespace (_DEFAULT_TENANCY_NS = bmhoofc0wv5e), NEVER the data-lake ns.
    (The old s3_to_oci_bucket_mapping.csv no longer exists and is not used.)

    The resulting oci:// paths are directly readable on AIDP:
      df = spark.read.parquet("oci://oci-bucket@namespace/path")
    """
    def _sub(m):
        scheme = m.group(1)   # 's3' or 's3a'
        bucket = m.group(2)
        path   = m.group(3)   # everything after bucket/
        # Navi naming convention: oci-<s3_bucket_name>
        oci_b = f"oci-{bucket}"
        # Namespace ALWAYS from the bucket→tenancy mapping; default tenancy ns
        # only as a last resort for buckets absent from the mapping.
        ns    = _ns_for_oci_bucket(oci_b) or _DEFAULT_TENANCY_NS
        # Return ONLY the translated URI — no inline "# ..." comment. s3 paths
        # almost always sit inside a string literal ("s3a://b/p"), and the regex
        # replaces the URI *inside* the quotes; an appended comment would land
        # INSIDE the string and corrupt the path (e.g. "oci://b/p  # ..."). The
        # translation is recorded in migration_notes instead.
        return f"oci://{oci_b}@{ns}/{path}"

    # Match s3:// and s3a:// URIs; capture bucket and sub-path separately
    return re.sub(r'\b(s3a?)://([^/\s"\']+)/([^\s"\']*)', _sub, source)


_TOP_LEVEL_AWS_IMPORT_RE = re.compile(
    r'^(?P<stmt>(?:import\s+boto3(?:\s+as\s+\w+)?|'
    r'from\s+botocore(?:\.[A-Za-z_][\w.]*)?\s+import\s+[^\n]+))$',
    re.MULTILINE,
)


def _comment_out_top_level_aws_imports(source: str) -> str:
    """Disable top-level boto3/botocore imports on AIDP.

    AIDP has no AWS credentials, so installing boto3 after a missing-module
    error only hides the real migration defect.  This transform is deliberately
    limited to top-level imports; nested imports are left for the model unless a
    recognized wrapper (for example ``read_data_from_s3``) is rewritten below.
    Idempotent because commented lines no longer match the anchored pattern.
    """
    if not source or not _cell_is_python(source):
        return source
    if "boto3" not in source and "botocore" not in source:
        return source

    def _sub(match):
        return (
            "# " + match.group("stmt")
            + "  # Oracle tool modification: AWS SDK disabled on AIDP"
        )

    return _TOP_LEVEL_AWS_IMPORT_RE.sub(_sub, source)


def _rewrite_read_data_from_s3_wrapper(source: str) -> str:
    """Rewrite Navi's canonical boto3 JSON reader to ``aidp_compat``.

    Function-definition cells are lazy: executing ``def read_data_from_s3``
    does not exercise the boto3 body, so the child execute+verify loop can mark
    an unconverted wrapper OK.  Match only the exact, field-observed signature
    and require both ``boto3.client('s3')`` and ``get_object`` in the function
    body.  This keeps the rewrite conservative while making the known pattern
    deterministic and idempotent.
    """
    import ast

    if not source or "def read_data_from_s3" not in source or "boto3" not in source:
        return source
    if not _cell_is_python(source):
        return source

    prefix = ""
    body = source
    first_line, separator, remainder = source.partition("\n")
    if first_line.strip().lower() in {"%python", "%%python"}:
        prefix = first_line + separator
        body = remainder

    try:
        tree = ast.parse(body)
    except SyntaxError:
        return source

    lines = body.splitlines(keepends=True)
    offsets = []
    offset = 0
    for line in lines:
        offsets.append(offset)
        offset += len(line)

    replacements = []
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name != "read_data_from_s3" or node.col_offset != 0:
            continue
        args = node.args
        arg_names = [arg.arg for arg in args.args]
        if (
            isinstance(node, ast.AsyncFunctionDef)
            or arg_names != ["bucket_name", "prefix", "source_name", "file_format"]
            or args.vararg is not None
            or args.kwarg is not None
            or args.kwonlyargs
            or len(args.defaults) != 1
            or not isinstance(args.defaults[0], ast.Constant)
            or args.defaults[0].value != "json"
        ):
            continue
        segment = ast.get_source_segment(body, node) or ""
        compact = segment.replace(" ", "")
        if not re.search(r"boto3\.client\(\s*['\"]s3['\"]", segment):
            continue
        if ".get_object(" not in compact:
            continue

        quote = repr(args.defaults[0].value)
        replacement = f'''def read_data_from_s3(bucket_name, prefix, source_name, file_format={quote}):
    """Read a migrated S3 JSON object through the OCI bucket mapping."""
    import json
    from aidp_compat import read_s3_object

    object_key = f"{{prefix}}/{{source_name}}.json".lstrip("/")
    try:
        file_content = read_s3_object(bucket_name, object_key).decode("utf-8")
        if file_format == "json":
            return json.loads(file_content)
        raise ValueError(f"Unsupported file format: {{file_format}}")
    except Exception as exc:
        print(f"An error occurred reading {{bucket_name}}/{{object_key}}: {{exc}}")
        raise
'''.rstrip()
        start = offsets[node.lineno - 1] + node.col_offset
        end = offsets[node.end_lineno - 1] + node.end_col_offset
        replacements.append((start, end, replacement))

    rewritten = body
    for start, end, replacement in sorted(replacements, reverse=True):
        rewritten = rewritten[:start] + replacement + rewritten[end:]
    return prefix + rewritten


# ── DBFS path translation (/FileStore, /dbfs and dbfs:/ → AIDP Volume) ──
#
# Databricks exposes DBFS at two path prefixes:
#   /dbfs/FileStore/foo   — POSIX view (open(), pd.read_csv, os.path.exists)
#   dbfs:/FileStore/foo   — Databricks scheme URI (dbutils.fs.ls, spark.read)
# Spark also accepts the DBFS-root shorthand /FileStore/foo in read/write APIs.
# On AIDP the equivalent Volume mount is:
#   /Volumes/{catalog}/{schema}/dbfs/FileStore/foo
# (catalog/schema default to "default"; override via AIDP_DBFS_CATALOG /
# AIDP_DBFS_SCHEMA / AIDP_DBFS_PREFIX env vars — same convention as the
# runtime aidp_compat.translate_path helper for consistency).
#
# The regexes are anchored to avoid rewriting already-translated paths:
#   /Volumes/default/default/dbfs/foo  →  no match (preceded by 't' of "default")
#   /some/user/dbfs/x                  →  no match (preceded by 'r' of "user")
# and to skip identifier substrings (dbfs_client, mydbfs) via the word-boundary
# and lookahead constraints. Rewrites are done in-place on string literals —
# raw substitution (no cell-position filter) matches the s3 rewriter's shape.
_DBFS_SLASH_RE = re.compile(r'(?<![A-Za-z0-9_/])/dbfs(?=[/"\'\s]|$)')
_DBFS_COLON_RE = re.compile(r'(?<![A-Za-z0-9_])dbfs:/')
_FILESTORE_SLASH_RE = re.compile(r'(?<![A-Za-z0-9_/])/FileStore(?=[/"\'\s]|$)')


def _apply_dbfs_translations(source: str) -> str:
    """Rewrite DBFS-root paths to the AIDP /Volumes mount.

    Statically translates DBFS path literals so notebooks running on AIDP find
    the same data via the /Volumes/{catalog}/{schema}/dbfs mount that
    aidp_compat.translate_path uses at runtime. Handles:
      /dbfs/FileStore/foo   →  /Volumes/default/default/dbfs/FileStore/foo
      dbfs:/FileStore/foo   →  /Volumes/default/default/dbfs/FileStore/foo
      /FileStore/foo        →  /Volumes/default/default/dbfs/FileStore/foo
      "/dbfs" + suffix      →  "/Volumes/default/default/dbfs" + suffix
      f"/dbfs/{name}.csv"   →  f"/Volumes/default/default/dbfs/{name}.csv"
      {"a": "/dbfs/x.pkl"}  →  {"a": "/Volumes/default/default/dbfs/x.pkl"}

    Idempotent — the negative lookbehind blocks matches on already-translated
    /Volumes/.../dbfs/ paths (previous char is 't' of "default", not a
    path-boundary char).

    Python cells only — %scala / %sql / %r / %sh / %md / %fs cells are
    skipped (Scala path handling arrives via a separate rewriter).

    Configurable via env vars (mirrors aidp_compat.translate_path):
      AIDP_DBFS_CATALOG  (default: "default")
      AIDP_DBFS_SCHEMA   (default: "default")
      AIDP_DBFS_PREFIX   (default: "/Volumes/{catalog}/{schema}/dbfs")
    """
    if not source:
        return source
    if "/dbfs" not in source and "dbfs:/" not in source and "/FileStore" not in source:
        return source
    if not _cell_is_python(source):
        return source

    catalog = os.environ.get("AIDP_DBFS_CATALOG", "default")
    schema = os.environ.get("AIDP_DBFS_SCHEMA", "default")
    target = os.environ.get(
        "AIDP_DBFS_PREFIX",
        f"/Volumes/{catalog}/{schema}/dbfs",
    ).rstrip("/")

    # /dbfs at a path-segment boundary → target (regex consumes only "/dbfs";
    # the lookahead char stays in the output).
    src = _DBFS_SLASH_RE.sub(target, source)
    # dbfs:/ scheme URI → target + "/" (regex consumes "dbfs:/"). Bare "dbfs:"
    # (no slash) is intentionally NOT rewritten so customer's own
    # .replace("dbfs:", ...) or startswith("dbfs:") logic isn't broken.
    src = _DBFS_COLON_RE.sub(target + "/", src)
    # /FileStore is a Databricks DBFS-root shorthand accepted by Spark APIs.
    # Preserve the FileStore segment under the AIDP DBFS compatibility mount.
    # The negative lookbehind makes this idempotent: an already-translated
    # .../dbfs/FileStore path has ``s`` immediately before ``/FileStore``.
    src = _FILESTORE_SLASH_RE.sub(target + "/FileStore", src)
    return src


# ── OCI namespace correction (mapping is the ONLY source of truth) ────────
#
# RULE (user-mandated): the OCI namespace for a bucket comes ALWAYS from the
# bucket→tenancy mapping (config/oci_bucket_tenancy_mapping.json) — never from
# the source notebook, never from Opus. The exported/source notebooks often
# carry a WRONG namespace (e.g. oci-navi-datascience-feature-bucket tagged
# @bm5q8tugc2bl when the bucket actually lives in @bmhoofc0wv5e per the mapping
# AND the manually-migrated gold). So for EVERY oci://<bucket>@<ns>, we
# overwrite <ns> with mapping[bucket]. Buckets absent from the mapping are left
# untouched (we never guess). Applied to SAVED + EXEC code so production and
# validation both hit the correct namespace.
_OCI_NS_RE = re.compile(r'oci://([^@/\s"\']+)@([^/\s"\']+)')


def _apply_namespace_from_mapping(code: str) -> str:
    """Set every oci://<bucket>@<ns> namespace to the mapping's value for that
    bucket. The mapping is authoritative; source/Opus namespaces are ignored.
    Unknown buckets are left unchanged (no guessing)."""
    if not code or "oci://" not in code:
        return code
    try:
        from context_tools import _BUCKET_NS_INDEX, load_bucket_mapping
        if not _BUCKET_NS_INDEX:
            load_bucket_mapping()  # populates _BUCKET_NS_INDEX from the JSON
            from context_tools import _BUCKET_NS_INDEX  # re-import populated dict
    except Exception as e:
        # The mapping is authoritative for oci:// namespaces. If it can't load,
        # do NOT silently pass code through — that lets wrong namespaces survive
        # while the run still reports PASS. Fail loud and stop.
        tprint(f"  [namespace] FATAL: bucket→namespace mapping failed to load ({e!r}); "
               f"cannot guarantee oci:// namespaces — aborting to avoid wrong-namespace writes.")
        raise RuntimeError(
            "bucket→namespace mapping unavailable; refusing to proceed (would risk "
            "wrong-namespace writes). Check config/oci_bucket_tenancy_mapping.json."
        ) from e
    if not _BUCKET_NS_INDEX:
        tprint("  [namespace] FATAL: bucket→namespace mapping loaded but is EMPTY; "
               "cannot guarantee oci:// namespaces — aborting to avoid wrong-namespace writes.")
        raise RuntimeError(
            "bucket→namespace mapping is empty; refusing to proceed (would risk "
            "wrong-namespace writes). Check config/oci_bucket_tenancy_mapping.json."
        )
    def _sub(m):
        bucket, ns = m.group(1), m.group(2)
        correct = _BUCKET_NS_INDEX.get(bucket)
        if correct and correct != ns:
            return f"oci://{bucket}@{correct}"
        return m.group(0)
    return _OCI_NS_RE.sub(_sub, code)


# ── notebook.run timeout fix ─────────────────────────────────────────

# AIDP's notebook service REJECTS a notebook.run timeoutSeconds of 0 (or null)
# with: 400 InvalidParameter "timeoutSeconds is null or empty". Databricks used
# `0` to mean "no timeout", so migrated calls like
#   oidlUtils.notebook.run("/path", 0, Map(...))   (Scala)
#   oidlUtils.notebook.run("/path", 0, {...})       (Python, positional)
#   oidlUtils.notebook.run("/path", timeout=0, ...)  (Python, keyword)
# fail at execution. Rewrite a literal 0 timeout to a large positive value.
# (AIDP rejects a 0/null notebook.run timeout, so a literal 0 must be rewritten.)
_NB_RUN_TIMEOUT_DEFAULT = 3600  # seconds; AIDP needs a positive value (3600 = 1h)
# 2nd positional arg: notebook.run(<first-arg>, 0 <,|)>  — first arg may be a
# quoted path or a simple token/expression (no comma/paren inside).
_NB_RUN_TIMEOUT_POS_RE = re.compile(
    r'(\.notebook\.run\s*\(\s*(?:"[^"]*"|\'[^\']*\'|[^,()]+?)\s*,\s*)0(\s*[,)])'
)
# keyword form: notebook.run(..., timeout=0 ...) / timeout = 0
_NB_RUN_TIMEOUT_KW_RE = re.compile(
    r'(\.notebook\.run\s*\([^)]*?\btimeout\s*=\s*)0\b'
)


def _fix_notebook_run_timeout(source: str) -> str:
    """Rewrite notebook.run timeout 0 → positive (AIDP rejects 0/null)."""
    src = _NB_RUN_TIMEOUT_POS_RE.sub(rf'\g<1>{_NB_RUN_TIMEOUT_DEFAULT}\g<2>', source)
    src = _NB_RUN_TIMEOUT_KW_RE.sub(rf'\g<1>{_NB_RUN_TIMEOUT_DEFAULT}', src)
    return src


# ── notebook.run INLINE support (treat like %run) ────────────────────
# A (dbutils|oidlUtils).notebook.run(path, timeout, Map(...)) call embedded in a
# Scala/Python cell. To validate it like %run, we inline the child (execute+fix
# its cells in the parent kernel and save the fixed child), capture the child's
# notebook.exit value into a var, and substitute the call → that var for
# execution (the SAVED cell keeps notebook.run). On AIDP, notebook.exit throws
# (the value is not carried in the exception), but a Scala `var` persists across
# cells, so capture-by-assign works.
_NB_RUN_CALL_RE = re.compile(r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(')


def _find_notebook_run_calls(src: str) -> list:
    """Find (dbutils|oidlUtils).notebook.run(...) calls via balanced-paren scan.

    Returns a list of dicts: {"full": <call text>, "path": <first-arg path or None>}.
    String-aware so parens inside string literals don't break matching.
    """
    out = []
    for m in _NB_RUN_CALL_RE.finditer(src):
        i = m.end() - 1  # index of '('
        depth = 0
        j = i
        instr = None
        while j < len(src):
            c = src[j]
            if instr:
                if c == instr and src[j - 1] != "\\":
                    instr = None
            elif c in ('"', "'"):
                instr = c
            elif c == '(':
                depth += 1
            elif c == ')':
                depth -= 1
                if depth == 0:
                    break
            j += 1
        if depth != 0:
            continue  # unbalanced — skip (don't mangle)
        full = src[m.start():j + 1]
        inner = src[i + 1:j]
        pm = re.match(r'\s*(["\'])(.*?)\1', inner)
        out.append({"full": full, "path": pm.group(2) if pm else None, "inner": inner})
    return out


def _parse_run_map_args(full_call: str) -> list:
    """Extract (key, value_expr) pairs from a notebook.run Map("k"->expr, ...)
    third argument. Scala Map(...) or Python {...} forms. Value expr is the raw
    in-scope expression (e.g. prevDayDateStr) — used to set the child's params."""
    pairs = []
    # Scala: "k" -> expr   |   Python: "k": expr
    for k, v in re.findall(r'["\']([^"\']+)["\']\s*(?:->|:)\s*([^,)}]+)', full_call):
        v = v.strip()
        if v:
            pairs.append((k, v))
    return pairs


def _resolve_nbrun_child_path(raw_path: str, notebook_path: str,
                               dep_path_map: Dict[str, str]) -> str:
    """Resolve a notebook.run raw target path to its migrated absolute location.

    Extracts the path resolution logic from the %scala notebook.run inline block
    so both the scala and python inline blocks use identical resolution rules.

    Args:
      raw_path: path as it appears in the source (may be relative like "./child",
        may or may not have .ipynb suffix)
      notebook_path: absolute path of the current (parent) notebook — used for
        resolving relative paths
      dep_path_map: {original_path: migrated_path} lookup populated by
        ensure_migrated during dep discovery

    Returns: absolute /Workspace/... path to the migrated child, spaces
    replaced with underscores (AIDP convention).
    """
    _rawp = raw_path
    if not _rawp.endswith(".ipynb"):
        _rawp += ".ipynb"
    # Fix 7s: DBX bare-absolute prefixes (Users/, Repos/, Shared/) are shorthand
    # for `/Workspace/<raw>`, NOT relative. Without this the join-with-dirname
    # below produces `<parent_dir>/Users/foo/bar`. Note: bare `Workspace/foo` is
    # NOT in _DBX_ABS_PREFIXES (PR-34, 2026-07-27) — it's treated as caller-
    # relative to match vanilla DBX %run semantics for slash-less paths.
    if not _rawp.startswith("/") and any(
            _rawp.startswith(p) for p in _DBX_ABS_PREFIXES):
        _rawp = "/Workspace/" + _rawp
    if not _rawp.startswith("/"):
        _rawp = os.path.normpath(os.path.join(os.path.dirname(notebook_path), _rawp))
    _child = None
    if dep_path_map:
        _vars = {_rawp, _rawp.replace(" ", "_"), _rawp.replace("_", " ")}
        for _o, _mig in dep_path_map.items():
            if _mig and any(_o == v or v.endswith("/" + _o) or _o.endswith("/" + v.lstrip("/")) for v in _vars):
                _child = _mig
                break
    if not _child:
        if MIGRATED_BASE and _rawp.startswith(MIGRATED_BASE):
            _child = _rawp
        else:
            _nn = normalize_nb_path(_rawp)
            if not _nn.endswith(".ipynb"):
                _nn += ".ipynb"
            _child = f"{MIGRATED_BASE}/{_nn}"
    if not _child.startswith("/"):
        _child = f"/Workspace/{_child}"
    return _child.replace(" ", "_")


# notebook.exit(...) — balanced-paren, for the EXEC-only capture rewrite.
_NB_EXIT_CALL_RE = re.compile(r'(?:dbutils|oidlUtils)\.notebook\.exit\s*\(')


def _rewrite_exit_to_capture(cell_src: str, conf_key: str) -> str:
    """EXEC-ONLY: rewrite a child cell's notebook.exit(X) → publish X to
    spark.conf[conf_key] (cross-language safe) instead of throwing, so the
    inlined parent can read the child's return value. Language-aware. The SAVED
    child keeps notebook.exit — this rewrite is applied only to the exec copy."""
    m = _NB_EXIT_CALL_RE.search(cell_src)
    if not m:
        return cell_src
    i = m.end() - 1
    depth = 0
    j = i
    instr = None
    while j < len(cell_src):
        c = cell_src[j]
        if instr:
            if c == instr and cell_src[j - 1] != "\\":
                instr = None
        elif c in ('"', "'"):
            instr = c
        elif c == '(':
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                break
        j += 1
    if depth != 0:
        return cell_src
    inner = cell_src[i + 1:j]
    head = cell_src.lstrip()[:6].lower()
    if head.startswith("%scala"):
        repl = f'spark.conf.set("{conf_key}", String.valueOf({inner}))'
    elif head.startswith("%sql"):
        return cell_src  # SQL notebooks don't use notebook.exit this way
    else:
        repl = f'spark.conf.set("{conf_key}", str({inner}))'
    return cell_src[:m.start()] + repl + cell_src[j + 1:]


# ── Validation-only param injection (EXEC-only, never saved) ─────────
#
# A %scala cell uses the NATIVE oidlUtils.parameters, which has NO workflow
# parameter context in an interactive migration run (verified on-cluster:
# Scala getParameter returns the default). Python and Scala do NOT share local
# variables, so the Python param shim can't reach Scala. The only working
# cross-language channel is spark.conf. For VALIDATION ONLY, we publish each
# --param into spark.conf (see write_mp_code) and rewrite Scala
# oidlUtils.parameters.getParameter(...) reads to spark.conf.get(...) at
# EXECUTION TIME. The persisted cell is UNCHANGED — it keeps
# oidlUtils.parameters.getParameter, which is correct in a real AIDP workflow
# (the workflow supplies the parameter to native oidlUtils). This rewrite is
# NEVER saved. It deliberately does NOT touch dbutils.widgets.get — that must
# still fail → be migrated to oidlUtils by the fix loop (and saved).
_SCALA_PARAM_GETPARAM_RE = re.compile(
    r'oidlUtils\.parameters\.getParameter\(\s*"([^"]+)"\s*(?:,\s*([^)]*?))?\s*\)'
)


def _scala_param_exec_rewrite(code: str) -> str:
    """EXEC-ONLY: Scala oidlUtils.parameters.getParameter("X"[, d]) →
    spark.conf.get("spark.aidp.param.X", d). Validation convenience; never saved."""
    if not code.lstrip().startswith("%scala"):
        return code
    def _sub(m):
        name = m.group(1)
        default = (m.group(2) or "").strip() or '""'
        return f'spark.conf.get("spark.aidp.param.{name}", {default})'
    return _SCALA_PARAM_GETPARAM_RE.sub(_sub, code)


# ── DBFS-prefix path-replace idempotency fix ─────────────────────────

def _fix_path_replace_idempotency(source: str) -> str:
    """Fix non-idempotent / API-misuse path-prefix substitutions.

    Opus occasionally emits two broken patterns when translating /dbfs/ or
    dbfs:/ paths to /Volumes/...:

      Pattern A (non-idempotent):
        path = path.replace('/dbfs/', '/Volumes/default/default/dbfs/')
        - .replace() runs on EVERY occurrence; if `path` is already translated
          (e.g. via translate_path() upstream, or fed through a loop), the
          prefix appears mid-string and gets replaced again, producing
          /Volumes/.../Volumes/.../dbfs/...

      Pattern B (API misuse):
        path = path.startswith('/dbfs/', '/Volumes/default/default/dbfs/')
        - .startswith()'s second arg is the integer `start` index. Passing a
          string raises TypeError at runtime. And .startswith() returns bool,
          not str, so even if it succeeded `path` would become True/False.

    Both forms are rewritten to the idempotent guarded form:
      if path.startswith('/dbfs/'):
          path = '/Volumes/default/default/dbfs/' + path[len('/dbfs/'):]
    """
    def _sub(m):
        indent = m.group(1)
        lhs    = m.group(2)
        old_q  = m.group(4)
        old    = m.group(5)
        new_q  = m.group(6)
        new    = m.group(7)
        return (
            f"{indent}# Oracle tool modification: idempotent path-prefix substitution\n"
            f"{indent}if {lhs}.startswith({old_q}{old}{old_q}):\n"
            f"{indent}    {lhs} = {new_q}{new}{new_q} + {lhs}[len({old_q}{old}{old_q}):]"
        )

    # `<lhs> = <lhs>.(replace|startswith)("<old_prefix>", "<new_prefix>")`
    # where <old_prefix> looks like /dbfs/, dbfs:/, /mnt/<x>, etc., and
    # <new_prefix> looks like /Volumes/... (the AIDP volume mount).
    # LHS is captured via \w[\w.]* and backref-matched to ensure the call is
    # on the same variable being assigned.
    pat = re.compile(
        r"^([ \t]*)(\w[\w.]*)\s*=\s*\2"
        r"\.(replace|startswith)\s*\("
        r"\s*(['\"])(/?(?:dbfs[:/]|mnt/)[^'\"]*)\4"
        r"\s*,\s*"
        r"(['\"])(/Volumes/[^'\"]+)\6"
        r"\s*\)",
        re.MULTILINE,
    )
    return pat.sub(_sub, source)


# ── Table-read → path-read regression detector ───────────────────────

# Pattern to detect data-reading APIs that MUST stay as table reads:
#   spark.read.table("X") / df.read.table("X")
#   spark.table("X") / df.table("X")
# (The lookbehind allows the call to be on any object — spark, df, sql_ctx, etc.)
_TABLE_READ_RE = re.compile(
    r"\.(?:read\s*\.\s*table|table)\s*\(\s*[\"']",
    re.IGNORECASE,
)

# Pattern to detect path-based reads that Opus uses to "rescue" table reads:
#   spark.read.parquet("...") / .format("...").load(...) / .read.load("...")
_PATH_READ_RE = re.compile(
    r"\.read\s*\.\s*(?:parquet|format|load|csv|json|orc|text)\s*\(",
    re.IGNORECASE,
)


# ─── Fix 7o (2026-07-26): surgical slack-execution neutralisation ────────
#
# The prior "convert whole cell to raw if ANY slack marker matches" rule
# discarded valid, load-bearing code alongside the slack fragments — including
# imports (`from HelperFunctions.constants import *`) and function definitions.
# That was the root cause of the Navi AutoFL APP_SOURCE_NAME cascade.
#
# This helper does line-level surgery instead: keeps imports + def/class
# bodies verbatim, comments out ONLY module-scope lines that actually hit the
# slack network. Object construction (`slack_client = WebClient(token=…)`) is
# safe (no network) and preserved.
#
# The patterns below capture the *actual* network-hitting calls we've seen
# in customer code:
#   - `<client>.chat_postMessage(…)`, `chat_postmessage(…)`  — slack_sdk Web API
#   - `<client>.api_call(…)`, `.post_message(…)`             — slack_sdk aliases
#   - `<webhook>.send(…)`, `WebhookClient(…).send(…)`         — slack_sdk webhook
#   - `hooks.slack.com` in a URL — a raw-HTTP webhook post
#   - `send_slack(…)`, `slack_alert(…)` — customer-defined wrapper CALLS
#     (not function DEFINITIONS — those live inside `def send_slack(...):`
#     bodies and are indented, so the "module-scope only" filter naturally
#     excludes them). The detector below matches the call-site literal.
# Fix 7o (Ahmed PR-34 review, 2026-07-27): split slack-execution matching into
# two tiers to eliminate false positives on non-slack `.send(` / `.api_call(`
# calls (Kafka producer.send, requests session.send, socket.send, smtp.send,
# multiprocessing.Connection.send). See _has_slack_evidence() below.
#
# TIER 1 — unambiguously Slack, safe to match anywhere:
#   .chat_postMessage(...)   — slack_sdk WebClient method (exclusive name)
#   hooks.slack.com          — Slack's incoming-webhook URL host
#   WebhookClient(...).send  — chained on slack_sdk's WebhookClient literal
#   send_slack(...)          — customer helper (literal name)
#   slack_alert(...)         — customer helper (literal name)
_SLACK_TIER1_RE = re.compile(
    r"""
    \.chat_postMessage\s*\(
    |\.chat_postmessage\s*\(
    |hooks\.slack\.com
    |WebhookClient\s*\([^)]*\)\s*\.send
    |\bsend_slack\s*\(
    |\bslack_alert\s*\(
    # Fix 7o''' (2026-07-28): compound verb+slack function names — customer
    # helpers named `send_data_to_slack`, `post_to_slack`, `notify_slack_channel`,
    # `slack_notify`, `slack_send`, etc. The original `\bsend_slack\s*\(` required
    # the literal prefix `send_slack` and missed Navi's `send_data_to_slack` (root
    # cause: `_data_to_` between `send` and `slack`). Two shapes added:
    #   (a) verb + optional-any-chars + `slack` + optional-any-chars + `(`
    #   (b) `slack_` + verb + `(`
    # Definitions (`def send_data_to_slack(...)`) are not matched — scope-tracker
    # in _neutralize_slack_execution skips lines inside def/class blocks.
    |\b(?:send|post|push|publish|notify|alert|deliver|dispatch|broadcast|message|msg|write|ping|report|chat)\w*slack\w*\s*\(
    |\bslack_(?:send|post|push|publish|notify|alert|deliver|dispatch|broadcast|notification|message|msg|write|ping|report|chat|call|api)\s*\(
    """,
    re.VERBOSE,
)

# TIER 2 — ambiguous (`.send(`, `.api_call(`, `.post_message(`) — these are
# common method names outside Slack (Kafka producer.send, requests
# session.send, sockets, SMTP, multiprocessing). Only apply INSIDE cells that
# already have unambiguous Slack evidence (see _has_slack_evidence).
_SLACK_TIER2_RE = re.compile(
    r"""
    \.api_call\s*\(
    |\.post_message\s*\(
    |\.send\s*\(
    """,
    re.VERBOSE,
)

# Cell-level Slack-evidence markers. Case-insensitive substring match on the
# active (comment-stripped) source, plus a case-sensitive Slack-ID regex.
# If none of these fire, the cell is NOT doing Slack work — don't run tier-2
# patterns on it (a Kafka pipeline cell must never be silently commented out).
_SLACK_EVIDENCE_MARKERS = (
    "slack_sdk", "hooks.slack.com", "webclient", "webhookclient",
    "slackclient", "chat_postmessage", "send_slack", "slack_alert",
)
# Slack channel IDs shape: `C` + 8-10 upper alphanumerics (real Slack channel
# IDs are 9-11 chars total). Restricted to the `channel=` context so we don't
# false-positive on marketing/analytics uppercase constants like `"CAMPAIGNS"`
# or `"COFFEE_ORDER"`. Additional digit-count check in `_has_slack_evidence`
# rejects all-letter identifiers (real Slack IDs contain digits).
_SLACK_ID_RE = re.compile(r'channel\s*=\s*["\']C[A-Z0-9]{8,10}["\']|@U[A-Z0-9]{8,10}')
# Match `# comment` at end of a code line — used to strip inline comments
# from the active-source view in `_has_slack_evidence`. `#` inside string
# literals is not a comment, but we take a conservative shortcut: only
# strip when the `#` is preceded by an even number of unescaped quotes
# (i.e. NOT currently inside a string). Handled inline in the loop below.


def _has_slack_evidence(source: str) -> bool:
    """Return True if the cell has any signal it's actually doing Slack work.

    Strips BOTH whole-line comments AND trailing inline comments before the
    substring test — otherwise a code line like
        `producer.send(topic, msg)  # replaced slack_sdk with SNS`
    would keep the substring `slack_sdk` in the active view and wrongly
    trigger tier-2 comment-out of a Kafka call (Ahmed PR-34 review Defect 1).

    Slack channel IDs additionally must contain at least 2 digits — real IDs
    like `C0123456789` do; customer marketing constants like `"CAMPAIGNS"` /
    `"CATEGORY1"` don't (Ahmed PR-34 review Defect 2).
    """
    if not source:
        return False
    # Strip whole-line comments first (via _active_lines), then trailing
    # inline `# ...` comments per line. Quote-awareness is intentionally
    # crude — false-negatives here are safe (they only downgrade tier-2 →
    # tier-1); false-positives (what we're eliminating) are the bug.
    stripped_lines = []
    for line in _active_lines(source).splitlines():
        h = line.find('#')
        while h != -1:
            before = line[:h]
            # crude quote-count: even ⇒ `#` is outside a string ⇒ start of comment
            if before.count("'") % 2 == 0 and before.count('"') % 2 == 0:
                line = before.rstrip()
                break
            h = line.find('#', h + 1)
        stripped_lines.append(line)
    active = "\n".join(stripped_lines).lower()
    if any(m in active for m in _SLACK_EVIDENCE_MARKERS):
        return True
    # Slack-ID heuristic — require ≥2 digits in the candidate to weed out
    # pure-letter uppercase identifiers.
    for m in _SLACK_ID_RE.finditer(source):
        matched_txt = m.group(0)
        # Extract just the ID portion for the digit count. The regex matches
        # either `channel="C..."` or `@U...` — grab the trailing token.
        digits = sum(1 for c in matched_txt if c.isdigit())
        if digits >= 2:
            return True
    return False


# Fix 7o'' (Ahmed PR-34 review Defect 3): tier-2 receiver-proximity check.
# A cell with mixed content — `from slack_sdk import WebClient` at the top
# AND `producer = KafkaProducer(...); producer.send(topic, msg)` at module
# scope — passes `_has_slack_evidence` (slack import triggers evidence) but
# the Kafka `.send(` must NOT be commented. Solution: only comment tier-2
# matches when the receiver of the `.send(` / `.api_call(` etc. is either
# (a) bound to a slack-client constructor in this cell, or
# (b) has a name that hints at slack (`slack_client`, `webhook`, etc.).
_SLACK_CLIENT_BINDING_RE = re.compile(
    r'^\s*([A-Za-z_]\w*)\s*=\s*(?:WebClient|WebhookClient|SlackClient|Slack)\s*\(',
    re.MULTILINE,
)
_SLACK_RECEIVER_HINT_RE = re.compile(r'(slack|webhook|hook)', re.IGNORECASE)


def _get_receiver_before(line: str, dot_or_match_start: int) -> Optional[str]:
    """Given a line like `producer.send(topic, msg)` and the offset of the
    matching `.send`'s `.`, return the identifier immediately before it
    (`producer`). Returns None if no identifier precedes the dot."""
    j = dot_or_match_start - 1
    while j >= 0 and (line[j].isalnum() or line[j] == '_'):
        j -= 1
    return line[j + 1:dot_or_match_start] if (j + 1) < dot_or_match_start else None


def _neutralize_slack_execution(source: str, include_generic: bool = False) -> Tuple[str, int]:
    """Comment out MODULE-SCOPE slack API CALLS (single- OR multi-line); keep
    imports + def/class + everything else.

    Args:
      source: cell source text.
      include_generic: when True, also match the ambiguous tier-2 patterns
        (`.send(`, `.api_call(`, `.post_message(`). Callers should set this
        to `_has_slack_evidence(source)` — see the AutoFL 2026-07-26 fallout
        where Kafka `producer.send(topic, msg)` would have been silently
        commented out if tier-2 fired ungated.

    Returns (modified_source, num_lines_commented). If 0 lines commented, the
    source is unchanged (still fine to pass through the migration pipeline).

    Multi-line handling (Ahmed Blocker 2 on `010adf65`): when a match line is
    the header of a multi-line call, the balanced-paren span is commented as
    a group. Otherwise a `client.chat_postMessage(\\n    channel="C...",\\n    text=msg)`
    would end up with only the header commented and the args dangling on the
    next line — SyntaxError for the whole cell.

    Scope-tracking rule: a line is MODULE-SCOPE if it is NOT inside a
    `def`, `async def`, or `class` block. Block boundaries tracked by
    indentation. Imports (`from …`, `import …`) NEVER commented — imports
    are inherently safe (they never fire network I/O by themselves). This
    preserves e.g. `from HelperFunctions.constants import *` in a cell that
    also does `from slack_sdk import WebClient` (the AutoFL APP_SOURCE_NAME
    cascade root cause).
    """
    if not source:
        return source, 0

    _trailing_newline = source.endswith('\n')
    lines = source.splitlines()
    output: List[str] = []
    inside_block = False
    block_indent = -1
    commented_lines = 0
    i = 0
    annotation = "  # Oracle tool modification: slack execution neutralised (import/def preserved)"

    # Pre-compute the set of variable names bound to a Slack-client constructor
    # in THIS cell — used by the tier-2 receiver-proximity check below.
    _slack_client_names = {m.group(1) for m in _SLACK_CLIENT_BINDING_RE.finditer(source)}

    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        indent = len(line) - len(line.lstrip())

        if not stripped:
            output.append(line)
            i += 1
            continue

        # Track block boundaries by indentation.
        if inside_block and indent <= block_indent:
            inside_block = False
            block_indent = -1
        if not inside_block and re.match(r'^\s*(async\s+def|def|class)\s+\w', line):
            inside_block = True
            block_indent = indent
            output.append(line)
            i += 1
            continue

        # Never touch import lines even at module scope.
        if re.match(r'^\s*(from|import)\s+', line):
            output.append(line)
            i += 1
            continue

        # Never re-comment an already-commented line — accumulating `# # ...`
        # prefixes on every migration pass is a well-known regression pattern.
        if stripped.startswith('#'):
            output.append(line)
            i += 1
            continue

        # Match strategy: try TIER 1 unconditionally; try TIER 2 only if the
        # caller says the cell has Slack evidence AND the receiver looks
        # slack-related (see receiver-proximity block below).
        match = _SLACK_TIER1_RE.search(line) if not inside_block else None
        matched_tier = 1 if match else None
        if match is None and include_generic and not inside_block:
            match = _SLACK_TIER2_RE.search(line)
            matched_tier = 2 if match else None

        if match is None:
            output.append(line)
            i += 1
            continue

        # Fix 7o'' (Ahmed PR-34 review Defect 3): for tier-2 matches, verify
        # the receiver identifier (the token before the `.`) is either bound
        # to a slack-client constructor in this cell OR has a slack-hint name
        # (contains "slack" / "webhook" / "hook", case-insensitive). Blocks
        # the mixed-cell case: slack import + Kafka producer.send in same
        # cell — tier-2 would otherwise silently comment the Kafka call.
        if matched_tier == 2:
            receiver = _get_receiver_before(line, match.start())
            _receiver_looks_slack = bool(
                receiver
                and (
                    receiver in _slack_client_names
                    or _SLACK_RECEIVER_HINT_RE.search(receiver)
                )
            )
            if not _receiver_looks_slack:
                output.append(line)
                i += 1
                continue

        # Determine the paren the match opens (if any) — used to detect and
        # comment multi-line spans.
        # - patterns ending in `(` (e.g. `.chat_postMessage(`) — paren is at
        #   match.end() - 1
        # - `hooks.slack.com` — no paren; single-line comment
        # - `WebhookClient(…).send` — paren is the FIRST `(` after match.end()
        matched_txt = line[match.start():match.end()]
        paren_pos_on_line = -1
        if matched_txt.endswith('('):
            paren_pos_on_line = match.end() - 1
        elif '.send' in matched_txt:
            # Balanced scan should start at the paren of the outer .send( call
            p = line.find('(', match.end())
            if p >= 0:
                paren_pos_on_line = p
        # If no paren (URL literal), just comment this line.
        if paren_pos_on_line == -1:
            output.append((' ' * indent) + '# ' + line.lstrip() + annotation)
            commented_lines += 1
            i += 1
            continue

        # Multi-line balanced-paren scan. Build the "remaining" source starting
        # at this line so char offsets on the line correspond 1:1 within
        # `remaining_src` up to the first '\n'.
        remaining_src = '\n'.join(lines[i:])
        close_pos = _match_close_paren(remaining_src, paren_pos_on_line)
        if close_pos == -1:
            # Unbalanced (broken source); leave unchanged rather than mangle.
            output.append(line)
            i += 1
            continue
        # Map close_pos back to a line index within `lines`.
        end_line_offset = remaining_src[:close_pos + 1].count('\n')
        end_line_idx = i + end_line_offset

        # Comment lines i..end_line_idx inclusive. Annotate only the first
        # commented line so tracebacks remain readable.
        for j in range(i, end_line_idx + 1):
            target = lines[j]
            t_stripped = target.lstrip()
            t_indent = ' ' * (len(target) - len(t_stripped))
            if j == i:
                output.append(t_indent + '# ' + t_stripped + annotation)
            else:
                output.append(t_indent + '# ' + t_stripped)
        commented_lines += (end_line_idx - i + 1)
        i = end_line_idx + 1

    result = '\n'.join(output)
    if _trailing_newline and not result.endswith('\n'):
        result += '\n'
    return result, commented_lines


def _active_lines(src: str) -> str:
    """Strip `#`-prefixed comment lines so the detector only sees executable code.
    Triple-quoted strings are rare in cell-migration context; tolerable false
    positives are preferable to complex tokenizer logic for a soft warning.

    USE THIS FOR ALL SUBSTRING-BASED CELL CLASSIFIERS. A common bug pattern
    is `any(marker in source.lower() for marker in MARKERS)` — this false-
    positives on comments (e.g. a comment mentioning "slack" or an error
    class name flips a routing decision). Always run the source through
    `_active_lines()` first when the classifier decides a cell's FATE
    (preserve as raw, replace with pass, skip Opus, etc.).

    Known call sites (all correct):
      - _has_write_op (line ~1819)
      - _has_databricks_markers (line ~3529)
      - Job-trigger quick-bail (line ~4566)
      - _CORRUPTION_MARKERS detector for child cells (line ~5840)
      - Slack/notification classifier (line ~6842)

    Any new classifier should follow the same pattern.
    """
    return "\n".join(
        ln for ln in (src or "").splitlines()
        if not ln.lstrip().startswith("#")
    )


# Substrings that indicate the cell needs an AI migration pass. If NONE of
# these appear in the active (uncommented) source, the cell can be tried on
# the cluster as-is (modulo deterministic transforms) and only migrated if
# execution fails. This eliminates over-migration on pure-PySpark/Python cells.
#
# Lowercased for case-insensitive matching. Conservative — false positives just
# fall back to the existing Opus migration path (no harm); false negatives are
# caught by the execute+verify+fix loop's call_fix on the actual failure.
_DATABRICKS_MARKERS = (
    # Databricks-specific notebook control (must rename to oidlUtils.*)
    "dbutils.notebook.",
    "dbutils.fs.",
    "dbutils.widgets.",
    "dbutils.secrets.",
    "dbutils.library.",
    "dbutils.credentials.",
    # Magic commands handled by separate pipelines / require rewrite
    "%run",
    "%pip",
    "%sh",
    # Databricks-only Spark configs
    "spark.databricks.",
    # AWS SDKs not available on AIDP
    "boto3.",
    " boto3 ",
    "import boto3",
    # AWS Glue references
    "glue.client", "glue_client", "get_glue_table",
    # Object-storage URI schemes
    "s3://", "s3a://", "s3n://",
    # DBFS / mount paths
    "/dbfs/", "dbfs:/", "/mnt/",
    # Databricks-specific imports
    "from pyspark.dbutils",
    "from aidp_dbutils",
    "from databricks.",
    "import databricks",
    # Display / HTML helpers (work via aidp_compat at runtime, but the saved
    # notebook needs the explicit import — easier to let Opus add it)
    "displayhtml(",
    # Notebook-level helpers that need rename
    "notebook.exit(",
    "notebook.run(",
    "notebook.getcontext(",
    # Customer location-extraction patterns (per AIDP body-swap rule)
    "describe formatted",
    "describe extended",
    # DESCRIBE DETAIL is Delta-only; AIDP fails for non-Delta tables.
    # Must NOT be passed through AS_IS — Opus needs to rewrite to DESCRIBE EXTENDED
    # plus the matching downstream `.collect()[0][...]` access pattern.
    "describe detail",
)


# Regex-based proactive-migration triggers. Substring markers above are fast but
# cannot express context ("only at start of a string literal"). Regexes here handle
# patterns where mere substring presence would over-match (e.g. `/tmp/` inside a URL).
# Each pattern here CAUSES the cell to be sent to Opus for migration under
# CELL_MIGRATE_PROMPT — same as any Databricks marker.
_PROACTIVE_MIGRATION_REGEXES = (
    # /tmp/ filesystem-path LITERAL (writes and reads both need _AIDP_TMP_DIR rewrite
    # per the "/tmp/ WRITE PATHS ON AIDP" rule in CELL_MIGRATE_PROMPT).
    # Matches:  '/tmp/...  "/tmp/...  '/tmp'  "/tmp"  f'/tmp/...  f"/tmp/..."
    # Does NOT match: URLs like 'http://x/tmp/', comments (already stripped),
    # or mid-string /tmp/. Anchored on quote char immediately followed by /tmp
    # then a path-sep or closing-quote.
    re.compile(r"""['"]/tmp[/'"]"""),
)


def _has_databricks_markers(source: str) -> bool:
    """Quick check: does the active source contain any pattern that indicates
    an explicit AIDP migration is required? Used to gate the first-try-as-is
    optimization — if no markers are found, the cell is tried on the cluster
    without an upfront Opus call. Comments are stripped first."""
    if not source:
        return False
    active = _active_lines(source)
    if any(m in active.lower() for m in _DATABRICKS_MARKERS):
        return True
    # Regex-based triggers (case-preserving; regex handles case itself if needed).
    if any(rx.search(active) for rx in _PROACTIVE_MIGRATION_REGEXES):
        return True
    return False


# Significant operations a genuine fix MUST preserve. A "fix" that DROPS one of
# these and leaves the cell a pure no-op (print/pass/log) is MASKING — it turns a
# FAILING cell into a false PASS (observed: entity_decrypt createTable replaced with
# a print). The FIX_PROMPT already forbids stubbing/removing code, but that was not
# always obeyed, so enforce it deterministically.
_SIGNIFICANT_OP_RE = re.compile(
    r'\bsaveAsTable\b|\binsertInto\b|\bcreateTable\w*\s*\(|\.write\b|\bwriteTo\b|'
    r'createOrReplaceTempView|createGlobalTempView|registerTempTable|'
    r'\bspark\.udf\.register\b|DPUdfRegistrar|\bentity_decrypt\b|'
    r'CREATE\s+(?:OR\s+REPLACE\s+)?(?:GLOBAL\s+)?(?:TEMP(?:ORARY)?\s+)?(?:TABLE|VIEW)|'
    r'\bMERGE\s+INTO\b|\bINSERT\s+(?:INTO|OVERWRITE)\b',
    re.IGNORECASE)
# An "active" line that does NOTHING meaningful (so a cell made only of these,
# after the operation was dropped, is a neutered no-op).
_NOOP_ACTIVE_LINE_RE = re.compile(
    r'^\s*(?:print\s*\(|display\s*\(|pass\b|return\b|logger?\s*\.|log\s*\.|'
    r'[A-Za-z_][\w.]*\s*=\s*None\b|%[a-z]+)')


def _reject_neutered_fix(orig_source: str, pre_fix: str, fixed: str,
                         log_fn=None, label: str = "") -> str:
    """Reject a masking 'fix' that disabled the cell's significant operation.

    If the ORIGINAL cell performed a significant operation (write / DDL / temp-view /
    UDF registration / entity_decrypt) but the FIXED cell dropped it and is now a pure
    no-op (only print/pass/log), the fix is masking a real failure. Revert to `pre_fix`
    so the operation is preserved and the cell FAILS HONESTLY (surfaces as a real error
    / DATA_UNAVAIL) instead of a false PASS, and the real code is not removed from the
    saved notebook. No-op when the operation is still present (e.g. a legitimately
    redirected saveAsTable) or when the fixed cell still does real work.
    """
    if not orig_source or not fixed:
        return fixed
    if not _SIGNIFICANT_OP_RE.search(_active_lines(orig_source)):
        return fixed  # nothing significant to protect
    if _SIGNIFICANT_OP_RE.search(_active_lines(fixed)):
        return fixed  # operation still present — genuine fix, not masking
    active = [ln for ln in _active_lines(fixed).splitlines() if ln.strip()]
    if all(_NOOP_ACTIVE_LINE_RE.match(ln) for ln in active):
        if log_fn:
            log_fn(f"{label}REJECTED masking fix: the failing operation was disabled and the cell "
                   f"reduced to a no-op — reverting to preserve the real operation (cell will fail "
                   f"honestly, not falsely PASS). If it truly cannot run, emit make_note + DATA_UNAVAIL.")
        return pre_fix
    return fixed


def _detect_table_to_path_regression(original: str, migrated: str) -> str:
    """Soft-warning detector: when active code drops a `spark.read.table(...)` /
    `spark.table(...)` call AND adds a `spark.read.parquet/format/load/...`
    that wasn't in the original, prepend a REGRESSION_DETECTED comment to the
    migrated source so the regression is visible in the saved notebook and the
    migration report.

    Never auto-reverts (avoids ripping out other legitimate migrations baked
    into the same cell). Skips %scala / %sql cells — Python heuristic only.

    Returns the (possibly annotated) migrated source.
    """
    if not original or not migrated:
        return migrated
    head = migrated.lstrip()
    if head.startswith("%scala") or head.startswith("%sql"):
        return migrated

    orig_active = _active_lines(original)
    mig_active  = _active_lines(migrated)

    n_orig_table = len(_TABLE_READ_RE.findall(orig_active))
    n_mig_table  = len(_TABLE_READ_RE.findall(mig_active))
    n_orig_path  = len(_PATH_READ_RE.findall(orig_active))
    n_mig_path   = len(_PATH_READ_RE.findall(mig_active))

    if (n_orig_table > 0
            and n_mig_table < n_orig_table
            and n_mig_path > n_orig_path):
        warning = (
            "# Oracle tool modification: REGRESSION_DETECTED — table→path "
            "conversion. spark.read.table() / spark.table() must NOT be "
            "rewritten as spark.read.parquet/format/load. Review this cell "
            "and restore the original table read.\n"
        )
        return warning + migrated
    return migrated


# ── Path-returning-call → catalog-identifier regression detector ─────

# Matches `<var_name>_path / _location / _uri / _s3_location = <rhs>` assignments
# at the top of a line (after stripping comments). We only care about variables
# whose names declare an intent to hold a path/location string — downstream
# code that uses these as filesystem paths is what breaks when Opus replaces
# the RHS with a hardcoded catalog identifier.
_LOC_VAR_ASSIGN_RE = re.compile(
    r"^\s*([A-Za-z_]\w*_(?:path|location|uri|s3_location))\s*=\s*(.+?)\s*$",
    re.MULTILINE,
)

# A 2- or 3-part dotted catalog identifier: `db.table` or `catalog.db.table`.
# No slashes, no colons — that's the tell that it's NOT a path string.
_CATALOG_IDENT_RE = re.compile(
    r"^[A-Za-z_]\w*\.[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?$"
)


def _detect_path_returning_to_identifier_regression(original: str, migrated: str) -> str:
    """Soft-warning detector for the over-migration pattern where Opus
    replaces a path-returning function call with a hardcoded catalog identifier:

        # original (path-returning call):
        bfrd_table_path = get_glue_table_s3_location('credit_underwriting', 'bau_flows_response_data')

        # migrated (hardcoded catalog ident — wrong):
        bfrd_table_path = "credit_underwriting.bau_flows_response_data"

    The variable name advertises a PATH (`_path` / `_location` / `_uri` /
    `_s3_location` suffix); downstream consumers do
    `spark.read.parquet(f'{bfrd_table_path}/load_date=...')`. Hardcoding a
    catalog identifier breaks every consumer silently.

    Heuristic: for each `<var>_(path|location|uri|s3_location) = <rhs>` line in
    the original, if the rhs is a function call (contains parens) AND the
    migrated assignment for the same var is a 2- or 3-part dotted string
    literal with no slashes, flag as REGRESSION_DETECTED. Soft warning only —
    prepends a comment to the migrated source; never auto-reverts. Skips
    %scala / %sql cells.
    """
    if not original or not migrated:
        return migrated
    head = migrated.lstrip()
    if head.startswith("%scala") or head.startswith("%sql"):
        return migrated

    orig_active = _active_lines(original)
    mig_active  = _active_lines(migrated)

    orig_vars = {m.group(1): m.group(2).strip() for m in _LOC_VAR_ASSIGN_RE.finditer(orig_active)}
    mig_vars  = {m.group(1): m.group(2).strip() for m in _LOC_VAR_ASSIGN_RE.finditer(mig_active)}

    regressed = []
    for var, orig_val in orig_vars.items():
        mig_val = mig_vars.get(var)
        if mig_val is None:
            continue
        # Original looks like a function call (contains parens)
        orig_is_call = "(" in orig_val and ")" in orig_val
        # Migrated is a string literal
        if not orig_is_call:
            continue
        is_string = (
            (mig_val.startswith('"') and mig_val.endswith('"')) or
            (mig_val.startswith("'") and mig_val.endswith("'"))
        )
        if not is_string:
            continue
        # Extract the literal content and check for catalog-identifier shape
        content = mig_val[1:-1]
        if "/" in content or ":" in content:
            continue  # not a catalog ident — looks like a path/URI
        if _CATALOG_IDENT_RE.match(content):
            regressed.append((var, orig_val[:60], content))

    if regressed:
        tprint(f"[regression-check:path→ident] FIRED — {len(regressed)} regressed var(s): {[r[0] for r in regressed]}")
        details = "; ".join(
            f"{var} (was '{call}' → now \"{ident}\")"
            for var, call, ident in regressed[:3]
        )
        warning = (
            f"# Oracle tool modification: REGRESSION_DETECTED — path-returning "
            f"call replaced with hardcoded catalog identifier. Variables that "
            f"held path strings now hold catalog names; downstream consumers "
            f"using them with spark.read.parquet/format/load will break. "
            f"Affected: {details}. Fix: restore the call sites verbatim and "
            f"body-swap the FUNCTION DEFINITION instead (never the call site).\n"
        )
        return warning + migrated
    return migrated


# ── Deterministic rename-only Databricks → oidlUtils API rewrites ─────
#
# These are pure API renames (no semantic shift) that parent cells get via
# CELL_MIGRATE_PROMPT but child cells (execute-first) would otherwise miss.
# Applied to BOTH parent and child source so behaviour is consistent and does
# NOT depend on a runtime crash to trigger an Opus rewrite. Unknown/exotic call
# shapes are left UNCHANGED (they still resolve via the aidp_compat shim within
# a session) rather than risk emitting wrong code.
#
# Covered:
#   dbutils.notebook.exit(...)        -> oidlUtils.notebook.exit(...)
#   dbutils.jobs.taskValues.set(k,v)  -> oidlUtils.parameters.setTaskValue(k, str(v))
#   dbutils.jobs.taskValues.get(...)  -> oidlUtils.parameters.getParameter(key, default)
#
# taskValues matters for correctness, not just tidiness: at real workflow
# runtime parent and child run as SEPARATE tasks/sessions, so the aidp_compat
# /tmp shim does NOT propagate values across them — only oidlUtils.parameters
# (AIDP-native) does. A child left on dbutils.jobs.taskValues silently breaks
# the inter-task hand-off.

# Left-boundary `(?<![\w.])` so a longer identifier ending in 'dbutils'
# (e.g. `mydbutils`, `self.dbutils`) is NOT matched and mangled.
_TV_SET_RE = re.compile(r'(?<![\w.])dbutils\.jobs\.taskValues\.set\s*\(')
_TV_GET_RE = re.compile(r'(?<![\w.])dbutils\.jobs\.taskValues\.get\s*\(')
_OIDL_TV_SET_RE = re.compile(r'(?<![\w.])oidlUtils\.parameters\.setTaskValue\s*\(')
_OIDL_PARAM_GET_RE = re.compile(r'(?<![\w.])oidlUtils\.parameters\.getParameter\s*\(')

# Fallback default for a taskValues.get with no explicit `default`. We do NOT
# carry the Databricks `debugValue` (it is a debug-ONLY value, ignored in real
# job runs — carrying e.g. "test1" would silently mask a missing cross-task
# value with plausible-looking data). Use a recognizable sentinel instead: it
# satisfies AIDP's 2-arg getParameter requirement AND, if it ever leaks into a
# real run (setter skipped, value unresolved), it is obviously-not-real so the
# failure surfaces instead of producing garbage silently.
#
# NOTE: the 2-arg getParameter requirement itself is PRE-EXISTING — it was
# established for the widgets path in commit e4269f46 ("widgets.get compound-read
# must use 2-arg getParameter"), not introduced here. This PR only EXTENDS that
# same rule to the taskValues.get→getParameter rename and sets the fallback to
# __PARAM_NOT_SET__ (replacing the Databricks debug-only debugValue).
_TASKVALUE_MISSING_DEFAULT = '"__PARAM_NOT_SET__"'


def _match_close_paren(src: str, open_idx: int) -> int:
    """Index of the ')' matching the '(' at open_idx (string-aware), or -1."""
    depth = 0
    instr = None
    j = open_idx
    while j < len(src):
        c = src[j]
        if instr:
            if c == instr and src[j - 1] != "\\":
                instr = None
        elif c in ('"', "'"):
            instr = c
        elif c == '(':
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                return j
        j += 1
    return -1


def _pos_is_commented(src: str, idx: int) -> bool:
    """True if idx sits after an unquoted '#' on its own line (comment)."""
    ls = src.rfind("\n", 0, idx) + 1
    seg = src[ls:idx]
    instr = None
    for k, c in enumerate(seg):
        if instr:
            if c == instr and seg[k - 1] != "\\":
                instr = None
        elif c in ('"', "'"):
            instr = c
        elif c == '#':
            return True
    return False


def _split_top_level_args(arg_str: str) -> list:
    """Split a call's inner argument string on top-level commas, respecting
    nested ()/[]/{} and string literals. Returns stripped arg strings."""
    args = []
    depth = 0
    instr = None
    cur = []
    for k, c in enumerate(arg_str):
        if instr:
            cur.append(c)
            if c == instr and arg_str[k - 1] != "\\":
                instr = None
        elif c in ('"', "'"):
            instr = c
            cur.append(c)
        elif c in '([{':
            depth += 1
            cur.append(c)
        elif c in ')]}':
            depth -= 1
            cur.append(c)
        elif c == ',' and depth == 0:
            args.append("".join(cur).strip())
            cur = []
        else:
            cur.append(c)
    if "".join(cur).strip():
        args.append("".join(cur).strip())
    return args


def _classify_args(args: list, kw_names: set):
    """Split args into (positionals, {kwarg: value}). Returns None if any
    unknown kwarg is present (caller should leave the call unchanged)."""
    positionals = []
    kwargs = {}
    for a in args:
        m = re.match(r'^([A-Za-z_]\w*)\s*=\s*(.*)$', a, re.DOTALL)
        # A leading "name=" is a kwarg only if name is a known parameter — this
        # avoids misreading a positional expression like "a == b" or "x or y".
        if m and m.group(1) in kw_names:
            kwargs[m.group(1)] = m.group(2).strip()
        elif m and m.group(1) in ("key", "value", "taskKey", "default", "debugValue"):
            # known taskValues kw that doesn't belong to THIS method's set
            return None
        else:
            positionals.append(a)
    return positionals, kwargs


def _ensure_taskvalue_string(value: str) -> str:
    """Return an idempotent ``str(value)`` expression for AIDP task values."""
    value = value.strip()
    match = re.match(r"^str\s*\(", value)
    if match:
        open_idx = match.end() - 1
        if _match_close_paren(value, open_idx) == len(value) - 1:
            return value
    return f"str({value})"


def _ensure_parameter_default_string(value: str) -> str:
    """Return an AIDP-compatible String expression for getParameter default."""
    import ast

    value = value.strip()
    match = re.match(r"^str\s*\(", value)
    if match:
        open_idx = match.end() - 1
        if _match_close_paren(value, open_idx) == len(value) - 1:
            return value
    try:
        node = ast.parse(value, mode="eval").body
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return value
        if isinstance(node, ast.JoinedStr):
            return value
    except SyntaxError:
        pass
    return f"str({value})"


def _reshape_taskvalues_set(args: list):
    """Rewrite a task-value setter with an AIDP-compatible String value."""
    classified = _classify_args(args, {"key", "value"})
    if classified is None:
        return None
    pos, kw = classified
    key = kw.get("key")
    value = kw.get("value")
    if key is None and pos:
        key = pos.pop(0)
    if value is None and pos:
        value = pos.pop(0)
    if pos or key is None or value is None:
        return None
    return f"{key}, {_ensure_taskvalue_string(value)}"


def _reshape_taskvalues_get(args: list):
    """dbutils.jobs.taskValues.get(taskKey, key, default, debugValue) →
    'key' or 'key, default' arg string for getParameter, or None."""
    classified = _classify_args(args, {"taskKey", "key", "default", "debugValue"})
    if classified is None:
        return None
    pos, kw = classified
    order = ["taskKey", "key", "default", "debugValue"]
    vals = {n: kw.get(n) for n in order}
    pi = 0
    for n in order:
        if vals[n] is None and pi < len(pos):
            vals[n] = pos[pi]
            pi += 1
    if pi < len(pos) or vals["key"] is None:
        return None
    # taskKey is dropped (the AIDP bridge / native getParameter is flat, keyed
    # by name only — consistent with CELL_MIGRATE_PROMPT's .get→getParameter rule).
    #
    # AIDP's getParameter requires TWO args (a 1-arg call raises Py4JException at
    # job-run time — see tests/test_getparameter_2arg.py), so ALWAYS emit a
    # default. Prefer an explicit `default` (a real intended runtime fallback);
    # otherwise substitute the sentinel — deliberately NOT the `debugValue`,
    # which is Databricks debug-only and would silently mask a missing value.
    default = vals["default"] if vals["default"] is not None else _TASKVALUE_MISSING_DEFAULT
    default = _ensure_parameter_default_string(default)
    return f'{vals["key"]}, {default}'


def _reshape_oidl_getparameter(args: list):
    """Harden existing getParameter calls to the native (String, String) API."""
    classified = _classify_args(args, {"name", "default"})
    if classified is None:
        return None
    pos, kw = classified
    name = kw.get("name")
    default = kw.get("default")
    if name is None and pos:
        name = pos.pop(0)
    if default is None and pos:
        default = pos.pop(0)
    if pos or name is None:
        return None
    if default is None:
        default = '""'
    return f"{name}, {_ensure_parameter_default_string(default)}"


def _rewrite_dbutils_api_renames(source: str) -> str:
    """Deterministically rename the rename-only Databricks APIs to oidlUtils.
    Idempotent (already-oidlUtils calls don't match) and comment-safe."""
    for regex, target, reshaper in (
        (_TV_SET_RE, "oidlUtils.parameters.setTaskValue", _reshape_taskvalues_set),
        (_OIDL_TV_SET_RE, "oidlUtils.parameters.setTaskValue", _reshape_taskvalues_set),
        (_TV_GET_RE, "oidlUtils.parameters.getParameter", _reshape_taskvalues_get),
        (_OIDL_PARAM_GET_RE, "oidlUtils.parameters.getParameter", _reshape_oidl_getparameter),
    ):
        search_from = 0
        while True:
            m = regex.search(source, search_from)
            if not m:
                break
            if _pos_is_commented(source, m.start()):
                search_from = m.end()
                continue
            open_idx = m.end() - 1
            close_idx = _match_close_paren(source, open_idx)
            if close_idx == -1:
                search_from = m.end()
                continue
            new_args = reshaper(_split_top_level_args(source[open_idx + 1:close_idx]))
            if new_args is None:
                search_from = m.end()  # exotic shape — leave unchanged
                continue
            replacement = f"{target}({new_args})"
            source = source[:m.start()] + replacement + source[close_idx + 1:]
            search_from = m.start() + len(replacement)

    # notebook.exit — pure rename (skip commented-out originals). Use a
    # left-boundary regex (not str.replace) so `self.dbutils.notebook.exit(` /
    # `mydbutils.notebook.exit(` are not mangled.
    # 2026-08: Python cells target the native aidputils.notebook.exit; %scala
    # cells keep oidlUtils.notebook.exit (aidputils is not in the Scala kernel —
    # validated on cluster d899d6c4).
    _exit_re = re.compile(r'(?<![\w.])dbutils\.notebook\.exit\(')
    _exit_target = ("oidlUtils.notebook.exit("
                    if source.lstrip().lower().startswith("%scala")
                    else "aidputils.notebook.exit(")
    out_lines = []
    for line in source.split("\n"):
        if line.lstrip().startswith("#"):
            out_lines.append(line)
        else:
            out_lines.append(_exit_re.sub(_exit_target, line))
    source = "\n".join(out_lines)

    # AIDP exposes notebook.exit(String); numeric/object arguments otherwise
    # reach Py4J as Long/Object and fail overload resolution. Harden both a
    # freshly-renamed call and already-migrated oidlUtils code.
    _oidl_exit_re = re.compile(r'(?<![\w.])oidlUtils\.notebook\.exit\(')
    search_from = 0
    while True:
        m = _oidl_exit_re.search(source, search_from)
        if not m:
            break
        if _pos_is_commented(source, m.start()):
            search_from = m.end()
            continue
        open_idx = m.end() - 1
        close_idx = _match_close_paren(source, open_idx)
        if close_idx == -1:
            search_from = m.end()
            continue
        args = _split_top_level_args(source[open_idx + 1:close_idx])
        if len(args) != 1:
            search_from = close_idx + 1
            continue
        value = args[0].strip()
        is_string_literal = (
            len(value) >= 2
            and value[0] in {'"', "'"}
            and value[-1] == value[0]
        )
        if is_string_literal or (value.startswith("str(") and value.endswith(")")):
            search_from = close_idx + 1
            continue
        replacement = f"oidlUtils.notebook.exit(str({value}))"
        source = source[:m.start()] + replacement + source[close_idx + 1:]
        search_from = m.start() + len(replacement)

    # Fix 7r: `aidp_dbutils` was Navi's legacy workspace-only shim (not on PyPI,
    # not in the aidp_compat whl). On AIDP the drop-in is `aidp_compat` which
    # exposes the same surface. Codify Opus's field-learned rewrite so the tool
    # doesn't waste ~60s per cell on pip-install-then-Opus-rewrite.
    #
    # We MUST rewrite the import AND remove/neutralise the companion init
    # together: rewriting the import alone leaves `_DBUtils` undefined at the
    # init line and produces a NameError strictly worse than the pre-fix
    # ModuleNotFoundError. The init uses paren-balanced scan (like the
    # _reshape_taskvalues_* rewrites above) so multi-line inits and inits with
    # nested parens (`_DBUtils(fn(x))`) are covered.
    #
    # Trailing inline comments (`from aidp_dbutils import _DBUtils  # note`)
    # are tolerated via the `(\s*#.*)?` tail.
    _AIDP_DBUTILS_IMPORT_RE = re.compile(
        r'^(\s*)from\s+aidp_dbutils\s+import\s+_DBUtils(\s*#.*)?\s*$',
        re.MULTILINE,
    )
    # Locate `dbutils = _DBUtils(` (or `<name> = _DBUtils(` for defensive
    # matching). Line-anchored with leading indent capture so we know how much
    # whitespace to preserve for the "commented out" replacement.
    _AIDP_DBUTILS_INIT_START_RE = re.compile(
        r'^(?P<indent>\s*)(?P<lhs>[A-Za-z_][A-Za-z0-9_]*)\s*=\s*_DBUtils\s*\(',
        re.MULTILINE,
    )

    # ── Step 1: comment out every `<lhs> = _DBUtils(...)` init (multi-line safe)
    def _rewrite_dbutils_init(src: str) -> str:
        pos = 0
        out = []
        while True:
            m = _AIDP_DBUTILS_INIT_START_RE.search(src, pos)
            if not m:
                out.append(src[pos:])
                break
            # Skip commented-out inits — the regex is line-anchored so a
            # line beginning with `#` won't match, but be safe against
            # mid-line matches after whitespace inside odd formatting.
            if _pos_is_commented(src, m.start()):
                out.append(src[pos:m.end()])
                pos = m.end()
                continue
            # Find the balanced closing paren of _DBUtils(...)
            open_paren = m.end() - 1
            close_paren = _match_close_paren(src, open_paren)
            if close_paren == -1:
                # Unbalanced — leave alone rather than risk mangling
                out.append(src[pos:m.end()])
                pos = m.end()
                continue
            # Extract the whole init statement (leading indent → closing paren)
            indent = m.group("indent")
            stmt_start = m.start()
            stmt_end = close_paren + 1
            stmt = src[stmt_start:stmt_end]
            # Emit: annotation on its own indented line, then the original
            # statement commented out (every physical line prefixed with `# `).
            commented = "\n".join(
                (indent + "# " + line[len(indent):]) if line.startswith(indent) and line.strip()
                else ("# " + line if line.strip() else line)
                for line in stmt.split("\n")
            )
            annotation = (
                f"{indent}# Oracle tool modification: dropped `_DBUtils(...)` init — "
                f"aidp_compat exposes `dbutils` module-level"
            )
            out.append(src[pos:stmt_start])
            out.append(annotation + "\n" + commented)
            pos = stmt_end
        return "".join(out)

    source = _rewrite_dbutils_init(source)

    # ── Step 2: rewrite the `from aidp_dbutils import _DBUtils` line.
    # Done second so the init-scan above still sees `_DBUtils(` in unmodified
    # source (idempotent either way, but the order is explicit for clarity).
    out_lines2 = []
    for line in source.split("\n"):
        if line.lstrip().startswith("#"):
            out_lines2.append(line)
            continue
        m_imp = _AIDP_DBUTILS_IMPORT_RE.match(line)
        if m_imp:
            trailing_comment = (m_imp.group(2) or "").strip()
            replacement = (
                f"{m_imp.group(1)}from aidp_compat import dbutils, displayHTML, sql, translate_path"
            )
            if trailing_comment:
                replacement += f"  {trailing_comment}"
            out_lines2.append(replacement)
            continue
        out_lines2.append(line)
    source = "\n".join(out_lines2)

    return source


# ── Internal Notebook Path Rewriting ─────────────────────────────────

# Old staging base paths that must be replaced with the per-job MIGRATED_BASE.
_OLD_NB_BASES = [
    "/Workspace/migration_staging/Notebooks",
    "/Workspace/migration_staging/notebooks",
]

# Fix 7s: DBX-style "bare-absolute" path prefixes. Databricks %run treats a
# leading `Users/…`, `Repos/…`, `Shared/…`, or `Workspace/…` as absolute from
# workspace root (equivalent to `/Workspace/Users/…` etc.). Without this,
# `%run Users/foo/bar` is misclassified as relative and anchored under the
# calling notebook's directory — producing paths like
# `<caller_dir>/Users/foo/bar` that no download resolver can find.
# PR-34 review (Mounika + Ahmed deep-review, 2026-07-27): "Workspace/" dropped.
# Grep of 82 Navi notebooks: zero real occurrences of bare `%run Workspace/…`.
#
# Mechanism (corrected — the initial commit rationale claiming "path doubling"
# was wrong): the removed Priority-1.5 branch built `/Workspace/Workspace/foo`
# only as an INTERMEDIATE lookup key. normalize_nb_path (~11396) strips one
# leading `/Workspace/` before the emit at ~4484, so pre-removal emitted target
# was `{migrated_base}/Workspace/foo.ipynb` — no doubling ever reached the
# output. Empirical trace: pre-7s and pre-PR-34 emit byte-identical paths.
#
# What the removal actually changes: bare `Workspace/foo` no longer matches
# this tuple, so `is_relative=True` at ~4442 and control falls through to
# Priority-2 (caller-relative anchoring). Emitted target for `%run Workspace/foo`
# changes from `{migrated_base}/Workspace/foo.ipynb` (pre) to
# `{caller_migrated_dir}/Workspace/foo.ipynb` (post) — matches vanilla DBX
# %run semantics for slash-less paths and agrees with `_lookup_dep_map._norm`
# (which strips a bare `Workspace/` segment on the lookup side) on dep_map hits.
# On dep_map misses the two sides diverge — surfaced via [WARN][7s'] at the
# Priority-2 emit for bare-`Workspace/` inputs.
_DBX_ABS_PREFIXES = ("Users/", "Repos/", "Shared/")


def _rewrite_internal_paths(source: str, migrated_base: str, notebook_path: str = "",
                            dep_path_map: dict = None) -> str:
    """Replace old staging base paths and fix /Workspace/ path formatting.

    Applied per-cell AFTER Opus migration, BEFORE execution.
    1. Replaces known old staging base paths with current migrated_base.
    2. Resolves relative %run paths (./foo, ../bar, bare/name) to their full
       migrated absolute path based on the current notebook's location.
    3. Checks dep_path_map for exact migrated path (most reliable).
    4. Normalises remaining %run paths: spaces → underscores, adds .ipynb.
    """
    _dep_map = dep_path_map or {}

    def _lookup_dep_map(raw_path: str) -> str:
        """Check dep_path_map for the migrated path of a notebook reference.

        Tries (in order):
          1. Full normalized match (strip /Workspace/, spaces→_, lowercase)
          2. Suffix match — raw path ends with a known dep key (catches relative
             paths like './Config/0_Config' against absolute dep_map keys)
          3. Basename match — last path segment alone (catches bare-name %run
             where the notebook name is unique within the job)
        """
        # Normalize for comparison: strip /Workspace/, ./, ../, spaces->underscores
        #
        # PR-34 review (2026-07-27): This normalizer INTENTIONALLY strips a bare
        # leading `Workspace/` segment so a raw `%run Workspace/foo` and an
        # absolute `/Workspace/foo` collapse to the same lookup key. That makes
        # dep_path_map hits robust regardless of how the caller wrote the path.
        # Note this DIVERGES from _fix_run's Priority-2 branch (which anchors
        # bare `Workspace/foo` under the caller's dir on a dep_map MISS). The
        # divergence is deliberate: on a hit, the dep_map is authoritative and
        # canonicalizes; on a miss, caller-relative matches vanilla DBX %run
        # semantics for slash-less paths. Any change here must be paired with
        # a matching change in Priority-2 or the two sides will disagree.
        def _norm(p):
            p = p.strip().replace(" ", "_").rstrip("/")
            if p.endswith("/.ipynb"):
                p = p[:-len("/.ipynb")] + ".ipynb"
            # Strip leading ./ and ../ segments — keep the meaningful suffix
            while p.startswith("./") or p.startswith("../"):
                p = p[2:] if p.startswith("./") else p[3:]
            p = p.lstrip("/")
            if p.startswith("Workspace/"):
                p = p[len("Workspace/"):]
            if not p.endswith(".ipynb") and not p.endswith(".py"):
                p += ".ipynb"
            return p.lower()

        raw_norm = _norm(raw_path)

        # 1. Exact match
        for orig, mig in _dep_map.items():
            if mig and _norm(orig) == raw_norm:
                return mig

        # 2. Suffix match — orig ends with raw_norm or vice-versa
        for orig, mig in _dep_map.items():
            if not mig:
                continue
            on = _norm(orig)
            if on.endswith("/" + raw_norm) or raw_norm.endswith("/" + on):
                return mig

        # 3. Basename-only match (last segment)
        raw_base = raw_norm.rsplit("/", 1)[-1]
        if raw_base and "." in raw_base:
            matches = [mig for orig, mig in _dep_map.items()
                       if mig and _norm(orig).rsplit("/", 1)[-1] == raw_base]
            # Only accept basename match if unambiguous
            if len(set(matches)) == 1:
                return matches[0]

        return ""

    # Pre-compute the migrated directory of the current notebook so we can
    # resolve relative %run paths.  Same approach as _inline_child_notebook().
    nb_migrated_dir = ""
    if notebook_path and migrated_base:
        nb_norm = normalize_nb_path(notebook_path)
        if not nb_norm.endswith(".ipynb"):
            nb_norm += ".ipynb"
        nb_migrated_dir = os.path.dirname(f"{migrated_base}/{nb_norm}")

    # 1. Replace old staging bases in the whole source text
    for old in _OLD_NB_BASES:
        if old in source:
            source = source.replace(old, migrated_base)
            tprint(f"  [path_rewrite] replaced {old!r} → {migrated_base!r}")

    # 2. Fix every %run line.
    #
    # AIDP cannot resolve relative %run paths the way Databricks can — every
    # %run must end up as an *absolute* path under MIGRATED_BASE. The branches
    # below are ordered to maximise the chance of producing a real migrated
    # path; the final fallback always emits an absolute path even if the
    # target wasn't in dep_path_map (Priority 5).
    def _fix_run(m):
        prefix = m.group(1)   # leading whitespace + '%run '
        raw_full = m.group(2).strip().strip('"\'')
        # Split path from trailing $param args (e.g. "%run /a/b $p1 $p2")
        # The path token is everything up to the first whitespace; preserve the
        # rest verbatim so $params survive the rewrite.
        _parts = raw_full.split(None, 1)
        raw = _parts[0].rstrip("/")
        trailing = (" " + _parts[1]) if len(_parts) > 1 else ""
        # Fix 7s: A DBX bare-absolute path (`Users/…`, `Repos/…`, `Shared/…`)
        # is NOT relative in Databricks — it's shorthand for `/Workspace/<raw>`.
        # Without excluding it here, `is_relative` fires and Priority 2 anchors
        # it under the caller's dir, producing garbage like
        # `<caller_dir>/Users/foo/bar`. Root cause of Task 01 v15 fail.
        # PR-34, 2026-07-27: bare `Workspace/…` was REMOVED from _DBX_ABS_PREFIXES
        # — it IS treated as relative now, matching vanilla DBX %run for
        # slash-less paths (see the tuple's rationale block above).
        is_relative = not raw.startswith("/") and not any(
            raw.startswith(p) for p in _DBX_ABS_PREFIXES)

        # Compute leading-indent (whitespace at start of `prefix`) so we can
        # emit the "# Oracle tool modification" annotation on the line ABOVE
        # the %run line. IPython %run treats everything after the path as
        # arguments — an inline `# comment` is parsed as a path arg and
        # breaks resolution. Move the comment off-line.
        _indent = prefix[: len(prefix) - len(prefix.lstrip())]

        def _emit(path: str, note: str) -> str:
            return f"{_indent}# Oracle tool modification: {note}\n{prefix}{path}{trailing}"

        # — Priority 1: dep_path_map lookup on raw (handles abs + relative via
        #   suffix/basename match in _lookup_dep_map) —
        dep_hit = _lookup_dep_map(raw)
        if dep_hit:
            return _emit(dep_hit, "path → migrated dep path")

        # — Priority 1.5 (Fix 7s): DBX bare-absolute path — try `/Workspace/<raw>`
        #   lookup first, then redirect under MIGRATED_BASE. Prevents the raw
        #   `Users/foo/bar` form from being mis-anchored under the caller's dir.
        #
        # Fix 7s' (Ahmed PR-34 yellow, 2026-07-27): when dep_path_map lookup
        # misses AND we fall through to the migrated_base anchor, a repo that
        # legitimately contains a same-named RELATIVE subfolder (e.g. a Repos
        # checkout with a top-level `Shared/utils/` directory) would silently
        # resolve to the wrong tree. We can't cheaply do a filesystem-existence
        # check here (would require a cluster round-trip per %run), so we log
        # a WARN with both candidate paths so the operator sees the ambiguity
        # in the run log and can override if the DBX-abs interpretation is
        # wrong. The `tprint` line goes to /tmp/*.log via the module logger.
        if not is_relative and any(
                raw.startswith(p) for p in _DBX_ABS_PREFIXES) and not raw.startswith("/"):
            dbx_abs = "/Workspace/" + raw
            dep_hit_dbx = _lookup_dep_map(dbx_abs)
            if dep_hit_dbx:
                return _emit(dep_hit_dbx, "DBX bare-abs → migrated dep path")
            if migrated_base:
                normalized = normalize_nb_path(dbx_abs)
                if not normalized.endswith(".ipynb") and not normalized.endswith(".py"):
                    normalized += ".ipynb"
                _dbx_target = f"{migrated_base}/{normalized}"
                _rel_target = (
                    os.path.normpath(os.path.join(nb_migrated_dir, raw)).replace("\\", "/")
                    if nb_migrated_dir else "<no caller-dir>"
                )
                tprint(
                    f"[WARN][7s] Priority-1.5 fallback fired for %run {raw!r} "
                    f"(no dep_path_map hit). Interpreting as DBX-absolute -> "
                    f"{_dbx_target}. If the intended target is a caller-relative "
                    f"subfolder named {raw.split('/', 1)[0]!r} (e.g. in a Repos "
                    f"checkout), that would resolve to {_rel_target} instead — "
                    f"override the raw path or extend the manifest."
                )
                return _emit(_dbx_target, "DBX bare-abs → migrated_base")

        # — Priority 2: Relative path resolution via nb_migrated_dir —
        if is_relative and nb_migrated_dir:
            resolved = os.path.normpath(os.path.join(nb_migrated_dir, raw))
            resolved = resolved.replace("\\", "/")
            fixed = resolved
            if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
                fixed += ".ipynb"
            # Try dep_path_map again with resolved absolute path
            dep_hit2 = _lookup_dep_map(fixed)
            if dep_hit2:
                return _emit(dep_hit2, "relative path → migrated dep path")
            # PR-34 review (2026-07-27): if the raw path starts with a bare
            # `Workspace/` segment, warn — this input is genuinely ambiguous.
            # It could mean the folder literally named "Workspace/" under the
            # caller's dir (what we emit here) OR the DBX Workspace root
            # (what build_dag / dependency_resolver assume). No dep_map hit,
            # so we can't disambiguate. Surface both candidates.
            if raw.startswith("Workspace/"):
                if migrated_base:
                    _alt_norm = normalize_nb_path(raw)
                    if not _alt_norm.endswith(".ipynb") and not _alt_norm.endswith(".py"):
                        _alt_norm += ".ipynb"
                    _alt_target = f"{migrated_base}/{_alt_norm}"
                else:
                    _alt_target = "<no migrated_base>"
                tprint(
                    f"[WARN][7s'] Priority-2 fired for %run {raw!r} with a bare "
                    f"'Workspace/' prefix. Emitting caller-relative -> {fixed}. "
                    f"If the intended target is the DBX Workspace root (i.e. "
                    f"/Workspace/{raw}), that would resolve to {_alt_target} "
                    f"instead — override the raw path or extend the manifest."
                )
            return _emit(fixed, "relative path → full migrated path")

        # — Priority 3: Relative path with NO nb_migrated_dir — anchor at
        #   migrated_base directly. AIDP can't resolve relatives, so a wrong
        #   absolute is at least diagnosable, while a relative silently fails.
        if is_relative and migrated_base:
            stripped = raw
            while stripped.startswith("./") or stripped.startswith("../"):
                stripped = stripped[2:] if stripped.startswith("./") else stripped[3:]
            stripped = stripped.replace(" ", "_")
            fixed = f"{migrated_base}/{stripped}"
            if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
                fixed += ".ipynb"
            return _emit(fixed, "relative path → anchored at migrated_base")

        # — Priority 4: Absolute path — replace old staging bases + normalise —
        fixed = raw
        for old in _OLD_NB_BASES:
            if old in fixed:
                fixed = fixed.replace(old, migrated_base)
        fixed = fixed.replace(" ", "_")
        if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
            fixed += ".ipynb"

        # — Priority 5: If still pointing at /Workspace/<user>/... (cross-user
        #   absolute that wasn't rewritten by Priority 4), redirect under
        #   MIGRATED_BASE. The backfill pass will migrate the underlying
        #   notebook if it's not already migrated.
        #
        # PR-34 review (2026-07-27): dropped `or fixed.startswith("Workspace/")`
        # from the guard — bare `Workspace/…` never reaches Priority-5 anymore
        # (is_relative=True routes through Priority-2/3), so the arm was dead
        # code and misled readers about the DBX-bare-abs classification.
        if fixed.startswith("/Workspace/") \
                and migrated_base and not fixed.startswith(migrated_base):
            normalized = normalize_nb_path(fixed)
            if not normalized.endswith(".ipynb") and not normalized.endswith(".py"):
                normalized += ".ipynb"
            fixed = f"{migrated_base}/{normalized}"
            return _emit(fixed, "cross-user path → migrated_base")

        if fixed != raw:
            return _emit(fixed, "path updated")
        return f"{prefix}{fixed}{trailing}"

    source = re.sub(
        r'(^\s*%run\s+)["\']?([^\n"\'#]+)["\']?',
        _fix_run,
        source,
        flags=re.MULTILINE,
    )

    # 3. dbutils.notebook.run(path, ...) / oidlUtils.notebook.run(path, ...)
    #    → oidlUtils.notebook.run(<absolute migrated path>, ...)
    #
    # Apply the same path resolution priorities used by %run (_fix_run): the
    # path argument must always be absolute under MIGRATED_BASE so AIDP can
    # locate it. Relative paths and cross-user absolute paths get redirected.
    def _resolve_run_path(raw_path: str) -> str:
        """Resolve a notebook.run() path to its absolute migrated equivalent.
        Mirrors _fix_run's priority chain so %run and notebook.run() agree."""
        raw_path = raw_path.rstrip("/")
        # Fix 7s: DBX bare-absolute prefixes (Users/, Repos/, Shared/) — see
        # _fix_run for the full rationale. Kept in lockstep so %run and
        # notebook.run() resolve the same paths identically. PR-34, 2026-07-27:
        # bare `Workspace/…` was removed and is now treated as caller-relative.
        is_relative = not raw_path.startswith("/") and not any(
            raw_path.startswith(p) for p in _DBX_ABS_PREFIXES)

        # Priority 1: dep_path_map lookup
        dep_hit = _lookup_dep_map(raw_path)
        if dep_hit:
            fixed = dep_hit
            if "/Workspace/" in fixed:
                fixed = fixed.replace(" ", "_")
            if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
                fixed += ".ipynb"
            return fixed

        # Priority 1.5 (Fix 7s): DBX bare-absolute — try `/Workspace/<raw>` then
        # redirect under MIGRATED_BASE. Symmetric with the same branch in _fix_run.
        if not is_relative and any(
                raw_path.startswith(p) for p in _DBX_ABS_PREFIXES) and not raw_path.startswith("/"):
            dbx_abs = "/Workspace/" + raw_path
            dep_hit_dbx = _lookup_dep_map(dbx_abs)
            if dep_hit_dbx:
                fixed = dep_hit_dbx
                if "/Workspace/" in fixed:
                    fixed = fixed.replace(" ", "_")
                if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
                    fixed += ".ipynb"
                return fixed
            if migrated_base:
                normalized = normalize_nb_path(dbx_abs)
                if not normalized.endswith(".ipynb") and not normalized.endswith(".py"):
                    normalized += ".ipynb"
                return f"{migrated_base}/{normalized}"

        # Priority 2: relative path resolved against this notebook's migrated dir
        if is_relative and nb_migrated_dir:
            resolved = os.path.normpath(os.path.join(nb_migrated_dir, raw_path)).replace("\\", "/")
            if not resolved.endswith(".ipynb") and not resolved.endswith(".py"):
                resolved += ".ipynb"
            dep_hit2 = _lookup_dep_map(resolved)
            return dep_hit2 if dep_hit2 else resolved

        # Priority 3: relative with no nb_migrated_dir — anchor at migrated_base
        if is_relative and migrated_base:
            stripped = raw_path
            while stripped.startswith("./") or stripped.startswith("../"):
                stripped = stripped[2:] if stripped.startswith("./") else stripped[3:]
            stripped = stripped.replace(" ", "_")
            fixed = f"{migrated_base}/{stripped}"
            if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
                fixed += ".ipynb"
            return fixed

        # Priority 4: absolute path — replace old staging bases + normalise
        fixed = raw_path
        for old in _OLD_NB_BASES:
            if old in fixed:
                fixed = fixed.replace(old, migrated_base)
        fixed = fixed.replace(" ", "_")
        if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
            fixed += ".ipynb"

        # Priority 5: cross-user absolute → redirect under MIGRATED_BASE.
        # PR-34 review (2026-07-27): dropped `or fixed.startswith("Workspace/")` —
        # bare `Workspace/` never reaches here (is_relative=True routes through
        # Priority-2/3), so the arm was dead code.
        if fixed.startswith("/Workspace/") \
                and migrated_base and not fixed.startswith(migrated_base):
            normalized = normalize_nb_path(fixed)
            if not normalized.endswith(".ipynb") and not normalized.endswith(".py"):
                normalized += ".ipynb"
            fixed = f"{migrated_base}/{normalized}"

        return fixed

    def _fix_notebook_run(m):
        full_match = m.group(0)
        quote      = m.group(1)
        raw_path   = m.group(2)

        # Defensive: strip any stray "  # Oracle tool modification..." that a prior
        # transform may have leaked into the path string.
        raw_path = re.split(r'\s*#\s*Oracle tool modification', raw_path, maxsplit=1)[0].rstrip()

        fixed_path = _resolve_run_path(raw_path)
        if fixed_path != raw_path:
            new_path = f"{quote}{fixed_path}{quote}"
            result = full_match.replace(f"{quote}{raw_path}{quote}", new_path)
        else:
            result = full_match

        # API rename always safe (just a function name change, no semantic shift)
        result = result.replace("dbutils.notebook.run(", "oidlUtils.notebook.run(", 1)
        # NOTE: do NOT append a trailing "# Oracle tool modification" comment.
        # The regex only matches up to the path quote — appending here lands
        # mid-statement and breaks the function call's closing args.
        return result

    # Match BOTH dbutils.notebook.run AND oidlUtils.notebook.run so already-
    # rewritten calls with relative paths still get path-fixed on subsequent runs.
    source = re.sub(
        r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*(["\'])([^"\']+)\1',
        _fix_notebook_run,
        source,
    )

    # ─── Loose path-literal rewrite (added 2026-07-21) ─────────────────────
    # SCOPE GUARD: only fire when the cell contains a `notebook.run` reference.
    # Prevents accidentally rewriting unrelated path-shaped strings (config
    # paths, data paths, comments' content-in-strings) in cells that have no
    # notebook.run dispatch. Cells that call notebook.run(var) WILL have the
    # dispatch call somewhere in the cell body even if the target lives in
    # a tuple elsewhere — that's the exact pattern this transform targets.
    _has_nbrun = 'notebook.run' in source
    #
    # The strict regex above only matches `notebook.run("literal", ...)`. When
    # the target lives inside a tuple / list / list-comp (Sigmoid pattern):
    #     _work_items = [(nm, "./child", "./other") for nm in cohort]
    #     def _run_child(nm, path, other):
    #         return oidlUtils.notebook.run(path, 3600, {"K": nm})  # path is a var
    # the strict regex never fires, so those path literals keep their original
    # Databricks form: no `.ipynb` extension, no migrated-base prefix.
    #
    # WHY THIS MATTERS: AIDP `oidlUtils.notebook.run(path)` REQUIRES the `.ipynb`
    # extension — without it, the internal REST call fails with a bare
    # `HTTPError()` (confirmed via minimal-repro 2026-07-21). Databricks tolerated
    # the missing extension; AIDP does not.
    #
    # This block AST-walks the cell for path-shaped string literals (same
    # heuristics as scan_for_run_deps loose scan). For each match, rewrite via
    # _resolve_run_path so the tuple-embedded literal becomes an absolute
    # migrated path with .ipynb suffix — identical to what _fix_notebook_run
    # would produce for a literal call.
    #
    # Filters (same as loose scan): must start with ./ ../ /Workspace/ /Users/
    # /Repos/ /GIT/ /Shared/; must not be a URL or directory; must not end in
    # a known non-notebook extension (.py .csv .json .pkl .parquet etc).
    #
    # Applied AS text-level find/replace using the exact literal (quoted) so
    # only the string literal itself is rewritten — no risk of accidentally
    # editing comments, docstrings, or variable names.
    #
    # To revert: comment out this block.
    try:
        import ast as _ast_p
        _tree_p = _ast_p.parse(source) if _has_nbrun else None
    except SyntaxError:
        _tree_p = None
    if _tree_p is not None:
        # Extended non-notebook extensions to prevent silent corruption of data
        # / config paths (H1 review finding). Previously .avro/.orc/.log/.tsv
        # /.gz/.dat/.h5/.pdf/.png etc. would slip through and get `.ipynb`
        # appended.
        _NON_NB_EXTS_P = (".py", ".jar", ".whl", ".csv", ".json", ".pkl",
                          ".parquet", ".txt", ".yaml", ".yml", ".sh", ".sql",
                          ".zip", ".tar.gz", ".html", ".md", ".xml",
                          # Extended list (H1 review):
                          ".avro", ".orc", ".log", ".tsv", ".gz", ".dat",
                          ".h5", ".pdf", ".png", ".jpg", ".jpeg", ".gif",
                          ".svg", ".ico", ".zip", ".tar", ".bz2", ".lz4",
                          ".snappy", ".arrow", ".feather", ".conf", ".ini",
                          ".toml", ".env", ".properties", ".pem", ".key",
                          ".crt", ".p12", ".xlsx", ".xls", ".doc", ".docx")
        # PR-34 review (2026-07-27): added bare `Users/`, `Repos/`, `Shared/` so
        # this filter agrees with _DBX_ABS_PREFIXES on which slash-less strings
        # look like paths. Bare `Workspace/` is kept as a path-literal heuristic
        # even though it's not in _DBX_ABS_PREFIXES anymore — _resolve_run_path
        # handles its resolution per the same priority chain as %run.
        _PATH_PREFIXES_P = ("./", "../", "/Workspace/", "/Users/",
                            "/Repos/", "/GIT/", "/Shared/", "Workspace/",
                            "Users/", "Repos/", "Shared/")

        # Context-aware collection (H1 review finding): only rewrite string
        # constants that appear in POSITIONS where notebook paths belong:
        #   (a) as the first positional arg of a `notebook.run(...)` call, OR
        #   (b) inside a `Tuple` element of a `ListComp` (Sigmoid pattern:
        #       `[(nm, "./child", ...) for nm in cohort]`)
        # This prevents corrupting arbitrary path-shaped string literals in
        # assignments like `_TABLE_PATH = "/Workspace/config/mydata"`.
        _target_ids: set = set()
        for _node in _ast_p.walk(_tree_p):
            # (a) first arg of notebook.run(...)
            if isinstance(_node, _ast_p.Call):
                _f = _node.func
                if (isinstance(_f, _ast_p.Attribute) and _f.attr == "run"
                        and isinstance(_f.value, _ast_p.Attribute)
                        and _f.value.attr == "notebook"):
                    if _node.args and isinstance(_node.args[0], _ast_p.Constant) \
                            and isinstance(_node.args[0].value, str):
                        _target_ids.add(id(_node.args[0]))
            # (b) string literals inside a ListComp's tuple element
            if isinstance(_node, _ast_p.ListComp):
                _elt = _node.elt
                if isinstance(_elt, (_ast_p.Tuple, _ast_p.List)):
                    for _sub in _ast_p.walk(_elt):
                        if isinstance(_sub, _ast_p.Constant) and isinstance(_sub.value, str):
                            _target_ids.add(id(_sub))

        _seen_p = set()
        for _node in _ast_p.walk(_tree_p):
            if id(_node) not in _target_ids:
                continue
            if not (isinstance(_node, _ast_p.Constant)
                    and isinstance(_node.value, str)):
                continue
            _v = _node.value.strip()
            if _v in _seen_p:
                continue
            if len(_v) <= 3 or not _v.startswith(_PATH_PREFIXES_P):
                continue
            if "://" in _v or _v.endswith("/"):
                continue
            _vl = _v.lower()
            if any(_vl.endswith(_e) for _e in _NON_NB_EXTS_P):
                continue
            _seen_p.add(_v)
            _fixed_v = _resolve_run_path(_v)
            if _fixed_v == _v:
                continue  # already correct form
            # Replace both quote styles the constant might use in source text.
            for _q in ('"', "'"):
                _needle = f"{_q}{_v}{_q}"
                _repl = f"{_q}{_fixed_v}{_q}"
                if _needle in source:
                    source = source.replace(_needle, _repl)

    # AIDP rejects notebook.run timeoutSeconds=0/null — Databricks used 0 for
    # "no timeout". Rewrite a literal 0 timeout to a positive value so the
    # migrated call (Scala native or Python) doesn't fail with
    # "timeoutSeconds is null or empty". Idempotent + safe to apply repeatedly.
    source = _fix_notebook_run_timeout(source)

    # Rename-only API rewrites (taskValues, notebook.exit). Idempotent — safe to
    # apply here even though parent cells also get these via CELL_MIGRATE_PROMPT.
    source = _rewrite_dbutils_api_renames(source)

    # Field-learned deterministic swaps (Navi manual-improvements sheet). Applied
    # to both parent and child-inline paths via the shared helper. Idempotent.
    source = _apply_field_learned_swaps(source)

    # Deterministic source-catalog → default remap in string literals (e.g.
    # SCHEMA = "main.ceal_fde_team"). _to_three_part only catches call idents;
    # this fixes literals in the SAVED notebook so they don't fail at runtime.
    # No-op unless register_catalog_remap() was called (needs catalog manifest).
    source = _apply_catalog_remap(source)

    return source


# ── Field-learned deterministic swaps (Navi manual-improvements sheet) ──

# transformers dropped the top-level AdamW optimizer; on AIDP's transformers/torch
# stack `from transformers import AdamW` raises ImportError. The drop-in is
# torch.optim.AdamW. We only touch the AdamW symbol: if the transformers import
# also pulls other names, we surgically remove AdamW and add a torch.optim import;
# if AdamW is the only name, we redirect the whole line. Handles single-line,
# parenthesized/multiline imports, and `AdamW as Alias`.
_TRANSFORMERS_ADAMW_RE = re.compile(
    r'^([ \t]*)from[ \t]+transformers[ \t]+import[ \t]+(\([\s\S]*?\)|[^\n]+)',
    re.MULTILINE,
)
_ORACLE_PY = "  # Oracle tool modification: AdamW moved to torch.optim (removed from transformers)"


def _rewrite_transformers_adamw(source: str) -> str:
    """`from transformers import AdamW` → `from torch.optim import AdamW`.

    Idempotent. Preserves any other symbols (and `as` aliases) on the import.
    """
    if "AdamW" not in source or "transformers" not in source:
        return source

    def _base(tok):
        # "AdamW as Opt" -> "AdamW"; "AdamW" -> "AdamW"
        return tok.split()[0] if tok else tok

    def _sub(m):
        indent, block = m.group(1), m.group(2)
        inner = block.strip()
        if inner.startswith("("):
            inner = inner[1:-1] if inner.endswith(")") else inner[1:]
        # Drop any inline comments (per physical line) before splitting on commas.
        inner = " ".join(ln.split("#", 1)[0] for ln in inner.splitlines())
        names = [n.strip() for n in inner.split(",") if n.strip()]
        adamw_full = next((n for n in names if _base(n) == "AdamW"), None)
        if adamw_full is None:
            return m.group(0)
        remaining = [n for n in names if _base(n) != "AdamW"]
        torch_line = f"{indent}from torch.optim import {adamw_full}{_ORACLE_PY}"
        if remaining:
            kept = f"{indent}from transformers import {', '.join(remaining)}"
            return kept + "\n" + torch_line
        return torch_line

    return _TRANSFORMERS_ADAMW_RE.sub(_sub, source)


# `%matplotlib inline` / `%matplotlib notebook` are Jupyter display magics that
# AIDP's kernel does not support; they raise "UsageError: Line magic function
# `%matplotlib` not found". Plotting still works headless, so we just comment the
# magic out (never delete — keeps cell count + original intent visible). The arg is
# followed by [^\n]* so a trailing comment (`%matplotlib inline  # note`) still matches.
_MPL_MAGIC_RE = re.compile(
    r'^([ \t]*)(%matplotlib[ \t]+\w+[^\n]*)$', re.MULTILINE
)


def _comment_out_unsupported_magics(source: str) -> str:
    """Comment out display-only line magics unsupported on AIDP. Idempotent."""
    if "%matplotlib" not in source:
        return source

    def _sub(m):
        return (f"{m.group(1)}# {m.group(2).rstrip()}"
                "  # Oracle tool modification: %matplotlib magic not supported on AIDP")

    return _MPL_MAGIC_RE.sub(_sub, source)


_SPARK_DISPLAY_CHAIN_METHODS = frozenset({
    "agg", "alias", "coalesce", "count", "crossJoin", "distinct", "drop",
    "dropDuplicates", "exceptAll", "filter", "groupBy", "intersect",
    "intersectAll", "join", "limit", "orderBy", "repartition", "sample",
    "select", "selectExpr", "sort", "subtract", "toDF", "union",
    "unionByName", "where", "withColumn", "withColumnRenamed",
})
_SPARK_DISPLAY_STRONG_METHODS = frozenset({
    "crossJoin", "dropDuplicates", "exceptAll", "groupBy", "intersectAll",
    "selectExpr", "unionByName", "withColumn", "withColumnRenamed",
})


def _looks_like_spark_dataframe_expression(node) -> bool:
    """Conservatively identify a Spark DataFrame method chain in an AST."""
    import ast

    saw_chain_method = False
    current = node
    while isinstance(current, ast.Call) and isinstance(current.func, ast.Attribute):
        method = current.func.attr
        if method in _SPARK_DISPLAY_STRONG_METHODS:
            return True
        if method in _SPARK_DISPLAY_CHAIN_METHODS:
            saw_chain_method = True
        if method in {"table", "sql"}:
            owner = current.func.value
            if isinstance(owner, ast.Name) and owner.id == "spark":
                return True
            # DataFrameReader chains use spark.read.table(...), where the AST
            # owner of table is the `spark.read` attribute rather than the
            # SparkSession name directly.
            if (
                isinstance(owner, ast.Attribute)
                and owner.attr == "read"
                and isinstance(owner.value, ast.Name)
                and owner.value.id == "spark"
            ):
                return True
        if method in {"filter", "where"}:
            for arg in current.args:
                for child in ast.walk(arg):
                    if not isinstance(child, ast.Call):
                        continue
                    func = child.func
                    if isinstance(func, ast.Name) and func.id == "col":
                        return True
                    if (isinstance(func, ast.Attribute) and func.attr == "col"
                            and isinstance(func.value, ast.Name)
                            and func.value.id in {"F", "functions"}):
                        return True
        current = current.func.value

    return saw_chain_method and isinstance(current, ast.Call)


def _rewrite_spark_dataframe_display(source: str) -> str:
    """Rewrite proven Spark ``expr.display()`` calls to ``display(expr)``."""
    import ast

    if ".display(" not in source or not _cell_is_python(source):
        return source

    prefix = ""
    body = source
    first_line, separator, remainder = source.partition("\n")
    if first_line.strip().lower() in {"%python", "%%python"}:
        prefix = first_line + separator
        body = remainder

    try:
        tree = ast.parse(body)
    except SyntaxError:
        return source

    lines = body.splitlines(keepends=True)
    offsets = []
    offset = 0
    for line in lines:
        offsets.append(offset)
        offset += len(line)

    replacements = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or node.args or node.keywords:
            continue
        func = node.func
        if not isinstance(func, ast.Attribute) or func.attr != "display":
            continue
        receiver = func.value
        # ``df`` is Navi's canonical Spark DataFrame variable and appears in
        # standalone display cells where the defining spark.read/groupBy cell
        # is earlier in the notebook.  The local AST cannot prove that type,
        # but ``display(df)`` is also safe for a pandas DataFrame, so handle
        # this exact conventional name deterministically.  Keep descriptive
        # names such as ``pandas_df`` and figure objects conservative.
        is_canonical_df = isinstance(receiver, ast.Name) and receiver.id == "df"
        if not (is_canonical_df or _looks_like_spark_dataframe_expression(receiver)):
            continue
        segment = ast.get_source_segment(body, receiver)
        if not segment:
            continue
        start = offsets[node.lineno - 1] + node.col_offset
        end = offsets[node.end_lineno - 1] + node.end_col_offset
        replacements.append((start, end, f"display({segment})"))

    rewritten = body
    for start, end, replacement in sorted(replacements, reverse=True):
        rewritten = rewritten[:start] + replacement + rewritten[end:]
    return prefix + rewritten


def _rewrite_aidp_glue_location_spark_session(source: str) -> str:
    """Pass the notebook SparkSession explicitly to the AIDP Glue shim.

    ``SparkSession.getActiveSession()`` is thread-local and can return ``None``
    in AIDP notebook command contexts even though the kernel exposes a valid
    global ``spark`` object. Limit this rewrite to cells that directly import
    the AIDP shim (or use its qualified name), and leave local customer helpers
    with the same function name untouched.
    """
    import ast

    if "get_glue_table_s3_location" not in (source or "") or not _cell_is_python(source):
        return source

    prefix = ""
    body = source
    first_line, separator, remainder = source.partition("\n")
    if first_line.strip().lower() in {"%python", "%%python"}:
        prefix = first_line + separator
        body = remainder

    try:
        tree = ast.parse(body)
    except SyntaxError:
        return source

    direct_import = any(
        isinstance(node, ast.ImportFrom)
        and node.module == "aidp_compat"
        and any(
            alias.name == "get_glue_table_s3_location" and alias.asname is None
            for alias in node.names
        )
        for node in ast.walk(tree)
    )

    lines = body.splitlines(keepends=True)
    offsets = []
    offset = 0
    for line in lines:
        offsets.append(offset)
        offset += len(line)

    insertions = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        is_direct = (
            direct_import
            and isinstance(func, ast.Name)
            and func.id == "get_glue_table_s3_location"
        )
        is_qualified = (
            isinstance(func, ast.Attribute)
            and func.attr == "get_glue_table_s3_location"
            and isinstance(func.value, ast.Name)
            and func.value.id == "aidp_compat"
        )
        if not (is_direct or is_qualified):
            continue
        if len(node.args) >= 3 or any(keyword.arg == "spark" for keyword in node.keywords):
            continue
        if any(keyword.arg is None for keyword in node.keywords):
            continue
        if any(isinstance(argument, ast.Starred) for argument in node.args):
            continue

        start = offsets[node.lineno - 1] + node.col_offset
        end = offsets[node.end_lineno - 1] + node.end_col_offset
        segment = body[start:end]
        if not segment.endswith(")"):
            continue
        before_close = segment[:-1]
        last_nonspace = len(before_close.rstrip()) - 1
        if last_nonspace < 0:
            continue
        absolute_insert = start + last_nonspace + 1
        separator_text = (
            " spark=spark" if before_close[last_nonspace] == ","
            else ", spark=spark"
        )
        insertions.append((absolute_insert, separator_text))

    rewritten = body
    for position, insertion in sorted(insertions, reverse=True):
        rewritten = rewritten[:position] + insertion + rewritten[position:]
    return prefix + rewritten


_MIGRATION_TIME_DATA_GUARD_RE = re.compile(
    r"(?im)^\s*if\s+[^\n]*(?:\.empty|\bis\s+None\b)[^\n]*:\s*(?:#.*)?$"
)


def _introduces_migration_time_data_guard(baseline: str, candidate: str) -> bool:
    """Detect persisted skip/fallback logic invented for validation data gaps."""
    if not candidate or candidate == baseline:
        return False
    baseline_guards = len(_MIGRATION_TIME_DATA_GUARD_RE.findall(baseline or ""))
    candidate_guards = len(_MIGRATION_TIME_DATA_GUARD_RE.findall(candidate))
    if candidate_guards <= baseline_guards:
        return False
    lower = candidate.lower()
    return any(marker in lower for marker in (
        "migration time", "migration-time", "no live-flow data",
        "empty-data guard", "skipping",
    ))


# ── Subprocess pip install rewriter (Fix 7c-ext L2, 2026-07-28) ────────
#
# Rationale — Model_Monitoring_Generic_Job 2026-07-27 hang:
#   Customer notebook 001_library_importing.ipynb has an import_libraries()
#   function that on ImportError does subprocess.check_call([sys.executable,
#   '-m', 'pip', 'install', lib]) for each missing library, then RECURSES.
#   On AIDP (restricted outbound), the pip subprocess is very slow. Migration
#   was blocked for 17 minutes on this one cell until we manually installed
#   the packages via cluster libraries API.
#
# The dbx_export side (Fix 7c-ext L1) now catches these patterns at export
# time so the packages get bundled into pip_deps.txt and installed as cluster
# libraries. This function is the defensive backstop: rewrite any residual
# subprocess pip-install invocations in %python cells to a no-op so even if
# L1 missed a variant, the migration doesn't stall on runtime pip.
#
# Semantics:
#   - Only rewrites subprocess.<check_call|check_output|run|call|Popen>(
#     [..., 'pip', 'install', ...]) patterns.
#   - Skips inactive positions (string literals, comments) via a Python
#     active-position scanner.
#   - Preserves the containing try/except/for structure. The rewrite
#     substitutes the subprocess call itself, not the surrounding code.
#   - Combined with L1 (package pre-installed on cluster), the customer's
#     `try: import X` block succeeds first time — the rewrite is invisible.
#   - Without L1 (defensive fallback), the rewrite prevents the hang but
#     the subsequent `import X` still fails — Opus takes over cleanly.

# Anchor regex — finds the START of a subprocess pip-install call. The tail
# (from `\[...\]` through the matching `)` of the outer call) is found by a
# separate paren-balance walk in _rewrite_subprocess_pip_install so nested
# kwarg calls like `env=os.environ.copy()` don't confuse a naive `[^)]*?`.
_SUBPROCESS_PIP_ANCHOR_RE = re.compile(
    r"""subprocess\.(?:check_call|check_output|run|call|Popen)\s*\(\s*
        \[([^\[\]]*?)\]""",   # capture the arg-list content (no nested lists)
    re.VERBOSE | re.DOTALL,
)

# Simpler: os.system('pip install …') — a single string arg, no nested parens
# possible from the pip-command side (the string cannot contain `)` without
# breaking Python syntax anyway; the outer `)` closes the os.system call).
_OS_SYSTEM_PIP_INSTALL_RE = re.compile(
    r"""os\.system\s*\(\s*[fFrRbB]{0,2}['"][^'"]*?pip\s+install\s+[^'"]+['"]\s*\)""",
)


def _find_matching_paren(src: str, open_idx: int) -> int:
    """Given the index of an opening `(` in src, return the index of the
    matching `)`. Skips over parens inside string literals and comments.
    Returns -1 if no match found."""
    assert src[open_idx] == "("
    depth = 1
    i = open_idx + 1
    n = len(src)
    while i < n:
        c = src[i]
        # Comment — skip to end of line
        if c == "#":
            j = src.find("\n", i)
            i = n if j == -1 else j + 1
            continue
        # Triple-quoted string (both flavours)
        if (c in ('"', "'") and i + 2 < n and src[i + 1] == c and src[i + 2] == c):
            marker = c * 3
            j = src.find(marker, i + 3)
            i = n if j == -1 else j + 3
            continue
        # Single-quoted string (escape-aware, terminates on unescaped newline
        # to match Python's single-line-string semantics)
        if c in ('"', "'"):
            j = i + 1
            while j < n:
                if src[j] == "\\":
                    j += 2
                    continue
                if src[j] == c or src[j] == "\n":
                    break
                j += 1
            i = n if j >= n else j + 1
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def _python_active_ranges(src: str) -> list:
    """Return (start, end) ranges outside Python string literals + comments.
    Mirrors _scala_active_ranges but for Python: `#` line comments,
    `'''...'''` / `\"\"\"...\"\"\"` triple-quoted, `'...'` / `"..."` single.
    Escape-char aware for single-line strings.

    KNOWN LIMITATION (P2-2 from 2026-07-28 review, deferred): does NOT
    tokenize f-string interpolation `{...}`. `f"foo {bar['key']}"` will
    close the "string" at the inner `'` inside `bar['key']`, treat `key`
    as active code, then re-enter a string at the second `'`. In practice
    this only matters if the same cell has BOTH an f-string with nested
    quotes AND a subprocess pip install call — a rare combination — and
    the concrete failure mode is at most a spurious rewrite decision on
    ONE match. If encountered, either avoid the double-quoted key syntax
    (`bar[key]` variable, or single-quote outer f-string) or file this
    for a real f-string tokenizer upgrade."""
    ranges = []
    active_start = 0
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        # Line comment
        if c == '#':
            if i > active_start:
                ranges.append((active_start, i))
            j = src.find('\n', i)
            i = n if j == -1 else j + 1
            active_start = i
            continue
        # Triple-quoted string (both flavours)
        if (c in ('"', "'") and i + 2 < n
                and src[i + 1] == c and src[i + 2] == c):
            if i > active_start:
                ranges.append((active_start, i))
            marker = c * 3
            j = src.find(marker, i + 3)
            i = n if j == -1 else j + 3
            active_start = i
            continue
        # Single-quoted string
        if c in ('"', "'"):
            if i > active_start:
                ranges.append((active_start, i))
            j = i + 1
            while j < n:
                if src[j] == '\\':
                    j += 2
                    continue
                if src[j] == c:
                    break
                if src[j] == '\n':  # unterminated single-line string ends at \n
                    break
                j += 1
            i = n if j >= n else j + 1
            active_start = i
            continue
        i += 1
    if active_start < n:
        ranges.append((active_start, n))
    return ranges


def _pos_in_active_range(pos: int, ranges: list) -> bool:
    """True iff `pos` is inside one of the (start, end_exclusive) active
    ranges (i.e. outside every string literal and comment)."""
    for s, e in ranges:
        if s <= pos < e:
            return True
    return False


def _cell_is_python(src: str) -> bool:
    """A cell is treated as Python when its first non-empty line is
    `%python` OR when it carries no explicit magic (default). Non-Python
    magic cells (%scala, %sql, %r, %sh) short-circuit to False so the
    Python-specific active-position scanner doesn't misclassify their
    comments/strings."""
    first = src.lstrip()
    for magic in ("%scala", "%sql", "%r", "%sh", "%md", "%fs"):
        if first.startswith(magic):
            return False
    return True


def _rewrite_subprocess_pip_install(source: str) -> str:
    """Replace `subprocess.<...>([...pip install...])` and
    `os.system("pip install ...")` calls with `None` + explanatory comment.

    Only rewrites when:
      (a) The cell looks like Python (guards `%scala`/`%sql`/etc. cells
          whose comment syntax differs).
      (b) The match's opening position is in active code (not inside a
          Python string literal or `#` comment).
      (c) For subprocess: the pip anchor is INSIDE the args list AND the
          matching close-paren of the OUTER call can be found via
          paren-balance walk (handles nested kwarg calls like
          `env=os.environ.copy()` correctly — a P0 defect the initial
          regex-only implementation could not).
    """
    # Fast path: neither pattern anywhere → return unchanged. Case-insensitive
    # so `Pip Install X` (non-idiomatic but possible) still triggers the full
    # regex pass. The regexes themselves stay case-sensitive on 'pip'/'install'
    # (Python is case-sensitive; nobody writes `import Subprocess`) — the
    # case-insensitive fast-path is just a wider gate to hit the regex layer.
    _lower = source.lower()
    if "pip" not in _lower or "install" not in _lower:
        return source
    # Language guard — %scala / %sql etc. must not be scanned as Python
    if not _cell_is_python(source):
        return source
    if not (_SUBPROCESS_PIP_ANCHOR_RE.search(source)
            or _OS_SYSTEM_PIP_INSTALL_RE.search(source)):
        return source

    ranges = _python_active_ranges(source)
    if not ranges:
        return source

    _MARKER = ("None  # Oracle tool modification: pip install stripped — "
               "packages pre-installed via cluster libraries")

    # ── Collect all replacements as (start, end) pairs on the ORIGINAL source ──
    # This avoids the stale-ranges bug (P1) where sequential .sub() calls would
    # feed post-substitution positions to the second pass's active-range guard.
    subs: list = []

    # 1) subprocess anchor match, then paren-balance walk to find the true
    #    close of the outer call.
    for m in _SUBPROCESS_PIP_ANCHOR_RE.finditer(source):
        # Must start in active code
        if not _pos_in_active_range(m.start(), ranges):
            continue
        # Anchor guarantees '[...args...]' is captured; require the args to
        # contain both 'pip' AND 'install' as separate quoted literals.
        args_text = m.group(1)
        if not (
            re.search(r"""['"]pip['"]""", args_text)
            and re.search(r"""['"]install['"]""", args_text)
        ):
            continue
        # Find the `(` of the subprocess call — it's the char right after
        # `subprocess.<method>` (before optional whitespace). Search
        # backwards from m.start() to find it, but simpler: within m.group(0)
        # the `(` is at position (`subprocess.<method>`).find('('). Actually
        # `_SUBPROCESS_PIP_ANCHOR_RE` doesn't capture the `(`; recover from
        # the raw source between m.start() and m.end().
        open_paren_idx = source.find("(", m.start(), m.end())
        if open_paren_idx < 0:
            continue
        close_paren_idx = _find_matching_paren(source, open_paren_idx)
        if close_paren_idx < 0:
            # Unbalanced — bail (safer than emitting broken code)
            continue
        subs.append((m.start(), close_paren_idx + 1))

    # 2) os.system pip — single string arg, no nested parens possible on the
    #    pip side; the regex already ends at the outer `)`.
    for m in _OS_SYSTEM_PIP_INSTALL_RE.finditer(source):
        if _pos_in_active_range(m.start(), ranges):
            subs.append((m.start(), m.end()))

    if not subs:
        return source

    # Apply substitutions from END → START so earlier indices stay valid
    subs.sort(reverse=True)
    out = source
    for s, e in subs:
        out = out[:s] + _MARKER + out[e:]
    return out


_LINE_MAGIC_PIP_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?P<command>(?:%|!)pip[ \t]+install\b(?P<args>[^\n]*))$",
    re.MULTILINE | re.IGNORECASE,
)


def _parse_cluster_pip_specs(args_text: str) -> list[str]:
    """Return installable package specs while preserving version constraints."""
    import shlex

    try:
        tokens = shlex.split(args_text, posix=True)
    except ValueError:
        tokens = args_text.split()

    specs = []
    flags_with_values = {
        "-r", "--requirement", "-e", "--editable", "-c", "--constraint",
        "-f", "--find-links", "-i", "--index-url", "--extra-index-url",
    }
    index = 0
    while index < len(tokens):
        token = tokens[index].strip("'\"")
        if token in flags_with_values:
            index += 2
            continue
        if token.startswith("-"):
            index += 1
            continue
        if token.startswith("#") or token in {";", "&&", "||"}:
            break
        if token and "{" not in token and "}" not in token:
            specs.append(token)
        index += 1
    return specs


def _rewrite_embedded_pip_magics(source: str) -> str:
    """Neutralize ``%pip``/``!pip install`` lines embedded in Python cells.

    Package discovery/install happens before cell execution (exporter-generated
    requirements plus the executor's import scan).  Leaving an embedded IPython
    shell magic in a mixed Python cell is therefore both redundant and unsafe:
    AIDP can stop the cell at the magic, so later imports never establish their
    symbols even though the package itself was installed successfully.

    A cell containing only a pip magic is intentionally left unchanged for the
    dedicated cluster-libraries handler in ``process_notebook``.  In a mixed
    cell, each active pip-magic line is replaced by an indentation-preserving
    ``pass`` statement.  ``pass`` (rather than a comment) keeps suites such as
    ``except:`` and ``if:`` syntactically valid.  Matches inside comments and
    string literals are ignored, and the transformation is idempotent.
    """
    lower = source.lower()
    if "pip" not in lower or "install" not in lower or not _cell_is_python(source):
        return source

    matches = list(_LINE_MAGIC_PIP_RE.finditer(source))
    if not matches:
        return source

    active_ranges = _python_active_ranges(source)
    active_matches = [m for m in matches if _pos_in_active_range(m.start("command"), active_ranges)]
    if not active_matches:
        return source

    # Preserve the existing whole-cell handler, which performs the cluster API
    # install and records the cell as a package-management cell.  Comments and
    # blank lines do not make a pip-only cell "mixed".
    active_non_comment_lines = [
        line.strip()
        for line in source.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    if len(active_matches) == 1 and len(active_non_comment_lines) == 1:
        return source

    out = source
    for match in reversed(active_matches):
        original = match.group("command").rstrip()
        replacement = (
            f"{match.group('indent')}pass  # Oracle tool modification: "
            f"{original} stripped; package pre-installed via cluster libraries"
        )
        out = out[:match.start()] + replacement + out[match.end():]
    return out


_RECURSIVE_IMPORT_LIBRARIES_RE = re.compile(
    r"^(?P<indent>[ \t]+)import_libraries\(\)[ \t]*(?:#.*)?$",
    re.MULTILINE,
)


def _rewrite_recursive_import_libraries(source: str) -> str:
    """Replace recursive missing-library retries with a re-raise.

    Databricks helper cells commonly catch ImportError, attempt runtime pip,
    then recursively call ``import_libraries()``.  Runtime pip is stripped on
    AIDP because packages are installed through cluster libraries.  If a
    package is still missing, recursion repeats the same failure indefinitely.
    Re-raising preserves the original ModuleNotFoundError so the existing
    runtime auto-installer can identify the exact module and retry safely.

    Only indented recursive calls inside the canonical helper shape are
    changed; the unindented top-level invocation remains intact.
    """
    if "def import_libraries" not in source or "libraries_to_install" not in source:
        return source

    def _replace(match):
        return (
            f"{match.group('indent')}raise  # Oracle tool modification: "
            "cluster libraries are installed before execution; do not recurse"
        )

    return _RECURSIVE_IMPORT_LIBRARIES_RE.sub(_replace, source)


def _extract_notebook_imports(content: bytes) -> Set[str]:
    """Collect Python package imports from a downloaded notebook payload.

    This is used for direct ``%run`` children before Pass-2 execution.  Root
    cell plans intentionally stop analysis at ``%run`` cells, so without this
    aggregation imports inside child notebooks never reach the cluster-library
    preflight.  ``fuse_scanner.extract_imports`` handles nested imports and
    literal ``libraries_to_install`` lists deterministically.
    """
    from fuse_scanner import extract_imports

    try:
        notebook = json.loads(content.decode("utf-8") if isinstance(content, bytes) else content)
    except (AttributeError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
        return set()

    imports: Set[str] = set()
    for cell in notebook.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        if isinstance(source, list):
            source = "".join(source)
        stripped = (source or "").lstrip().lower()
        if stripped.startswith(("%scala", "%%scala", "%sql", "%%sql")):
            continue
        imports.update(extract_imports(source or ""))
    return imports
# ── entity_decrypt / entity_encrypt Taurus ARN injection (field-learned) ──────
# entity_decrypt/entity_encrypt are Navi Taurus JVM UDFs (com.navi.dp / DPUdfRegistrar)
# that need the AWS assumed-role ARN in the TAURUS_ARN JVM system property. On AIDP
# that property is unset (no instance role), so the UDF fails — and LAZILY, so the
# failure only surfaces at the first action (a write/createTable). Field-validated fix
# (Navi/Subhadip, job Top5_1_30_field; re-verified live 2026-08-07 on 5bbc9848 +
# 39adf6fa — real pincodes decrypted): set TAURUS_ARN on the driver AND re-set it on
# every executor JVM (via an `ensure_arn` Scala UDF wrapping the encrypted column)
# before the Taurus UDF runs. We inject this DETERMINISTICALLY — NOT via Opus guidance
# (which was unreliable and degraded to a masking comment-out) and NOT via an
# aidp_compat import — so every %scala cell using the Taurus UDFs gets it. The
# anti-masking guard (_reject_neutered_fix) is the backstop if this ever doesn't apply.
_ENTITY_CRYPTO_RE = re.compile(r'\b(?:entity_decrypt|entity_encrypt)\s*\(')


def _wrap_call_first_arg(source: str, func: str, wrapper: str) -> str:
    """Wrap the FIRST argument of every `func(...)` call in `wrapper(...)`.

    Balanced-paren + string aware, so a nested-comma arg like
    `entity_decrypt(get_json_object(source,'$.pinCode'), 'NLSP', ...)` wraps the whole
    first arg. Idempotent (skips an arg already wrapped in `wrapper(`). Only matches
    `func(` as a standalone call (preceding char not an identifier char)."""
    needle = func + "("
    out = []
    i, n = 0, len(source)
    while True:
        j = source.find(needle, i)
        if j < 0:
            out.append(source[i:])
            break
        if j > 0 and (source[j - 1].isalnum() or source[j - 1] == '_'):
            out.append(source[i:j + len(needle)])     # part of a larger identifier
            i = j + len(needle)
            continue
        out.append(source[i:j + len(needle)])          # text up to and incl. 'func('
        k = j + len(needle)
        depth, instr = 0, None
        while k < n:
            ch = source[k]
            if instr:
                if ch == instr and source[k - 1] != '\\':
                    instr = None
            elif ch in ("'", '"'):
                instr = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                if depth == 0:
                    break                              # single-arg call: end of args
                depth -= 1
            elif ch == ',' and depth == 0:
                break                                  # end of the first argument
            k += 1
        arg1 = source[j + len(needle):k]
        stripped = arg1.strip()
        if not stripped or stripped.startswith(wrapper + "("):
            out.append(arg1)                            # empty / already wrapped
        else:
            lead = arg1[:len(arg1) - len(arg1.lstrip())]
            trail = arg1[len(arg1.rstrip()):]
            out.append(f"{lead}{wrapper}({stripped}){trail}")
        i = k
    return "".join(out)


def _inject_taurus_arn(source: str) -> str:
    """Deterministically enable entity_decrypt/entity_encrypt in a %scala cell: set
    TAURUS_ARN + register the `ensure_arn` Scala UDF + wrap each Taurus-UDF first arg.
    No-op for non-%scala cells, cells without the Taurus UDFs, or already-instrumented
    cells (idempotent via the `ensure_arn` marker)."""
    if not source or not source.lstrip().startswith("%scala"):
        return source
    active = _active_lines(source)
    if not _ENTITY_CRYPTO_RE.search(active) or "ensure_arn" in active:
        return source
    try:
        from constants import TAURUS_ARN as _ARN
    except Exception:
        return source            # ARN unavailable → leave as-is (Opus + anti-masking guard handle)
    wrapped = _wrap_call_first_arg(source, "entity_decrypt", "ensure_arn")
    wrapped = _wrap_call_first_arg(wrapped, "entity_encrypt", "ensure_arn")
    setup = []
    if "org.apache.spark.sql.functions.udf" not in wrapped:
        setup.append('import org.apache.spark.sql.functions.udf  // Oracle tool modification: entity_decrypt/encrypt TAURUS_ARN support (field-validated)')
    setup.append(f'System.setProperty("TAURUS_ARN", "{_ARN}")  // Oracle tool modification: Taurus assumed-role ARN (unset on AIDP; from constants.TAURUS_ARN)')
    setup.append(f'spark.udf.register("ensure_arn", udf((data: String) => {{ if (System.getProperty("TAURUS_ARN") == null) System.setProperty("TAURUS_ARN", "{_ARN}"); data }}))  // Oracle tool modification: re-set ARN on each executor JVM before entity_decrypt runs')
    lines = wrapped.split("\n")
    insert_idx = None
    for idx, ln in enumerate(lines):
        st = ln.strip()
        if "DPUdfRegistrar.registerUdf" in st and not st.startswith("//"):
            insert_idx = idx + 1
            break
    if insert_idx is None:
        insert_idx = 1 if lines and lines[0].strip().startswith("%scala") else 0
    lines.insert(insert_idx, "\n".join(setup))
    return "\n".join(lines)


_PANDAS2_CSI_CALC = '''def CSI_calc(data1, data2, dec_sm, model_cols_input):
    """Calculate CSI with pandas-2-safe indexing and concatenation."""
    count_sm = 0
    csi_mod_vs_oot = pd.DataFrame()
    var_issues = []
    for var in model_cols_input:
        try:
            count_sm = count_sm + 1
            temp = data1[[var]].copy()
            temp_oot = data2[[var]].copy()
            if len(temp[temp[var] == 0]) > 0:
                temp_0 = temp[temp[var] == 0].copy()
                temp_non0 = temp[temp[var] != 0].copy()
                temp_non0['decile'] = pd.qcut(temp[var], dec_sm, duplicates='drop')
                temp_0['decile'] = '[0]'
                temp = pd.concat([temp_0, temp_non0])
            else:
                temp['decile'] = pd.qcut(temp[var], dec_sm, duplicates='drop')
            if len(temp['decile'].drop_duplicates()) < 2:
                temp['decile'] = temp[var].apply(lambda x: 'value_' + str(x))
            bins_training = temp.groupby('decile', as_index=False).agg({var: 'min'})
            bins_training = bins_training.sort_values(by=[var]).reset_index(drop=True)
            if bins_training[var].iloc[0] > 0:
                bins_training.at[0, var] = 0
            temp_oot['decile'] = None
            for i in range(len(bins_training)):
                key = str(bins_training['decile'].iloc[i])
                value = bins_training[var].iloc[i]
                if key == '[0]':
                    temp_oot.loc[temp_oot[var] == value, 'decile'] = key
                else:
                    temp_oot.loc[temp_oot[var] >= value, 'decile'] = key
            temp_oot['decile'] = temp_oot['decile'].fillna('Unknown')
            t1 = temp['decile'].value_counts().reset_index()
            t1.columns = ['bins', 'count_oot1']
            t1_oot = temp_oot['decile'].value_counts().reset_index()
            t1_oot.columns = ['bins', 'count_oot2']
            t1_all = t1.merge(t1_oot, on='bins', how='outer', indicator=True)
            for j, row in t1_all.iterrows():
                if row['_merge'] == 'left_only':
                    t1_all.at[j, 'count_oot2'] = 0
                elif row['_merge'] == 'right_only':
                    t1_all.at[j, 'count_oot1'] = 0
            t1_all['pct_oot1'] = t1_all['count_oot1'].apply(
                lambda x: float(x) / t1_all['count_oot1'].sum()
            )
            t1_all['pct_oot2'] = t1_all['count_oot2'].apply(
                lambda x: float(x) / t1_all['count_oot2'].sum()
            )
            t1_all['diff'] = t1_all['pct_oot1'] - t1_all['pct_oot2']
            t1_all['log'] = np.nan
            both = t1_all['_merge'] == 'both'
            t1_all.loc[both, 'log'] = t1_all[both].apply(
                lambda x: np.log(x.pct_oot1 / x.pct_oot2), axis=1
            )
            t1_all.loc[t1_all['_merge'] == 'left_only', 'log'] = 1
            t1_all['csi_decile'] = t1_all['diff'] * t1_all['log']
            t1_all['variable_name'] = var
            csi_mod_vs_oot = pd.concat(
                [csi_mod_vs_oot, t1_all], ignore_index=True
            )
        except Exception:
            var_issues.append(var)
    return (csi_mod_vs_oot, var_issues)'''


def _rewrite_pandas2_csi_calc(source: str) -> str:
    """Replace the canonical legacy ``CSI_calc`` with its tested pandas-2 form."""
    import ast

    if not source or "def CSI_calc(" not in source or not _cell_is_python(source):
        return source

    prefix = ""
    body = source
    first_line, separator, remainder = source.partition("\n")
    if first_line.strip().lower() in {"%python", "%%python"}:
        prefix = first_line + separator
        body = remainder
    try:
        tree = ast.parse(body)
    except SyntaxError:
        return source

    lines = body.splitlines(keepends=True)
    offsets, offset = [], 0
    for line in lines:
        offsets.append(offset)
        offset += len(line)

    replacements = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef) or node.name != "CSI_calc":
            continue
        if [arg.arg for arg in node.args.args] != [
            "data1", "data2", "dec_sm", "model_cols_input"
        ]:
            continue
        segment = ast.get_source_segment(body, node) or ""
        modern_markers = (
            "t1.columns = ['bins', 'count_oot1']",
            "t1_oot.columns = ['bins', 'count_oot2']",
            "csi_mod_vs_oot = pd.concat(",
            ".loc[both, 'log']",
        )
        if all(marker in segment for marker in modern_markers):
            continue
        legacy_markers = (
            "pd.qcut",
            "value_counts()",
            "count_oot1",
            "count_oot2",
            "csi_decile",
            "var_issues",
        )
        if not all(marker in segment for marker in legacy_markers):
            continue
        start = offsets[node.lineno - 1] + node.col_offset
        end = offsets[node.end_lineno - 1] + node.end_col_offset
        replacements.append((start, end, _PANDAS2_CSI_CALC))

    rewritten = body
    for start, end, replacement in sorted(replacements, reverse=True):
        rewritten = rewritten[:start] + replacement + rewritten[end:]
    return prefix + rewritten


def _apply_field_learned_swaps(source: str) -> str:
    """Run all field-learned deterministic swaps (Navi manual-improvements sheet).

    Called in BOTH the parent path (_rewrite_internal_paths) and the child-inline
    path so a %run/notebook.run child cell gets the same proactive treatment.
    Idempotent.
    """
    # Latent AWS wrappers must be converted before their definition cells are
    # execute-verified.  A bare ``def`` succeeds without touching boto3, which
    # previously let read_data_from_s3 survive in migrated child notebooks.
    source = _rewrite_read_data_from_s3_wrapper(source)
    source = _comment_out_top_level_aws_imports(source)
    # Child notebooks use this shared helper but historically skipped the
    # parent-only S3 translation stage.  Apply it here as well; the transform is
    # idempotent and uses the authoritative bucket/namespace mapping.
    source = _apply_s3_translations(source)
    source = _rewrite_transformers_adamw(source)
    source = _comment_out_unsupported_magics(source)
    source = _rewrite_spark_dataframe_display(source)
    source = _rewrite_aidp_glue_location_spark_session(source)
    # Compatibility-only rewrite: preserve source data selection and business logic.
    source = _rewrite_pandas2_csi_calc(source)
    # Fix 7c-ext L2: strip runtime subprocess pip install (packages pre-installed
    # at cluster level via L1's pip_deps.txt aggregation). Prevents the
    # Model_Mon 001_library_importing.ipynb 17-minute hang.
    source = _rewrite_subprocess_pip_install(source)
    # Fix 7c-ext L3: the whole-cell pip handler below cannot see an indented
    # magic such as ``except: !pip install pulp``.  Strip those embedded
    # commands before the full cell is executed, preserving suite syntax with
    # ``pass``.  The package was already discovered/installed in Pass 1.
    source = _rewrite_embedded_pip_magics(source)
    # A stripped runtime-pip branch must not recursively retry the same failed
    # imports forever. Re-raise the original ModuleNotFoundError so the normal
    # cluster-level auto-install path can act on it.
    source = _rewrite_recursive_import_libraries(source)
    # entity_decrypt/entity_encrypt: inject TAURUS_ARN + ensure_arn deterministically
    # so the Taurus UDFs authenticate on AIDP (else they fail lazily at the first write).
    source = _inject_taurus_arn(source)
    return source


# ── Auto dbutils Import Injection ─────────────────────────────────────

_AIDP_IMPORT_LINE = (
    "from aidp_compat import dbutils, displayHTML, sql, translate_path"
    "  # Oracle tool modification: added by migration tool\n"
)


# ── OCI-SDK Scala dbutils.fs.ls helper ────────────────────────────────
#
# AIDP's Scala kernel has NO native `dbutils` (unlike Databricks). Scala
# cells that call `dbutils.fs.ls(...)` fail with `not found: value dbutils`.
#
# Rewrite strategy (deterministic, no Opus):
#   1. If any %scala cell in the notebook contains `dbutils.fs.ls(` in an
#      ACTIVE (non-string, non-comment) position → inject the SDK helper as
#      a top-of-notebook %scala cell.
#   2. Rewrite every ACTIVE `dbutils.fs.ls(` → `OciFs.ls(` in %scala cells.
#
# The helper is wrapped in `object OciFs` so REPL redefinition (which
# happens when a %run child ALSO has the helper injected) shadows silently
# — a plain `case class FileInfo` at top level would create a new nominal
# type on redefinition, breaking parent-created values.
#
# API-key auth via `OCI_CONFIG_PATH`. Semantics match Databricks: throws
# FileNotFoundException on missing path, IllegalArgumentException on
# non-oci:// URI.
#
# TODO(credential-store): the default value below is a customer-managed path
# (Navi convention: `/Workspace/<customer>-connection-keys/Config`). Not
# injectable via env var today because cluster init runs pre-user-shell, so
# the OCI config file must already be at a known path when the Scala helper
# is loaded. Move to a credential-store lookup (OCI Vault / AIDP secrets)
# in a future release so this path convention doesn't live in production
# code. Callers can override the constant before importing this module for
# a per-customer path in the interim.
OCI_CONFIG_PATH = "/Workspace/sachin-connection-keys/Config"


def _oci_fs_ls_helper_source(config_path: str) -> str:
    """Return the %scala cell source defining `object OciFs`. Config path is
    interpolated into the Scala string literal — escape any `"` or `\\` first
    so a customer path with those characters can't break Scala compilation."""
    safe = config_path.replace("\\", "\\\\").replace('"', '\\"')
    return (
        '%scala\n'
        '// Oracle tool modification: OCI SDK-based dbutils.fs.ls replacement.\n'
        '// AIDP Scala kernel has no native dbutils; this helper (OCI Java SDK,\n'
        '// API-key auth) returns FileInfo-shaped rows and throws\n'
        '// FileNotFoundException on missing path (Databricks parity for\n'
        '// try/catch patterns like isS3PathValid). Wrapped in `object OciFs`\n'
        '// so REPL redefinition on %run child inlining is silent shadowing.\n'
        'import scala.jdk.CollectionConverters._\n'
        'import com.oracle.bmc.auth.ConfigFileAuthenticationDetailsProvider\n'
        'import com.oracle.bmc.objectstorage.ObjectStorageClient\n'
        'import com.oracle.bmc.objectstorage.requests.{ListObjectsRequest, HeadObjectRequest}\n'
        '\n'
        'object OciFs {\n'
        '  case class FileInfo(path: String, name: String, size: Long, '
        'modificationTime: Long, isDir: Boolean, isFile: Boolean)\n'
        '\n'
        '  lazy val client: ObjectStorageClient = try {\n'
        '    val provider = new ConfigFileAuthenticationDetailsProvider(\n'
        f'      "{safe}", "DEFAULT")\n'
        '    ObjectStorageClient.builder().build(provider)\n'
        '  } catch {\n'
        '    case e: Throwable =>\n'
        '      throw new RuntimeException(\n'
        '        "OciFs auth init failed. Check that the OCI config file exists at " +\n'
        f'        "{safe}" + " with a valid [DEFAULT] profile (tenancy, user, fingerprint, key_file, region). Root cause: " +\n'
        '        e.getMessage, e)\n'
        '  }\n'
        '\n'
        '  def ls(uri: String): Seq[FileInfo] = {\n'
        '    val m = "^oci://([^@]+)@([^/]+)/(.*)$".r.findFirstMatchIn(uri).getOrElse {\n'
        '      throw new IllegalArgumentException(\n'
        '        "OciFs.ls: URI must be oci://<bucket>@<namespace>/<key> — got: " + uri + \n'
        '        ". If this was s3://, dbfs:// or /Volumes, the migration should have translated it. " +\n'
        '        "Check the bucket-mapping / _apply_s3_translations output for this notebook.")\n'
        '    }\n'
        '    val bucket = m.group(1); val ns = m.group(2)\n'
        '    var key = m.group(3)\n'
        '    val originalKey = key\n'
        '    if (key.nonEmpty && !key.endsWith("/")) key = key + "/"\n'
        '\n'
        '    val out = new scala.collection.mutable.ArrayBuffer[FileInfo]()\n'
        '    var start: String = null\n'
        '    var first = true\n'
        '    while (first || (start != null && start.nonEmpty)) {\n'
        '      first = false\n'
        '      val req = ListObjectsRequest.builder()\n'
        '        .namespaceName(ns).bucketName(bucket)\n'
        '        .prefix(if (key.isEmpty) null else key)\n'
        '        .delimiter("/")\n'
        '        .fields("name,size,timeModified")\n'
        '        .start(start)\n'
        '        .build()\n'
        '      val resp = client.listObjects(req).getListObjects\n'
        '      val objs = resp.getObjects\n'
        '      if (objs != null) objs.asScala.foreach { o =>\n'
        '        val name = if (key.nonEmpty && o.getName.startsWith(key)) o.getName.substring(key.length) else o.getName\n'
        '        if (name.nonEmpty)\n'
        '          out += FileInfo(s"oci://$bucket@$ns/${o.getName}", name,\n'
        '            Option(o.getSize).map(_.longValue).getOrElse(0L),\n'
        '            Option(o.getTimeModified).map(_.getTime).getOrElse(0L),\n'
        '            false, true)\n'
        '      }\n'
        '      val prefixes = resp.getPrefixes\n'
        '      if (prefixes != null) prefixes.asScala.foreach { p =>\n'
        '        val name = if (key.nonEmpty && p.startsWith(key)) p.substring(key.length) else p\n'
        '        out += FileInfo(s"oci://$bucket@$ns/$p", name.stripSuffix("/"), 0L, 0L, true, false)\n'
        '      }\n'
        '      start = resp.getNextStartWith\n'
        '    }\n'
        '\n'
        '    if (out.isEmpty && originalKey.nonEmpty && !originalKey.endsWith("/")) {\n'
        '      try {\n'
        '        val head = client.headObject(\n'
        '          HeadObjectRequest.builder().namespaceName(ns).bucketName(bucket).objectName(originalKey).build())\n'
        '        val size = Option(head.getContentLength).map(_.longValue).getOrElse(0L)\n'
        '        out += FileInfo(s"oci://$bucket@$ns/$originalKey", originalKey.split("/").last, size, 0L, false, true)\n'
        '      } catch { case _: Throwable => /* fall through — file not found */ }\n'
        '    }\n'
        '    if (out.isEmpty)\n'
        '      throw new java.io.FileNotFoundException(s"Path does not exist: $uri")\n'
        '    out.toSeq\n'
        '  }\n'
        '}\n'
    )


def _scala_active_ranges(src: str) -> list:
    """Return sorted list of (start, end_exclusive) ranges that are OUTSIDE
    string literals and comments in Scala source. Handles: `//` line, `/* */`
    block (nesting NOT supported — rare in migrated notebooks), `" "` string
    with escape, `""" """` triple string."""
    ranges = []
    active_start = 0
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == '/' and i + 1 < n and src[i + 1] == '/':
            if i > active_start:
                ranges.append((active_start, i))
            j = src.find('\n', i)
            i = n if j == -1 else j + 1
            active_start = i
            continue
        if c == '/' and i + 1 < n and src[i + 1] == '*':
            if i > active_start:
                ranges.append((active_start, i))
            j = src.find('*/', i + 2)
            i = n if j == -1 else j + 2
            active_start = i
            continue
        if c == '"' and i + 2 < n and src[i + 1] == '"' and src[i + 2] == '"':
            if i > active_start:
                ranges.append((active_start, i))
            j = src.find('"""', i + 3)
            i = n if j == -1 else j + 3
            active_start = i
            continue
        if c == '"':
            if i > active_start:
                ranges.append((active_start, i))
            j = i + 1
            while j < n:
                if src[j] == '\\':
                    j += 2
                    continue
                if src[j] == '"':
                    break
                j += 1
            i = n if j >= n else j + 1
            active_start = i
            continue
        i += 1
    if active_start < n:
        ranges.append((active_start, n))
    return ranges


_SCALA_DBUTILS_FS_LS_RE = re.compile(r'\bdbutils\.fs\.ls\s*\(')
# Also detect the POST-rewrite form. Used by save-back to decide whether the
# helper cell needs to be injected — the on-failure retry-loop hook rewrites
# `dbutils.fs.ls(` → `OciFs.ls(` in-place BEFORE cells reach save-back, so a
# saved cell may only carry the OciFs.ls form yet still need the helper.
_SCALA_OCIFS_LS_RE = re.compile(r'\bOciFs\.ls\s*\(')


def _has_active_dbutils_fs_ls(src: str) -> bool:
    """True iff `dbutils.fs.ls(` appears in an active position in the Scala source."""
    for s, e in _scala_active_ranges(src):
        if _SCALA_DBUTILS_FS_LS_RE.search(src, s, e):
            return True
    return False


def _has_active_ocifs_ls(src: str) -> bool:
    """True iff `OciFs.ls(` appears in an active position in the Scala source.
    Used by save-back injection gate — a retry-loop hook that rewrote cells
    in place leaves OciFs.ls calls that need the helper definition present."""
    for s, e in _scala_active_ranges(src):
        if _SCALA_OCIFS_LS_RE.search(src, s, e):
            return True
    return False


def _rewrite_dbutils_fs_ls_active(src: str) -> str:
    """Replace `dbutils.fs.ls(` with `OciFs.ls(` in active positions only."""
    ranges = _scala_active_ranges(src)
    if not ranges:
        return src
    out = []
    last = 0
    for s, e in ranges:
        out.append(src[last:s])
        out.append(_SCALA_DBUTILS_FS_LS_RE.sub("OciFs.ls(", src[s:e]))
        last = e
    out.append(src[last:])
    return "".join(out)


def _cell_looks_scala(src: str) -> bool:
    """A code cell is treated as Scala when its first non-empty line is `%scala`."""
    return src.lstrip().startswith("%scala")


def _ensure_oci_fs_ls_helper(cells: list, config_path: str = None) -> list:
    """Inject the `OciFs` helper object and rewrite active `dbutils.fs.ls(`
    calls in `%scala` cells. Idempotent."""
    if config_path is None:
        config_path = OCI_CONFIG_PATH

    # Already injected? (idempotent across repeated saves + re-migration)
    for c in cells:
        if c.get("cell_type") == "code" and "object OciFs" in "".join(c.get("source", [])):
            return cells

    # Two triggers for needing the helper:
    #   1) An unresolved `dbutils.fs.ls(` — we need to rewrite AND define OciFs
    #   2) An already-rewritten `OciFs.ls(` (from the retry-loop hook mutating
    #      current_code in place) — code will call OciFs but the delivered
    #      artifact would have no definition without this branch. That was the
    #      P0 bug: without checking case (2), save-back saw only OciFs.ls calls
    #      and skipped injection, producing broken notebooks.
    needs_helper = False
    for c in cells:
        if c.get("cell_type") != "code":
            continue
        src = "".join(c.get("source", []))
        if _cell_looks_scala(src) and (
            _has_active_dbutils_fs_ls(src) or _has_active_ocifs_ls(src)
        ):
            needs_helper = True
            break
    if not needs_helper:
        return cells

    for c in cells:
        if c.get("cell_type") != "code":
            continue
        src = "".join(c.get("source", []))
        if _cell_looks_scala(src) and _has_active_dbutils_fs_ls(src):
            c["source"] = [_rewrite_dbutils_fs_ls_active(src)]

    helper_cell = {
        "cell_type": "code",
        "metadata": {},
        "execution_count": None,
        "outputs": [],
        "source": [_oci_fs_ls_helper_source(config_path)],
    }
    insert_at = next(
        (i for i, c in enumerate(cells) if c.get("cell_type") == "code"), 0
    )
    cells.insert(insert_at, helper_cell)
    tprint(f"  [scala_oci_fs_ls] injected OciFs helper + rewrote dbutils.fs.ls calls")
    return cells


# ── Option C: on-failure deterministic rewrite for dbutils.fs.ls ──────
#
# Preserves execute-first: cell runs as-is → if it fails with the specific
# "not found: value dbutils" signature AND contains an active dbutils.fs.ls,
# apply the deterministic rewrite BEFORE calling Opus. Saves ~90k tokens per
# occurrence.
#
# AIDP Scala kernel returns status="ok" even when the cell had a compile
# error — the error text is in the output stream. Predicate scans output
# text, not status.

_DBUTILS_NOT_DEFINED_RE = re.compile(
    r"not found:\s*value\s+dbutils",
    re.IGNORECASE,
)

# `Command ID <uuid> failed with` is AIDP's Scala compile-error wrapper. Same
# marker `_inline_child_notebook` (line 7085) and `process_notebook`'s scala
# has_error (line 8299) both use. Retry-success check must reject it too;
# without this a wrapped compile failure would be falsely marked success.
_SCALA_COMMAND_FAILED_RE = re.compile(r"Command ID [0-9a-fA-F-]+ failed with")

# Positive-assertion marker printed at end of the bootstrap cell. Confirms
# OciFs was actually defined — a bootstrap output that's missing this marker
# (e.g. missing SDK jar, invalid config path, compile error in the helper)
# indicates a failed bootstrap. Predicate-based failure detection alone can
# miss these because they don't produce the specific "not found: value
# dbutils" text.
_OCIFS_BOOTSTRAP_MARKER = "OCIFS_BOOTSTRAP_OK"


def _cell_failed_with_dbutils_not_defined(output: str) -> bool:
    """True iff cell output indicates the Scala kernel could not resolve
    `dbutils` (the specific failure our deterministic rewrite can fix)."""
    return bool(output) and bool(_DBUTILS_NOT_DEFINED_RE.search(output))


async def _ensure_scala_ocifs_bootstrap(session, config_path: str = None) -> bool:
    """Ensure `object OciFs` is defined on the current Scala kernel and return
    True on success.

    NOT cached via a session flag: the earlier flag-based cache was defeated
    by `session.force_reconnect()` — the flag survived but the JVM did not,
    so subsequent hook calls short-circuited while OciFs was actually gone
    (P2 defect). Always executing the bootstrap costs ~200ms per fix call and
    is silently idempotent (Scala REPL rebinds `object OciFs` on redefinition).

    Positive-assertion completion check: the helper source ends with
    `println("{_OCIFS_BOOTSTRAP_MARKER}")`. Only if that marker appears in
    output do we consider bootstrap successful — catches missing-SDK-jar
    and bad-config-path failures that the dbutils-not-defined predicate
    would miss (P2 defect).
    """
    if config_path is None:
        config_path = OCI_CONFIG_PATH
    # Helper source ends with the marker print — see _oci_fs_ls_helper_source.
    src = _oci_fs_ls_helper_source(config_path) + f'println("{_OCIFS_BOOTSTRAP_MARKER}")\n'
    try:
        result = await session.execute(src, timeout=45)
        output = format_outputs(result.get("outputs", []))
        if _OCIFS_BOOTSTRAP_MARKER not in (output or ""):
            tprint(f"  [ocifs_bootstrap] FAILED — marker missing, will fall through to Opus. "
                   f"output tail: {(output or '')[-300:]}")
            return False
        tprint(f"  [ocifs_bootstrap] OciFs helper installed / re-installed on kernel")
        return True
    except Exception as e:
        tprint(f"  [ocifs_bootstrap] EXCEPTION: {e!r}")
        return False


async def _try_deterministic_dbutils_fs_ls_fix(
    session, current_code: str, output: str, timeout: int = 14400,
):
    """Option C hook — call ONLY when a Scala cell has failed. If the failure
    matches the dbutils-not-defined signature AND the code has an active
    dbutils.fs.ls, bootstrap OciFs, rewrite the cell, and retry.

    Returns:
      - (True, new_code, new_result) — deterministic fix succeeded; caller
        should treat this attempt as passing and skip Opus.
      - (False, current_code, None) — hook did not apply; caller proceeds
        to Opus as before.
    """
    if not _cell_looks_scala(current_code):
        return (False, current_code, None)
    if not _cell_failed_with_dbutils_not_defined(output):
        return (False, current_code, None)
    if not _has_active_dbutils_fs_ls(current_code):
        return (False, current_code, None)

    if not await _ensure_scala_ocifs_bootstrap(session):
        return (False, current_code, None)

    fixed = _rewrite_dbutils_fs_ls_active(current_code)
    if fixed == current_code:
        return (False, current_code, None)

    try:
        result = await session.execute(fixed, timeout=timeout)
    except Exception as e:
        tprint(f"  [ocifs_hook] retry threw {e!r} — falling through to Opus")
        return (False, current_code, None)
    retry_status = result.get("status", "error")
    retry_output = format_outputs(result.get("outputs", []))
    # Retry-success gate — must reject the SAME markers the surrounding
    # retry loops treat as failure. AIDP reports Scala compile errors as
    # status='ok' wrapped in either "Failing command:" or "Command ID
    # <uuid> failed with" (both appear in the wild — see line ~8299 and
    # ~7085 has_error checks). Without matching both, a wrapped compile
    # failure would be falsely reported as success and bypass Opus.
    if retry_status == "ok" and not (
        _DBUTILS_NOT_DEFINED_RE.search(retry_output or "")
        or "Failing command:" in (retry_output or "")
        or _SCALA_COMMAND_FAILED_RE.search(retry_output or "")
    ):
        tprint(f"  [ocifs_hook] deterministic fix succeeded (dbutils.fs.ls → OciFs.ls)")
        return (True, fixed, result)
    tprint(f"  [ocifs_hook] deterministic fix retry FAILED — falling through to Opus. output tail: {(retry_output or '')[-200:]}")
    return (False, current_code, None)


# Known Databricks implicit imports that AIDP requires explicitly.
# Format: (usage_pattern_regex, import_line_to_add, language)
# language: 'python' | 'scala' — scala entries only applied to %scala cells.
_IMPLICIT_IMPORT_RULES: list = [
    # ── Scala: org.json (Databricks pre-imports, AIDP does not) ──────────────
    (r'\bJSONObject\b',   "import org.json.JSONObject  // Oracle tool modification: added missing import",   "scala"),
    (r'\bJSONArray\b',    "import org.json.JSONArray  // Oracle tool modification: added missing import",    "scala"),
    (r'\bJSONException\b',"import org.json.JSONException  // Oracle tool modification: added missing import","scala"),
    # ── Scala: common Databricks-pre-available Spark/Java ────────────────────
    (r'\bSimpleDateFormat\b',
     "import java.text.SimpleDateFormat  // Oracle tool modification: added missing import", "scala"),
    (r'\bArrayBuffer\b',
     "import scala.collection.mutable.ArrayBuffer  // Oracle tool modification: added missing import", "scala"),
    (r'\bBase64\b',
     "import java.util.Base64  // Oracle tool modification: added missing import", "scala"),
    (r'(?<![\w.])pd\.',
     "import pandas as pd  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])np\.',
     "import numpy as np  # Oracle tool modification: added missing import", "python"),
    # ── Python: common names used without import in Databricks notebooks ──────
    (r'\bOrderedDict\b(?!\s*=)',
     "from collections import OrderedDict  # Oracle tool modification: added missing import", "python"),
    (r'\bdefaultdict\b(?!\s*=)',
     "from collections import defaultdict  # Oracle tool modification: added missing import", "python"),
    (r'\bCounter\b(?!\s*=)',
     "from collections import Counter  # Oracle tool modification: added missing import", "python"),
    (r'\bnamedtuple\b',
     "from collections import namedtuple  # Oracle tool modification: added missing import", "python"),
    (r'\bdatetime\b(?!\s*=)(?!\.)',
     "from datetime import datetime  # Oracle tool modification: added missing import", "python"),
    (r'\btimedelta\b(?!\s*=)',
     "from datetime import timedelta  # Oracle tool modification: added missing import", "python"),
    (r'\bdate\b(?!\s*=)(?!time)(?!\.)',
     "from datetime import date  # Oracle tool modification: added missing import", "python"),
    # Spark SQL functions are implicitly available in many Databricks kernels,
    # but AIDP requires explicit imports when they are used without an `F.`
    # prefix. Keep these as individual rules so we only add what the cell uses.
    (r'(?<![\w.])to_date\b(?!\s*=)',
     "from pyspark.sql.functions import to_date  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])to_timestamp\b(?!\s*=)',
     "from pyspark.sql.functions import to_timestamp  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])regexp_extract\b(?!\s*=)',
     "from pyspark.sql.functions import regexp_extract  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])regexp_replace\b(?!\s*=)',
     "from pyspark.sql.functions import regexp_replace  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])input_file_name\b(?!\s*=)',
     "from pyspark.sql.functions import input_file_name  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])date_format\b(?!\s*=)',
     "from pyspark.sql.functions import date_format  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])unix_timestamp\b(?!\s*=)',
     "from pyspark.sql.functions import unix_timestamp  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])from_unixtime\b(?!\s*=)',
     "from pyspark.sql.functions import from_unixtime  # Oracle tool modification: added missing import", "python"),
    # UDF family — Databricks pre-imports these; AIDP needs them explicit when used
    # bare (no F. prefix). Distinctive names (low collision risk with user vars).
    (r'(?<![\w.])udf\b(?!\s*=)(?!\.)',
     "from pyspark.sql.functions import udf  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])pandas_udf\b(?!\s*=)(?!\.)',
     "from pyspark.sql.functions import pandas_udf  # Oracle tool modification: added missing import", "python"),
    (r'(?<![\w.])broadcast\b(?!\s*=)(?!\.)',
     "from pyspark.sql.functions import broadcast  # Oracle tool modification: added missing import", "python"),
]


_PYSPARK_FUNCTION_IMPORT_RE = re.compile(
    r'^\s*from\s+pyspark\.sql\.functions\s+import\s+(.+?)\s*$', re.MULTILINE)


def _has_pyspark_function_import(source: str, symbol: str) -> bool:
    """Return whether a bare Spark SQL function is already imported.

    Supports both a one-symbol import and a comma-separated import list. This
    avoids duplicate injections when an operator or an earlier migration pass
    grouped several functions into one import statement.
    """
    for match in _PYSPARK_FUNCTION_IMPORT_RE.finditer(source):
        imported = match.group(1).split("#", 1)[0]
        if re.search(rf'\b{re.escape(symbol)}\b', imported):
            return True
    return False


def _python_import_bound_names(import_token: str) -> Set[str]:
    """Return the local names bound by one Python import statement.

    The implicit-import rules include both ``import X as Y`` and
    ``from X import Y`` forms.  Treating only aliases as bound names can
    overwrite a customer variable such as ``date`` that an earlier notebook
    cell deliberately assigned.  Parse the statement so every import form
    follows normal Python binding semantics.
    """
    try:
        tree = ast.parse(import_token)
    except SyntaxError:
        return set()
    if len(tree.body) != 1:
        return set()

    node = tree.body[0]
    if isinstance(node, ast.Import):
        return {
            alias.asname or alias.name.split(".")[0]
            for alias in node.names
        }
    if isinstance(node, ast.ImportFrom):
        return {
            alias.asname or alias.name
            for alias in node.names
            if alias.name != "*"
        }
    return set()


def _python_active_source(source: str) -> str:
    """Return Python source with comments and string literals masked.

    Regex-only detection treats SQL text and diagnostic messages as real symbol
    usage. ``tokenize`` keeps executable identifiers while removing those
    inert mentions. If the candidate is temporarily incomplete, fall back to
    the conservative legacy stripping rather than failing migration.
    """
    import io
    import tokenize

    masked_types = {tokenize.COMMENT, tokenize.STRING}
    for name in ("FSTRING_START", "FSTRING_MIDDLE", "FSTRING_END"):
        token_type = getattr(tokenize, name, None)
        if token_type is not None:
            masked_types.add(token_type)

    try:
        tokens = []
        for token_info in tokenize.generate_tokens(io.StringIO(source).readline):
            if token_info.type in masked_types:
                token_info = tokenize.TokenInfo(
                    token_info.type,
                    "",
                    token_info.start,
                    token_info.end,
                    token_info.line,
                )
            tokens.append(token_info)
        return tokenize.untokenize(tokens)
    except (tokenize.TokenError, IndentationError, SyntaxError):
        active = re.sub(r'#[^\n]*', '', source)
        active = re.sub(r'"""[\s\S]*?"""', '', active)
        return re.sub(r"'''[\s\S]*?'''", '', active)


def _add_missing_imports(
    source: str,
    symbol_scope: Optional[Dict[str, Any]] = None,
) -> str:
    """Deterministically inject known Databricks implicit imports that AIDP requires.

    Checks each known usage pattern against the active (uncommented) source.
    Only adds an import if:
    - The usage pattern is present in active code
    - The import line is NOT already present anywhere in the cell

    Applied per-cell AFTER Opus migration, BEFORE execution.
    """
    is_scala = source.lstrip().startswith("%scala")
    lang = "scala" if is_scala else "python"

    if lang == "python":
        active = _python_active_source(source)
    else:
        active = re.sub(r'//[^\n]*', '', source)
        active = re.sub(r'/\*[\s\S]*?\*/', '', active)

    # Fix 7h's notebook/%run symbol table already knows customer-defined
    # names. Also scan the candidate itself so direct helper use cannot shadow
    # a function defined in the same cell.
    defined_symbols = set((symbol_scope or {}).get("defined", set()))
    if lang == "python":
        try:
            defined_symbols.update(
                _scan_cells_for_defined_symbols([source]).get("defined", set())
            )
        except Exception:
            pass

    imports_to_add = []
    for pattern, import_line, rule_lang in _IMPLICIT_IMPORT_RULES:
        if rule_lang != lang:
            continue
        if not re.search(pattern, active):
            continue
        # Check if import already present anywhere in the full source (including comments)
        import_token = import_line.split("  #")[0].split("  //")[0].strip()
        if import_token in source:
            continue
        if lang == "python" and (
            _python_import_bound_names(import_token) & defined_symbols
        ):
            continue
        alias_match = re.fullmatch(
            r'import\s+[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*\s+as\s+([A-Za-z_]\w*)',
            import_token,
        )
        if alias_match and alias_match.group(1) in defined_symbols:
            continue
        pyspark_match = re.fullmatch(
            r"from pyspark\.sql\.functions import ([A-Za-z_]\w*)", import_token)
        if pyspark_match:
            symbol = pyspark_match.group(1)
            if symbol in defined_symbols:
                continue
            if _has_pyspark_function_import(source, symbol):
                continue
        imports_to_add.append(import_line)

    if not imports_to_add:
        return source

    # For Scala cells, insert after the %scala magic line
    # For Python cells, prepend before the first non-comment, non-blank line
    added_block = "\n".join(imports_to_add) + "\n"
    if is_scala:
        lines = source.split("\n")
        insert_at = 1 if lines[0].strip().startswith("%") else 0
        lines.insert(insert_at, added_block.rstrip())
        return "\n".join(lines)
    else:
        return added_block + source


# ── Databricks job-trigger rewriting ───────────────────────────────────
#
# Rewrites Databricks job invocations to call the AIDP-equivalent job via
# /Workspace/dbc/invoke_job1.run_job_and_wait. Confirmed signature
# (verified by reading invoke_job1.py 2026-05-05):
#
#   run_job_and_wait(job_id: str, params: list = [], poll_interval=30, timeout=3600)
#
# AIDP `parameters` shape is list[{"key": str, "value": str}] — confirmed via
# build_dag_from_workflow.py:386. We convert at runtime so the original
# notebook_params dict (which may reference variables) is preserved.
#
# Detection patterns (V1 — most common in Navi notebooks):
#   1. job_call(<int_or_var>, <params_expr>)
#   2. job_calling(<int_or_var>, ...)
#   3. call_job_internal(<int_or_var>, <params_expr>, ...)
#   4. <var> = <int_literal_with_13+_digits>      (precedes #1-3 in same cell)
#
# Mapping source: module-level _db_to_aidp_job_map populated from the manifest's
# "db_to_aidp_job_map" field by _process_job_inner. Unmapped IDs accumulate in
# _unmapped_db_job_ids and are surfaced in JOB_REPORT.

_DB_JOB_ID_ASSIGN_RE = re.compile(
    r'^([ \t]*)(\w*job_id\w*)\s*=\s*(\d{13,})\s*$',
    re.MULTILINE,
)

# Match wrapper-function calls. Also match `result = job_call(...)` and `a, b = job_call(...)`.
_DB_JOB_CALL_RE = re.compile(
    r'^([ \t]*)([\w,\s\(\)]*?=\s*)?(?P<fn>job_call|job_calling|call_job_internal)\s*\(\s*'
    r'(?P<job_arg>\d{13,}|[a-zA-Z_]\w*)\s*'
    r'(?:,\s*(?P<params_arg>[^,)]+(?:\([^)]*\)[^,)]*)*))?'
    r'(?P<rest>[^)]*)\)',
    re.MULTILINE,
)

_AIDP_JOB_CALL_TEMPLATE = """\
{indent}# Oracle tool modification: Databricks job {db_id} -> AIDP job {aidp_uuid}
{indent}_aidp_params_in = {params_expr}
{indent}_aidp_params = (
{indent}    [{{"key": _k, "value": str(_v)}} for _k, _v in _aidp_params_in.items()]
{indent}    if isinstance(_aidp_params_in, dict)
{indent}    else (_aidp_params_in if isinstance(_aidp_params_in, list) else [])
{indent})
{indent}{lhs}_aidp_run_job_and_wait("{aidp_uuid}", _aidp_params)
{indent}if {status_var} != 'SUCCESS':
{indent}    raise Exception(f"AIDP job {aidp_uuid} failed: status={{{status_var}}}")"""

# When the Databricks job_id has no corresponding AIDP UUID in the manifest's
# db_to_aidp_job_map, we comment the original line and emit a clearly-marked
# print so it shows up in cell output. We do NOT raise — the cell continues —
# and the unmapped id is surfaced in JOB_REPORT for follow-up.
_AIDP_UNMAPPED_TEMPLATE = """\
{indent}# Oracle tool modification: UNMAPPED Databricks job {db_id} — add to manifest db_to_aidp_job_map and re-run
{indent}print("[Oracle migration] SKIPPED Databricks job {db_id}: no AIDP mapping in manifest db_to_aidp_job_map — see JOB_REPORT.md")"""

# ── AIDP run_job_and_wait helper (inlined into every notebook that uses it) ──
# Mirrors /Workspace/dbc/invoke_job1.run_job_and_wait so migrated notebooks
# don't depend on that file existing. URL constants are substituted from the
# toolkit's runtime config (AIDP_BASE / DATALAKE_OCID / WORKSPACE_ID) so the
# helper is fully wired up at injection time.
_AIDP_INVOKE_HELPER_TEMPLATE = '''\
# Oracle tool modification: inlined AIDP run_job_and_wait helper
# (mirrors /Workspace/dbc/invoke_job1.py — kept self-contained so the migrated
# notebook works without depending on that file existing on the cluster)
def _aidp_run_job_and_wait(job_id, params=None, poll_interval=30, timeout=3600):
    """Submit an AIDP job and block until it finishes. Returns the final
    `state.status` string (e.g. 'SUCCESS', 'FAILED', 'TERMINATED').
    """
    import oci, time
    import requests as _req
    if params is None:
        params = []
    _config_path = "{oci_config_path}"
    _config = oci.config.from_file(_config_path, "{oci_config_profile}")
    _signer = oci.signer.Signer(
        tenancy=_config["tenancy"],
        user=_config["user"],
        fingerprint=_config["fingerprint"],
        private_key_file_location=_config["key_file"],
        pass_phrase=oci.config.get_config_value_or_default(_config, "pass_phrase"),
    )
    _base = "{aidp_ws_url}"
    _post = _req.post(f"{{_base}}/jobRuns",
                      json={{"jobKey": job_id, "parameters": params}},
                      auth=_signer)
    if _post.status_code != 201:
        raise Exception(f"AIDP /jobRuns POST failed: {{_post.status_code}} {{_post.text}}")
    _run_key = _post.json()["key"]
    _elapsed = 0
    while True:
        _get = _req.get(f"{{_base}}/jobRuns/{{_run_key}}", auth=_signer)
        time.sleep(10)
        if _get.status_code != 200:
            raise Exception(f"AIDP /jobRuns/<key> GET failed: {{_get.status_code}} {{_get.text}}")
        _status = _get.json()["state"]["status"]
        if _status not in ("RUNNING", "PENDING", None):
            print(f"[Oracle migration] AIDP job {{_run_key}} finished: {{_status}}")
            return _status
        if _elapsed >= timeout:
            raise TimeoutError(f"AIDP job {{_run_key}} timed out after {{timeout}}s. Last status: {{_status}}")
        time.sleep(poll_interval)
        _elapsed += poll_interval
'''


def _build_aidp_invoke_helper() -> str:
    """Build the inlined helper source with workspace/region URL substituted in."""
    aidp_ws_url = f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/{WORKSPACE_ID}"
    return _AIDP_INVOKE_HELPER_TEMPLATE.format(
        oci_config_path="/Workspace/dbc/config",
        oci_config_profile="DEFAULT",
        aidp_ws_url=aidp_ws_url,
    )


def _normalize_job_triggers(source: str) -> tuple:
    """Rewrite Databricks job_call(...) etc. to AIDP run_job_and_wait(...).

    Returns (modified_source, changed_bool).
    Side-effects: appends to module-level _unmapped_db_job_ids set for any
    Databricks job_id that wasn't found in _db_to_aidp_job_map.
    """
    if not source.strip():
        return source, False
    # Quick-bail: skip cells that don't reference any of the trigger functions.
    # Match against ACTIVE code only (comments stripped) so a comment mentioning
    # e.g. `# TODO: replace call_job_internal` doesn't force the expensive rewrite path.
    _active_bail = _active_lines(source)
    if not any(fn in _active_bail for fn in ("job_call", "job_calling", "call_job_internal")):
        return source, False

    changed = False

    # 1) Build var → int_job_id map from this cell's `job_id = <int>` assignments
    var_to_id: Dict[str, int] = {}
    for m in _DB_JOB_ID_ASSIGN_RE.finditer(source):
        var_to_id[m.group(2)] = int(m.group(3))

    lines = source.split("\n")
    out_lines: list = []
    i = 0
    while i < len(lines):
        line = lines[i]
        m = _DB_JOB_CALL_RE.match(line)
        if not m:
            out_lines.append(line)
            i += 1
            continue

        indent = m.group(1) or ""
        lhs_raw = (m.group(2) or "").rstrip()
        job_arg = m.group("job_arg")
        params_arg = (m.group("params_arg") or "").strip() or "[]"

        # Resolve job_arg → int
        if job_arg.isdigit():
            db_id = int(job_arg)
        elif job_arg in var_to_id:
            db_id = var_to_id[job_arg]
        else:
            # Unresolvable: leave the line alone but flag for review
            out_lines.append(line)
            out_lines.append(f"{indent}# Oracle tool modification: job_call() with non-literal job_id {job_arg!r} — manual review required")
            i += 1
            changed = True
            continue

        aidp_uuid = _db_to_aidp_job_map.get(str(db_id))
        if not aidp_uuid:
            _unmapped_db_job_ids.add(db_id)
            block = _AIDP_UNMAPPED_TEMPLATE.format(
                indent=indent, db_id=db_id, original=line.strip().replace('"', '\\"'),
            )
            out_lines.append(f"{indent}# {line.lstrip()}")
            out_lines.append(block)
            i += 1
            changed = True
            continue

        # Determine status_var: if original had `status, foo = job_call(...)` or `status = job_call(...)`,
        # use that. Otherwise default to a fresh `_status` variable.
        status_var = "_status"
        lhs_for_template = "_status = "
        if lhs_raw.endswith("="):
            # e.g. "status = " or "result, st = "
            lhs_clean = lhs_raw.rstrip("= \t")
            # If single-target assignment, keep the user's name as the status var
            if "," not in lhs_clean and lhs_clean.isidentifier():
                status_var = lhs_clean
                lhs_for_template = f"{lhs_clean} = "
            else:
                # Tuple unpack like `a, b = job_call(...)`. Original returned a tuple,
                # AIDP returns a single status string — use _status and surface a note.
                lhs_for_template = "_status = "
                out_lines.append(
                    f"{indent}# Oracle tool modification: original was tuple unpack {lhs_raw}— AIDP returns single status string"
                )

        block = _AIDP_JOB_CALL_TEMPLATE.format(
            indent=indent,
            db_id=db_id,
            aidp_uuid=aidp_uuid,
            params_expr=params_arg,
            lhs=lhs_for_template,
            status_var=status_var,
        )
        # Comment out the original (preserves intent for review)
        out_lines.append(f"{indent}# {line.lstrip()}")
        out_lines.append(block)
        changed = True
        i += 1

    return "\n".join(out_lines), changed


# ── Table reference normalization (Hive 1/2-part → AIDP 3-part) ──────
#
# AIDP/Unity-style catalogs require fully-qualified `catalog.schema.table`
# names. Databricks Hive-metastore notebooks routinely use 1-part (`tbl`)
# or 2-part (`db.tbl`) — these silently fail on AIDP. We tag everything to
# the `default` catalog (and `default` schema for 1-part refs).
#
# Covers (per cell):
#   - spark.read.table("X") / spark.table("X") / df.read.table("X")
#   - df.write.saveAsTable("X") / df.writeTo("X") / df.write.insertInto("X")
#   - SQL inside spark.sql("...") / spark.sql("""...""")  — single & multiline
#   - SQL bodies of %sql cells
#
# Skips:
#   - already 3-part references (cat.schema.tbl)
#   - CTE references (WITH cte AS ... → cte is not a table)
#   - function calls (FROM range(10), FROM unnest(...))
#   - well-known SQL pseudo-tables (DUAL, VALUES, LATERAL)


# Session TEMP VIEWs (createOrReplaceTempView / registerTempTable / CREATE TEMP VIEW)
# are UNQUALIFIED + session-scoped — catalog-qualifying a temp-view read to
# `default.default.<name>` breaks it ("temp views can't be catalog-qualified"). The
# creator can be a DIFFERENT cell/language than the reader (e.g. %scala
# createOrReplaceTempView -> Python spark.read.table), so track names JOB-WIDE (temp
# views are session-global) and skip qualification for any bare name that matches.
# Populated as cells are preprocessed in order (creator precedes reader in valid code).
_KNOWN_TEMP_VIEWS: set = set()
_TEMP_VIEW_METHOD_RE = re.compile(
    r'\.(?:createOrReplaceTempView|createOrReplaceGlobalTempView|createTempView|'
    r'createGlobalTempView|registerTempTable)\s*\(\s*["\']([^"\']+)["\']')
_TEMP_VIEW_SQL_RE = re.compile(
    r'CREATE\s+(?:OR\s+REPLACE\s+)?(?:GLOBAL\s+)?TEMP(?:ORARY)?\s+VIEW\s+'
    r'(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?', re.IGNORECASE)


def _note_temp_views(source: str) -> None:
    """Record session temp views this cell registers so downstream reads of them are
    NOT catalog-qualified by _to_three_part. Job-wide (temp views are session-global)."""
    if not source:
        return
    for m in _TEMP_VIEW_METHOD_RE.finditer(source):
        _KNOWN_TEMP_VIEWS.add(m.group(1).split(".")[-1])
    for m in _TEMP_VIEW_SQL_RE.finditer(source):
        _KNOWN_TEMP_VIEWS.add(m.group(1))


# ── Silent %scala/%sql failure detection via declared-side-effect post-condition ──
# AIDP returns status='ok' even when a %scala/%sql cell THROWS, and the failure
# text does not always match the "Command ID <uuid> failed with" / "Failing
# command:" wrappers the output-scan detector greps for. A cell that DECLARES a
# temp-view registration but whose object is absent afterward therefore looks OK
# to the scan, and the real error surfaces MISLEADINGLY on a downstream reader
# (observed: reverse_geocoding cell 26 %scala silently failed at a transient read
# → cell 27 raised TABLE_OR_VIEW_NOT_FOUND gl_data_1, sending the fix loop after
# the wrong cell). Verifying the declared side effect actually happened lands the
# error on the RIGHT cell so the existing retry loop re-runs it (which clears a
# transient). Reuses the _TEMP_VIEW_* regexes above.
def _declared_registrations(source: str) -> set:
    """Names a cell claims to register as a session/global temp view.

    Scans ACTIVE code only: full-line `#` / `//` / `--` comments are dropped
    first so a commented-out registration (e.g. `// old.createOrReplaceTempView
    ("legacy")`) is NOT treated as a declared side effect — otherwise the B2
    post-condition would flag a cell that ran perfectly (the view was never meant
    to register) and hand working Scala/SQL to Opus. Residual (accepted, rare):
    a registration guarded by an if-branch not taken at validation time, or one
    embedded mid-line after code, is still counted — the fail-open catalog probe
    plus the bounded retry keep that from corrupting a genuinely-passing cell."""
    if not source:
        return set()
    active = "\n".join(
        ln for ln in source.splitlines()
        if not ln.lstrip().startswith(("#", "//", "--"))
    )
    names = set()
    for m in _TEMP_VIEW_METHOD_RE.finditer(active):
        names.add(m.group(1).split(".")[-1])
    for m in _TEMP_VIEW_SQL_RE.finditer(active):
        names.add(m.group(1))
    return names


async def _verify_registered(session, names) -> set:
    """Return the subset of `names` NOT visible in the catalog after execution
    (checked as session temp view OR global temp view). Catches a SILENT
    %scala/%sql failure whose declared registration never happened.

    FAIL-OPEN: only a definitive `False` from the probe flags a name as missing.
    If the probe errors or its marker is absent (AIDP can drop stream output),
    the name is NOT flagged — we never invent a failure. The probe runs as
    Python (stdout reliably captured) so a %scala cell's registration is checked
    from the shared session catalog (temp views are cross-language visible)."""
    names = [n for n in names if n and re.match(r'^\w+$', n)]
    if not names:
        return set()
    probe = "\n".join(
        f'print("TVCHK::{n}::" + str(bool(spark.catalog.tableExists({n!r})) '
        f'or bool(spark.catalog.tableExists("global_temp." + {n!r}))))'
        for n in names)
    try:
        res = await session.execute(probe, timeout=60)
        txt = format_outputs(res.get("outputs", [])) or ""
    except Exception:
        return set()  # fail-open
    missing = set()
    for n in names:
        m = re.search(rf"TVCHK::{re.escape(n)}::(True|False)", txt)
        if m and m.group(1) == "False":
            missing.add(n)
    return missing


def _to_three_part(ident: str) -> tuple:
    """Return (normalized_ident, changed). Preserves backticks if present.
    Backtick-quoted idents may contain hyphens / dollar signs (Spark allows
    arbitrary chars inside backticks); plain idents must be \\w only."""
    has_backticks = "`" in ident
    clean = ident.replace("`", "").strip()
    if has_backticks:
        # Backticked: allow any non-dot, non-whitespace char per segment
        valid = re.match(r'^[^\.\s]+(?:\.[^\.\s]+){0,2}$', clean)
    else:
        valid = re.match(r'^[\w]+(?:\.[\w]+){0,2}$', clean)
    if not valid:
        return ident, False
    parts = clean.split(".")
    # A session TEMP VIEW is unqualified + session-scoped; qualifying it to
    # default.default.<name> breaks the read. Leave any known temp-view name bare.
    if len(parts) == 1 and clean in _KNOWN_TEMP_VIEWS:
        return ident, False
    if len(parts) == 3:
        # 3-part name. AIDP uses 'default' as the sole catalog, so remap a
        # non-default source catalog (main, spark_catalog, hive_metastore, …)
        # to 'default', keeping schema + table unchanged. This applies the same
        # main→default rule the prompts use, but deterministically — so native
        # %sql / spark.sql() / table-API paths get it too (not just Python the
        # LLM rewrites). Already-'default' is a no-op.
        if parts[0].lower() == "default":
            return ident, False
        if parts[-1].lower() in {"dual", "values", "lateral"}:
            return ident, False
        new = f"default.{parts[1]}.{parts[2]}"
        if has_backticks:
            new = ".".join(f"`{p}`" for p in new.split("."))
        return new, True
    if parts[-1].lower() in {"dual", "values", "lateral"}:
        return ident, False
    if len(parts) == 2:
        new = f"default.{clean}"
    else:
        new = f"default.default.{clean}"
    if has_backticks:
        new = ".".join(f"`{p}`" for p in new.split("."))
    return new, True


# ── Catalog-name remap in STRING LITERALS (source catalog → default) ──
# _to_three_part only rewrites table-API/SQL *call* identifiers it can see in
# the source. It cannot touch a string-literal assignment like
#   SCHEMA = "main.ceal_fde_team"
# that is later used to build a table name via an f-string. At exec time the
# write-redirect masks this (so migration passes), but the SAVED notebook keeps
# `main.` and FAILS at real runtime (no `main` catalog on AIDP). We fix the
# SAVED code with an EXACT replacement driven by the catalog-migration manifest
# (known source names only → zero over-match; generic, not a hardcoded catalog).
_CATALOG_REMAP: Dict[str, str] = {}   # "main.ceal_fde_team" -> "default.ceal_fde_team"


def register_catalog_remap(manifest_path: str, default_catalog: str = "default") -> None:
    """Populate _CATALOG_REMAP from a catalog-migration manifest's schema_map /
    table_map keys (source `cat.schema[.table]` names). Each source whose first
    segment isn't already the default catalog maps to `<default>.<rest>`. No-op
    if the manifest is missing/unreadable."""
    global _CATALOG_REMAP
    try:
        with open(manifest_path) as f:
            man = json.load(f)
    except (OSError, ValueError) as e:
        tprint(f"[catalog-remap] WARN could not load manifest {manifest_path}: {e}")
        return
    names = set()
    names.update((man.get("schema_map") or {}).keys())
    names.update((man.get("table_map") or {}).keys())
    remap = {}
    for src in names:
        parts = src.split(".")
        if len(parts) >= 2 and parts[0].lower() != default_catalog.lower():
            remap[src] = default_catalog + "." + ".".join(parts[1:])
    _CATALOG_REMAP = remap
    if remap:
        tprint(f"[catalog-remap] loaded {len(remap)} source→{default_catalog} name remap(s)")


def _apply_catalog_remap(source: str) -> str:
    """Exact-replace known source catalog.schema[.table] names with their
    default-catalog form. Longest names first so 3-part names are handled before
    the 2-part schema they contain. No-op until register_catalog_remap() runs."""
    if not _CATALOG_REMAP or not source:
        return source
    for src in sorted(_CATALOG_REMAP, key=len, reverse=True):
        if src in source:
            source = source.replace(src, _CATALOG_REMAP[src])
    return source


_SQL_KEYWORDS_RE = re.compile(
    r'(?<![A-Za-z_])'
    r'((?:'
    r'FROM|JOIN|UPDATE|TRUNCATE\s+TABLE|DROP\s+TABLE|ALTER\s+TABLE|'
    r'CREATE\s+(?:OR\s+REPLACE\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?|'
    r'INSERT\s+(?:INTO|OVERWRITE)(?:\s+TABLE)?|MERGE\s+INTO|'
    # DESCRIBE variants — list ALL the modifier keywords that can appear
    # between DESCRIBE and the table identifier. Without these listed
    # explicitly, e.g. `DESCRIBE DETAIL <tbl>` matches keyword=DESCRIBE +
    # ident=DETAIL, and DETAIL gets a `default.default.` prefix —
    # producing invalid SQL `DESCRIBE default.default.DETAIL <tbl>`.
    # Delta Lake: DETAIL, HISTORY. Spark/Hive: TABLE, EXTENDED, FORMATTED,
    # PARTITION. SHOW analogs are matched below in their own clause.
    r'DESCRIBE(?:\s+(?:TABLE|EXTENDED|FORMATTED|DETAIL|HISTORY|PARTITION))?|DESC|'
    r'REFRESH\s+TABLE|'
    r'CACHE\s+TABLE|UNCACHE\s+TABLE|ANALYZE\s+TABLE|MSCK\s+REPAIR\s+TABLE'
    r'))'
    r'\s+(`[^`]+`|[\w]+(?:\.[\w]+){0,2})'
    r'(?![A-Za-z_.\(])',
    re.IGNORECASE,
)

_PY_TBL_API_RE = re.compile(
    r'(\.(?:read\s*\.\s*table|table|saveAsTable|writeTo|insertInto)\s*\(\s*)'
    r'(["\'])([^"\']+)\2'
)

_SPARK_SQL_RES = [
    # Triple-quote forms — handle Python `r/f/u` and Scala `s/f` prefixes
    re.compile(r'(spark\.sql\s*\(\s*[a-zA-Z]?)(""")([\s\S]*?)("""\s*[,\)])'),
    re.compile(r"(spark\.sql\s*\(\s*[a-zA-Z]?)(''')([\s\S]*?)('''\s*[,\)])"),
    # Single-quote forms (single-line)
    re.compile(r'(spark\.sql\s*\(\s*[a-zA-Z]?)(")([^"\n]*)("\s*[,\)])'),
    re.compile(r"(spark\.sql\s*\(\s*[a-zA-Z]?)(')([^'\n]*)('\s*[,\)])"),
]


def _normalize_sql_text(sql: str, changed_box: list) -> str:
    """Apply SQL keyword-driven table-ref normalization, skipping CTE names."""
    cte_names = set()
    # WITH <name> AS (...)   — first CTE
    for m in re.finditer(r'\bWITH\s+(\w+)\s+AS\s*\(', sql, re.IGNORECASE):
        cte_names.add(m.group(1).lower())
    # , <name> AS (...)      — additional CTEs in a chain
    for m in re.finditer(r',\s*(\w+)\s+AS\s*\(', sql, re.IGNORECASE):
        cte_names.add(m.group(1).lower())

    def _sub(m):
        keyword, ident = m.group(1), m.group(2)
        # Skip if first segment is a CTE name
        first_seg = ident.replace("`", "").split(".")[0].lower()
        if first_seg in cte_names:
            return m.group(0)
        # Regex-backtrack guard: when the SQL contains a `.format()` /
        # f-string placeholder like `DROP TABLE IF EXISTS {}`, the `{}`
        # does NOT match the ident pattern, so the regex backtracks and
        # captures `IF` / `NOT` / `EXISTS` / DESCRIBE modifiers as the
        # table identifier. Substituting these as if they were table
        # names produces invalid SQL like
        #   DESCRIBE default.default.DETAIL <tbl>
        #   DROP TABLE default.default.IF EXISTS {}
        # Reject any ident that is a SQL reserved keyword. See the
        # _SQL_KEYWORD_NEVER_AS_IDENT module-level definition.
        if ident.replace("`", "").upper() in _SQL_KEYWORD_NEVER_AS_IDENT:
            return m.group(0)
        new_ident, did_change = _to_three_part(ident)
        if did_change:
            changed_box[0] = True
        return f"{keyword} {new_ident}"

    return _SQL_KEYWORDS_RE.sub(_sub, sql)


def _normalize_table_refs(source: str) -> tuple:
    """Normalize all table references to 3-part `catalog.schema.table` form.

    Returns (modified_source, changed_bool). Caller adds the comment annotation.
    """
    changed_box = [False]

    # 1. Python API: .table(...), .saveAsTable(...), .writeTo(...), .insertInto(...)
    def _py_sub(m):
        prefix, quote, ident = m.group(1), m.group(2), m.group(3)
        new_ident, did_change = _to_three_part(ident)
        if did_change:
            changed_box[0] = True
        return f'{prefix}{quote}{new_ident}{quote}'
    modified = _PY_TBL_API_RE.sub(_py_sub, source)

    # 2. spark.sql("..."), spark.sql("""..."""), single + triple quote variants
    def _spark_sql_sub(m):
        prefix, openq, body, closer = m.group(1), m.group(2), m.group(3), m.group(4)
        return f"{prefix}{openq}{_normalize_sql_text(body, changed_box)}{closer}"
    for pat in _SPARK_SQL_RES:
        modified = pat.sub(_spark_sql_sub, modified)

    # 3. %sql cells — entire body after the magic line
    if modified.lstrip().startswith("%sql"):
        first_nl = modified.find("\n")
        if first_nl >= 0:
            head = modified[:first_nl + 1]
            body = modified[first_nl + 1:]
            modified = head + _normalize_sql_text(body, changed_box)

    return modified, changed_box[0]


def _preprocess_scala_cell_source(source: str, dep_path_map: dict = None) -> str:
    """Scala-safe path normalization for %scala cells.

    Scala syntax (e.g. `Map("k" -> v)`) cannot be touched by the Python regex
    transforms in `_preprocess_cell_source` — they would corrupt the call.
    But path strings INSIDE notebook.run() calls still need to be normalized
    to match actual AIDP file names (space → underscore, +.ipynb, dep_path_map
    lookup), otherwise runtime calls fail because original Databricks paths
    don't resolve on AIDP.

    Only touches the path string inside `(dbutils|oidlUtils).notebook.run("...")`,
    leaves all other Scala syntax untouched.
    """
    if not source or not source.strip():
        return source

    # Record temp views this Scala cell registers (e.g. createOrReplaceTempView)
    # so a later Python read of them is not catalog-qualified. See _note_temp_views.
    _note_temp_views(source)

    import re as _re
    if dep_path_map is None:
        dep_path_map = {}

    def _lookup(raw):
        # Try multiple key variants — dep_path_map stores several forms per dep
        candidates = [raw]
        if not raw.endswith(".ipynb"):
            candidates.append(raw + ".ipynb")
        else:
            candidates.append(raw[:-6])
        if raw.startswith("/Workspace/"):
            candidates.append(raw[len("/Workspace/"):])
        for c in candidates:
            if c in dep_path_map and dep_path_map[c]:
                return dep_path_map[c]
        return None

    def _normalize_path(raw):
        # Strip stray comments that may have leaked in
        raw = _re.split(r'\s*#\s*Oracle tool modification', raw, maxsplit=1)[0].rstrip()
        hit = _lookup(raw)
        if hit:
            return hit
        # No mapping — apply minimal AIDP-compatible normalization
        fixed = raw
        if "/Workspace/" in fixed:
            fixed = fixed.replace(" ", "_")
        if not fixed.endswith(".ipynb") and not fixed.endswith(".py"):
            fixed += ".ipynb"
        return fixed

    # (dbutils|oidlUtils).notebook.run("path", ...) — also do API rename
    pattern = _re.compile(
        r'(dbutils|oidlUtils)(\.notebook\.run\s*\(\s*)(["\'])([^"\']+)\3'
    )

    def _replace(m):
        _api, middle, quote, raw_path = m.group(1), m.group(2), m.group(3), m.group(4)
        new_path = _normalize_path(raw_path)
        return f"oidlUtils{middle}{quote}{new_path}{quote}"

    modified = pattern.sub(_replace, source)

    # ── Table-ref normalization runs BEFORE the Cassandra block ────────
    # `_normalize_table_refs` only touches spark.sql/spark.table/.saveAsTable calls.
    # The original Cassandra cell uses session.execute(...) which it ignores. Running
    # the normalizer FIRST means the spark.sql(...) calls that our Cassandra-to-Spark
    # substitutions emit later won't be re-qualified to 3-part — which would otherwise
    # produce 4-segment names like `default.default.scylla_$ks.bar` (invalid).
    # Non-Scylla cells are unaffected (the Cassandra block below is a no-op for them).
    modified, _tbl_changed_early = _normalize_table_refs(modified)

    # ── Cassandra/Scylla → AIDP metastore (deterministic safety net) ──
    # Handles the most common Cassandra patterns before the cell is sent to Opus, so
    # we get correct output even if the LLM drifts. Applied ONLY to %scala cells
    # that actually contain Cassandra references (no-op otherwise — cheap check).
    # This is a TEMPORARY mapping: keyspace → scylla_<keyspace> schema, table name preserved.
    # Anything fancier than the patterns below falls through to Opus + CELL_MIGRATE_PROMPT
    # rules (see SCYLLADB → AIDP METASTORE MIGRATION section).
    _has_cassandra = bool(_re.search(
        r'\b(CassandraConnector|withSessionDo|SimpleStatement|session\.execute|'
        r'system_schema|com\.datastax|org\.apache\.spark\.sql\.cassandra)\b',
        modified,
    ))
    if _has_cassandra:
        _scylla_changed = False
        # 0a. Strip Cassandra/datastax imports — connector is not available on runtime cluster.
        _before = modified
        modified = _re.sub(
            r'^\s*import\s+com\.datastax\.spark\.connector\..*$\n?',
            '// Oracle tool modification: removed cassandra-spark-connector import (AIDP metastore migration)\n',
            modified,
            flags=_re.MULTILINE,
        )
        if modified != _before:
            _scylla_changed = True

        # 0b. Strip CassandraConnector(...).withSessionDo { ... } wrapper, keeping the body.
        # The body has already been translated to use spark.sql() by the substitutions below,
        # so `session` is no longer referenced — the wrapper is dead weight that ALSO requires
        # cassandra-spark-connector to be present on the runtime cluster. Strip with
        # brace-counting (regex can't reliably handle nested braces in the body).
        def _strip_withsession_wrapper(text):
            """Find CassandraConnector(...).withSessionDo { session => BODY } and inline BODY.
            Hard-bounded to MAX_ITER strips per cell so a regression in the replacement
            string can never cause an infinite loop."""
            MAX_ITER = 32
            anchor = _re.compile(r'CassandraConnector\s*\([^)]*\)\s*\.withSessionDo\s*\{')
            out = text
            iter_count = 0
            while iter_count < MAX_ITER:
                iter_count += 1
                m = anchor.search(out)
                if not m:
                    return out, out != text
                start = m.start()
                brace_open = m.end() - 1  # position of '{'
                depth = 1
                i = brace_open + 1
                while i < len(out) and depth > 0:
                    c = out[i]
                    if c == '{':
                        depth += 1
                    elif c == '}':
                        depth -= 1
                    i += 1
                if depth != 0:
                    # Unmatched brace — bail out without modifying
                    return out, out != text
                brace_close = i - 1
                # Detect optional arrow: "session =>" or "_ =>" at start of body
                inner = out[brace_open+1:brace_close]
                arrow_m = _re.match(r'\s*(?:\w+|_)\s*=>\s*', inner)
                body_offset = arrow_m.end() if arrow_m else 0
                body = out[brace_open+1+body_offset:brace_close].strip("\n")
                # Replace the entire `CassandraConnector(...).withSessionDo { ... }` with
                # a comment + the de-wrapped body. The comment must NOT contain the literal
                # regex anchor (CassandraConnector...withSessionDo...{) — otherwise the next
                # iteration of the outer while-loop would re-match its own replacement string
                # and recurse forever. Use safe paraphrasing instead.
                replacement = (
                    "// Oracle tool modification: Cassandra session wrapper stripped "
                    "(AIDP metastore migration -- session variable is no longer used "
                    "after body translation).\n"
                    + body
                )
                out = out[:start] + replacement + out[brace_close+1:]
            # unreachable

        _before = modified
        modified, _w_changed = _strip_withsession_wrapper(modified)
        if _w_changed:
            _scylla_changed = True

        # Substitutions below ALWAYS emit `scylla_<keyspace>` as the schema name. The
        # ScyllaDB keyspace is mirrored to the AIDP metastore as a schema prefixed with
        # `scylla_` for easy identification (e.g. ds_app_clickstream_data →
        # scylla_ds_app_clickstream_data). Original keyspace identifier is preserved
        # inside the prefix — Scala s-string interpolation handles the rest: a literal
        # "scylla_" + "$keyspaceVar" + ".<table>" → at runtime "scylla_<actualKeyspace>.<table>".

        # 1. session.execute("DROP TABLE …") → spark.sql with IF EXISTS + scylla_ schema prefix
        _before = modified
        modified = _re.sub(
            r'session\.execute\(\s*s?"DROP TABLE\s+([^"]+?)"\s*\)',
            r'spark.sql(s"DROP TABLE IF EXISTS scylla_\1")',
            modified,
        )
        if modified != _before:
            _scylla_changed = True
        # 2. session.execute("TRUNCATE …") → spark.sql("TRUNCATE TABLE …") + scylla_ schema prefix
        _before = modified
        modified = _re.sub(
            r'session\.execute\(\s*s?"TRUNCATE\s+([^"]+?)"\s*\)',
            r'spark.sql(s"TRUNCATE TABLE scylla_\1")',
            modified,
        )
        if modified != _before:
            _scylla_changed = True
        # 3. system_schema.tables enumeration → SHOW TABLES IN scylla_$ks (handles both
        #    .map(_.getString("table_name")) and .map(_.getString(0)) trailing forms)
        _before = modified
        modified = _re.sub(
            r"session\.execute\(\s*s?\"SELECT table_name FROM system_schema\.tables "
            r"WHERE keyspace_name\s*=\s*'\$(\w+)'\"\s*\)"
            r"\s*\.all\(\)\s*\.asScala"
            r"\s*\.map\(_\.getString\((?:\"table_name\"|0)\)\)",
            r'spark.sql(s"SHOW TABLES IN scylla_$\1").collect().map(_.getString(1))',
            modified,
        )
        if modified != _before:
            _scylla_changed = True
        # 4. Bulk DataFrame Cassandra read → spark.read.table with scylla_ schema prefix
        _before = modified
        modified = _re.sub(
            r'spark\.read\.format\(\s*"org\.apache\.spark\.sql\.cassandra"\s*\)'
            r'\s*\.options\(\s*Map\(\s*"keyspace"\s*->\s*(\w+)\s*,\s*"table"\s*->\s*(\w+)\s*\)\s*\)'
            r'\s*\.load\(\s*\)',
            r'spark.read.table(s"scylla_$\1.$\2")',
            modified,
        )
        if modified != _before:
            _scylla_changed = True
        # 5. Bulk DataFrame Cassandra write → saveAsTable with overwrite + scylla_ schema prefix
        _before = modified
        modified = _re.sub(
            r'(\b\w+)\.write\s*\.format\(\s*"org\.apache\.spark\.sql\.cassandra"\s*\)'
            r'\s*\.options\(\s*Map\(\s*"keyspace"\s*->\s*(\w+)\s*,\s*"table"\s*->\s*(\w+)\s*\)\s*\)'
            r'\s*\.save\(\s*\)',
            r'\1.write.mode("overwrite").saveAsTable(s"scylla_$\2.$\3")  '
            r'// Oracle tool modification: write mode forced to "overwrite" (was Cassandra upsert).'
            r' Temporary — restore original semantics when Scylla becomes directly reachable on AIDP.',
            modified,
        )
        if modified != _before:
            _scylla_changed = True
        # If anything changed, prepend the temporary-mapping marker just below the %scala magic.
        if _scylla_changed:
            _marker = (
                "// Oracle tool modification: ScyllaDB → AIDP metastore (temporary).\n"
                "//   Cassandra Cluster/Session calls replaced with Spark catalog access.\n"
                "//   Schema name = scylla_<keyspace> (original keyspace prefixed with\n"
                "//   `scylla_` for identification); table name preserved. Existence\n"
                "//   guards may be needed at the call site if the metastore mirror is\n"
                "//   not yet populated. Revisit if Scylla becomes directly reachable on AIDP."
            )
            _lines = modified.split("\n")
            if _lines and _lines[0].strip().startswith("%scala"):
                _lines.insert(1, _marker)
            else:
                _lines.insert(0, _marker)
            modified = "\n".join(_lines)

    # Table-ref normalization comment annotation. The actual normalization happened
    # EARLIER (before the Cassandra/Scylla block) so that scylla-mirrored 2-part
    # names (`scylla_$ks.bar`) don't get over-qualified. Annotation is added once.
    if _tbl_changed_early:
        # Scala line comments use //
        note = "// Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)"
        # Insert after %scala magic line, not at top
        lines = modified.split("\n")
        if lines and lines[0].strip().startswith("%scala"):
            lines.insert(1, note)
        else:
            lines.insert(0, note)
        modified = "\n".join(lines)

    # dbutils.widgets.get("X") → oidlUtils.parameters.getParameter("X", "") (Scala).
    # `dbutils` is a Python object (aidp_compat) and is NOT in scope in the Scala kernel
    # ("not found: value dbutils"). The Python preprocessor (_preprocess_cell_source)
    # already does this conversion, but Scala cells use THIS preprocessor — so without
    # it, the conversion was left to the (flaky) Opus fix loop. Do it deterministically.
    # At EXEC time, _scala_param_exec_rewrite further bridges
    # oidlUtils.parameters.getParameter → spark.conf.get("spark.aidp.param.X"), so the
    # value is read from the injected spark.conf params during validation; the SAVED
    # cell keeps the production-correct oidlUtils form.
    _WIDGETS_GET_RE = _re.compile(r"dbutils\.widgets\.get\s*\(\s*([^)]+?)\s*\)")
    if _WIDGETS_GET_RE.search(modified):
        _wlines = []
        for _line in modified.split("\n"):
            _ls = _line.lstrip()
            if (not _ls.startswith("//")) and (not _ls.startswith("#")) and _WIDGETS_GET_RE.search(_line):
                _pad = " " * (len(_line) - len(_ls))
                _fixed = _WIDGETS_GET_RE.sub(
                    lambda m: f'oidlUtils.parameters.getParameter({m.group(1)}, "")', _line)
                _wlines.append(
                    f"{_pad}// Oracle tool modification: dbutils.widgets.get → oidlUtils.parameters.getParameter (AIDP Scala)\n"
                    f"{_pad}// {_ls}\n"
                    f"{_fixed}")
            else:
                _wlines.append(_line)
        modified = "\n".join(_wlines)

    # Authoritative OCI namespace: any oci://<bucket>@<ns> already in the source
    # gets <ns> overwritten with the mapping's value (exported notebooks often
    # carry a wrong namespace). Saved + exec both corrected.
    modified = _apply_namespace_from_mapping(modified)
    return modified


def _preprocess_cell_source(source: str, dep_path_map: dict = None) -> str:
    """Programmatic pre-processing applied to every cell source BEFORE Opus migration.

    Handles transformations that Opus cannot reliably do on its own:
    1. pandas S3 reads → wrap path with translate_path() (ocifs handles oci://)
    2. Old /Workspace/ internal paths → migrated paths from dep_path_map
    """
    if not source or not source.strip():
        return source

    # Record temp views this cell registers so a later read of them (here or in
    # another cell/language) is not catalog-qualified. See _note_temp_views.
    _note_temp_views(source)

    import re as _re

    # ── 1. pandas S3 reads → wrap path with translate_path() ──────────
    # pandas stays pandas (ocifs is installed on the cluster, so pd.read_*
    # can read oci:// directly). Only the s3:// path is rewritten; all
    # other kwargs (sep, header, columns, storage_options, ...) are kept.
    _PD_S3_PATTERNS = [
        (
            _re.compile(r'pd\.read_csv\s*\(\s*(["\'])s3a?://([^"\']+)\1([^)]*)\)'),
            lambda m: (
                f'pd.read_csv(translate_path("s3://{m.group(2)}"){m.group(3)})'
            ),
        ),
        (
            _re.compile(r'pd\.read_parquet\s*\(\s*(["\'])s3a?://([^"\']+)\1([^)]*)\)'),
            lambda m: (
                f'pd.read_parquet(translate_path("s3://{m.group(2)}"){m.group(3)})'
            ),
        ),
        (
            _re.compile(r'pd\.read_json\s*\(\s*(["\'])s3a?://([^"\']+)\1([^)]*)\)'),
            lambda m: (
                f'pd.read_json(translate_path("s3://{m.group(2)}"){m.group(3)})'
            ),
        ),
    ]

    modified = source
    translate_import_needed = False
    for pattern, replacer in _PD_S3_PATTERNS:
        if pattern.search(modified):
            modified = pattern.sub(replacer, modified)
            translate_import_needed = True

    # Inject translate_path import if we made S3 replacements and it's not already imported
    if translate_import_needed and "translate_path" not in modified:
        modified = "from aidp_compat import translate_path  # Oracle tool modification: added for S3→OCI path translation\n" + modified

    # ── 2. %matplotlib inline → comment out ───────────────────────────
    # AIDP is a headless environment — %matplotlib inline is a Jupyter/Databricks magic
    # that does not work on AIDP. Comment out the magic; matplotlib.use('Agg') is
    # injected deterministically by block 2b below whenever matplotlib is imported.
    modified = _re.sub(
        r'^([ \t]*)(%matplotlib\s+\S+)',
        r'\1# Oracle tool modification: Databricks magic not supported on AIDP\n\1# \2',
        modified,
        flags=_re.MULTILINE,
    )

    # ── 2b. matplotlib.use('Agg') deterministic injection ─────────────
    # Added 2026-07-21. AIDP runs Python cells off the main thread, so the default
    # matplotlib inline backend init raises TraitError from ipykernel's
    # _warn_if_gui_out_of_main_thread. Setting the backend to 'Agg' (non-interactive
    # PNG renderer) before any pyplot import fixes it — behavior-preserving for scripts
    # that don't rely on an interactive GUI. Previously handled via CELL_MIGRATE_PROMPT;
    # now applied deterministically so Opus doesn't need to re-discover the fix per-cell.
    #
    # Detection: any active `import matplotlib` (with or without submodule) in the cell.
    # Idempotency: skip if `matplotlib.use(` already present anywhere (including any
    # existing backend override like `matplotlib.use('Agg')`).
    # Placement: inserted IMMEDIATELY BEFORE the first `import matplotlib` line — this
    # ensures the backend is set before pyplot imports (pyplot inspects the backend at
    # first import). Injection preserves the original indentation.
    #
    # To revert: comment out this block.
    _has_matplotlib_import = _re.search(
        r'^[ \t]*(?:import\s+matplotlib|from\s+matplotlib\s)', modified, _re.MULTILINE)
    # Idempotency: only skip when the backend is ACTUALLY set (matplotlib.use(...)).
    # Prior version also skipped on `import matplotlib as mpl` which was a false
    # positive — aliased import does NOT set the backend (H4 review finding).
    _already_set_backend = _re.search(r'matplotlib\.use\s*\(', modified)
    if _has_matplotlib_import and not _already_set_backend:
        _lines = modified.split("\n")
        for _idx, _line in enumerate(_lines):
            _s = _line.lstrip()
            if _s.startswith("#"):
                continue
            if _s.startswith("import matplotlib") or _s.startswith("from matplotlib "):
                _indent = _line[:len(_line) - len(_line.lstrip())]
                _lines.insert(_idx, _indent + "# Oracle tool modification: force non-interactive backend (AIDP runs off main thread; inline/GUI backend init raises TraitError)")
                _lines.insert(_idx + 1, _indent + "import matplotlib  # Oracle tool modification: ensure matplotlib is importable before backend set")
                _lines.insert(_idx + 2, _indent + "matplotlib.use('Agg')  # Oracle tool modification: safe non-interactive backend for AIDP kernels")
                modified = "\n".join(_lines)
                break

    # ── 2-restart. dbutils.library.restartPython() → comment out ──────
    # AIDP cluster doesn't support kernel restart from user code; package install
    # happens via cluster libraries API before the kernel starts. Calling this on
    # AIDP raises AttributeError or hangs the session. Just comment it out.
    modified = _re.sub(
        r'^([ \t]*)(dbutils\.library\.restartPython\s*\([^)]*\))',
        r'\1# Oracle tool modification: restartPython not supported on AIDP (cluster libraries managed externally)\n\1# \2',
        modified,
        flags=_re.MULTILINE,
    )

    # ── 11a. Unicode normalization ─────────────────────────────────────
    # Notebooks copy-pasted from docs/Slack often contain invisible Unicode chars
    # that break Python parsing in subtle ways:
    #   - U+00A0 (non-breaking space)  → looks like space, parser rejects
    #   - U+201C/U+201D (curly quotes) → not valid Python string delimiters
    #   - U+2018/U+2019 (curly apos)   → not valid Python string delimiters
    #   - U+2013/U+2014 (en/em dash)   → confusing in arithmetic / option flags
    #   - U+200B (zero-width space)    → invisible breakage
    # PR-34 review, 2026-07-27: use \u escapes instead of literal characters
    # so this source file is ASCII-clean and can be read by any locale/codec.
    # Windows cp1252 pytest collection would UnicodeDecodeError on the 0x9d
    # byte inside U+201D otherwise.
    _UNICODE_FIXES = [
        ("\u00A0", " "),    # non-breaking space -> regular space
        ("\u201C", '"'),    # left double quote
        ("\u201D", '"'),    # right double quote
        ("\u2018", "'"),    # left single quote
        ("\u2019", "'"),    # right single quote
        ("\u2013", "-"),    # en dash
        ("\u2014", "-"),    # em dash
        ("\u200B", ""),     # zero-width space (just remove)
        ("\uFEFF", ""),     # BOM (just remove)
    ]
    for bad, good in _UNICODE_FIXES:
        if bad in modified:
            modified = modified.replace(bad, good)

    # ── 11b. Triple-quote / unbalanced-quote table reads ──── REMOVED ──
    # Previously this transform tried to fix mismatched triple-quote typos
    # like `spark.read.table("""X"")` → `spark.read.table("X")`. The regex
    # `(''')([^"'\n]+?)(''|')` looked for `'''<body><single-or-double-quote>`
    # with body excluding any quote.
    #
    # Why this was REMOVED — Bug B (root-cause):
    # Customer notebooks frequently deactivate code blocks by wrapping them
    # in `'''...'''`. When the FIRST line of such a block contains an inner
    # string literal (e.g., `'''lomlo = spark.read.format('org.apache.hudi')...`),
    # the regex's non-greedy body stops at the first internal `'`, and that
    # internal `'` is captured as a "mismatched closer". The replacement
    # then strips TWO of the three opening quotes, producing
    #   `'lomlo = spark.read.format('org.apache.hudi')...`
    # which Python reads as an unterminated single-quoted string literal.
    #
    # We observed this Bug B firing in run-1 (7 cells) and run-5 (cell 23/201).
    # Opus's call_fix loop eventually recovered each occurrence, but at the
    # cost of extra API calls and risk of mis-fix. Removing the transform
    # entirely is safer than trying to make the regex precise — real
    # mismatched-triple-quote typos in customer code are very rare, and
    # Opus's normal migration + fix pipeline handles them when they occur.

    # ── 11c. Strip inline comments from %run lines ─────────────────────
    # IPython parses everything after `%run <path>` as args/params — `# foo`
    # gets interpreted as a path arg and breaks resolution. Strip any trailing
    # `# ...` from %run lines BEFORE _rewrite_internal_paths sees them.
    # (The migration tool's own "# Oracle tool modification" comments are
    # appended AFTER this preprocess step by _rewrite_internal_paths, so
    # stripping here doesn't remove them.)
    def _strip_run_comment(m):
        prefix = m.group(1)   # leading whitespace + '%run '
        rest   = m.group(2)
        # Cut at first ' #' (space-hash) — preserves $params with no '#' in them
        comment_idx = rest.find(" #")
        if comment_idx >= 0:
            rest = rest[:comment_idx].rstrip()
        return f"{prefix}{rest}"
    modified = _re.sub(
        r'(^[ \t]*%run\s+)(.+)$',
        _strip_run_comment,
        modified,
        flags=_re.MULTILINE,
    )

    # ── 2a. %%scala → %scala normalization ─────────────────────────────
    # Databricks notebooks use single-% magic (%scala). Some converted notebooks
    # may have %%scala (Jupyter-style); normalize to %scala which AIDP supports.
    modified = _re.sub(r'^[ \t]*%%scala\b', '%scala', modified, flags=_re.MULTILINE)

    # ── 2b. notebook.run(path, 0, ...) → notebook.run(path, 3600, ...) ──
    # Databricks accepts timeout=0 as "no timeout"; AIDP rejects 0 as null/invalid.
    # Replace literal 0 timeout with 3600 (1 hour) — the second positional arg.
    # NOTE: no inline comment (would land mid-call and break syntax).
    modified = _re.sub(
        r'((?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*[^,]+?\s*,\s*)0(\s*,)',
        r'\g<1>3600\g<2>',
        modified,
    )

    # ── 2c. OCI client init (oci.config.from_file + ObjectStorageClient) → wrap in try/except ──
    # Notebooks often hardcode `oci.config.from_file("/Workspace/<user>/Config", ...)` at
    # module-load time. If that path doesn't exist on AIDP, the entire notebook fails to
    # import. Wrap the OCI init block in try/except so the notebook still loads.
    _OCI_INIT_RE = _re.compile(
        r'^([ \t]*)(_\w+_config\s*=\s*oci\.config\.from_file\([^\n]+\)[\s\S]*?'
        r'_\w+_namespace\s*=\s*_\w+_client\.get_namespace\(\)\.data)[ \t]*$',
        _re.MULTILINE,
    )

    def _wrap_oci_init(m):
        indent = m.group(1)
        block = m.group(2)
        # Indent each line of the block by 4 more spaces
        indented_block = "\n".join(indent + "    " + l[len(indent):] if l.startswith(indent) else "    " + l
                                   for l in block.split("\n"))
        return (
            f"{indent}# Oracle tool modification: OCI init wrapped in try/except (config path may not exist on AIDP)\n"
            f"{indent}try:\n"
            f"{indented_block}\n"
            f"{indent}except Exception as _e:\n"
            f"{indent}    print(f'OCI client init skipped: {{_e}}')\n"
            f"{indent}    _oci_client = None\n"
            f"{indent}    _oci_namespace = None"
        )

    if _OCI_INIT_RE.search(modified):
        modified = _OCI_INIT_RE.sub(_wrap_oci_init, modified)

    # ── 3. Old /Workspace/ internal paths → migrated paths ────────────
    # Uses dep_path_map (original_path → migrated_path) built from the manifest.
    # Plain string replace (no inline comment) — the path may appear inside
    # quoted args of dbutils.notebook.run("path", ...) and appending a comment
    # mid-string corrupts the call.
    if dep_path_map:
        for orig_path, mig_path in dep_path_map.items():
            if not orig_path or not mig_path:
                continue
            orig_norm = orig_path.lstrip("/")
            ws_orig = f"/Workspace/{orig_norm}" if not orig_path.startswith("/Workspace/") else orig_path
            if ws_orig in modified:
                modified = modified.replace(ws_orig, mig_path)

    # ── 4. get_glue_table_s3_location call-site rewrite REMOVED (2026-05-19) ─
    # Earlier versions of this preprocess pattern-matched
    #   <var> = get_glue_table_s3_location("db", "tbl")
    # and rewrote the line to
    #   <var> = "db.tbl"
    # (a hardcoded catalog identifier). That was wrong: the variable name
    # advertises a PATH (the helper returns a storage-location STRING on
    # both Databricks and AIDP), and downstream code does
    #   spark.read.parquet(f'{<var>}/load_date=...')
    # which breaks when <var> holds a catalog identifier instead of a path.
    # The function is now expected to be body-swapped at its DEFINITION
    # SITE (see the AIDP LOCATION EXTRACTION rule in the prompts); call
    # sites must stay unchanged. This deterministic call-site rewrite
    # contradicted that contract.
    #
    # ── 5. spark.read.format('hudi').load(var) rewrite REMOVED (2026-05-19) ─
    # Tied to rule 4 above — it converted Hudi path reads into
    # spark.read.table calls assuming <var> was a catalog identifier
    # set by rule 4. With rule 4 removed, <var> is still a path string,
    # so the Hudi → spark.read.table conversion would now be wrong.
    # Hudi-specific migrations (if needed) are handled by Opus per-cell
    # with full prompt context.

    # ── 6. dbutils.widgets.get(...) → aidputils.widgets.get(...) [PYTHON] ─
    # 2026-08: AIDP shipped a NATIVE aidputils.widgets API (validated live on
    # cluster d899d6c4). aidputils.widgets.get(K) returns the widget value from a
    # single API regardless of source — notebook default, job/task parameter,
    # aidputils.notebook.run(...) param, or an upstream taskValue — and RAISES
    # (IllegalArgumentException) on a genuinely-unset widget, exactly like
    # Databricks' dbutils.widgets.get. That means the customer's own
    # `try/except -> default` pattern works unchanged and the old `None` problem
    # is gone WITHOUT the compound get_parameters()/getParameter read or any
    # bridge. So we just rename to the native call.
    #
    # PYTHON-ONLY: this runs in _preprocess_cell_source (Python cells). %scala
    # cells go through _preprocess_scala_cell_source, which keeps native
    # oidlUtils — aidputils is NOT in the Scala kernel (validated 2026-08).
    # Cross-task dbutils.jobs.taskValues.get/set is handled separately in
    # _rewrite_dbutils_api_renames and stays on oidlUtils.parameters (untouched).
    #
    # Rewrites (comment original, add native call below):
    #   dbutils.widgets.get("K")   → aidputils.widgets.get("K")
    _WIDGETS_GET_RE = _re.compile(r"dbutils\.widgets\.get\s*\(\s*([^)]+?)\s*\)")
    if _WIDGETS_GET_RE.search(modified):
        new_lines = []
        for line in modified.split("\n"):
            stripped = line.lstrip()
            if (not stripped.startswith("#")) and _WIDGETS_GET_RE.search(line):
                indent = len(line) - len(stripped)
                pad = " " * indent
                fixed_line = _WIDGETS_GET_RE.sub(
                    lambda m: f'aidputils.widgets.get({m.group(1)})',
                    line,
                )
                new_lines.append(
                    f"{pad}# Oracle tool modification: dbutils.widgets.get → aidputils.widgets.get (AIDP native widgets API)\n"
                    f"{pad}# {stripped}\n"
                    f"{fixed_line}"
                )
            else:
                new_lines.append(line)
        modified = "\n".join(new_lines)

    # ── 7-job. Databricks job triggers → AIDP run_job_and_wait ──────────
    # Detects job_call(...) / job_calling(...) / call_job_internal(...) with a
    # Databricks job_id (literal or var). Looks up the AIDP UUID in the
    # _db_to_aidp_job_map (loaded from manifest), rewrites to the AIDP form.
    # Unmapped IDs accumulate in _unmapped_db_job_ids and surface in JOB_REPORT.
    modified, _job_changed = _normalize_job_triggers(modified)

    # ── 7. Table refs → 3-part `default.default.tbl` / `default.db.tbl` ──
    # AIDP requires fully-qualified catalog.schema.table; Hive 1/2-part refs
    # silently fail. Also covers spark.sql() bodies and %sql cell content.
    modified, _tbl_changed = _normalize_table_refs(modified)
    if _tbl_changed:
        is_sql_cell = modified.lstrip().startswith("%sql")
        if is_sql_cell:
            note = "-- Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)"
        else:
            note = "# Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)"
        modified = note + "\n" + modified

    # Authoritative OCI namespace from the mapping (see scala preprocessor).
    modified = _apply_namespace_from_mapping(modified)
    return modified


def _ensure_dbutils_import(cells: list, native_lang: str = "") -> list:
    """Prepend aidp_compat import to the first code cell if dbutils is used but not imported.

    Applied AFTER all cells are migrated, BEFORE notebook save.
    Safe to call multiple times — skips if import already present.

    `native_lang` — the notebook's default language (from metadata). When
    it's 'scala' or 'sql', this function is a NO-OP: every code cell in
    such notebooks executes as %scala/%sql at runtime, and prepending a
    Python `from aidp_compat import ...` would break the first cell's
    compilation (observed: SPADE Utils.ipynb child-inline fail after
    bare-cells were promoted to %scala with a Python import already
    prepended). Bare Scala cells don't start with a %magic and would
    otherwise pass the per-cell magic-prefix guard below, hence the
    additional notebook-level early-out.
    """
    if native_lang in ("scala", "sql"):
        return cells

    uses_dbutils = any(
        "dbutils" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )
    if not uses_dbutils:
        return cells

    already = any(
        "from aidp_compat import" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )
    if already:
        return cells

    # Never inject the Python import into a line-magic cell. A %run cell must
    # contain ONLY the %run line (AIDP parses it as a magic, not Python), and
    # %scala runs in a different kernel; %sql/%sh/%pip are likewise not Python.
    # Land the import in the first plain Python code cell instead.
    _MAGIC_PREFIXES = ("%run", "%scala", "%sql", "%sh", "%pip", "%fs", "%md", "%%")
    for c in cells:
        if c.get("cell_type") == "code":
            src = "".join(c.get("source", []))
            if src.lstrip().startswith(_MAGIC_PREFIXES):
                continue
            c["source"] = [_AIDP_IMPORT_LINE + src]
            tprint("  [dbutils_import] injected aidp_compat import into first Python code cell")
            return cells

    # All code cells are magic cells — insert a dedicated import cell at the top.
    import_cell = {
        "cell_type": "code",
        "metadata": {},
        "execution_count": None,
        "outputs": [],
        "source": [_AIDP_IMPORT_LINE],
    }
    insert_at = next(
        (i for i, c in enumerate(cells) if c.get("cell_type") == "code"), 0
    )
    cells.insert(insert_at, import_cell)
    tprint("  [dbutils_import] inserted dedicated aidp_compat import cell (all code cells were magic cells)")
    return cells


def _ensure_invoke_job_helper(cells: list) -> list:
    """If any cell calls _aidp_run_job_and_wait, inject the helper definition
    once at the top of the notebook so the migrated notebook is self-contained
    (no dependency on /Workspace/dbc/invoke_job1.py existing).

    Idempotent — skips if the helper definition is already present.
    """
    uses_helper = any(
        "_aidp_run_job_and_wait(" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )
    if not uses_helper:
        return cells

    already = any(
        "def _aidp_run_job_and_wait(" in "".join(c.get("source", []))
        for c in cells if c.get("cell_type") == "code"
    )
    if already:
        return cells

    helper_src = _build_aidp_invoke_helper()
    helper_cell = {
        "cell_type": "code",
        "metadata": {},
        "execution_count": None,
        "outputs": [],
        "source": [helper_src],
    }
    # Insert at the very top so the helper is available to every subsequent cell.
    new_cells = [helper_cell] + list(cells)
    tprint("  [invoke_job_helper] injected inlined run_job_and_wait helper into notebook")
    return new_cells


# ─── Inline Child Notebook Execution ─────────────────────────────────

# MIGRATED_BASE is set per-job in process_job(): {OUTPUT_BASE}/{job_name}/notebooks
MIGRATED_BASE = f"{OUTPUT_BASE}/notebooks"  # default, overridden per job
JOB_ROOT = ""  # workspace root from manifest, stripped from paths by normalize_nb_path
# Export base (workspace-relative, e.g. "ai_dbx_exported/notebooks"), set
# externally when the manifest's notebooks live under a dbx_export base
# (currently only job_migrate_from_workflow sets it). When set: (1) discovered
# %run/notebook.run deps are SOURCED from under this base (never the raw
# /Workspace/Users original), and (2) the base prefix is stripped when computing
# the migrated output path so it mirrors the original user tree (no
# path-doubling). Empty string = non-export flow, behaviour unchanged.
EXPORT_BASE = ""


def _source_api_fallback_path(child_path: str) -> str:
    """Return the workspace-relative path used by the source API fallback.

    A child already under MIGRATED_BASE is reduced to its job-relative path.
    Any other absolute AIDP workspace path has exactly one ``/Workspace/``
    prefix removed. These branches must be mutually exclusive: applying the
    MIGRATED_BASE replacement to an unrelated absolute path leaves the original
    value unchanged and previously produced
    ``<JOB_ROOT>//Workspace/Users/...``.
    """
    migrated_prefix = MIGRATED_BASE.rstrip("/") + "/" if MIGRATED_BASE else ""
    if migrated_prefix and child_path.startswith(migrated_prefix):
        nb_rel = child_path[len(migrated_prefix):]
    elif child_path.startswith("/Workspace/"):
        nb_rel = child_path[len("/Workspace/"):]
    else:
        nb_rel = child_path.lstrip("/")

    if JOB_ROOT and not nb_rel.startswith(JOB_ROOT) and not nb_rel.startswith("Users/"):
        nb_rel = f"{JOB_ROOT.rstrip('/')}/{nb_rel}"

    # An exported migration must remain snapshot-consistent even when the AIDP
    # FUSE mount misses a migrated child and the runtime inliner falls back to
    # the workspace download API.  Previously this fallback returned
    # ``Users/...`` and silently loaded the live source notebook, bypassing the
    # exported snapshot used by ensure_migrated().  That allowed post-export
    # edits (for example init_util adding /Workspace/dbc/invoke_job.ipynb) to
    # leak into an otherwise frozen migration run.
    if EXPORT_BASE:
        export_prefix = EXPORT_BASE.strip("/") + "/"
        if not nb_rel.startswith(export_prefix):
            nb_rel = export_prefix + nb_rel.lstrip("/")
    return nb_rel


def _native_lang_from_nb(nb: dict) -> str:
    """Return 'scala'/'sql' if a parsed notebook's default language is native
    Scala/SQL (from metadata), else ''. Used to prefix bare default-language
    cells with the explicit %scala/%sql magic so they aren't misclassified as
    Python (which would inject a Python bootstrap into a Scala cell)."""
    meta = nb.get("metadata", {}) or {}
    lang = (meta.get("language_info", {}).get("name")
            or meta.get("kernelspec", {}).get("language") or "").lower()
    return lang if lang in ("scala", "sql") else ""


async def _inline_child_notebook(
    child_path: str,
    session: AIDPSession,
    log: 'NotebookLog',
    job_name: str,
    analysis: str,
    catalog_context: str,
    dependent_context: str,
    dep_path_map: Dict[str, str],
    capture_conf_key: str = None,
    auto_installed_modules: Optional[set] = None,
    parent_symbol_scope: Optional[Dict[str, Any]] = None,
) -> dict:
    """Inline a child notebook: read it, migrate+execute each cell in the
    current session (parent's namespace), fix failures. This replaces
    oidlUtils.notebook.run() / dbutils.notebook.run() with direct cell execution so fragments that
    depend on parent scope work correctly.

    parent_symbol_scope: Fix 7h — the caller's pre-computed symbol scope
      (from `_resolve_symbol_scope`). If provided, its `defined` set is
      unioned into the child's scope for NameError fail-fast checks. This
      lets the child correctly recognise symbols set by the parent's earlier
      cells (since %run child shares the parent kernel namespace) and not
      false-positive on them. None = no parent context — child does its own
      scan only.

    Returns {"status": "ok"|"error", "cells_ok": N, "cells_fixed": N,
             "error": "...", "kind": "..."} where `kind` is set to
    "PARAMETER_MISSING" when Fix 7h aborts on an undefined symbol so callers
    can distinguish it from generic child failures.
    """
    # Read the child notebook cells.
    # Strategy: in-memory cache → cluster filesystem → AIDP source API download.
    # The in-memory cache bypasses FUSE entirely — os.path.exists() on AIDP's
    # /Workspace NFS/FUSE mount can return False even seconds after a verified upload
    # (observed: file verified at 12:53:28, os.path.exists False at 12:53:52,
    # same kernel, same session, no reconnects — not a cache timeout issue).
    from context_tools import _unwrap_aidp_text

    child_cells = None  # will be set by whichever source succeeds
    child_lang = ""     # native notebook language ('scala'/'sql') if applicable

    # --- Source 1: In-memory cache (fastest, most reliable) ---
    # Check for exact path and common variants (with/without .ipynb)
    cache_candidates = [child_path]
    if not child_path.endswith('.ipynb'):
        cache_candidates.append(child_path + '.ipynb')
    for cpath in cache_candidates:
        cached_content = _notebook_content_cache.get(cpath)
        if cached_content:
            try:
                nb = json.loads(cached_content)
                child_cells = []
                for cell in nb.get("cells", []):
                    if cell.get("cell_type") == "code":
                        src = "".join(cell.get("source", []))
                        if src.strip() and _CONFIG_MARKER not in src:
                            child_cells.append(src)
                child_lang = _native_lang_from_nb(nb)
                log.log(f"    [child:{child_path.split('/')[-1]}] Loaded from in-memory cache ({len(child_cells)} code cells)")
                break
            except Exception as e:
                log.log(f"    [child:{child_path.split('/')[-1]}] In-memory cache parse error: {e}")

    # --- Source 2: Cluster filesystem (os.path.exists with FUSE retry) ---
    if child_cells is None:
        safe_path = child_path.replace("'", "\\'")
        count_data = {"error": "not_tried"}
        for _fuse_attempt in range(1):
            count_result = await session.execute(f"""
import json, os, time
path = '{safe_path}'
if not path.endswith('.ipynb'):
    path += '.ipynb'
found_path = None
for p in [path, path.replace(' ', '_'), path.replace('_', ' ')]:
    if os.path.exists(p):
        found_path = p
        break
if not found_path:
    parent = os.path.dirname(path)
    if os.path.isdir(parent):
        _listing = os.listdir(parent)
        time.sleep(1)
        for p in [path, path.replace(' ', '_'), path.replace('_', ' ')]:
            if os.path.exists(p):
                found_path = p
                break
        if not found_path:
            print(json.dumps({{'error': 'not_found', 'parent_listing': _listing[:20]}}))
    else:
        print(json.dumps({{'error': 'not_found', 'parent_exists': False, 'parent': parent}}))
if found_path:
    with open(found_path) as f:
        nb = json.load(f)
    # Skip the AIDP config cell (prepended at save time by process_notebook).
    # Including it shifts every real cell by one on save-back.
    _CFG_MARKER = '# AIDP performance configuration'
    code_cells = [i for i, c in enumerate(nb.get('cells', []))
                  if c.get('cell_type') == 'code'
                  and ''.join(c.get('source', [])).strip()
                  and _CFG_MARKER not in ''.join(c.get('source', []))]
    print(json.dumps({{'count': len(code_cells), 'indices': code_cells, 'resolved_path': found_path, 'lang': (nb.get('metadata', {{}}).get('language_info', {{}}).get('name', '') or '')}}))
""", timeout=30)
            count_output = _unwrap_aidp_text(format_outputs(count_result.get("outputs", [])))

            try:
                count_data = json.loads(count_output)
            except:
                count_data = {"error": "parse_failed"}

            if not count_data.get("error"):
                break  # found it
            # Log diagnostic info from the cluster
            parent_listing = count_data.get("parent_listing")
            if parent_listing is not None:
                log.log(f"    [child:{child_path.split('/')[-1]}] FUSE miss (attempt {_fuse_attempt+1}), parent has {len(parent_listing)} files: {parent_listing[:5]}")
            elif count_data.get("parent_exists") is False:
                log.log(f"    [child:{child_path.split('/')[-1]}] FUSE miss (attempt {_fuse_attempt+1}), parent dir does not exist: {count_data.get('parent')}")
            else:
                log.log(f"    [child:{child_path.split('/')[-1]}] FUSE miss (attempt {_fuse_attempt+1})")
            if _fuse_attempt < 2:
                await asyncio.sleep(5)

        if not count_data.get("error"):
            child_lang = child_lang or (count_data.get("lang", "") or "").lower()
            # Read each cell individually from the cluster filesystem
            cell_indices = count_data.get("indices", [])
            child_cells = []
            for idx in cell_indices:
                cell_result = await session.execute(f"""
import json
with open('{safe_path}') as f:
    nb = json.load(f)
src = ''.join(nb['cells'][{idx}].get('source', []))
print(src)
""", timeout=30)
                cell_src = _unwrap_aidp_text(format_outputs(cell_result.get("outputs", [])))
                if cell_src.strip() and _CONFIG_MARKER not in cell_src:
                    child_cells.append(cell_src)

    # --- Source 3: Try migrated copy via direct open() (bypass FUSE os.path.exists) ---
    # FUSE's os.path.exists() is unreliable on AIDP — returns False even for files that
    # were just uploaded. But open() often succeeds. Try child_path directly first (it's
    # typically already a MIGRATED_BASE path), then fall back to _migration_cache lookups.
    if child_cells is None:
        migrated_paths_to_try = []
        # Try child_path itself first — it's usually MIGRATED_BASE/relative and the file
        # was uploaded to exactly this path by ensure_migrated().
        _cp = child_path if child_path.endswith(".ipynb") else child_path + ".ipynb"
        migrated_paths_to_try.append(_cp)

        # Check _migration_cache for normalized form of child_path.
        # When child_path starts with MIGRATED_BASE, normalize_nb_path() can't strip
        # JOB_ROOT (different prefix), so also try stripping MIGRATED_BASE directly
        # to get the relative key that ensure_migrated() used.
        _norm_keys_to_try = [
            normalize_nb_path(child_path),
            child_path.replace("/Workspace/", "").replace(" ", "_"),
        ]
        # Strip MIGRATED_BASE prefix to get the relative key (e.g. "Optimiser_Utils/0_Imports.ipynb")
        _migrated_prefix = MIGRATED_BASE.rstrip("/") + "/"
        if child_path.startswith(_migrated_prefix):
            _rel_key = child_path[len(_migrated_prefix):]
            _norm_keys_to_try.insert(0, _rel_key)
        for _norm_key in _norm_keys_to_try:
            if not _norm_key.endswith(".ipynb"):
                _norm_key += ".ipynb"
            cached_migrated = _migration_cache.get(_norm_key)
            if cached_migrated and cached_migrated not in migrated_paths_to_try:
                migrated_paths_to_try.append(cached_migrated)
        # Only construct MIGRATED_BASE path if child_path is NOT already under it
        # (otherwise we'd create a double-nested path)
        if not child_path.startswith(MIGRATED_BASE):
            _mb_path = f"{MIGRATED_BASE}/{normalize_nb_path(child_path)}"
            if not _mb_path.endswith(".ipynb"):
                _mb_path += ".ipynb"
            if _mb_path not in migrated_paths_to_try:
                migrated_paths_to_try.append(_mb_path)

        for mig_path in migrated_paths_to_try:
            safe_mig = mig_path.replace("'", "\\'")
            try:
                read_result = await session.execute(f"""
import json
try:
    with open('{safe_mig}') as f:
        nb = json.load(f)
    # Skip the AIDP config cell (prepended at save time). Including it would
    # shift every real cell by one when the save-back applies migrated_child_cells.
    _CFG_MARKER = '# AIDP performance configuration'
    cells = [i for i, c in enumerate(nb.get('cells', []))
             if c.get('cell_type') == 'code'
             and ''.join(c.get('source', [])).strip()
             and _CFG_MARKER not in ''.join(c.get('source', []))]
    print(json.dumps({{'ok': True, 'count': len(cells), 'lang': (nb.get('metadata', {{}}).get('language_info', {{}}).get('name', '') or ''), 'cells': [{{'src': ''.join(nb['cells'][i].get('source', []))}} for i in cells]}}))
except FileNotFoundError:
    print(json.dumps({{'ok': False}}))
except Exception as e:
    print(json.dumps({{'ok': False, 'error': str(e)[:200]}}))
""", timeout=30)
                read_output = _unwrap_aidp_text(format_outputs(read_result.get("outputs", [])))
                read_data = json.loads(read_output)
                if read_data.get("ok"):
                    child_lang = child_lang or (read_data.get("lang", "") or "").lower()
                    child_cells = [c["src"] for c in read_data["cells"]
                                   if c["src"].strip() and _CONFIG_MARKER not in c["src"]]
                    log.log(f"    [child:{child_path.split('/')[-1]}] Loaded migrated copy from {os.path.basename(mig_path)} ({len(child_cells)} code cells)")
                    break
            except Exception:
                pass

    # --- Source 4: AIDP source API download (original — last resort) ---
    if child_cells is None:
        nb_rel = _source_api_fallback_path(child_path)
        log.log(f"    [child:{child_path.split('/')[-1]}] Falling back to original API download: {nb_rel}")
        content = await download_notebook_async(nb_rel)
        if content:
            try:
                nb = json.loads(content)
                child_lang = _native_lang_from_nb(nb)
                child_cells = []
                for cell in nb.get("cells", []):
                    if cell.get("cell_type") == "code":
                        src = "".join(cell.get("source", []))
                        if src.strip():
                            child_cells.append(src)
            except:
                return {"status": "error", "error": f"Child notebook parse failed: {child_path}"}
        else:
            return {"status": "error", "error": f"Child notebook not found: {child_path}"}
    child_name = os.path.basename(child_path)
    log.log(f"    [child:{child_name}] {child_path}: {len(child_cells)} code cells")

    # Native Scala/SQL notebook: cells are bare (Databricks omits the %scala/%sql
    # magic on default-language cells). Make the default explicit so the cell is
    # NOT misclassified as Python (which injects a Python aidp_compat bootstrap
    # into a Scala cell → java.lang.RuntimeException). Cells that already carry a
    # %magic (e.g. %python inside a Scala notebook) are left as-is.
    if child_lang in ("scala", "sql"):
        _nmagic = "%scala" if child_lang == "scala" else "%sql"
        _prefixed = 0
        for _i, _c in enumerate(child_cells):
            if _c.strip() and not _c.lstrip().startswith("%"):
                child_cells[_i] = _nmagic + "\n" + _c
                _prefixed += 1
        log.log(f"    [child:{child_name}] native {child_lang} notebook — made {_prefixed} bare cell(s) explicit ({_nmagic})")

    cells_ok = 0
    cells_fixed = 0
    child_cells_failed = 0
    migrated_child_cells = []
    child_cell_outputs = []  # parallel list of outputs for each cell

    # ── Fix 7h (2026-07-25): build union symbol scope for NameError fail-fast ──
    # Child's own scope (its cells + its cached %run deps) UNIONED with the
    # parent's pre-computed scope. Symbols the parent has already assigned in
    # its earlier cells are usable inside the child (since %run shares the
    # kernel namespace) and must NOT trigger a false-positive PARAMETER_MISSING
    # in the child. `has_dynamic_injection` propagates from either side — if
    # the parent has `globals()[]=` we can't be certain about ANY missing
    # symbol, same as if the child does.
    _child_symbol_scope = _resolve_symbol_scope(child_path, child_cells)
    if parent_symbol_scope:
        _child_symbol_scope["defined"] = (
            set(_child_symbol_scope["defined"]) | set(parent_symbol_scope.get("defined", set()))
        )
        _child_symbol_scope["star_import_targets"] = (
            list(_child_symbol_scope.get("star_import_targets") or [])
            + list(parent_symbol_scope.get("star_import_targets") or [])
        )
        _child_symbol_scope["unresolved_run_targets"] = (
            list(_child_symbol_scope.get("unresolved_run_targets") or [])
            + list(parent_symbol_scope.get("unresolved_run_targets") or [])
        )
        _child_symbol_scope["has_dynamic_injection"] = (
            _child_symbol_scope.get("has_dynamic_injection", False)
            or parent_symbol_scope.get("has_dynamic_injection", False)
        )

    _CORRUPTION_MARKERS = [
        "Command ID failed with java.lang.RuntimeException",
        "java.lang.Exception:",
        "java.lang.RuntimeException",
    ]

    child_nb_exit = False
    for ci, child_source in enumerate(child_cells):
        if child_nb_exit:
            break
        stripped = child_source.strip()

        # Detect corrupted cells (error traceback injected as cell source from a prior bad run).
        # Auto-fix to `pass` immediately — saves 9+ Opus rounds per cell.
        # IMPORTANT: match ACTIVE code only (comments stripped). A legitimate
        # comment mentioning e.g. "java.lang.RuntimeException" (a docstring
        # explaining what a catch-block handles) must NOT trigger cell
        # replacement — this classifier is DATA-DESTRUCTIVE (replaces the
        # entire cell with the literal `pass`), so false positives destroy code.
        _active_child = _active_lines(child_source)
        if any(m in _active_child for m in _CORRUPTION_MARKERS):
            log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: CORRUPTION DETECTED — replacing with pass")
            child_cells[ci] = "pass"
            child_source = "pass"
            stripped = "pass"
            cells_fixed += 1

        # Detect %run or dbutils.notebook.run / oidlUtils.notebook.run - both need inlining
        run_path_to_inline = None

        if stripped.startswith("%run"):
            _run_line = stripped[4:].strip()
            # Handle quoted paths (e.g. %run "/path/with spaces/Utils")
            if _run_line.startswith('"') or _run_line.startswith("'"):
                _q = _run_line[0]
                _end = _run_line.find(_q, 1)
                run_path_to_inline = _run_line[1:_end] if _end > 0 else _run_line[1:].rstrip(_q)
            else:
                run_path_to_inline = _run_line.split()[0]
        else:
            # Check uncommented lines only — commented-out notebook.run() is dead code
            _active = "\n".join(l.strip() for l in stripped.splitlines() if l.strip() and not l.strip().startswith("#"))
            if "dbutils.notebook.run(" in _active or "oidlUtils.notebook.run(" in _active or "notebook.run(" in _active:
                # Extract path from dbutils.notebook.run("path", ...) or oidlUtils.notebook.run("path", ...)
                m = re.search(r'notebook\.run\s*\(\s*["\']([^"\']+)["\']', _active)
                if m:
                    run_path_to_inline = m.group(1)

        if run_path_to_inline:
            run_path_to_inline = re.sub(r'\$\w+', '', run_path_to_inline).strip()
            # AIDP converts spaces to underscores in paths
            run_path_to_inline = run_path_to_inline.replace(" ", "_")
            if not run_path_to_inline.endswith(".ipynb"):
                run_path_to_inline += ".ipynb"
            # Fix 7s: DBX bare-absolute prefixes (Users/, Repos/, Shared/) are
            # shorthand for `/Workspace/<raw>`, NOT relative. Without this the
            # join-with-child_dir branch below produces `<caller_dir>/Users/foo/bar`
            # — the exact v15 CHILD FAILED bug. Anchor at /Workspace/ so the
            # subsequent dep_path_map lookup (suffix match) or download can find
            # the actual notebook. PR-34, 2026-07-27: bare `Workspace/…` is
            # excluded from _DBX_ABS_PREFIXES — it stays caller-relative here.
            if not run_path_to_inline.startswith("/") and any(
                    run_path_to_inline.startswith(p) for p in _DBX_ABS_PREFIXES):
                run_path_to_inline = "/Workspace/" + run_path_to_inline
            # Resolve relative paths relative to this notebook's directory.
            # child_path is the *migrated* path under MIGRATED_BASE, which mirrors the original
            # directory structure (via normalize_nb_path), so dirname(child_path) is correct.
            # Databricks treats ALL non-absolute %run paths as relative to the calling notebook:
            #   %run ../foo      -> parent dir
            #   %run ./foo       -> same dir
            #   %run SaveTable   -> same dir (bare name, no / prefix)
            if not run_path_to_inline.startswith("/"):
                child_dir = os.path.dirname(child_path)
                run_path_to_inline = os.path.normpath(os.path.join(child_dir, run_path_to_inline))
            # Look up migrated path (with space/underscore variants)
            resolved = None
            _rp_variants = {run_path_to_inline, run_path_to_inline.replace(" ", "_"), run_path_to_inline.replace("_", " ")}
            for orig, mig in dep_path_map.items():
                if not mig:
                    continue
                for _rpv in _rp_variants:
                    # Exact match or suffix match anchored at directory boundary
                    if orig == _rpv or _rpv.endswith("/" + orig) or orig.endswith("/" + _rpv.lstrip("/")):
                        resolved = mig
                        break
                if resolved:
                    break
            # Also check if the path itself is already under MIGRATED_BASE
            if not resolved and MIGRATED_BASE and run_path_to_inline.startswith(MIGRATED_BASE):
                resolved = run_path_to_inline
            # Fall back: check if a migrated version exists under MIGRATED_BASE.
            # This handles transitive deps (e.g. run.ipynb inside 0_Config.ipynb) that
            # are not in dep_path_map because they weren't direct deps of the task notebook.
            # Prefer the migrated version over the original to avoid reading corrupted originals.
            if not resolved:
                nb_norm = normalize_nb_path(run_path_to_inline)
                migrated_candidate = f"{MIGRATED_BASE}/{nb_norm}"
                # Check both the constructed candidate and the original path on cluster.
                # When run_path_to_inline is already under MIGRATED_BASE (relative %run
                # resolved against child_dir), candidate may equal run_path_to_inline —
                # still need to verify it exists.
                paths_to_try = []
                if migrated_candidate != run_path_to_inline:
                    paths_to_try.append(migrated_candidate)
                paths_to_try.append(run_path_to_inline)
                for candidate in paths_to_try:
                    safe_cand = candidate.replace("'", "\\'")
                    try:
                        exists_result = await session.run_stateless(
                            f"import os; print('yes' if os.path.exists('{safe_cand}') else 'no')",
                            timeout=15,
                        )
                        from context_tools import _unwrap_aidp_text
                        exists_out = _unwrap_aidp_text(format_outputs(exists_result.get("outputs", []))).strip()
                        if exists_out == "yes":
                            resolved = candidate
                            log.log(f"    [child:{child_name}] Resolved transitive dep to: {os.path.basename(candidate)}")
                            break
                    except Exception:
                        pass
            target = resolved or run_path_to_inline
            log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: run -> inlining nested: {os.path.basename(target)}")
            nested = await _inline_child_notebook(
                target, session, log, job_name,
                analysis, catalog_context, dependent_context, dep_path_map,
                # Fix 7f: propagate the shared auto-install budget through
                # recursive child-of-child inlining so we don't double-install
                # the same module across nested %run chains.
                auto_installed_modules=auto_installed_modules,
                # Fix 7h: propagate this child's symbol scope as the nested
                # child's "parent scope" so recursive %run chains correctly
                # recognise symbols defined at any level above them.
                parent_symbol_scope=_child_symbol_scope)
            if nested.get("status") == "ok":
                cells_ok += 1
                cells_fixed += nested.get("cells_fixed", 0)
            else:
                return {"status": "error", "error": f"Nested child failed: {target}: {nested.get('error', '')}",
                        "cells_ok": cells_ok, "cells_fixed": cells_fixed}
            migrated_child_cells.append(f'%run {target}')
            child_cell_outputs.append([])  # no direct output for inlined cells
            continue

        # Skip ONLY non-executable magics (%md, %sh, %fs, %pip, %conf, ...).
        # Executable language magics (%scala/%sql/%python/%pyspark/%r) MUST run in
        # the kernel so their definitions land in scope for later cells — a %run'd
        # native-Scala util (e.g. Utils.ipynb) defines vals/defs like
        # getDateStrFromEpoch in %scala cells; skipping them (the old behavior here)
        # silently dropped every cell of such a child, so those functions were never
        # defined and dependent cells failed with "not found: value ...".
        _first_magic = (stripped.split() or [""])[0].strip().lower()
        _EXEC_MAGICS = ("%scala", "%sql", "%python", "%pyspark", "%r")
        if (stripped.startswith("%") or stripped.startswith("!")) and _first_magic not in _EXEC_MAGICS:
            log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: skip magic: {stripped[:60]}")
            migrated_child_cells.append(child_source)
            child_cell_outputs.append([])
            cells_ok += 1
            continue

        # Deterministically rename the rename-only Databricks APIs (taskValues,
        # notebook.exit) to their AIDP-native oidlUtils equivalents BEFORE
        # execution. Parent cells get this via CELL_MIGRATE_PROMPT; child cells
        # are execute-first, so without this they keep dbutils.jobs.taskValues —
        # which only resolves via the in-session aidp_compat shim and does NOT
        # propagate across separate workflow tasks at real runtime.
        child_source = _rewrite_dbutils_api_renames(child_source)

        # Field-learned deterministic swaps (AdamW import, %matplotlib magic).
        # Child cells are execute-first, so — like the rename-only rewrites above —
        # they must be applied here too, BEFORE the magic-guard/execute, or a
        # `%matplotlib inline` / `from transformers import AdamW` in a %run child
        # would throw at execution and fall to the reactive fix loop.
        child_source = _apply_field_learned_swaps(child_source)

        # Inject Databricks-implicit imports that AIDP requires explicitly
        # (udf/pandas_udf/broadcast, datetime, OrderedDict, Scala JSONObject, …).
        # Parent cells get this via _add_missing_imports after Opus migration;
        # child cells are execute-first, so without it a bare `udf(...)` used
        # without `from pyspark.sql.functions import udf` fails at runtime and
        # the reactive triage aborts the whole child inline as PARAMETER_MISSING.
        # Deterministic + conservative (adds only a known import when its usage
        # pattern is present and it is not already imported/defined); lang-aware
        # (Scala rules for %scala cells). No perf/regression impact.
        child_source = _add_missing_imports(child_source, _child_symbol_scope)

        # The child cell is already pass-1 migrated (code-only).
        # Execute it directly. If it fails, THEN call Opus to fix.
        current_code = child_source
        original_code = child_source  # keep original for diff tracking
        fix_log = []  # track all fixes applied to this cell
        code_preview = stripped[:80].replace('\n', ' ')
        log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: exec ({len(stripped)} chars): {code_preview}")

        # Execute + fix loop — capped at MAX_FIX_ATTEMPTS (Fix 7z, 2026-07-29).
        # Child cells share the same convergence pattern as parent cells;
        # attempts beyond ~3 rarely help. See agent_migrate.py constants block.
        MAX_CHILD_RETRIES = MAX_FIX_ATTEMPTS
        cell_ok = False
        _current_cell_notes.clear()
        for attempt in range(MAX_CHILD_RETRIES):
            # Strip any existing fix log comment before execution (don't execute comments)
            exec_code = current_code.split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
            # notebook.run inline capture: publish this child's notebook.exit
            # value to spark.conf so the parent can read it (EXEC-only; the saved
            # child keeps notebook.exit).
            if capture_conf_key:
                exec_code = _rewrite_exit_to_capture(exec_code, capture_conf_key)
            # Param bridge (EXEC-only): a child invoked via notebook.run reads its
            # inputs with oidlUtils.parameters.getParameter("argN", ...). The parent
            # already published the notebook.run Map args to
            # spark.conf["spark.aidp.param.argN"] before inlining (see the scala
            # handler's _parse_run_map_args publish). But native getParameter has no
            # workflow-param context in a migration run, so without this rewrite the
            # child reads the default ("") — dropping every inter-notebook arg
            # (e.g. smsDumpPath). Mirror the parent: bridge Scala getParameter →
            # spark.conf.get at exec time. The SAVED child keeps the production-
            # correct oidlUtils form; this is never persisted.
            exec_code = _scala_param_exec_rewrite(exec_code)
            # Write-redirect (tool-only): same protection as the parent cell
            # path. Child cells may write to OCI/tables too — must be
            # redirected so customer data is never touched. Reads use any
            # redirects previously registered by parent or earlier child
            # cells (job-wide map).
            exec_code = _apply_write_redirects(exec_code, source_op_hint=f"child-cell-{ci}")
            exec_code = _inject_write_guard(exec_code)  # variable write dests → tmp
            exec_code = _apply_read_redirects(exec_code)

            try:
                result = await _execute_tracked_with_recovery(
                    session, exec_code, timeout=14400,
                    replay_tag=f"child:{child_path}:cell:{ci}", log_fn=log.log,
                )
            except Exception as e:
                result = {"status": "error", "outputs": [{"type": "error", "ename": "SessionError", "evalue": str(e)[:200]}]}

            status = result.get("status", "error")
            output = format_outputs(result.get("outputs", []))

            # Cluster-down detection: reconnect WS + re-execute (same as main loop)
            if _CLUSTER_DOWN_RE.search(output or ""):
                log.log(f"    [child:{child_name}] Cell {ci}: AIDP compute cluster down — reconnecting WS...")
                await session.force_reconnect()
                log.log(f"    [child:{child_name}] Cell {ci}: retrying after reconnect...")
                result = await _execute_tracked_with_recovery(
                    session, exec_code, timeout=14400,
                    replay_tag=f"child:{child_path}:cell:{ci}", log_fn=log.log,
                )
                status = result.get("status", "error")
                output = format_outputs(result.get("outputs", []))

            # Check for notebook.exit() — treat as successful early stop.
            # Only match NotebookExit exception, not function call strings in comments/logs.
            _child_nb_exit = False
            if status != "ok" and output:
                _exit_patterns = ["NotebookExit"]
                if any(p in output for p in _exit_patterns):
                    _child_nb_exit = True
            if _child_nb_exit:
                exit_msg = output.strip().split("\n")[-1][:200]
                log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: notebook.exit() — stopping child: {exit_msg}")
                cells_ok += 1
                _cell_history.append({
                    "index": len(_cell_history), "notebook_path": child_path,
                    "cell_idx": ci, "summary": f"notebook.exit(): {exit_msg}",
                    "final_code": exec_code[:3000], "output_preview": output[:300],
                    "status": "ok", "is_child": True, "last_note": "",
                })
                # Stop executing remaining child cells
                child_nb_exit = True
                break

            # Quick check: did it work?
            has_error = False
            if status != "ok":
                has_error = True
            else:
                error_patterns = ["Traceback", "Exception:", "NameError", "TypeError", "FileNotFoundError"]
                for pat in error_patterns:
                    if pat in output and not any(w in output.split(pat)[0][-100:] for w in ["WARN", "WARNING", "except"]):
                        has_error = True
                        break
                # AIDP surfaces %scala/%sql failures as stream text (status 'ok',
                # no type=='error') wrapped as "Command ID <uuid> failed with ...
                # Failing command: ..." — catch those explicitly.
                if not has_error and ("Failing command:" in output
                        or re.search(r"Command ID [0-9a-fA-F-]+ failed with", output)):
                    has_error = True

            if not has_error:
                cell_ok = True
                if attempt > 0:
                    cells_fixed += 1
                    log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: OK (fixed attempt {attempt})")
                else:
                    log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: OK")
                break

            # Fix with Opus
            if attempt < MAX_CHILD_RETRIES - 1:
                # Log the error with enough detail to debug
                error_preview = output[:200].replace('\n', ' ').replace('\x1b[', '')
                log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: FAIL (attempt {attempt+1}): {error_preview}")
                # Full output so the real exception (past the 200-char preview) is visible.
                for _ln in (output or "").split("\n")[:30]:
                    if _ln.strip():
                        log.log(f"    [child:{child_name}] OUTPUT: {_ln[:300]}")

                # ── Fix 7h (2026-07-25): fail-fast on undefined-symbol NameError ──
                # Same pattern as the task-cell fix loop (process_notebook). If the
                # child cell's stderr says `NameError: name 'X' is not defined` and
                # X isn't in the union scope of {this child + child's %run chain +
                # parent's scope}, Opus's fix loop cannot invent X — the correct
                # value is upstream in a file we don't have. Abort immediately with
                # kind=PARAMETER_MISSING; the parent's %run handler will stop the
                # task. Checked BEFORE auto-install because NameError is a symbol
                # issue, not a module-import issue (auto-install would no-op).
                # Scope is recomputed here (not reused from function entry) so
                # nested %run children cached by prior cells in THIS child are
                # visible — avoiding false-positive fail-fast for a symbol legit-
                # imately provided by a nested %run.
                _ne_scope = _resolve_symbol_scope(child_path, child_cells)
                if parent_symbol_scope:
                    _ne_scope["defined"] = (
                        set(_ne_scope["defined"]) | set(parent_symbol_scope.get("defined", set()))
                    )
                    _ne_scope["star_import_targets"] = (
                        list(_ne_scope.get("star_import_targets") or [])
                        + list(parent_symbol_scope.get("star_import_targets") or [])
                    )
                    _ne_scope["unresolved_run_targets"] = (
                        list(_ne_scope.get("unresolved_run_targets") or [])
                        + list(parent_symbol_scope.get("unresolved_run_targets") or [])
                    )
                    _ne_scope["has_dynamic_injection"] = (
                        _ne_scope.get("has_dynamic_injection", False)
                        or parent_symbol_scope.get("has_dynamic_injection", False)
                    )
                _ne_verdict = _check_name_error_can_recover(output or "", _ne_scope)
                if _ne_verdict is not None:
                    log.log(
                        f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: "
                        f"{_ne_verdict['kind']}: {_ne_verdict['diagnostic']} — "
                        f"aborting child inline. Fix upstream (missing widget/"
                        f"param, unexported %run dep, or missing sibling .py "
                        f"module)."
                    )
                    return {
                        "status": "error",
                        "kind": "PARAMETER_MISSING",
                        "error": f"PARAMETER_MISSING in {child_path} cell {ci}: {_ne_verdict['diagnostic']}",
                        "missing_symbol": _ne_verdict["symbol"],
                        "cells_ok": cells_ok,
                        "cells_fixed": cells_fixed,
                    }

                # ─── Fix 7f (2026-07-25): auto-install missing Python module ─────
                # BEFORE handing to Opus, check whether the failure is a clean
                # ModuleNotFoundError with a static module name. If so, install
                # via install_missing_package (job_requirements.txt append + PATCH
                # /libraries with type=WORKSPACE_FILE) and RETRY the same cell
                # without incrementing the attempt counter. Opus fix loop is only
                # invoked when auto-install can't resolve it (package doesn't
                # exist in PyPI, binary/OS dep missing, package name differs
                # beyond our _resolve_pip_name map, etc.).
                #
                # Why this was missing: the equivalent block exists in
                # process_notebook at line ~8181 for TASK cells, but the CHILD
                # cell path (this function) went straight to call_fix. Concretely
                # what this MISSED on Navi AutoFL 2026-07-25:
                #   - all_utils.ipynb cell 1: !pip install brotli — skipped as
                #     magic (correct: notebooks don't self-install)
                #   - all_utils.ipynb later cell: import matplotlib.pyplot as plt
                #     → ModuleNotFoundError → this code went to Opus
                #   - Opus fix loop tried recursive grep on /Workspace/ →
                #     20-min tool timeout → kernel stuck → 1.5-hour hang
                # With Fix 7f, matplotlib is auto-installed via job_requirements.txt,
                # cell retries succeed, Opus never invoked.
                #
                # `auto_installed_modules` is the same set process_notebook uses
                # for its task-cell path — shared budget so we don't install
                # duplicates AND stay under MAX_AUTO_INSTALLS across task+child.
                # Caller passes it explicitly (default None → local empty set,
                # which still works — just no cross-cell dedup at that layer).
                if auto_installed_modules is None:
                    auto_installed_modules = set()
                # NOTE: Fix 7f v2 (fail-fast on install-then-re-fire) was REVERTED
                # here on 2026-07-25 — it prevented Opus from applying rewrite
                # rules for legacy imports (aidp_dbutils → aidp_compat). See the
                # matching NOTE in process_notebook's fix loop for details.
                # Original Fix 7f (auto-install once, fall through to Opus if
                # install didn't help) preserved.
                _mnf_match = re.search(r"No module named ['\"]?(\w+)['\"]?", output or "")
                if _mnf_match and _mnf_match.group(1) in _AWS_SDK_MODULES:
                    # D (2026-08-05): AWS SDK — never auto-install (can't run on
                    # OCI, no internet). Skip and fall through to the Opus fix
                    # loop, which converts to OCI-native APIs. See _AWS_SDK_MODULES.
                    log.log(f"    [child:{child_name}] [auto-install] '{_mnf_match.group(1)}' is an AWS SDK — "
                            f"skipping install (cannot run on OCI); routing to Opus for OCI-native conversion.")
                elif _mnf_match and len(auto_installed_modules) < MAX_AUTO_INSTALLS:
                    _missing_mod = _mnf_match.group(1)
                    if _missing_mod not in auto_installed_modules:
                        auto_installed_modules.add(_missing_mod)
                        try:
                            from cluster_lifecycle import install_missing_package
                            _job_output_path = f"{OUTPUT_BASE}/{job_name}"
                            log.log(f"    [child:{child_name}] [auto-install] Missing module '{_missing_mod}' — "
                                    f"installing via job_requirements.txt ({len(auto_installed_modules)}/{MAX_AUTO_INSTALLS})...")
                            _installed = await install_missing_package(
                                session.cluster_id, session, _missing_mod,
                                _job_output_path, timeout=600,
                                notebook_paths=[child_path])
                            if _installed:
                                log.log(f"    [child:{child_name}] [auto-install] {_missing_mod} installed — retrying cell")
                                continue  # retry same attempt without incrementing
                        except Exception as _install_err:
                            log.log(f"    [child:{child_name}] [auto-install] Failed: {_install_err}")
                elif _mnf_match and len(auto_installed_modules) >= MAX_AUTO_INSTALLS:
                    _missing_mod = _mnf_match.group(1)
                    log.log(f"    [child:{child_name}] [auto-install] Skipped '{_missing_mod}' — reached "
                            f"MAX_AUTO_INSTALLS ({MAX_AUTO_INSTALLS}). Falling through to Opus fix.")

                # Option C: deterministic dbutils.fs.ls → OciFs.ls rewrite.
                # Runs BEFORE Opus on a fail-first cell. Cheap regex + bootstrap;
                # bypasses Opus entirely on success. Falls through on any failure
                # (bootstrap error, non-oci variable path, syntax mismatch — Opus
                # remains the safety net).
                _det_ok, _det_code, _det_result = await _try_deterministic_dbutils_fs_ls_fix(
                    session, current_code, output)
                if _det_ok:
                    current_code = _det_code
                    # P1 fix: refresh `result` and `output` so downstream artifact
                    # capture (child_cell_outputs at ~7448) records the SUCCESS
                    # outputs from the retry, not the stale failure outputs from
                    # the original attempt. Without this, delivered notebooks
                    # would carry `not found: value dbutils` text in outputs of
                    # a cell whose code was rewritten to succeed.
                    result = _det_result
                    output = format_outputs(result.get("outputs", []))
                    fix_log.append("deterministic: dbutils.fs.ls → OciFs.ls (Opus bypassed)")
                    cells_fixed += 1
                    log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: OK "
                            f"(deterministic dbutils.fs.ls → OciFs.ls, attempt {attempt+1})")
                    cell_ok = True
                    break

                try:
                    bucket_ctx = get_bucket_mapping_context()
                    # Include fix history so Opus doesn't revert previous fixes
                    fix_history = ""
                    if fix_log:
                        fix_history = "\n\nPREVIOUS FIXES APPLIED TO THIS CELL (DO NOT REVERT THESE):\n"
                        for fl in fix_log:
                            fix_history += f"- {fl}\n"
                    # TODO: table names are same on AIDP (just default. prefix), full catalog not needed
                    # Full catalog: fix_context = f"{bucket_ctx}\n\n{catalog_context}\n\n..."
                    fix_context = f"{bucket_ctx}\n\n{catalog_context[:3000]}\n\nChild notebook: {child_path}\nThis cell runs in the PARENT notebook's namespace - all parent variables are available.{fix_history}"
                    prev_code = exec_code
                    current_code = await call_fix(exec_code, _compact_output_for_llm(output), [], attempt + 1,
                                                  extra_context=fix_context, session=session, log_fn=log.log,
                                                  notebook_path=child_path)
                    current_code = _fix_path_replace_idempotency(current_code)
                    current_code = _detect_table_to_path_regression(child_source, current_code)
                    current_code = _detect_path_returning_to_identifier_regression(child_source, current_code)
                    current_code = _reject_neutered_fix(child_source, exec_code, current_code, log.log, f"    [child:{child_name}] ")
                    # OCI namespace is authoritative from the source/mapping — Opus
                    # must not invent/"correct" it (e.g. bm5q8tugc2bl -> bmhoofc0wv5e).
                    current_code = _apply_namespace_from_mapping(current_code)
                    # Record what changed
                    if current_code != prev_code:
                        # Generate a brief diff description
                        diff_lines = []
                        prev_lines = prev_code.split("\n")
                        new_lines = current_code.split("\n")
                        for j, (old, new) in enumerate(zip(prev_lines, new_lines)):
                            if old != new:
                                diff_lines.append(f"L{j+1}: '{old[:60]}' -> '{new[:60]}'")
                        if len(new_lines) != len(prev_lines):
                            diff_lines.append(f"Lines: {len(prev_lines)} -> {len(new_lines)}")
                        fix_desc = f"Attempt {attempt+1}: {'; '.join(diff_lines[:3])}"
                        fix_log.append(fix_desc)
                except Exception as fix_err:
                    log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: fix call failed: {str(fix_err)[:150]}")
                    continue  # retry with same code rather than giving up
            else:
                log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: FAILED after {MAX_CHILD_RETRIES} attempts")
                break

        if cell_ok:
            cells_ok += 1
            # Track any pip install commands in child cell code
            for pkg in extract_pip_packages(current_code):
                _installed_packages.add(pkg)
            # Capture the execution outputs (unwrapped)
            from context_tools import _unwrap_aidp_text
            cell_outputs = []
            seen = set()
            for ro in result.get("outputs", []):
                if ro.get("type") == "stream":
                    text = _unwrap_aidp_text(ro.get("text", ""))
                    if text and text not in seen:
                        seen.add(text)
                        cell_outputs.append({"output_type": "stream", "name": ro.get("name", "stdout"), "text": [text]})
                elif ro.get("type") == "execute_result":
                    data = ro.get("data", {})
                    if "text/plain" in data:
                        data = dict(data)
                        data["text/plain"] = _unwrap_aidp_text(data["text/plain"])
                    cell_outputs.append({"output_type": "execute_result", "data": data, "metadata": {}, "execution_count": None})
            child_cell_outputs.append(cell_outputs)

            if fix_log:
                save_code = current_code.split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
                save_code += "\n\n# === AIDP MIGRATION FIX LOG ===\n"
                for fl in fix_log:
                    save_code += f"# {fl}\n"
                # Append notes to fix log
                if _current_cell_notes:
                    for n in _current_cell_notes:
                        save_code += f"# NOTE: {n}\n"
                migrated_child_cells.append(save_code)
                final_child_code = save_code
            else:
                if _current_cell_notes:
                    note_save = current_code.rstrip() + "\n# === AIDP MIGRATION FIX LOG ===\n"
                    for n in _current_cell_notes:
                        note_save += f"# NOTE: {n}\n"
                    migrated_child_cells.append(note_save)
                    final_child_code = note_save
                else:
                    migrated_child_cells.append(child_source)
                    final_child_code = current_code

            # Append to job-wide cell history
            cell_summary_str = await _summarize_cell_code(current_code)
            _cell_history.append({
                "index":          len(_cell_history),
                "notebook_path":  child_path,
                "cell_idx":       ci,
                "summary":        cell_summary_str[:200],
                "final_code":     final_child_code[:3000],
                "output_preview": output[:300] if output else "",
                "status":         "ok",
                "is_child":       True,
                "last_note":      _current_cell_notes[-1] if _current_cell_notes else "",
            })
            _current_cell_notes.clear()
        else:
            # A child cell failed after all retries. Do NOT abort the whole inline, and
            # do NOT comment/alter the cell. We never auto-remove or no-op original code
            # just because it failed: the symbol it defines may be used by a DIFFERENT
            # job/task, and commenting it here (it's the shared migrated copy) would
            # silently break that job. Keep the cell's code UNCHANGED, flag the failure,
            # and KEEP EXECUTING the remaining cells so passing cells' defs still land in
            # the kernel. A failed UNUSED helper (e.g. isS3PathValid) then no longer blocks
            # the cells that DEFINE used symbols (getDateStrFromEpoch, cleanAddUdf, ...);
            # a failed USED symbol surfaces clearly where it is referenced.
            log.log(f"    [child:{child_name}] Cell {ci}/{len(child_cells)}: FAILED — keeping code UNCHANGED (not commented) and CONTINUING to remaining cells")
            migrated_child_cells.append(child_source)
            child_cell_outputs.append([])
            child_cells_failed += 1
            cell_summary_str = await _summarize_cell_code(current_code)
            _cell_history.append({
                "index":          len(_cell_history),
                "notebook_path":  child_path,
                "cell_idx":       ci,
                "summary":        cell_summary_str[:200],
                "final_code":     child_source[:3000],
                "output_preview": output[:300] if output else "",
                "status":         "error",
                "is_child":       True,
                "last_note":      _current_cell_notes[-1] if _current_cell_notes else "",
            })
            _current_cell_notes.clear()

    if child_cells_failed:
        log.log(f"    [child:{child_name}] {child_cells_failed} cell(s) failed; left UNCHANGED in the migrated child and inline CONTINUED so passing cells' defs are available in the kernel")

    # Always cache the child cells in memory so subsequent %run hits Source 1.
    # Without this, FUSE misses cause API re-download of the original unmigrated notebook.
    if child_path not in _notebook_content_cache:
        cache_nb = {"cells": []}
        for _mc in migrated_child_cells:
            clean = _mc.split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
            cache_nb["cells"].append({"cell_type": "code", "source": [clean]})
        _notebook_content_cache[child_path] = json.dumps(cache_nb)
        if not child_path.endswith(".ipynb"):
            _notebook_content_cache[child_path + ".ipynb"] = _notebook_content_cache[child_path]

    # Save the migrated child notebook back to AIDP (only if we fixed something)
    if cells_fixed == 0:
        log.log(f"    [child:{child_name}] No fixes needed, keeping existing file")
        return {"status": "ok", "cells_ok": cells_ok, "cells_fixed": cells_fixed}

    # Safety: never write back to original workspace notebooks — only to migrated copies
    if not child_path.startswith(MIGRATED_BASE):
        log.log(f"    [child:{child_name}] WARNING: child_path not under MIGRATED_BASE, skipping save-back to protect original: {child_path}")
        return {"status": "ok", "cells_ok": cells_ok, "cells_fixed": cells_fixed}

    # Tripwire: confirm the on-disk file's non-config code-cell count matches
    # migrated_child_cells before save-back. A mismatch means the file has
    # drifted (e.g. previously mangled by the config-cell off-by-one bug, or
    # extra cells crept in). Saving anyway would propagate the corruption.
    # Skip save-back, surface the drift, and require manual file deletion +
    # re-run to regenerate the dep cleanly.
    # json.dumps yields a fully-escaped Python string literal (handles quotes,
    # backslashes, newlines) — child_path can now come from manifest-supplied
    # values, so a bare .replace("'", "\\'") is insufficient.
    safe_path_check = json.dumps(child_path)
    try:
        check_result = await session.execute(f"""
import json
try:
    with open({safe_path_check}) as f:
        _nb = json.load(f)
    _CFG_MARKER = '# AIDP performance configuration'
    _count = 0
    for c in _nb.get('cells', []):
        if c.get('cell_type') != 'code':
            continue
        _src = ''.join(c.get('source', []))
        if not _src.strip():
            continue
        if _CFG_MARKER in _src:
            continue
        _count += 1
    print(_count)
except Exception as _e:
    print('ERR:' + str(_e)[:200])
""", timeout=30)
        check_out = _unwrap_aidp_text(format_outputs(check_result.get("outputs", []))).strip()
        on_disk_count = int(check_out) if check_out.isdigit() else -1
    except Exception:
        on_disk_count = -1

    if on_disk_count >= 0 and on_disk_count != len(migrated_child_cells):
        log.log(
            f"    [child:{child_name}] TRIPWIRE: on-disk has {on_disk_count} real code cells "
            f"but migrated_child_cells has {len(migrated_child_cells)} — drift detected, "
            f"skipping save-back to avoid corrupting the file. "
            f"Delete {child_path} and re-run to regenerate it cleanly."
        )
        return {
            "status": "error",
            "error": (f"Cell-count drift for {child_path}: "
                      f"on-disk={on_disk_count}, migrated={len(migrated_child_cells)}. "
                      f"Delete the file and re-run."),
            "cells_ok": cells_ok,
            "cells_fixed": cells_fixed,
        }

    # Rewrite ALL code cells in the notebook — not just diffs.
    # The file on disk may have an AIDP_SPARK_CONFIG_CELL prepended by dep
    # migration, which shifts code_idx by 1.  If child_cells were loaded from
    # the original (Source 4, no config cell), a diff-only overlay would apply
    # fixes to the wrong cells (off-by-one).  Sending ALL cells and skipping
    # the config cell on the cluster side eliminates index alignment issues.
    try:
        safe_path = child_path.replace("'", "\\'")
        all_cells_map = {}
        outputs_map = {}
        for i, code in enumerate(migrated_child_cells):
            clean_code = code.split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
            all_cells_map[str(i)] = clean_code
            if i < len(child_cell_outputs):
                outputs_map[str(i)] = child_cell_outputs[i]

        payload = json.dumps({"cells": all_cells_map, "outputs": outputs_map})
        payload_b64 = base64.b64encode(payload.encode("utf-8")).decode("ascii")

        await session.execute(f"""
import json, base64, builtins, os

path = '{safe_path}'
payload = json.loads(base64.b64decode('{payload_b64}').decode('utf-8'))
all_cells = payload.get('cells', {{}})
outputs = payload.get('outputs', {{}})

with open(path) as f:
    nb = json.load(f)

# Detect config cell offset: dep migration prepends AIDP_SPARK_CONFIG_CELL
# which shifts all code_idx by 1. child_cells don't include it.
CONFIG_MARKER = '# AIDP performance configuration'
config_offset = 0
for cell in nb.get('cells', []):
    if cell.get('cell_type') == 'code':
        src = ''.join(cell.get('source', []))
        if src.strip() and CONFIG_MARKER in src:
            config_offset = 1
        break  # only check first code cell

code_idx = 0
replaced = 0
for cell in nb.get('cells', []):
    if cell.get('cell_type') != 'code':
        continue
    src = ''.join(cell.get('source', []))
    if not src.strip():
        continue
    child_idx = str(code_idx - config_offset)
    if child_idx in all_cells:
        cell['source'] = [all_cells[child_idx]]
        replaced += 1
    if child_idx in outputs:
        cell['outputs'] = outputs[child_idx]
    code_idx += 1

os.makedirs(os.path.dirname(path), exist_ok=True)
with builtins.open(path, 'w') as f:
    json.dump(nb, f, indent=1)
print(f'Replaced {{replaced}}/{{code_idx}} cells (config_offset={{config_offset}})')
""", timeout=60)
        log.log(f"    [child:{child_name}] Saved {cells_fixed} fixed cells back to: {child_path}")
    except Exception as e:
        log.log(f"    [child:{child_name}] WARNING: Failed to save child: {e}")

    result = {"status": "ok", "cells_ok": cells_ok, "cells_fixed": cells_fixed}
    if child_nb_exit:
        # Extract exit value from the last output (notebook.exit("value") → "value")
        last_hist = _cell_history[-1] if _cell_history else {}
        exit_output = last_hist.get("output_preview", "")
        # Try to extract the value from NotebookExit("value") or similar
        import re as _re
        _exit_val_match = _re.search(r'NotebookExit[:\s]*(.+)', exit_output)
        result["exit_value"] = _exit_val_match.group(1).strip().strip("'\"") if _exit_val_match else ""

    # NOTE: Previously called _install_writer_interceptors() here to wrap
    # customer wrapper functions (createTable, drop_table, etc.) in the
    # kernel namespace at runtime. That approach was REPLACED with the
    # cell-text AST rewrite in _apply_wrapper_call_redirect() — the
    # interceptor's session-state dependency caused data-safety issues when
    # the AIDP kernel session died mid-task (writes escaped redirect because
    # Opus inline-defined the wrapper functions without our wrapping).
    # The cell-text rewrite has no kernel-state dependency; it's applied
    # to every cell's exec_code before send. The runtime install functions
    # are kept in the file as dormant code in case of future revival.

    return result


# ─── Upload Verification ─────────────────────────────────────────────

async def verify_upload(session, remote_path, retries=2, log_fn=None):
    """Verify a file was persisted on AIDP FUSE. Retry with sleep if missing.
    Returns True if file exists and has size > 0, False otherwise."""
    from context_tools import _unwrap_aidp_text
    for attempt in range(retries + 1):
        try:
            check = await session.execute(f"""
import os
p = '{remote_path}'
if os.path.exists(p):
    print(os.path.getsize(p))
else:
    print('MISSING')
""", timeout=15)
            out = _unwrap_aidp_text(format_outputs(check.get("outputs", [])))
            if "MISSING" not in out:
                # Defense-in-depth: pull the digits out of the first line rather
                # than int() the whole thing — guards against any residual AIDP
                # output-wrapper noise (e.g. a leading "[]") leaking through.
                _m = re.search(r"\d+", out.split('\n')[0])
                size = int(_m.group()) if _m else 0
                if size > 0:
                    return True
                if log_fn:
                    log_fn(f"  [verify] {os.path.basename(remote_path)} exists but size=0 (attempt {attempt+1})")
        except Exception as e:
            if log_fn:
                log_fn(f"  [verify] {os.path.basename(remote_path)} check error: {str(e)[:100]} (attempt {attempt+1})")

        if attempt < retries:
            if log_fn:
                log_fn(f"  [verify] {os.path.basename(remote_path)} not persisted (attempt {attempt+1}), retrying after 5s...")
            await asyncio.sleep(5)
    if log_fn:
        log_fn(f"  [verify] WARNING: {remote_path} failed verification after {retries+1} attempts")
    return False


# ─── Notebook Processing ─────────────────────────────────────────────

async def process_notebook(
    notebook_path: str,
    session: AIDPSession,
    job_name: str,
    task_key: str,
    parameters: Dict[str, str],
    run_all: bool = True,
    session_pool=None,  # for reconnect on systemic errors
    dep_path_map: Dict[str, str] = None,  # original_path -> migrated_path for %run deps
    acceptance_contract_dict: Optional[Dict[str, Any]] = None,  # optional contract from manifest
) -> dict:
    """Cell-by-cell: download -> analyze whole notebook -> migrate each cell -> execute -> fix.

    If `acceptance_contract_dict` is provided AND all cells passed (overall == PASS),
    runs the contract's pending_count_sql with consecutive-zero-window logic before
    finalizing the PASS verdict. See scripts/acceptance_contract.py.
    """

    # Task output goes in tasks/ subdirectory (dep outputs go in notebooks/)
    if task_key.startswith("dep_"):
        output_dir = f"{OUTPUT_BASE}/{job_name}/deps/{task_key}"
    else:
        output_dir = f"{OUTPUT_BASE}/{job_name}/tasks/{task_key}"
    log = NotebookLog(notebook_path, job_name, task_key)
    log.log(f"START: {notebook_path}")

    tmpdir = tempfile.mkdtemp(prefix="aidp_job_")
    total_tokens = 0
    _auto_installed_modules = set()  # track modules auto-installed to avoid retry loops

    try:
        # ── Download ──
        content = download_notebook(notebook_path)
        if not content:
            log.log("DOWNLOAD FAILED")
            return {"path": notebook_path, "task": task_key, "status": "DOWNLOAD_FAILED"}

        # Source replacement is intentionally limited to top-level task notebooks.
        # Dependencies are copied under MIGRATED_BASE for snapshot isolation; replacing
        # their customer-owned sources as a side effect of a parent task is unsafe.
        lifecycle = None
        conversion_groups = []
        if NOTEBOOK_LIFECYCLE != "output" and not task_key.startswith("dep_"):
            try:
                lifecycle = await _prepare_notebook_lifecycle(
                    session, notebook_path, content, log_fn=log.log)
            except Exception as lifecycle_error:
                log.log(f"LIFECYCLE STAGING FAILED: {lifecycle_error}")
                return {"path": notebook_path, "task": task_key,
                        "status": "LIFECYCLE_STAGING_FAILED"}

        local_nb = os.path.join(tmpdir, "original.ipynb")
        with open(local_nb, 'wb') as f:
            f.write(content)

        # A %run/notebook.run target can resolve to a NON-notebook file (e.g. an
        # OCI/INI config, a plain .py/.scala script exported without JSON). Parsing
        # it as a notebook raises JSONDecodeError; don't let that abort the whole
        # job — skip this dep cleanly so the caller (ensure_migrated) records it as
        # not-migrated and continues on to the real task notebook.
        try:
            nb, original_outputs, readable = parse_notebook(local_nb)
        except (json.JSONDecodeError, ValueError) as _pe:
            _head = content[:40] if isinstance(content, (bytes, bytearray)) else str(content)[:40]
            log.log(f"SKIPPED: not a valid notebook ({_pe}); first bytes={_head!r} — treating as non-notebook dependency")
            return {"path": notebook_path, "task": task_key, "status": "NON_NOTEBOOK_SKIPPED"}
        cells = nb.get("cells", [])
        total_cells = len(cells)
        code_cells = sum(1 for c in cells if c.get("cell_type") == "code" and "".join(c.get("source", [])).strip())
        markdown_cells = sum(1 for c in cells if c.get("cell_type") == "markdown")
        raw_cells = sum(1 for c in cells if c.get("cell_type") == "raw")
        empty_code = total_cells - code_cells - markdown_cells - raw_cells
        log.log(f"Downloaded: {total_cells} cells ({code_cells} code, {markdown_cells} markdown, {raw_cells} raw, {empty_code} empty)")

        # ─── Fix 5b (2026-07-25): fail-fast on missing widget parameters ──────
        # Scan cells for widgets.get(X) / get_parameters().get(X) / getParameter(X)
        # calls that read parameter values. If ANY required widget name is not
        # in `parameters` AND has no in-source declared default AND has no
        # call-site default, this task CANNOT run — the widget value will be
        # None at runtime, and any code that does eval(None) / arithmetic on
        # None / dict lookup with None will crash, cascading NameError to all
        # downstream cells.
        #
        # The Opus fix loop CANNOT recover from missing widget values (there's
        # no correct value to substitute). Attempting it wastes cluster time
        # and can (as observed on AutoFL 2026-07-25) leave the kernel stuck.
        #
        # SCOPE: applied ONLY to top-level task notebooks (task_key not
        # starting with "dep_"). Dep notebooks called via %run share the
        # parent's namespace; those called via notebook.run get their widget
        # values injected as locals during inlining. Applying the check to
        # deps would produce false MISSING flags.
        #
        # BEHAVIOR: on missing widgets, return early with status
        # PARTIAL_PARAM_MISSING and a `missing_params` list. Migration engine
        # + JOB_REPORT handle this like any other terminal task status.
        # Downstream tasks depending on this one will cascade to BLOCKED per
        # existing DAG-order logic.
        if run_all and not task_key.startswith("dep_"):
            missing_params, widget_report = check_widget_availability(
                cells, parameters or {}, task_key
            )
            if missing_params:
                # Downgraded 2026-08-05 from fail-fast ABORT to a WARNING.
                # Fix 5b's premise — "missing widget → None at runtime → silent
                # eval(None)/NameError cascade" — is obsolete under AIDP's native
                # aidputils widgets: aidputils.widgets.get RAISES on an unset
                # widget (like Databricks), so a missing value is no longer silent.
                # We therefore DEFER to the notebook's OWN handling rather than
                # pre-judging statically (try/except-scope detection was rejected
                # as fragile):
                #   • read wrapped in try/except (e.g. Navi's `_widget_supplied`)
                #     or otherwise guarded → the notebook handles absence → runs;
                #   • genuinely-required UNGUARDED read → raises at ITS cell → the
                #     execute+verify+fix loop marks it DATA_UNAVAIL (never a
                #     fabricated value, per the no-workaround rule) — a clean
                #     per-cell failure exactly where Databricks would error.
                # Still logged for the operator; NO early return (falls through to
                # normal execution so the customer's exception handling runs).
                log.log(
                    f"PARAM_MISSING (warning, not aborting): task {task_key} reads "
                    f"widget(s) {missing_params!r} not in parameters / no in-source "
                    f"default / no call-site default. aidputils.widgets.get raises "
                    f"on unset like Databricks, so the notebook's own try/except "
                    f"(or a clean per-cell DATA_UNAVAIL) handles it. Supply "
                    f"--param key=value to override if a real value is required."
                )
                for _pc in widget_report.get("per_cell", []):
                    if _pc.get("missing"):
                        log.log(
                            f"  cell {_pc['cell']}: reads {_pc['missing']!r}"
                        )
                if widget_report.get("dynamic_reads"):
                    log.log(
                        f"  DYNAMIC widget reads (unresolvable statically): "
                        f"{sorted(widget_report['dynamic_reads'])}"
                    )
                if widget_report.get("declared_defaults"):
                    log.log(
                        f"  in-source declared defaults (already satisfied): "
                        f"{widget_report['declared_defaults']}"
                    )

        # ── Fix 7h (2026-07-25): pre-compute symbol scope for NameError fail-fast ──
        # Static scan of the notebook + its cached %run deps to answer, at
        # execute-time, "is this NameError recoverable by Opus, or is the
        # symbol genuinely missing?". Cheap (in-memory only) and computed once
        # per notebook. See `_resolve_symbol_scope` above for details.
        # Applied to BOTH tasks and dep notebooks — dep notebooks can also hit
        # NameError from a missing sibling .py (AutoFL HelperFunctions.constants).
        _task_symbol_scope = _resolve_symbol_scope(notebook_path, cells)

        # ── Detect native Scala/SQL/R notebooks — AIDP supports Scala & SQL natively, no conversion needed ──
        _first_code = ""
        for _c in cells:
            if _c.get("cell_type") == "code":
                _first_code = "".join(_c.get("source", [])).strip()
                break
        # Check notebook metadata (kernelspec / language_info)
        _nb_meta = nb.get("metadata", {})
        _kernel_lang = _nb_meta.get("kernelspec", {}).get("language", "").lower()
        _lang_info = _nb_meta.get("language_info", {}).get("name", "").lower()
        # Check first cell marker: // = Scala, -- = SQL
        _marker_scala = _first_code.startswith("// Databricks notebook source")
        _marker_sql = _first_code.startswith("-- Databricks notebook source")
        is_native_scala = _marker_scala or _kernel_lang == "scala" or _lang_info == "scala"
        is_native_sql = _marker_sql or _kernel_lang == "sql" or _lang_info == "sql"
        if is_native_scala or is_native_sql:
            _native_lang = "Scala" if is_native_scala else "SQL"
            if is_native_scala:
                log.log(f"Native Scala notebook detected — cells migrated AS Scala via Opus (never ported to Python)")
            else:
                log.log(f"Native SQL notebook detected — cells preserved as-is (no Opus migration)")
            # Make the implicit default language explicit: a native Scala/SQL
            # notebook has BARE cells (Databricks omits the %scala/%sql magic on
            # default-language cells). Without the magic, the Python kernel runs
            # them as Python (e.g. `import java.time...` -> ModuleNotFoundError:
            # 'java'). Prefix bare code cells with %scala/%sql so they execute in
            # the right language. Cells already carrying a %magic are left as-is.
            _nmagic = "%scala" if is_native_scala else "%sql"
            _np = 0
            for _c in cells:
                if _c.get("cell_type") != "code":
                    continue
                _src = "".join(_c.get("source", [])) if isinstance(_c.get("source"), list) else (_c.get("source") or "")
                if _src.strip() and not _src.lstrip().startswith("%"):
                    # Keep nbformat's List[str] shape (not a bare str) so the
                    # AIDP fingerprint comparison stays consistent.
                    _c["source"] = (_nmagic + "\n" + _src).splitlines(keepends=True)
                    _np += 1
            if _np:
                log.log(f"Native {_native_lang}: made {_np} bare cell(s) explicit ({_nmagic})")

        # ── Step 0: Gather context for Opus ──
        catalog_context = load_catalog_snapshot()
        # Pass the parsed notebook (not the readable blob) so dependency scanning
        # is per-cell language-aware (strips the correct comment syntax per cell).
        deps = extract_notebook_dependencies(nb)
        downloaded_deps = {}
        # Resolve relative %run paths against the parent task notebook's
        # directory before downloading (mirrors ensure_migrated/process_job).
        # Without this, raw "./X" tokens reach download_notebook unchanged
        # and produce spurious 404s in logs.
        # Use parent's directory regardless of whether notebook_path is
        # absolute (/Workspace/...) or workspace-relative (GIT/...). dirname()
        # returns "" for a bare filename — in that case the fix simply doesn't
        # fire and behavior matches the original.
        _parent_dir = os.path.dirname(notebook_path)
        for dep in deps:
            # Treat as relative ONLY when it actually looks relative.
            # `Workspace/X`, `Users/X`, `Repos/X`, `Shared/X` (no leading slash
            # but DBX-absolute-looking) are treated as absolute — matches
            # Databricks %run semantics (Fix 7s).
            _is_relative = dep.startswith("./") or dep.startswith("../") or (
                not dep.startswith("/") and not any(
                    dep.startswith(p) for p in _DBX_ABS_PREFIXES)
            )
            if _is_relative and _parent_dir:
                dep_abs = os.path.normpath(os.path.join(_parent_dir, dep))
            else:
                dep_abs = dep
            if not dep_abs.endswith(".ipynb"):
                dep_abs += ".ipynb"
            # Manifest-driven override: swap when naive resolution misses
            dep_abs = _resolve_relative_dep(notebook_path, dep_abs)
            # Strip /Workspace/ for the AIDP downloadFileMeta API. For an
            # exported migration, retain snapshot isolation in this context
            # preload too; otherwise nested imports can be discovered from a
            # newer live Users/... notebook than the one Pass-1 migrates.
            dep_normalized = dep_abs.lstrip("/")
            if dep_normalized.startswith("Workspace/"):
                dep_normalized = dep_normalized[len("Workspace/"):]
            dep_download_path = _source_api_fallback_path(dep_abs)
            dep_content = download_notebook(dep_download_path)
            if dep_content:
                downloaded_deps[dep_normalized] = dep_content
        dependent_context = get_dependent_notebook_context(content.decode('utf-8', errors='replace'), downloaded_deps)
        log.log(f"Context: {len(deps)} deps loaded, {len(downloaded_deps)} found, catalog={len(catalog_context)} chars")

        # ── Step 1: Cell-by-cell analysis (static + cluster verification) ──
        bucket_mapping_ctx = get_bucket_mapping_context()
        from cell_analyzer import analyze_notebook_cells, render_cell_plan
        from cell_context import CellContext
        cell_context = CellContext()
        if DIRECT_EXECUTE:
            # Skip AI analysis — execute cells as-is (useful for WS resilience testing)
            cell_plans = [
                {"cell_index": i, "action": "execute", "description": "", "risks": [],
                 "changes_needed": [], "storage_paths": [], "table_refs": [], "fuse_risks": []}
                for i in range(len(cells))
            ]
            analysis = ""
            log.log("Analysis skipped (--direct-execute mode)")
        else:
            log.log("Analyzing cells...")
            cell_plans = await analyze_notebook_cells(
                cells, session, cell_context, catalog_context, bucket_mapping_ctx, log_fn=log.log)
            analysis = "\n".join(render_cell_plan(p) for p in cell_plans if p["action"] != "skip_empty")
            log.log(f"Analysis complete: {len(cell_plans)} cell plans")

        # Groups provide shared conversion context, but never merge physical
        # cells.  The existing executor still runs each cell in original order.
        from notebook_grouping import attach_group_metadata, build_groups
        default_language = _native_lang_from_nb(nb) or "python"
        conversion_groups = build_groups(cells, cell_plans,
                                         default_language=default_language)
        group_by_cell = {
            cell_index: group for group in conversion_groups
            for cell_index in group["cells"]
        }

        # Keep the working notebook runnable: groups live only in metadata and
        # refer to original cell indexes.
        if lifecycle:
            try:
                staged_nb = copy.deepcopy(nb)
                attach_group_metadata(staged_nb, conversion_groups, lifecycle["source_path"],
                                      lifecycle["source_sha256"])
                staged_text = json.dumps(staged_nb, indent=1)
                await _workspace_write_text_atomic(session, lifecycle["inpro_path"], staged_text)
                await _verify_workspace_notebook(
                    session, lifecycle["inpro_path"],
                    hashlib.sha256(staged_text.encode("utf-8")).hexdigest())
                log.log(f"Lifecycle working notebook updated: {len(conversion_groups)} conversion group(s)")
            except Exception as lifecycle_error:
                log.log(f"LIFECYCLE GROUP STAGING FAILED: {lifecycle_error}")
                return {"path": notebook_path, "task": task_key,
                        "status": "LIFECYCLE_STAGING_FAILED"}

        # ── Step 1b: Install missing Python packages upfront ──
        local_module_src_roots = []
        local_mirror_root_orig = ""
        local_mirror_root_dst = ""
        if run_all and not DIRECT_EXECUTE:
            all_imports = set()
            for plan in cell_plans:
                all_imports.update(plan.get("dependencies", []))
            for dep_content in downloaded_deps.values():
                all_imports.update(_extract_notebook_imports(dep_content))
            if all_imports:
                try:
                    from cluster_lifecycle import ensure_requirements_installed
                    job_output_path = f"{OUTPUT_BASE}/{job_name}"
                    install_result = await ensure_requirements_installed(
                        session.cluster_id, session, list(all_imports),
                        job_output_path, timeout=600,
                        notebook_paths=[notebook_path],
                        migrated_base=MIGRATED_BASE)
                    installed = install_result.get("installed", [])
                    local_module_src_roots = install_result.get("src_roots", [])
                    local_mirror_root_orig = install_result.get("mirror_root_orig", "")
                    local_mirror_root_dst = install_result.get("mirror_root_dst", "")
                    if installed:
                        log.log(f"Installed {len(installed)} missing packages: {', '.join(installed)}")
                    if local_module_src_roots:
                        log.log(f"Local-module src roots (will be added to sys.path): {', '.join(local_module_src_roots)}")
                    if local_mirror_root_dst:
                        log.log(f"Local source MIRRORED: {local_mirror_root_orig} -> {local_mirror_root_dst}")
                except Exception as e:
                    log.log(f"Package install warning: {e}")

        # ── Step 2: Inject parameters + bootstrap (only if executing) ──
        if run_all:
            if parameters:
                params_code = f"import os, json; os.environ['AIDP_PARAMS'] = {repr(json.dumps(parameters))}"
                await session.execute(params_code, timeout=30)
                # ── Seed the native aidputils widget store (PYTHON kernel only) ──
                # Job-level parameters are read by the migrated PYTHON cells via
                # aidputils.widgets.get(<name>) (the preferred dbutils.widgets.get
                # mapping — both RAISE on a missing key, matching Databricks exactly).
                # In a real AIDP workflow run the platform seeds that native store
                # from the job parameters; our interactive migration session does NOT
                # go through the workflow-run path, so the store is empty and
                # aidputils.widgets.get would raise "Widget not found" for a param
                # that actually exists — which previously forced Opus to downgrade the
                # cell to oidlUtils.parameters.getParameter(key, default). That is a
                # BEHAVIOUR CHANGE (getParameter returns the default instead of
                # raising), so we avoid it by making the harness match production:
                # register each PROVIDED param as an aidputils widget (text = upsert),
                # so aidputils.widgets.get returns the value on the first try.
                # Validation-time only — never written into the saved notebook.
                # Scope notes: (1) PYTHON only — aidputils is not available in the
                # %scala kernel; Scala cells read job params via oidlUtils.parameters
                # backed by spark.conf ('spark.aidp.param.*'), handled separately.
                # (2) Only PROVIDED keys are seeded, so a genuinely-missing param
                # still raises (preserves the dbutils raise-on-missing contract).
                # (3) Idempotent (text upsert) — safe to re-run after %run.
                # Validated on-cluster 2026-08-07: exact byte-for-byte round-trip for
                # a 1165-char nested-JSON param + unseeded key still raises.
                await session.execute(_AIDPUTILS_WIDGET_SEED_CODE, timeout=30)
            notebook_dir = os.path.dirname(notebook_path)
            # Local in-tree modules: prepend their src roots to sys.path so
            # `import system_config` / `from modules.config import …` resolve
            # without Opus having to add them manually each retry.
            local_syspath_block = ""
            if local_module_src_roots:
                local_syspath_block = (
                    "import sys as _sys\n"
                    + "".join(
                        f"if {root!r} not in _sys.path: _sys.path.insert(0, {root!r})\n"
                        for root in local_module_src_roots
                    )
                )
            # ── Fix 7p (2026-07-26): auto-add notebook ancestor dirs to sys.path ──
            # On Databricks, workspace-notebook parent folders are automatically on
            # Python's `sys.path`, so a notebook can `from LocalFolder.submodule
            # import *` where `LocalFolder/submodule.py` sits somewhere in an
            # ancestor directory. AIDP doesn't replicate that behaviour — the kernel
            # starts with only the platform's default `sys.path` (no workspace-tree
            # additions). Result: any customer notebook that imports a sibling
            # workspace package (e.g. AutoFL's `from HelperFunctions.constants
            # import *` in HelperFunctions/HelperFunctions.ipynb, expecting
            # `HelperFunctions/constants.py` to be findable) fails with
            # ModuleNotFoundError at runtime, and the constants never enter the
            # kernel namespace. Every downstream task cell that references those
            # constants (APP_SOURCE_NAME, ALL_DEVICE_SUMMARY_SOURCE_NAME, etc.) then
            # NameErrors.
            #
            # Fix: walk from `notebook_dir` up to `/Workspace`, adding each ancestor
            # to `sys.path` (dedup against what's already there). Applied at the
            # migration bootstrap so ALL cell executions see the augmented path.
            # Complements Fix 7q (which physically copies sibling .py modules to
            # the aidp_migrate output tree so those ancestors have real content to
            # find).
            _syspath_walkup_block = (
                "import sys as _sys_p, os as _os_p\n"
                f"_p_walk = {notebook_dir!r}\n"
                "while _p_walk and _p_walk not in ('/Workspace', '/'):\n"
                "    if _p_walk not in _sys_p.path: _sys_p.path.insert(0, _p_walk)\n"
                "    _p_walk = _os_p.path.dirname(_p_walk)\n"
            )
            bootstrap = (
                "from aidp_compat import dbutils, displayHTML, sql, translate_path, set_notebook_dir\n"
                # Set the notebook dir so dbutils.notebook.run("../relative") resolves correctly
                + f"set_notebook_dir({notebook_dir!r})\n"
                # Fix 7p — add notebook ancestor dirs to sys.path (see comment above)
                + _syspath_walkup_block
                + local_syspath_block
                # (AIDP perf-config injection removed — we no longer set any
                # spark.conf during migration or in the artifact, per request.)
                # Object Storage CircuitBreaker + retry hardening — runtime-only.
                # NOT prepended to the migrated artifact (operator decides per-deploy
                # what concurrency profile to apply via AIDP_WAVE_SIZE env var).
                + AIDP_THROTTLE_HARDENING_CELL
            )
            await session.execute(bootstrap, timeout=30)
            # ── Write per-task manifest_params.json on the cluster ─────
            # The `oidlUtils` global is already wrapped by the cluster-session
            # bootstrap snippet (in job_migrate_from_workflow.py). That wrapper
            # reads from `manifest_params.json` on each `getParameter` call.
            # Here we write the current task's manifest parameters so the
            # wrapper picks them up. The wrapper survives cluster-session
            # recycles because the snippet is replayed on every fresh kernel,
            # and the file on /Workspace persists across kernels.
            #
            # The verification probe runs through the wrapper and prints the
            # verdict to the migration log so we can detect silent breakage.
            if parameters:
                mp_file = f"{OUTPUT_BASE}/{job_name}/manifest_params.json"
                write_mp_code = f"""
import json, os
_MP_FILE = {mp_file!r}
_params = {parameters!r}
os.makedirs(os.path.dirname(_MP_FILE), exist_ok=True)
with open(_MP_FILE, 'w') as _f:
    json.dump(_params, _f)
# VALIDATION-ONLY: publish params to spark.conf so %scala cells (native
# oidlUtils.parameters has no workflow-param context in an interactive run)
# can read them via spark.conf.get at exec time. The saved notebook is
# unchanged; this is a migration-time convenience, not a code change.
try:
    for _k, _v in _params.items():
        spark.conf.set('spark.aidp.param.' + str(_k), '' if _v is None else str(_v))
except Exception as _e:
    print('[AIDP-BRIDGE] spark.conf publish warning:', str(_e)[:120])
# Verification probe — confirm the wrapper picks up the new params
_probe_key = next(iter(_params)) if _params else None
if _probe_key:
    _probe = oidlUtils.parameters.getParameter(_probe_key, '__SENTINEL_NOT_BRIDGED__')
    _expected = _params.get(_probe_key)
    _wrapper_type = type(oidlUtils).__name__
    if _probe == _expected:
        print(f'[AIDP-BRIDGE] OK (manifest_params written, {{len(_params)}} params, wrapper={{_wrapper_type}}, probe-match on {{_probe_key!r}})')
    elif _probe == '__SENTINEL_NOT_BRIDGED__':
        print(f'[AIDP-BRIDGE] FAIL (wrapper={{_wrapper_type}}, probe sentinel returned — bootstrap snippet did not install wrapper)')
    else:
        print(f'[AIDP-BRIDGE] FAIL (wrapper={{_wrapper_type}}, probe returned unexpected: {{_probe!r}})')
else:
    print(f'[AIDP-BRIDGE] noop (no params)')
"""
                _r = await session.execute(write_mp_code, timeout=30)
                _bridge_stdout = format_outputs(_r.get("outputs", [])).strip()
                for _line in _bridge_stdout.splitlines():
                    if "[AIDP-BRIDGE]" in _line:
                        log.log(_line)
                        break
                else:
                    log.log(f"[AIDP-BRIDGE] WARNING: no verdict in manifest-params write: {_bridge_stdout[:200]!r}")
            # Runtime-only toPandas() safety — prevents driver OOM during execution.
            # NOT saved in the migrated notebook.
            await session.execute(AIDP_TOPANDAS_SAFETY, timeout=30)
            # Brief pause — AIDP kernel can stall on rapid back-to-back requests
            await asyncio.sleep(2)

        # ── Step 3: Cell-by-cell migrate (+ execute + fix if run_all) ──
        mode = "migrate+execute" if run_all else "migrate-only"
        log.log(f"Processing {total_cells} cells ({code_cells} code to {mode})...")
        cell_results = []
        executed_code = []
        migrated_cells = []
        cells_ok = 0
        cells_failed = 0
        skip_markdown = 0
        skip_raw = 0
        skip_empty = 0
        cells_fixed = 0
        consecutive_failures = 0
        monitor_decisions = []
        job_should_stop = False
        migration_notes = []
        # Data-recovery state (per-task):
        #   cells_data_substituted — passed via OK_DATA_SUBSTITUTED path
        #   cells_data_unavailable — failed after recovery exhausted dates
        #   cells_not_validated    — migrated code-only after task_validation_stop
        #   task_validation_stop   — once True, remaining cells skip execution
        cells_data_substituted = 0
        cells_data_unavailable = 0
        cells_not_validated = 0
        task_validation_stop = False

        # Track whether an unconditional notebook.exit() has been seen in a prior cell.
        # If yes, all subsequent cells are unreachable — copy them as-is, skip analysis/migration/execution.
        _seen_unconditional_exit = False

        # Capture the cluster session's state-loss counter at task start.
        # If it increases during this task, the kernel state (globals, imports,
        # DataFrames) was destroyed mid-task and the migrated output for cells
        # after the loss point should not be trusted. We annotate the task
        # report at the end so the user can rerun the affected task manually.
        _task_start_state_loss_count = 0
        # Fix C: set True if the --skip-cells-on-connection-died handler fired for a
        # ConnectionDied this task. A long single-cell shuffle (the case that feature
        # exists for) can make the recycle loop escalate reconnect→_do_fresh_session
        # (kernel judged execution-hung), which ALSO bumps _state_loss_count even
        # though skip-cells already handled the drop. Without this flag the
        # kernel-lost branch below would override skip-cells into a wasted whole-task
        # retry + false FAIL — a regression of the long-shuffle feature.
        _connection_died_skipped = False
        _task_start_state_recovery_count = 0
        _task_start_state_recovery_failures = 0
        try:
            from cluster_session import cluster as _cluster_singleton
            _task_start_state_loss_count = _cluster_singleton._state_loss_count
            _task_start_state_recovery_count = _cluster_singleton._state_recovery_count
            _task_start_state_recovery_failures = _cluster_singleton._state_recovery_failures
        except Exception:
            pass

        # Install a task-local boolean marker and start recording exact execution-time
        # user/child cells.  If a long cell loses its WebSocket and AIDP silently
        # replaces the kernel, ClusterSession replays this journal before retrying
        # the interrupted cell.  This turns state loss from a post-task warning
        # into an automatic recovery path.
        _begin_replay_scope = getattr(session, "begin_task_replay_scope", None)
        if run_all and _begin_replay_scope is not None:
            try:
                _marker_result = await _begin_replay_scope()
                if _marker_result.get("status") == "ok":
                    log.log("[state-recovery] Task state checkpoint enabled")
                else:
                    log.log("[state-recovery] WARNING: task marker setup failed")
            except Exception as _marker_error:
                log.log(
                    f"[state-recovery] WARNING: task marker setup error: "
                    f"{str(_marker_error)[:160]}"
                )

        for i, cell in enumerate(cells):
            cell_type = cell.get("cell_type", "unknown")
            source = "".join(cell.get("source", []))

            # ── Skip cells after an unconditional notebook.exit() ──
            # Either the analyzer flagged it (action=skip_after_exit) OR a prior cell triggered the flag.
            _plan_for_cell = cell_plans[i] if i < len(cell_plans) else {}
            if _seen_unconditional_exit or _plan_for_cell.get("action") == "skip_after_exit":
                migrated_cells.append(cell)
                cell_results.append({"cell": i, "status": "skipped", "reason": "unreachable — after unconditional notebook.exit()"})
                log.log(f"Cell {i}/{total_cells}: SKIPPED (unreachable after unconditional notebook.exit)")
                continue

            # Programmatic pre-processing before Opus (pandas S3 reads, internal path updates).
            # Scala cells get a SAFE subset (only path normalization in notebook.run calls).
            # Python cells get the full transformation pipeline.
            _cell_is_scala = source.lstrip().startswith("%scala")
            if cell_type == "code" and source.strip():
                if _cell_is_scala:
                    source = _preprocess_scala_cell_source(source, dep_path_map)
                else:
                    source = _preprocess_cell_source(source, dep_path_map)
                cell["source"] = [source]

            # ── Detect unconditional exit in THIS cell (set flag for next iterations) ──
            # Unconditional = top-level (zero indentation) notebook.exit() — not inside if/for/try.
            if cell_type == "code" and source.strip() and not _cell_is_scala:
                for _ln in source.splitlines():
                    _stripped = _ln.lstrip()
                    if _stripped.startswith("#"):
                        continue
                    if (_stripped.startswith("oidlUtils.notebook.exit(") or
                            _stripped.startswith("aidputils.notebook.exit(") or
                            _stripped.startswith("dbutils.notebook.exit(")):
                        if len(_ln) - len(_stripped) == 0:
                            _seen_unconditional_exit = True
                            break

            # Skip non-code cells with specific reason
            if cell_type == "markdown":
                migrated_cells.append(cell)
                cell_results.append({"cell": i, "status": "skipped", "reason": "markdown"})
                skip_markdown += 1
                continue
            elif cell_type == "raw":
                migrated_cells.append(cell)
                cell_results.append({"cell": i, "status": "skipped", "reason": "raw"})
                skip_raw += 1
                continue
            elif cell_type != "code" or not source.strip():
                migrated_cells.append(cell)
                cell_results.append({"cell": i, "status": "skipped", "reason": "empty"})
                skip_empty += 1
                continue

            # ── Gather cell-level context (plan + accumulated context) ──
            cell_plan = cell_plans[i] if i < len(cell_plans) else {}
            cell_plan_text = render_cell_plan(cell_plan) if cell_plan else ""
            accumulated_ctx = cell_context.render() if cell_context else ""
            # Local-module mirror context — included in every cell migrate / fix
            # so Opus only writes to the mirror copy, never the customer source.
            mirror_ctx = ""
            if local_mirror_root_dst:
                mirror_ctx = (
                    "\n=== LOCAL MODULE SOURCE MIRROR ===\n"
                    f"Customer source tree (READ-ONLY, NEVER MODIFY): {local_mirror_root_orig}\n"
                    f"Mirror copy (writable, ALL patches go here): {local_mirror_root_dst}\n"
                    "Rules:\n"
                    f"- sys.path is already configured to load local modules from {local_mirror_root_dst}.\n"
                    "- If you need to patch a local .py file (e.g. fix a syntax error, comment out\n"
                    "  Databricks-only code), rewrite the path so it points at the MIRROR copy.\n"
                    f"  Example: '{local_mirror_root_orig}/modules/utils/foo.py'\n"
                    f"       →  '{local_mirror_root_dst}/modules/utils/foo.py'\n"
                    f"- NEVER write to any path that starts with {local_mirror_root_orig}.\n"
                )
            # TODO: table names are same on AIDP (just default. prefix for 3-part names), full catalog not needed
            # Full catalog: cell_migrate_context = f"{cell_plan_text}\n\n{accumulated_ctx}\n\n{bucket_mapping_ctx}\n\n{catalog_context}"
            cell_migrate_context = f"{cell_plan_text}\n\n{accumulated_ctx}\n\n{bucket_mapping_ctx}\n\n{catalog_context[:2000]}{mirror_ctx}"
            _group = group_by_cell.get(i)
            if _group and len(_group["cells"]) > 1:
                # Give the converter the neighbouring cells' intent without
                # changing delivery/execution granularity.  This is bounded so
                # a long group cannot crowd out the per-cell safety context.
                _companions = []
                for _group_index in _group["cells"]:
                    if _group_index == i:
                        continue
                    _group_source = "".join(cells[_group_index].get("source", []))
                    _companions.append(f"--- Group cell {_group_index} ---\n{_group_source}")
                _group_context = "\n".join(_companions)[:8000]
                cell_migrate_context += (
                    f"\n\n=== CONVERSION GROUP {_group['id']} (Python, cells "
                    f"{_group['cells']}; preserve each cell separately) ===\n{_group_context}"
                )

            # ── Fix 7o (2026-07-26): surgical slack-execution neutralisation ──
            #
            # Previous behaviour (2026-07-25 Sigmoid workaround, kept until the
            # AutoFL 2026-07-26 incident): whole-cell → raw whenever ANY slack
            # marker matched anywhere in the cell. That was way too aggressive.
            #
            # Root cause of the Navi AutoFL "APP_SOURCE_NAME missing" cascade:
            #   HelperFunctions.ipynb cell 5 was:
            #     from HelperFunctions.constants import *   # <- CRITICAL — provides APP_SOURCE_NAME
            #     import json
            #     from slack_sdk import WebClient           # <- slack marker
            #     import boto3
            #     ...
            #   The `slack_sdk` import made `_is_notification=True`, cell converted
            #   to raw, `from HelperFunctions.constants import *` NEVER EXECUTED,
            #   APP_SOURCE_NAME never landed in kernel, every downstream task cell
            #   hit NameError. Similar collateral damage on cells 32, 33, 38.
            #
            # Correct behaviour (from operator directive 2026-07-26):
            #   1. Keep the cell as code — always execute.
            #   2. `import`, `from … import`, and `def`/`class` bodies are harmless
            #      (imports don't hit the network; function defs are lazy).
            #      Preserve verbatim.
            #   3. Only comment out MODULE-SCOPE lines that actually hit the slack
            #      network — patterns like `.chat_postMessage(…)`, `.api_call(…)`,
            #      `.post_message(…)`, `.send(…)` on a webhook client, or a bare
            #      `requests.post("https://hooks.slack.com/…", …)` at import time.
            #   4. Object-construction calls like `slack_client = WebClient(token=…)`
            #      are safe (constructor doesn't hit slack) — leave them.
            #
            # This preserves imports (fixes AutoFL's APP_SOURCE_NAME chain) while
            # still preventing accidental slack notifications during migration.
            # Fix 7o' (Ahmed PR-34 review 2026-07-27): gate the ambiguous
            # tier-2 patterns (`.send(` / `.api_call(` / `.post_message(`)
            # behind cell-level Slack evidence. Without this gate a Kafka
            # pipeline cell doing `producer.send(topic, msg)` at module
            # scope would be silently commented out. Tier-1 patterns
            # (chat_postMessage, hooks.slack.com, WebhookClient(...).send,
            # send_slack, slack_alert) are Slack-exclusive and stay ungated.
            _has_slack_ev = _has_slack_evidence(source)
            _stripped_neutralize_target = source
            _neutralized_source, _n_commented = _neutralize_slack_execution(
                _stripped_neutralize_target, include_generic=_has_slack_ev
            )
            if _n_commented > 0:
                # Replace the source going forward — deterministic + Opus + execute
                # all see the neutralised version.
                source = _neutralized_source
                # Update the cell object so save-back writes the neutralised form,
                # matching what actually executed on the cluster.
                if isinstance(cell.get("source"), list):
                    cell["source"] = _neutralized_source.splitlines(keepends=True)
                else:
                    cell["source"] = _neutralized_source
                log.log(f"Cell {i}/{total_cells}: Slack neutralised — commented {_n_commented} "
                        f"top-level slack API call line(s); imports + defs preserved")
                migration_notes.append(f"Cell {i}: {_n_commented} slack execution line(s) commented "
                                       f"out (imports/defs kept)")
            # NOTE: no `continue` — cell proceeds through the normal migrate+execute
            # pipeline. Even if `_n_commented == 0` (cell only had imports/defs and no
            # top-level slack API calls), we STILL want the normal pipeline so imports
            # land and downstream constants resolve.
            stripped_source = source.strip()

            # ── Check if this is a %scala or %sql cell — keep as-is, AIDP supports both ──
            # Databricks notebooks use single-% magic (%scala, %sql)
            is_scala = stripped_source.startswith("%scala")
            is_sql = stripped_source.startswith("%sql")
            if is_sql:
                # ── Native SQL: deterministic transforms only, execute as-is ──
                # SQL cells are overwhelmingly table reads (%sql SELECT ... FROM
                # table), which run on AIDP unchanged. No Opus. Retry up to 2x
                # for transient failures (WS drops, kernel restarts).
                source = _apply_s3_translations(source)
                source = _apply_dbfs_translations(source)
                source = _rewrite_internal_paths(source, MIGRATED_BASE, notebook_path, dep_path_map)
                cell["source"] = [source]
                for _sql_attempt in range(2):
                    try:
                        result = await session.execute(source, timeout=14400)
                        out = format_outputs(result.get("outputs", []))
                        # AIDP surfaces %sql failures as stream text (status 'ok',
                        # no type=='error'), wrapped as "Command ID <uuid> failed
                        # with ... Failing command: ..." — scan output too.
                        has_error = bool(result.get("outputs")) and any(
                            o.get("type") == "error" for o in result.get("outputs", []))
                        if not has_error and out and (
                                "Failing command:" in out
                                or re.search(r"Command ID [0-9a-fA-F-]+ failed with", out)):
                            has_error = True
                        if not has_error and result.get("status") not in (None, "ok"):
                            has_error = True
                        if has_error:
                            if _sql_attempt < 1:
                                log.log(f"Cell {i}/{total_cells}: %sql error, retrying...")
                                await asyncio.sleep(2)
                                continue
                            log.log(f"Cell {i}/{total_cells}: FAIL (%sql — execution error)")
                            log.log(f"  Output: {out[:300]}")
                            cells_failed += 1
                            cell_results.append({"cell": i, "status": "fail", "code": source[:120], "note": "%sql execution error"})
                        else:
                            cells_ok += 1
                            cell_results.append({"cell": i, "status": "ok", "code": source[:120], "note": "%sql cell executed"})
                            log.log(f"Cell {i}/{total_cells}: OK (%sql — executed as-is{(' retry ' + str(_sql_attempt)) if _sql_attempt else ''})")
                        break
                    except Exception as e:
                        if _sql_attempt < 1:
                            log.log(f"Cell {i}/{total_cells}: %sql exception, retrying ({str(e)[:80]})")
                            await asyncio.sleep(5)
                            continue
                        log.log(f"Cell {i}/{total_cells}: FAIL (%sql — {str(e)[:100]})")
                        cells_failed += 1
                        cell_results.append({"cell": i, "status": "fail", "code": source[:120], "note": f"%sql error: {str(e)[:80]}"})
                        break
                migrated_cells.append(cell)
                continue

            if is_scala:
                # ── Native Scala: EXECUTE-FIRST, Opus (call_fix) only on error ──
                # Mirror the Python execute-verify-fix philosophy: apply the
                # deterministic transforms, run the cell AS-IS, and only hand it
                # to Opus when it actually errors. Do NOT migrate working Scala
                # up-front — that over-migrates cells that already run on AIDP
                # (the exact problem execute-first was introduced to avoid).
                # call_fix is Scala-aware: it fixes AS Scala and NEVER ports to
                # Python. The deterministic regex still handles literal s3a://.
                source = _apply_s3_translations(source)
                source = _apply_dbfs_translations(source)
                source = _rewrite_internal_paths(source, MIGRATED_BASE, notebook_path, dep_path_map)
                if not source.lstrip().startswith("%scala"):
                    source = "%scala\n" + source
                cell["source"] = [source]

                if not run_all:
                    # Code-only (dep) mode: deterministic transforms only — no
                    # execution and no Opus. The dep is executed + fixed when it
                    # is inlined into a task notebook (avoids double-execution).
                    cells_ok += 1
                    cell_results.append({"cell": i, "status": "migrated", "code": source[:2000], "note": "%scala deterministic transforms (code-only)"})
                    log.log(f"Cell {i}/{total_cells}: MIGRATED (%scala, code-only, no execution)")
                    migrated_cells.append(cell)
                    continue

                # ── notebook.run INLINE (treat like %run) ──────────────────
                # For each (oidlUtils|dbutils).notebook.run(...) call, inline the
                # child the same way %run does: set the child's Map params in the
                # kernel, execute+Opus-fix the child's cells AND save the fixed
                # child (via _inline_child_notebook), capturing the child's
                # notebook.exit value into spark.conf. Build an EXEC substitution
                # call -> spark.conf.get(<key>); the SAVED cell keeps notebook.run.
                # Scan UNCOMMENTED source only — a commented-out notebook.run
                # (// or # or -- dead code) must NOT be inlined. The full-call
                # text still matches in the active source for the exec swap.
                _active_src = "\n".join(
                    _l for _l in source.splitlines()
                    if not _l.lstrip().startswith(("//", "#", "--"))
                )
                _nbrun_subs = {}
                for _ci, _call in enumerate(_find_notebook_run_calls(_active_src)):
                    if not _call.get("path"):
                        continue
                    _child = _resolve_nbrun_child_path(
                        _call["path"], notebook_path, dep_path_map or {})
                    _key = f"spark.aidp.nbrun.ret_{i}_{_ci}"
                    # Set the child's params (Map args) + init the capture key in-kernel.
                    _setp = '%scala\nspark.conf.set("' + _key + '", "")\n'
                    for _pk, _pv in _parse_run_map_args(_call["full"]):
                        _setp += 'try { spark.conf.set("spark.aidp.param.' + _pk + '", String.valueOf(' + _pv + ')) } catch { case _: Throwable => () }\n'
                    try:
                        await session.execute(_setp, timeout=30)
                    except Exception as _e:
                        log.log(f"  Cell {i}: notebook.run param-set warning: {str(_e)[:80]}")
                    log.log(f"  Cell {i}: notebook.run -> inlining child (like %run): {_child}")
                    try:
                        await _inline_child_notebook(
                            _child, session, log, job_name, analysis,
                            catalog_context, dependent_context, dep_path_map or {},
                            capture_conf_key=_key,
                            # Fix 7f: share the task's auto-install budget with
                            # this notebook.run-inlined child so ModuleNotFoundError
                            # inside triggers install_missing_package.
                            auto_installed_modules=_auto_installed_modules,
                            # Fix 7h: pass task scope so child NameError check
                            # doesn't false-positive on symbols the parent has
                            # already assigned in its earlier cells.
                            parent_symbol_scope=_task_symbol_scope)
                    except Exception as _e:
                        log.log(f"  Cell {i}: notebook.run inline error: {str(_e)[:120]}")
                    _nbrun_subs[_call["full"]] = 'spark.conf.get("' + _key + '", "")'

                # Execute-first; Opus (call_fix) ONLY on a real execution error.
                _SCALA_RETRIES = 5
                current_code = source
                _resolved = False
                for _scala_attempt in range(_SCALA_RETRIES):
                    # EXEC-ONLY: inject --param values via spark.conf for %scala
                    # getParameter reads (validation only). current_code (saved
                    # cell) is left unchanged — correct for a real workflow.
                    exec_code = _scala_param_exec_rewrite(current_code)
                    # EXEC-ONLY: swap notebook.run(...) → the inlined child's
                    # captured return (spark.conf). Saved cell keeps notebook.run.
                    for _orig, _rep in _nbrun_subs.items():
                        exec_code = exec_code.replace(_orig, _rep)
                    # DATA-SAFETY (EXEC-ONLY): no %scala write may touch a real
                    # bucket. Redirect literal write/table targets to the tmp
                    # bucket, redirect reads of already-redirected paths, then the
                    # runtime guard wraps VARIABLE write destinations too.
                    exec_code = _apply_write_redirects(exec_code, source_op_hint=f"scala-cell-{i}")
                    exec_code = _apply_read_redirects(exec_code)
                    exec_code = _inject_write_guard(exec_code)
                    try:
                        result = await _execute_tracked_with_recovery(
                            session, exec_code, timeout=14400,
                            replay_tag=f"scala:{notebook_path}:cell:{i}", log_fn=log.log,
                        )
                    except Exception as e:
                        # Transient (WS drop / kernel restart): retry AS-IS — do
                        # NOT hand to Opus (it would rewrite working code).
                        log.log(f"Cell {i}/{total_cells}: %scala session exception, retrying as-is ({str(e)[:80]})")
                        await asyncio.sleep(3)
                        continue
                    out = format_outputs(result.get("outputs", []))
                    # AIDP surfaces %scala/%sql failures as STREAM text with
                    # status still 'ok' and NO type=='error' output — e.g.
                    #   "Command ID <uuid> failed with ... Failing command: ..."
                    # so a structured-output check ALONE marks failures as OK
                    # (validated on-cluster: compile errors, throws, undefined
                    # refs all return status='ok', types=[stream,...]). Scan the
                    # rendered output for AIDP's failure wrapper too.
                    has_error = bool(result.get("outputs")) and any(
                        o.get("type") == "error" for o in result.get("outputs", []))
                    if not has_error and out and (
                            "Failing command:" in out
                            or re.search(r"Command ID [0-9a-fA-F-]+ failed with", out)):
                        has_error = True
                    # Kernel/session-level errors that DO set a status (rare; AIDP
                    # normally returns 'ok' even for command failures).
                    if not has_error and result.get("status") not in (None, "ok"):
                        has_error = True
                    # B2: silent-failure post-condition. AIDP returns status='ok'
                    # even when %scala throws, and not every failure matches the
                    # output-scan wrappers above. If this cell DECLARED a temp-view
                    # registration but the object isn't present afterward, it failed
                    # SILENTLY — flag it HERE so the error lands on this cell (retry/
                    # Opus) instead of cascading to a downstream reader. Fail-open.
                    if not has_error:
                        _declared_reg = _declared_registrations(current_code)
                        if _declared_reg:
                            _missing_reg = await _verify_registered(session, _declared_reg)
                            if _missing_reg:
                                has_error = True
                                out = (out or "") + (
                                    f"\n[post-condition] declared temp view(s) not "
                                    f"registered after execution: {sorted(_missing_reg)} "
                                    f"— SILENT %scala failure (AIDP returned status='ok'). "
                                    f"Re-running the cell.")
                                log.log(
                                    f"Cell {i}/{total_cells}: SILENT %scala FAILURE — "
                                    f"declared {sorted(_missing_reg)} not registered; "
                                    f"treating as error + retry")
                    if has_error:
                        # Log the FULL output so the real exception is visible (the
                        # AIDP wrapper truncates at "Failing command:" in a 200-char
                        # preview, which hid root causes). Mirrors the Python loop.
                        for _ln in (out or "").split("\n")[:30]:
                            if _ln.strip():
                                log.log(f"  %scala OUTPUT: {_ln[:300]}")
                    if not has_error:
                        cells_ok += 1
                        if _scala_attempt > 0:
                            cells_fixed += 1
                            migration_notes.append(f"Cell {i}: Scala auto-fixed by Opus (attempt {_scala_attempt})")
                            log.log(f"Cell {i}/{total_cells}: OK (%scala — fixed by Opus, attempt {_scala_attempt})")
                        else:
                            log.log(f"Cell {i}/{total_cells}: OK (%scala — executed as-is)")
                        cell_results.append({"cell": i, "status": "ok", "code": current_code[:120], "note": "%scala executed" + (" (Opus-fixed)" if _scala_attempt else "")})
                        _resolved = True
                        break
                    # Real code/data error → hand to Opus (Scala-aware), keep %scala.
                    if _scala_attempt < _SCALA_RETRIES - 1:
                        # Option C: deterministic dbutils.fs.ls → OciFs.ls rewrite
                        # BEFORE Opus. Matches the child-inline hook. Applied only
                        # when the failure signature matches AND the cell has an
                        # active dbutils.fs.ls; falls through to Opus otherwise.
                        _det_ok, _det_code, _det_result = await _try_deterministic_dbutils_fs_ls_fix(
                            session, current_code, out or "")
                        if _det_ok:
                            current_code = _det_code
                            cells_ok += 1
                            cells_fixed += 1
                            migration_notes.append(f"Cell {i}: deterministic dbutils.fs.ls → OciFs.ls (Opus bypassed)")
                            log.log(f"Cell {i}/{total_cells}: OK (deterministic dbutils.fs.ls → OciFs.ls, attempt {_scala_attempt+1})")
                            cell_results.append({"cell": i, "status": "ok", "code": current_code[:120], "note": "%scala deterministic OciFs.ls fix"})
                            _resolved = True
                            break

                        log.log(f"Cell {i}/{total_cells}: %scala error (attempt {_scala_attempt+1}/{_SCALA_RETRIES}) → Opus fix: {out[:200]}")
                        try:
                            current_code = await call_fix(
                                current_code, _compact_output_for_llm(out) or out, [], _scala_attempt + 1,
                                session=session, log_fn=log.log, notebook_path=notebook_path)
                            if not current_code.lstrip().startswith("%scala"):
                                current_code = "%scala\n" + current_code
                            # OCI namespace is authoritative from the source/mapping —
                            # revert any Opus-invented namespace change (e.g.
                            # bm5q8tugc2bl -> bmhoofc0wv5e).
                            current_code = _apply_namespace_from_mapping(current_code)
                        except Exception as _fe:
                            log.log(f"Cell {i}/{total_cells}: %scala call_fix error ({str(_fe)[:80]})")
                            cells_failed += 1
                            cell_results.append({"cell": i, "status": "fail", "code": current_code[:120], "note": "%scala fix error"})
                            _resolved = True
                            break
                    else:
                        log.log(f"Cell {i}/{total_cells}: FAIL (%scala — error after {_SCALA_RETRIES} attempts): {out[:200]}")
                        cells_failed += 1
                        cell_results.append({"cell": i, "status": "fail", "code": current_code[:120], "note": "%scala execution error after Opus fixes"})
                        _resolved = True
                if not _resolved:
                    # All attempts hit transient session exceptions.
                    log.log(f"Cell {i}/{total_cells}: FAIL (%scala — unresolved after {_SCALA_RETRIES} transient attempts)")
                    cells_failed += 1
                    cell_results.append({"cell": i, "status": "fail", "code": current_code[:120], "note": "%scala unresolved (transient)"})
                cell["source"] = [current_code]
                migrated_cells.append(cell)
                continue

            # ── Check if this is a %pip install cell — install via cluster libraries API ──
            _pip_match = re.match(r'^\s*(?:%pip|!pip)\s+install\s+(.+)', stripped_source)
            if _pip_match and run_all:
                _pip_args = _pip_match.group(1).strip()
                # Extract package specs and preserve compatibility pins.
                _pip_pkgs = _parse_cluster_pip_specs(_pip_args)
                if _pip_pkgs:
                    log.log(f"Cell {i}/{total_cells}: %pip install — installing {', '.join(_pip_pkgs)} via cluster libraries API")
                    for _pkg in _pip_pkgs:
                        if _pkg not in _auto_installed_modules:
                            _auto_installed_modules.add(_pkg)
                            try:
                                from cluster_lifecycle import install_missing_package
                                job_output_path = f"{OUTPUT_BASE}/{job_name}"
                                await install_missing_package(
                                    session.cluster_id, session, _pkg,
                                    job_output_path, timeout=600)
                            except Exception as _e:
                                log.log(f"  [auto-install] {_pkg} failed: {_e}")
                # Comment out the original cell
                commented_cell = copy.deepcopy(cell)
                commented_cell["source"] = [f"# AIDP: installed via cluster libraries API\n# {stripped_source}\n"]
                commented_cell["outputs"] = []
                migrated_cells.append(commented_cell)
                cells_ok += 1
                cell_results.append({"cell": i, "status": "ok", "code": stripped_source[:120], "note": "%pip → cluster libraries API"})
                continue

            # ── Check if this is a %run or dbutils/oidlUtils.notebook.run cell ──
            is_run_cell = source.strip().startswith("%run")
            # Check uncommented lines only — commented-out notebook.run() is dead code.
            # NOTE: local var renamed from `_active_lines` (which shadowed the module-level
            # `_active_lines()` helper and caused UnboundLocalError in earlier Slack-classifier
            # call at line ~6842 in the same function). Use `_active_code_lines` locally.
            _active_code_lines = [l.strip() for l in source.splitlines() if l.strip() and not l.strip().startswith("#")]
            _active_src = "\n".join(_active_code_lines)
            is_nb_run_cell = "dbutils.notebook.run(" in _active_src or "oidlUtils.notebook.run(" in _active_src or "notebook.run(" in _active_src

            if is_run_cell:
                # Extract the path from the %run line
                run_line = source.strip()[4:].strip()  # remove %run
                # Handle quoted paths (e.g. %run "/path/with spaces/Utils")
                if run_line.startswith('"') or run_line.startswith("'"):
                    q = run_line[0]
                    end = run_line.find(q, 1)
                    run_path = run_line[1:end] if end > 0 else run_line[1:].rstrip(q)
                else:
                    run_path = run_line.split()[0]  # first token is the path
                run_path = re.sub(r'\$\w+', '', run_path).strip()
                # Strip any residual quotes (double-escaped paths in source)
                run_path = run_path.strip('"').strip("'")
                if not run_path.endswith(".ipynb"):
                    run_path += ".ipynb"

                # Fix 7s: DBX bare-abs prefixes are absolute — anchor at /Workspace/.
                if not run_path.startswith("/") and any(
                        run_path.startswith(p) for p in _DBX_ABS_PREFIXES):
                    run_path = "/Workspace/" + run_path
                # Resolve relative paths relative to current notebook's directory.
                # Databricks treats ALL non-absolute %run paths as relative to the caller:
                #   %run ../foo, %run ./foo, %run SaveTable (bare name)
                if not run_path.startswith("/"):
                    current_dir = os.path.dirname(notebook_path)
                    run_path = os.path.normpath(os.path.join(current_dir, run_path))

                # Look up the migrated path (try exact, suffix, and space/underscore variants)
                migrated_run_path = None
                if dep_path_map:
                    run_path_variants = {run_path, run_path.replace(" ", "_"), run_path.replace("_", " ")}
                    for orig, mig in dep_path_map.items():
                        if not mig:
                            continue
                        for rp_variant in run_path_variants:
                            # Exact match or suffix match anchored at directory boundary
                            if orig == rp_variant or rp_variant.endswith("/" + orig) or orig.endswith("/" + rp_variant.lstrip("/")):
                                migrated_run_path = mig
                                break
                        if migrated_run_path:
                            break

                # Fall back: construct migrated path under MIGRATED_BASE (same as notebook.run fallback)
                if not migrated_run_path:
                    nb_norm = normalize_nb_path(run_path)
                    if not nb_norm.endswith(".ipynb"):
                        nb_norm += ".ipynb"
                    migrated_run_path = f"{MIGRATED_BASE}/{nb_norm}"
                child_path = migrated_run_path or run_path
                # Ensure /Workspace prefix — cluster filesystem requires it
                if not child_path.startswith("/Workspace/") and not child_path.startswith("/"):
                    child_path = f"/Workspace/{child_path}"
                # AIDP converts spaces to underscores in paths
                child_path = child_path.replace(" ", "_")

                if run_all:
                    # INLINE the child notebook: migrate + execute each child cell
                    # in the current session (which has the parent's namespace)
                    log.log(f"  Cell {i}: %run -> inlining child: {child_path}")
                    child_result = await _inline_child_notebook(
                        child_path, session, log, job_name,
                        analysis, catalog_context, dependent_context,
                        dep_path_map or {},
                        # Fix 7f: share the task's auto-install budget with the
                        # %run-inlined child (main child inline site for Navi
                        # AutoFL). Without this, matplotlib / brotli / tqdm /
                        # slack_sdk ModuleNotFoundErrors in HelperFunctions or
                        # all_utils.ipynb fall straight through to Opus.
                        auto_installed_modules=_auto_installed_modules,
                        # Fix 7h: pass task scope so child NameError check
                        # unions parent+child+their %run chain when deciding
                        # whether a missing symbol is genuinely unrecoverable.
                        parent_symbol_scope=_task_symbol_scope,
                    )
                    # Re-inject job parameters into kernel after %run
                    # Child notebooks (e.g. 00_dream_utils) may overwrite dbutils with a
                    # different instance that has empty widgets. This restores parameters
                    # from the AIDP_PARAMS env var into whatever dbutils is currently active.
                    # ALSO re-applies the oidlUtils.parameters.getParameter bridge in case a
                    # child notebook reset/replaced the native module attribute.
                    if parameters and run_all:
                        # Re-inject job parameters into dbutils after %run.
                        # Child notebooks (e.g. 00_dream_utils) may overwrite dbutils with a
                        # different instance that has empty widgets. The oidlUtils wrapper
                        # is installed by the cluster-session bootstrap snippet and reads
                        # from manifest_params.json on every call — it survives %run
                        # without needing to be re-installed here. We only need to refresh
                        # dbutils.widgets so any code that reads them sees the right values.
                        await session.execute("""
import os, json
_p = os.environ.get('AIDP_PARAMS')
if _p and 'dbutils' in dir():
    try:
        _params = json.loads(_p)
        if hasattr(dbutils, 'widgets') and hasattr(dbutils.widgets, '_values'):
            dbutils.widgets._values.update(_params)
        elif hasattr(dbutils, 'widgets') and hasattr(dbutils.widgets, '_data'):
            if isinstance(dbutils.widgets._data, dict):
                dbutils.widgets._data.update(_params)
    except Exception:
        pass
""", timeout=15)
                        # Re-seed the native aidputils widget store too — a child
                        # notebook may reset kernel state; text() is an idempotent
                        # upsert so this just refreshes the PYTHON widget values.
                        # (Python-only; Scala params go via spark.conf/oidlUtils.)
                        await session.execute(_AIDPUTILS_WIDGET_SEED_CODE, timeout=15)

                    # In the saved notebook, keep %run with the migrated path
                    migrated_code = f'%run {child_path}'
                    migrated_cell = copy.deepcopy(cell)
                    migrated_cell["source"] = [migrated_code]
                    migrated_cell["outputs"] = []
                    migrated_cells.append(migrated_cell)

                    if child_result.get("status") == "ok":
                        cells_ok += 1
                        cell_results.append({"cell": i, "status": "ok", "code": migrated_code, "child": child_path,
                                            "child_cells_ok": child_result.get("cells_ok", 0),
                                            "child_cells_fixed": child_result.get("cells_fixed", 0)})
                        log.log(f"Cell {i}/{total_cells}: OK (inlined {child_result.get('cells_ok', 0)} child cells, {child_result.get('cells_fixed', 0)} fixed)")
                        # %run shares parent namespace — notebook.exit() in child stops parent too
                        if "exit_value" in child_result:
                            log.log(f"Cell {i}/{total_cells}: child called notebook.exit() — stopping parent: {child_result['exit_value'][:100]}")
                            break
                    else:
                        cells_failed += 1
                        cell_results.append({"cell": i, "status": "error", "code": migrated_code, "child": child_path,
                                            "child_error": child_result.get("error", "")})
                        log.log(f"Cell {i}/{total_cells}: CHILD FAILED: {child_result.get('error', '')[:150]}")
                        # Stop parent - namespace is incomplete without the child
                        job_should_stop = True
                    continue
                else:
                    # Code-only: keep %run with migrated path
                    migrated_code = f'%run {child_path}'
                    migration_notes.append(f"Cell {i}: %run path updated to migrated location")
                    log.log(f"  Cell {i}: %run -> {migrated_code[:120]}")

            else:
                if DIRECT_EXECUTE:
                    # Debug/WS-test mode: execute exactly as-is, no transforms.
                    migrated_code = source
                elif is_native_sql:
                    # Native SQL: deterministic transforms only, NO Opus. SQL
                    # cells are overwhelmingly table reads (%sql SELECT ... FROM
                    # table / spark.sql), and table reads run on AIDP unchanged
                    # (same catalog identifiers). The only migration they need is
                    # path/%run rewriting, which the regex transforms cover. If a
                    # SQL cell does fail at execution, the fix loop (FIX_PROMPT,
                    # already SQL-aware) repairs it.
                    migrated_code = _apply_s3_translations(source)
                    migrated_code = _apply_dbfs_translations(migrated_code)
                    migrated_code = _rewrite_internal_paths(migrated_code, MIGRATED_BASE, notebook_path, dep_path_map)
                    migrated_code = _fix_path_replace_idempotency(migrated_code)
                    if migrated_code != source:
                        migration_notes.append(f"Cell {i}: native SQL — deterministic path transforms (S3→OCI, %run); no Opus")
                elif is_native_scala:
                    # Native Scala: migrate THROUGH Opus, treated as Scala. The
                    # deterministic regex alone is not enough — it only matches
                    # literal "s3a://bucket/path" strings and misses non-literal
                    # paths (built from vars/concat/config), and an untranslated
                    # s3 read may SUCCEED silently (cluster reaches AWS) so the
                    # execute→fix loop never fires. Opus catches those cases at
                    # migrate time. Opus MUST keep this as Scala and never port it
                    # to Python (see the LANGUAGE directive below + FIX_PROMPT).
                    _scala_directive = (
                        "LANGUAGE: This is a SCALA cell (it begins with %scala, or runs on a "
                        "Scala-default notebook). Migrate it AS SCALA:\n"
                        "- Keep the %scala magic; emit valid Scala syntax only.\n"
                        "- NEVER rewrite or port this cell to Python — the output must be Scala.\n"
                        "- Translate Databricks/AWS APIs to their OCI equivalents IN SCALA: "
                        "s3a:// | s3:// paths -> oci://<bucket>@<namespace>/..., and the "
                        "dbutils.notebook.* / dbutils.fs.* renames per the documented rules "
                        "(oidlUtils.* / aidp_compat). Leave plain table reads as table reads.\n"
                        "- Any tool-added comment lines MUST use Scala // syntax (never #).\n\n"
                    )
                    # Fix 7z (2026-07-29): cap at MAX_TOOL_ROUNDS_MIGRATE (was implicit
                    # default 20 from the signature). Deterministic rewrite rules mean
                    # migration cells rarely need >2-3 rounds; 5 is comfortable.
                    migrate_resp, usage = await call_opus_with_tools(CELL_MIGRATE_PROMPT,
                        f"{_scala_directive}Migrate cell {i}/{total_cells} from {notebook_path}:\n\n{cell_migrate_context}\n\n```scala\n{source}\n```",
                        session=session, max_tokens=128000, max_tool_rounds=MAX_TOOL_ROUNDS_MIGRATE, log_fn=log.log)
                    total_tokens += usage["input"] + usage["output"]

                    migrated_code = _extract_code_from_response(migrate_resp)

                    # Deterministic post-Opus transforms (safety net), same as the
                    # Python branch. _add_missing_imports is already Scala-aware.
                    migrated_code = _apply_s3_translations(migrated_code)
                    migrated_code = _apply_dbfs_translations(migrated_code)
                    migrated_code = _rewrite_internal_paths(migrated_code, MIGRATED_BASE, notebook_path, dep_path_map)
                    migrated_code = _fix_path_replace_idempotency(migrated_code)
                    migrated_code = _add_missing_imports(
                        migrated_code, _task_symbol_scope
                    )

                    _path_issues = _validate_migrated_run_paths(migrated_code, MIGRATED_BASE)
                    for _issue in _path_issues:
                        log.log(f"Cell {i}: WARN path-validator: {_issue}")
                        migration_notes.append(f"Cell {i}: path-validator: {_issue}")

                    if migrated_code != source:
                        migration_notes.append(f"Cell {i}: native Scala — migrated by Opus (Scala-preserving)")
                else:
                    # ── First-try optimization ───────────────────────────────
                    # Apply only the deterministic mechanical transforms (S3→OCI,
                    # %run path rewrite, idempotent prefix fix). If the resulting
                    # candidate contains no Databricks-specific markers, skip the
                    # upfront CELL_MIGRATE_PROMPT call entirely — the execute+
                    # verify+fix loop downstream will execute it as-is and only
                    # invoke FIX_PROMPT (call_fix) if it actually fails. This
                    # eliminates over-migration on cells that work as-is.
                    _candidate = _apply_s3_translations(source)
                    _candidate = _apply_dbfs_translations(_candidate)
                    _candidate = _rewrite_internal_paths(_candidate, MIGRATED_BASE, notebook_path, dep_path_map)
                    _candidate = _fix_path_replace_idempotency(_candidate)
                    _candidate = _maybe_broadcast_crossjoin(_candidate, log.log, f"Cell {i}: ")
                    _candidate = _maybe_config_fallback(_candidate, log.log, f"Cell {i}: ")

                    if not _has_databricks_markers(_candidate):
                        # No Databricks markers — try as-is on the cluster.
                        # call_fix in the execute+verify+fix loop is the safety
                        # net if the cell still fails for a reason we missed.
                        migrated_code = _add_missing_imports(
                            _candidate, _task_symbol_scope
                        )
                        log.log(f"Cell {i}/{total_cells}: AS_IS_CANDIDATE — no DB markers, will try as-is")
                        if migrated_code != source:
                            migration_notes.append(f"Cell {i}: deterministic transforms only (no Opus)")
                    else:
                        # ── Migrate this cell with Opus (with tool use for path exploration) ──
                        # Fix 7z (2026-07-29): capped at MAX_TOOL_ROUNDS_MIGRATE.
                        migrate_resp, usage = await call_opus_with_tools(CELL_MIGRATE_PROMPT,
                            f"Migrate cell {i}/{total_cells} from {notebook_path}:\n\n{cell_migrate_context}\n\n```python\n{source}\n```",
                            session=session, max_tokens=128000, max_tool_rounds=MAX_TOOL_ROUNDS_MIGRATE, log_fn=log.log)
                        total_tokens += usage["input"] + usage["output"]

                        # Clean response - extract code, strip explanation text
                        migrated_code = _extract_code_from_response(migrate_resp)

                        # Deterministic post-Opus transforms (S3→OCI, DBFS→Volumes, path fix, missing imports)
                        migrated_code = _apply_s3_translations(migrated_code)
                        migrated_code = _apply_dbfs_translations(migrated_code)
                        migrated_code = _rewrite_internal_paths(migrated_code, MIGRATED_BASE, notebook_path, dep_path_map)
                        migrated_code = _fix_path_replace_idempotency(migrated_code)
                        migrated_code = _maybe_broadcast_crossjoin(migrated_code, log.log, f"Cell {i}: ")
                        migrated_code = _maybe_config_fallback(migrated_code, log.log, f"Cell {i}: ")
                        migrated_code = _detect_table_to_path_regression(source, migrated_code)
                        migrated_code = _detect_path_returning_to_identifier_regression(source, migrated_code)
                        migrated_code = _add_missing_imports(
                            migrated_code, _task_symbol_scope
                        )

                        # Sanity-check the migrated cell for known path-mangling patterns
                        # (doubled MIGRATED_BASE, .ipynb<digit>.ipynb basename mangling,
                        # doubled .ipynb suffix). Pure logging; does not block the cell.
                        _path_issues = _validate_migrated_run_paths(migrated_code, MIGRATED_BASE)
                        for _issue in _path_issues:
                            log.log(f"Cell {i}: WARN path-validator: {_issue}")
                            migration_notes.append(f"Cell {i}: path-validator: {_issue}")

                        if migrated_code != source:
                            migration_notes.append(f"Cell {i}: migrated by Opus")

            # ── Rewrite notebook.run() paths to migrated locations ──
            if is_nb_run_cell and dep_path_map:
                # Search only uncommented lines for the active notebook.run() call
                _active_mig = "\n".join(l for l in migrated_code.splitlines()
                                        if l.strip() and not l.strip().startswith("#"))
                nb_run_match = re.search(r'(notebook\.run\s*\(\s*["\'])([^"\']+)(["\'])', _active_mig)
                if nb_run_match:
                    orig_run_path = nb_run_match.group(2)
                    migrated_run_path = None
                    run_path_variants = {orig_run_path, orig_run_path.replace(" ", "_"), orig_run_path.replace("_", " ")}
                    for orig, mig in dep_path_map.items():
                        if not mig:
                            continue
                        for rp_variant in run_path_variants:
                            # Exact match or suffix match anchored at directory boundary
                            if orig == rp_variant or rp_variant.endswith("/" + orig) or orig.endswith("/" + rp_variant.lstrip("/")):
                                migrated_run_path = mig
                                break
                        if migrated_run_path:
                            break
                    # Fall back: check under MIGRATED_BASE
                    if not migrated_run_path:
                        nb_norm = normalize_nb_path(orig_run_path)
                        migrated_run_path = f"{MIGRATED_BASE}/{nb_norm}"
                    if migrated_run_path and migrated_run_path != orig_run_path:
                        migrated_code = migrated_code.replace(orig_run_path, migrated_run_path, 1)
                        migration_notes.append(f"Cell {i}: notebook.run() path rewritten to {migrated_run_path}")
                        log.log(f"  Cell {i}: notebook.run() path -> {migrated_run_path[:120]}")

            migrated_cell = copy.deepcopy(cell)
            migrated_cell["source"] = [migrated_code]
            migrated_cell["outputs"] = []
            migrated_cells.append(migrated_cell)

            # ── Code-only mode (deps): skip execution, just save migrated code ──
            if not run_all:
                cell_results.append({"cell": i, "status": "migrated", "code": migrated_code[:2000]})
                cells_ok += 1
                log.log(f"Cell {i}/{total_cells}: MIGRATED (code-only, no execution)")
                # Static exit detection for migrate-only mode.
                # Execution mode catches this at runtime via NotebookExit exception.
                _unconditional_exit = False
                for _ln in migrated_code.splitlines():
                    _stripped = _ln.lstrip()
                    if _stripped.startswith("#"):
                        continue
                    if (_stripped.startswith("oidlUtils.notebook.exit(") or
                            _stripped.startswith("aidputils.notebook.exit(") or
                            _stripped.startswith("dbutils.notebook.exit(")):
                        if len(_ln) - len(_stripped) == 0:  # zero indentation = unconditional
                            _unconditional_exit = True
                            break
                if _unconditional_exit:
                    log.log(f"Cell {i}/{total_cells}: unconditional notebook.exit() — skipping {total_cells - i - 1} remaining cell(s)")
                    for j in range(i + 1, len(cells)):
                        migrated_cells.append(cells[j])
                    break
                continue

            # ── Task validation stop: code-only continuation ───────────
            # Set after a prior cell hit DATA_UNAVAILABLE_AT_MIGRATION. Subsequent
            # cells get their code migrated but NOT executed — saved notebook is
            # complete end-to-end; customer-runtime validates execution.
            if task_validation_stop:
                log.log(f"Cell {i}/{total_cells}: MIGRATED_NOT_VALIDATED — code-only (task validation halted earlier)")
                cell_results.append({"cell": i, "status": "MIGRATED_NOT_VALIDATED",
                                     "code": migrated_code[:1000]})
                cells_not_validated += 1
                _cell_history.append({
                    "index":          len(_cell_history),
                    "notebook_path":  notebook_path,
                    "cell_idx":       i,
                    "summary":        "MIGRATED_NOT_VALIDATED (data unavailable upstream)",
                    "final_code":     migrated_code[:3000],
                    "output_preview": "",
                    "status":         "migrated_not_validated",
                    "is_child":       False,
                    "last_note":      "",
                })
                continue

            # ── notebook.run INLINE for Python cells (treat like %run) ──────
            # Mirrors the %scala notebook.run inline block (~L6480+). For each
            # (dbutils|oidlUtils).notebook.run(...) call in this Python cell:
            #   1. Resolve the child path — literal, kernel-visible variable,
            #      or list-comp cohort mapping (Sigmoid-style ThreadPoolExecutor
            #      pattern where the target lives in a tuple inside a list comp
            #      that iterates over a cohort variable).
            #   2. Resolve param values via the same 3-tier strategy (literal
            #      → kernel var → cohort first value).
            #   3. Set params in the kernel via spark.conf.set(
            #      "spark.aidp.param.K", V) — matches aidp_compat's
            #      parameters.getParameter bridge so the child reads them back.
            #   4. Call _inline_child_notebook(child_path, ...) to migrate +
            #      execute + fix child cells in the parent kernel — same
            #      treatment as %run children.
            # First encounter of a child inlines it once. Subsequent iterations
            # (loop dispatch to the same child with different params) skip the
            # inline; AIDP native notebook.run at production runtime handles
            # the real iteration with real params. Cache: _inlined_nb_run_children
            # (cleared per-job in process_job).
            #
            # The cell itself executes UNCHANGED — no exec-only substitution
            # (unlike the scala block which swaps notebook.run → spark.conf.get
            # to capture return values). Python callers typically don't consume
            # notebook.run's return value; when they do, the native AIDP
            # dispatch at production returns it correctly.

            if "notebook.run" in migrated_code and not is_scala and not is_sql:
                _nb_run_hits = _find_notebook_run_calls(migrated_code)
                if _nb_run_hits:
                    # ── Snapshot manifest_params.json before inlining ─────────
                    # The inline block writes per-child cohort samples into
                    # manifest_params.json (so aidp_compat _AIDPParams.getParameter
                    # returns the sample when child cells read via the legacy
                    # API). Master's own workflow params ALSO live in this file;
                    # if we clobber them, any master cell AFTER the inline block
                    # that reads a widget with the same key sees the last
                    # cohort's sample value — silent-wrong (B1 review finding).
                    # Snapshot before iterating; restore in the finally clause
                    # after all children inlined.
                    _mp_path_for_snapshot = f"{OUTPUT_BASE}/{job_name}/manifest_params.json"
                    _mp_snapshot_probe = (
                        "import json as _j, os as _o\n"
                        f"_mp_snap_path = {_mp_path_for_snapshot!r}\n"
                        "try:\n"
                        "    with open(_mp_snap_path) as _f: _mp_orig_content = _f.read()\n"
                        "except (FileNotFoundError, IOError, OSError):\n"
                        "    _mp_orig_content = None\n"
                    )
                    try:
                        await session.execute(_mp_snapshot_probe, timeout=30)
                    except Exception as _e:
                        log.log(f"  Cell {i}: manifest_params snapshot warning: {str(_e)[:80]}")
                    # Lazy-load cohort map (from master notebook AST) — only
                    # queried when a call's first arg isn't resolvable at
                    # module scope. Empty {} if the file can't be read.
                    _cohort_map: Dict[str, str] = {}
                    _cohort_map_loaded = False
                    _cohort_samples: Optional[Dict[str, Any]] = None

                    async def _resolve_expr_via_kernel(expr_text: str) -> Optional[str]:
                        """Query the kernel for the value of a Python expression.
                        Returns the resolved string, or None if the name isn't
                        defined at module scope / can't be evaluated."""
                        _s = (expr_text or "").strip()
                        if not _s:
                            return None
                        # Literal string?
                        if (_s.startswith(('"', "'")) and _s.endswith(('"', "'"))
                                and len(_s) >= 2):
                            try:
                                import ast as _ast
                                _val = _ast.literal_eval(_s)
                                return _val if isinstance(_val, str) else str(_val)
                            except Exception:
                                return None
                        # Probe kernel — swallow all errors defensively; if the
                        # expression references a function-scope var it will
                        # NameError, which is the signal to fall back to cohort.
                        _probe = (
                            "try:\n"
                            f"    print('__NBRUN_RESOLVE__:' + repr({_s}))\n"
                            "except Exception as _e:\n"
                            "    print('__NBRUN_RESOLVE_ERR__:' + type(_e).__name__)\n"
                        )
                        try:
                            _r = await session.execute(_probe, timeout=15)
                        except Exception:
                            return None
                        from context_tools import _unwrap_aidp_text
                        _out = _unwrap_aidp_text(format_outputs(_r.get("outputs", []))).strip()
                        if not _out or "__NBRUN_RESOLVE_ERR__" in _out:
                            return None
                        # Find the line with our marker
                        _repr = None
                        for _ln in _out.splitlines():
                            _ln = _ln.strip()
                            if _ln.startswith("__NBRUN_RESOLVE__:"):
                                _repr = _ln[len("__NBRUN_RESOLVE__:"):]
                                break
                        if not _repr:
                            return None
                        try:
                            import ast as _ast
                            _val = _ast.literal_eval(_repr)
                            return _val if isinstance(_val, str) else str(_val)
                        except Exception:
                            return None

                    for _hit in _nb_run_hits:
                        _full = _hit.get("full", "")
                        _literal_path = _hit.get("path")
                        _inner = _hit.get("inner", "")

                        # Extract first positional arg (up to first top-level
                        # comma) — for kernel resolution when path isn't literal.
                        _first_arg = ""
                        if not _literal_path:
                            _depth = 0; _inq = None; _end = None
                            for _idx, _c in enumerate(_inner):
                                if _inq:
                                    if _c == "\\" and _idx + 1 < len(_inner):
                                        continue
                                    if _c == _inq: _inq = None
                                    continue
                                if _c in ('"', "'"): _inq = _c; continue
                                if _c in "([{": _depth += 1; continue
                                if _c in ")]}": _depth -= 1; continue
                                if _c == "," and _depth == 0:
                                    _end = _idx; break
                            _first_arg = (_inner[:_end] if _end is not None else _inner).strip()

                        # Resolve child path (literal → kernel → cohort)
                        _resolved_path = _literal_path
                        if not _resolved_path and _first_arg:
                            _resolved_path = await _resolve_expr_via_kernel(_first_arg)

                        # Parse (key, value_expr) map args for param passing.
                        # NOTE: this is regex-based (see _parse_run_map_args) —
                        # tolerant of simple {K: V} shapes; complex nested
                        # dicts may be missed. Best-effort; child validation
                        # still runs even with no params set.
                        _map_pairs = _parse_run_map_args(_full)

                        if _resolved_path:
                            # ── Direct case: one specific child ──
                            if _resolved_path in _inlined_nb_run_children:
                                continue
                            _resolved_params: List[Tuple[str, str]] = []
                            for _pk, _pv in _map_pairs:
                                _v = await _resolve_expr_via_kernel(_pv)
                                if _v is not None:
                                    _resolved_params.append((_pk, str(_v)))
                            # Set params via BOTH mechanisms:
                            # (1) spark.conf.set — for %scala cells + native Scala
                            #     `oidlUtils.parameters.getParameter` which reads
                            #     spark.conf directly.
                            # (2) merge into manifest_params.json — the Python-side
                            #     `_AIDPParams.getParameter` wrapper (aidp_compat via
                            #     bootstrap) reads from this FILE, not spark.conf.
                            #     Without this, Python child cells see the param
                            #     as its default ("") even though we set spark.conf.
                            _setp = ""
                            _mp_updates = {}
                            for _pk, _pv in _resolved_params:
                                _val_s = _pv.replace('\\', '\\\\').replace('"', '\\"')
                                _setp += f'spark.conf.set("spark.aidp.param.{_pk}", "{_val_s}")\n'
                                _mp_updates[_pk] = _pv
                            if _mp_updates:
                                _mp_path = f"{OUTPUT_BASE}/{job_name}/manifest_params.json"
                                _setp += (
                                    "import json as _json_mp, os as _os_mp\n"
                                    f"_mp_path = {_mp_path!r}\n"
                                    "_os_mp.makedirs(_os_mp.path.dirname(_mp_path), exist_ok=True)\n"
                                    "try:\n"
                                    "    with open(_mp_path) as _f: _mp = _json_mp.load(_f)\n"
                                    "except (FileNotFoundError, ValueError):\n"
                                    "    _mp = {}\n"
                                    f"_mp.update({_mp_updates!r})\n"
                                    "with open(_mp_path, 'w') as _f: _json_mp.dump(_mp, _f)\n"
                                )
                            if _setp:
                                try:
                                    await session.execute(_setp, timeout=30)
                                except Exception as _e:
                                    log.log(f"  Cell {i}: notebook.run param-set warning: {str(_e)[:80]}")
                            _mig_child = _resolve_nbrun_child_path(
                                _resolved_path, notebook_path, dep_path_map or {})
                            log.log(f"  Cell {i}: notebook.run inline (direct) -> {_mig_child}")
                            try:
                                await _inline_child_notebook(
                                    _mig_child, session, log, job_name, analysis,
                                    catalog_context, dependent_context, dep_path_map or {},
                                    # Fix 7f: share auto-install budget.
                                    auto_installed_modules=_auto_installed_modules,
                                    # Fix 7h: task scope for child NameError check.
                                    parent_symbol_scope=_task_symbol_scope)
                                _inlined_nb_run_children.add(_resolved_path)
                                _inlined_nb_run_children.add(_mig_child)
                            except Exception as _e:
                                log.log(f"  Cell {i}: notebook.run inline error: {str(_e)[:120]}")
                            continue

                        # ── Cohort fallback: path lives in a list-comp tuple ──
                        # Function-scope var (Sigmoid ThreadPoolExecutor pattern).
                        # Load cohort map lazily, fan out over each unique
                        # child. Uses cohort_var[0] via kernel introspection.
                        if not _cohort_map_loaded:
                            _cohort_map_loaded = True
                            try:
                                # Use the already-parsed `nb` dict in this
                                # process_notebook scope — notebook_path is a
                                # workspace path not readable from the laptop.
                                _cohort_map = extract_notebook_run_cohort_map(nb)
                            except Exception as _e:
                                log.log(f"  Cell {i}: notebook.run inline: cohort-map load failed: {str(_e)[:120]}")
                        if not _cohort_map:
                            log.log(f"  Cell {i}: notebook.run inline: unresolvable target '{_first_arg}' — no cohort map; skipping")
                            continue
                        if _cohort_samples is None:
                            _cohort_vars = sorted(set(_cohort_map.values()))
                            _cohort_samples = await extract_cohort_samples(
                                session, _cohort_vars, log_fn=log.log)
                        _pkeys = [pk for (pk, _pv) in _map_pairs]
                        for _cp, _cv in _cohort_map.items():
                            if _cp in _inlined_nb_run_children:
                                continue
                            _sample_val = (_cohort_samples or {}).get(_cv)
                            if _sample_val is None:
                                log.log(f"  Cell {i}: notebook.run inline: cohort {_cv} empty; skipping {_cp}")
                                continue
                            # Set params via BOTH spark.conf and manifest_params.json
                            # — see explanation on the direct-case block above.
                            _setp = ""
                            _mp_updates = {}
                            for _pk in _pkeys:
                                _val_s = str(_sample_val).replace('\\', '\\\\').replace('"', '\\"')
                                _setp += f'spark.conf.set("spark.aidp.param.{_pk}", "{_val_s}")\n'
                                _mp_updates[_pk] = str(_sample_val)
                            if _mp_updates:
                                _mp_path = f"{OUTPUT_BASE}/{job_name}/manifest_params.json"
                                _setp += (
                                    "import json as _json_mp, os as _os_mp\n"
                                    f"_mp_path = {_mp_path!r}\n"
                                    "_os_mp.makedirs(_os_mp.path.dirname(_mp_path), exist_ok=True)\n"
                                    "try:\n"
                                    "    with open(_mp_path) as _f: _mp = _json_mp.load(_f)\n"
                                    "except (FileNotFoundError, ValueError):\n"
                                    "    _mp = {}\n"
                                    f"_mp.update({_mp_updates!r})\n"
                                    "with open(_mp_path, 'w') as _f: _json_mp.dump(_mp, _f)\n"
                                )
                            if _setp:
                                try:
                                    await session.execute(_setp, timeout=30)
                                except Exception as _e:
                                    log.log(f"  Cell {i}: notebook.run param-set warning: {str(_e)[:80]}")
                            _mig_child = _resolve_nbrun_child_path(
                                _cp, notebook_path, dep_path_map or {})
                            log.log(f"  Cell {i}: notebook.run inline (cohort:{_cv}={_sample_val!r}) -> {_mig_child}")
                            try:
                                await _inline_child_notebook(
                                    _mig_child, session, log, job_name, analysis,
                                    catalog_context, dependent_context, dep_path_map or {},
                                    # Fix 7f/7h: share auto-install budget + task scope.
                                    auto_installed_modules=_auto_installed_modules,
                                    parent_symbol_scope=_task_symbol_scope)
                                _inlined_nb_run_children.add(_cp)
                                _inlined_nb_run_children.add(_mig_child)
                            except Exception as _e:
                                log.log(f"  Cell {i}: notebook.run inline error: {str(_e)[:120]}")
                    # ── Restore manifest_params.json (B1 fix) ────────────────
                    # After all children inlined, restore master's original
                    # workflow params so master's post-inline cells read the
                    # correct values (not the last cohort's sample).
                    _mp_restore_probe = (
                        "import json as _j, os as _o\n"
                        f"_mp_snap_path = {_mp_path_for_snapshot!r}\n"
                        "try:\n"
                        "    if _mp_orig_content is not None:\n"
                        "        with open(_mp_snap_path, 'w') as _f: _f.write(_mp_orig_content)\n"
                        "    elif _o.path.exists(_mp_snap_path):\n"
                        "        _o.remove(_mp_snap_path)\n"
                        "except Exception as _e:\n"
                        "    print(f'[manifest_params restore warning] {_e}')\n"
                    )
                    try:
                        await session.execute(_mp_restore_probe, timeout=30)
                    except Exception as _e:
                        log.log(f"  Cell {i}: manifest_params restore warning: {str(_e)[:80]}")
            # ── END notebook.run INLINE for Python cells ───────────────────

            # ── Execute + Verify + Fix loop — capped at MAX_FIX_ATTEMPTS ──
            # Fix 7z (2026-07-29): reduced from historical 5/10 to MAX_FIX_ATTEMPTS
            # (currently 3). Empirical basis: ~85% of fixable cells resolve in
            # ≤2 attempts; attempt 4+ almost never converges — just burns tokens.
            # See agent_migrate.py constants block for the full rationale.
            MAX_CELL_RETRIES = MAX_FIX_ATTEMPTS
            current_code = migrated_code
            cell_passed = False
            orig_output = original_outputs[i] if i < len(original_outputs) else None
            _current_cell_notes.clear()
            # Per-cell data-recovery state. recovery_override is the EXEC-only
            # override block (date-substitution); recovery_attempted is set
            # the first time we try recovery, so we don't retry on every
            # attempt. original_failure_was_empty_data is set if attempt 0's
            # failure had an empty-data signature — used at max-retries to
            # decide between DATA_UNAVAILABLE_AT_MIGRATION (skip-and-continue)
            # vs FAILED (existing terminal-failure behavior).
            recovery_override = ""
            recovery_attempted = False
            original_failure_was_empty_data = False

            for attempt in range(MAX_CELL_RETRIES):
                # Compose the EXEC code: prepend the recovery override (if any)
                # to the in-memory current_code. The override is NEVER saved
                # to disk — only used for cluster execution.
                exec_code = (recovery_override + current_code) if recovery_override else current_code
                # ── Write-redirect (tool-only): never touch customer data ──
                # Detect writes/DML/DDL targets; record them in the job-wide
                # redirect map; substitute redirected destinations in EXEC
                # code only (current_code stays clean for save-back). Then
                # apply read-redirect for any target prior cells wrote to.
                exec_code = _apply_write_redirects(exec_code, source_op_hint=f"cell-{i}")
                exec_code = _inject_write_guard(exec_code)  # variable write dests → tmp
                exec_code = _apply_read_redirects(exec_code)
                # Execution-only; current_code remains the saved notebook source.
                exec_code = _apply_validation_performance_overrides(exec_code)
                # ── Execute ──
                try:
                    result = await _execute_tracked_with_recovery(
                        session, exec_code, timeout=14400,
                        replay_tag=f"task:{notebook_path}:cell:{i}", log_fn=log.log,
                    )
                except Exception as exec_err:
                    log.log(f"Cell {i}: session error: {str(exec_err)[:100]}")
                    if session_pool:
                        try:
                            await session_pool.release(session)
                            session = await session_pool.acquire()
                            await session.execute(bootstrap, timeout=30)
                            await session.execute(AIDP_TOPANDAS_SAFETY, timeout=30)
                            if parameters:
                                await session.execute(params_code, timeout=30)
                            for prev_code in executed_code[-5:]:
                                try: await session.execute(prev_code, timeout=60)
                                except: pass
                            log.log(f"Cell {i}: reconnected, retrying...")
                            result = await _execute_tracked_with_recovery(
                                session, exec_code, timeout=14400,
                                replay_tag=f"task:{notebook_path}:cell:{i}", log_fn=log.log,
                            )
                        except:
                            result = {"status": "error", "outputs": [{"type": "error", "ename": "SessionError", "evalue": str(exec_err)[:200]}]}
                    else:
                        result = {"status": "error", "outputs": [{"type": "error", "ename": "SessionError", "evalue": str(exec_err)[:200]}]}

                status = result.get("status", "error")
                raw_outputs = result.get("outputs", [])
                output = format_outputs(raw_outputs)

                # ── Cluster-down detection: reconnect WS + re-execute ──
                # When the AIDP Dataflow compute cluster is paused, the Python kernel
                # stays alive but Spark is unavailable. AIDP prints "Compute cluster X
                # is not running" in the cell output (status=ok, but Spark dead).
                # Fix: disconnect + reconnect the WS transport. This triggers AIDP to
                # resume the compute cluster. Then replay bootstrap + recent cells to
                # restore kernel state, and re-execute the current cell.
                if _CLUSTER_DOWN_RE.search(output or ""):
                    log.log(f"Cell {i}/{total_cells}: AIDP compute cluster down — reconnecting WS...")
                    await session.force_reconnect()
                    log.log(f"Cell {i}/{total_cells}: WS reconnected — replaying bootstrap...")
                    try:
                        await session.execute(bootstrap, timeout=60)
                        await session.execute(AIDP_TOPANDAS_SAFETY, timeout=30)
                        if parameters:
                            await session.execute(params_code, timeout=60)
                        for prev_code in executed_code[-5:]:
                            try:
                                await session.execute(prev_code, timeout=120)
                            except Exception:
                                pass
                    except Exception as replay_err:
                        log.log(f"Cell {i}/{total_cells}: bootstrap replay failed: {replay_err}")
                    log.log(f"Cell {i}/{total_cells}: retrying cell after reconnect...")
                    result = await _execute_tracked_with_recovery(
                        session, exec_code, timeout=14400,
                        replay_tag=f"task:{notebook_path}:cell:{i}", log_fn=log.log,
                    )
                    raw_outputs = result.get("outputs", [])
                    output = format_outputs(raw_outputs)
                    status = result.get("status", "error")

                # Debug: log raw result if output is empty on error
                if status != "ok" and not output:
                    log.log(f"  DEBUG raw result keys: {list(result.keys())}")
                    log.log(f"  DEBUG raw outputs ({len(raw_outputs)}): {str(raw_outputs)[:500]}")
                    log.log(f"  DEBUG status: {status}")

                # ── Check for notebook.exit() — treat as successful early stop ──
                # Only match NotebookExit exception, not function call strings
                # like "dbutils.notebook.exit" which could appear in comments/logs.
                _nb_exit = False
                if status != "ok" and output:
                    _exit_patterns = ["NotebookExit"]
                    if any(p in output for p in _exit_patterns):
                        _nb_exit = True
                if _nb_exit:
                    exit_msg = output.strip().split("\n")[-1][:200]
                    log.log(f"Cell {i}/{total_cells}: notebook.exit() called — stopping execution: {exit_msg}")
                    cells_ok += 1
                    executed_code.append(current_code)
                    migrated_cells[i]["source"] = current_code.split("\n")
                    _cell_history.append({
                        "index": len(_cell_history), "notebook_path": notebook_path,
                        "cell_idx": i, "summary": f"notebook.exit(): {exit_msg}",
                        "final_code": current_code[:3000], "output_preview": output[:300],
                        "status": "ok", "is_child": False, "last_note": "",
                    })
                    # Preserve remaining cells as-is (not executed)
                    for j in range(i + 1, total_cells):
                        migrated_cells.append(cells[j])
                    break

                # ── Verify (4 checks) ──
                verification_issues = []

                if status != "ok":
                    verification_issues.append(f"Execution error: {output[:500]}")
                else:
                    # Check 1: Error patterns in stdout (exclude warnings).
                    # Each exception-name pattern requires a trailing ':' so it matches
                    # Python's actual traceback format (`ValueError: foo`) but NOT bare
                    # occurrences inside printed source code (e.g., a cell that prints
                    # `inspect.getsource(createTable)` where createTable contains a
                    # legitimate `raise ValueError(...)` line — this used to trip a
                    # false-positive VERIFY FAIL that exhausted call_fix's 5 attempts
                    # and failed otherwise-clean tasks).
                    error_patterns = ["Traceback", "Exception:", "FileNotFoundError:", "NameError:", "TypeError:", "ModuleNotFoundError:", "ImportError:", "AttributeError:", "KeyError:", "ValueError:"]
                    # Lines that are warnings, not errors
                    warning_patterns = ["WARN", "WARNING", "should be int, but was", "deprecated", "FutureWarning", "UserWarning", "DeprecationWarning"]
                    for pat in error_patterns:
                        if pat in (output or ""):
                            # Check it's not just in a warning line
                            is_warning = False
                            for line in (output or "").split("\n"):
                                if pat in line:
                                    if any(wp in line for wp in warning_patterns):
                                        is_warning = True
                                        break
                            if not is_warning:
                                verification_issues.append(f"Error pattern in output: '{pat}' found")
                                break

                    # Check 2: Validate DataFrame outputs (if cell creates/transforms DataFrames)
                    if any(kw in current_code for kw in [".read.", "spark.sql(", "spark.table(", ".filter(", ".groupBy(", ".join("]):
                        try:
                            check_result = await session.execute(
                                "import json; _vars = {k: str(type(v).__name__) for k,v in list(locals().items())[-10:] if hasattr(v, 'count') and 'DataFrame' in type(v).__name__}; print(json.dumps(_vars))",
                                timeout=15)
                            # If we got here without error, DataFrames are accessible
                        except:
                            pass

                    # Check 3a: OCI permission / infrastructure errors in output (unfixable by Opus)
                    _oci_fatal_patterns = [
                        "NotAuthorizedOrNotFound",
                        "User does not have required privileges",
                        "BucketNotFound",
                        "GeneratePar operation in LakeSharing",
                        "404, NotAuthorizedOrNotFound",
                    ]
                    for _ofp in _oci_fatal_patterns:
                        if _ofp in (output or ""):
                            verification_issues.append(
                                f"OCI PERMISSION ERROR (unfixable): '{_ofp}' — "
                                f"cluster lacks access to the target bucket/path. "
                                f"Fix IAM/bucket policies, do NOT retry with Opus.")
                            break

                    # Check 3b: Fetch Spark logs for silent errors
                    spark_errors = fetch_recent_spark_errors(session.cluster_id, minutes_back=1)
                    if spark_errors and "BucketNotFound" in spark_errors:
                        verification_issues.append(f"Spark log error: {spark_errors[:300]}")

                    # Fix 7u: If Check 3a flagged an OCI PERMISSION ERROR (unfixable —
                    # BucketNotFound, NotAuthorizedOrNotFound, etc.), skip the Opus
                    # evaluation entirely. Opus can't grant IAM or provision buckets,
                    # and letting it probe consumes ~10+ tool rounds per cell (observed
                    # 11 rounds in v18 Task 02 before the early-exit at line ~8869
                    # fired). Fall through to the same `_has_oci_perm_error` short-
                    # circuit below so behaviour stays identical, just faster.
                    _oci_perm_hit_now = any(
                        "OCI PERMISSION ERROR" in v for v in verification_issues
                    )

                    # Check 4: Ask Opus to evaluate the output (skipped in --direct-execute mode).
                    # Also skipped when Check 3a flagged an OCI IAM/bucket-not-found —
                    # Opus can't fix infrastructure. See Fix 7u above.
                    if not DIRECT_EXECUTE and output and len(output.strip()) > 10 and not _oci_perm_hit_now:
                        orig_context = f"\n\nOriginal Databricks output for this cell:\n```\n{orig_output}\n```" if orig_output else "\n\n(No original output available for comparison)"
                        bucket_ctx = get_bucket_mapping_context()
                        eval_prompt = """You are verifying a migrated Spark cell's output on AIDP (Spark 3.5).

Reply with EXACTLY:
'PASS: <reason>' if the output looks correct, OR
'DATA_UNAVAILABLE_AT_MIGRATION: <reason>' if the source logic is valid but the
current AIDP validation data has no matching rows/partitions/files, OR
'ISSUE: <description> | FIX: <specific suggestion for fixing the code>' if there is a real problem.

You have tools to verify paths and data availability. If the error involves a missing path or table,
use explore_path or suggest_oci_path to check if the data exists elsewhere (different namespace).
Use run_on_cluster to test fixes before recommending them.

AIDP CONTEXT:
- aidputils is a NATIVE AIDP module (widgets, notebook, secrets), pre-loaded in every PYTHON kernel. Do NOT flag
  aidputils.widgets.get()/text()/dropdown()/combobox()/multiselect()/getAll()/remove()/removeAll(),
  aidputils.notebook.run()/exit()/get_parameters() as wrong — they are the correct AIDP-native equivalents of
  dbutils.widgets.* and dbutils.notebook.* in Python cells. (aidputils is Python-only — it is NOT in the Scala kernel.)
- oidlUtils is a NATIVE AIDP module, pre-loaded in every kernel. Do NOT flag oidlUtils.notebook.exit(),
  oidlUtils.notebook.run(), or oidlUtils.parameters.* as wrong — these are the correct AIDP equivalents in %scala
  cells and for cross-task taskValues (oidlUtils.parameters.getParameter/setTaskValue), which stay on oidlUtils.

IMPORTANT - these are NOT issues (reply PASS):
- Spark warnings like "spark.sql.shuffle.partitions should be int, but was auto"
- Deprecation warnings, FutureWarnings, UserWarnings
- Minor formatting differences from original output
- Empty output when the cell is an assignment, import, or function definition (no output expected)
- Different timestamps, dates, or row counts (data may have changed between Databricks and AIDP)
- Missing original output to compare against
- Data count differences when the data exists but has different volume on AIDP
- "Compute cluster is not running" — transient infrastructure error, not a code bug

These ARE issues (reply ISSUE with FIX suggestion):
- Python exceptions (NameError, TypeError, FileNotFoundError, etc.)
- Tracebacks indicating code failure
- "Table not found" or "Path does not exist" errors (use tools to find correct path)
- Completely empty output when the original had substantial data output AND you verified the data should exist

DATA-UNAVAILABLE RULE:
- If the migrated cell is unchanged from the source and its output differs only because current
  AIDP data does not satisfy the original filters (including date windows), reply
  DATA_UNAVAILABLE_AT_MIGRATION, not ISSUE. The base table may exist and contain rows overall;
  zero rows after the customer's original filters is still validation-time data unavailability.
- Never recommend changing model names, dates, filters, joins, or empty-data behavior merely to
  make migration validation pass. Preserve the tested source business logic.

EXECUTION CONTEXT: You are evaluating cell output in a sequential kernel. All previous cells have run.
The job execution history (last 100 cells) is shown above. If the error traces back to an upstream cell,
call get_cell_history to scan and fixup_cell to rewind — but verify idempotency first (replay re-executes
all cells from start_index forward). Use make_note to record migration concerns.
WHEN TO REWIND: If this is the final attempt and the root cause appears to be upstream, prefer fixup_cell."""
                        eval_resp, eval_usage = await call_opus_with_tools(
                            eval_prompt,
                                                        # TODO: table names are same on AIDP (just default. prefix), full catalog not needed
                            # Full catalog: f"...Catalog (available tables):\n{catalog_context}"
                            f"Cell code:\n```python\n{current_code}\n```\n\n"
                            f"Source code changed by migration: {current_code.strip() != source.strip()}\n\n"
                            f"Full execution output:\n```\n{_compact_output_for_llm(output)}\n```{orig_context}\n\n{bucket_ctx}\n\nNotebook context:\n{analysis[:2000]}\n\nCatalog (available tables):\n{catalog_context[:3000]}",
                            # Fix 7z (2026-07-29): cap eval Opus at MAX_TOOL_ROUNDS_MIGRATE.
                            # PASS/ISSUE verdict is a simple classification — doesn't
                            # need deep investigation. Combined with MAX_RUN_ON_CLUSTER_PER_CALL=3.
                            session=session, max_tokens=4000, max_tool_rounds=MAX_TOOL_ROUNDS_MIGRATE, log_fn=log.log
                        )
                        total_tokens += eval_usage["input"] + eval_usage["output"]
                        eval_line = eval_resp.strip().split("\n")[0]
                        if eval_line.upper().startswith("DATA_UNAVAILABLE_AT_MIGRATION:"):
                            verification_issues.append(eval_line)
                        elif eval_line.upper().startswith("ISSUE"):
                            verification_issues.append(f"Opus evaluation: {eval_line}")
                            # Extract FIX suggestion if present
                            if "FIX:" in eval_line:
                                eval_fix_suggestion = eval_line.split("FIX:", 1)[1].strip()
                            else:
                                eval_fix_suggestion = ""

                # ── If verified OK, accept the cell ──
                if not verification_issues:
                    cell_passed = True
                    consecutive_failures = 0
                    executed_code.append(current_code)
                    # Track any pip install commands in executed cell code
                    for pkg in extract_pip_packages(current_code):
                        _installed_packages.add(pkg)

                    # Inject execution output into notebook cell (unwrap AIDP JSON wrapper + dedup)
                    from context_tools import _unwrap_aidp_text
                    nb_outputs = []
                    seen_texts = set()
                    for ro in raw_outputs:
                        if ro.get("type") == "stream":
                            raw_text = ro.get("text", "")
                            clean_text = _unwrap_aidp_text(raw_text)
                            if clean_text and clean_text not in seen_texts:
                                seen_texts.add(clean_text)
                                nb_outputs.append({"output_type": "stream", "name": ro.get("name", "stdout"), "text": [clean_text]})
                        elif ro.get("type") == "execute_result":
                            data = ro.get("data", {})
                            if "text/plain" in data:
                                data = dict(data)
                                data["text/plain"] = _unwrap_aidp_text(data["text/plain"])
                            nb_outputs.append({"output_type": "execute_result", "data": data, "metadata": ro.get("metadata", {}), "execution_count": None})
                        elif ro.get("type") == "error":
                            # Strip ANSI codes from traceback for clean display
                            import re as _re
                            tb = ro.get("traceback", [])
                            clean_tb = [_re.sub(r'\x1b\[[0-9;]*m', '', line) for line in tb]
                            nb_outputs.append({"output_type": "error", "ename": ro.get("ename", ""), "evalue": ro.get("evalue", ""), "traceback": clean_tb})
                    migrated_cells[-1]["outputs"] = nb_outputs

                    if recovery_override:
                        # Cell passed with date-substitution override. Track
                        # separately from cells_fixed — this isn't a code
                        # fix, it's a test-only data substitution. The saved
                        # source is current_code (override exists ONLY in
                        # exec_code, never persisted). Defense-in-depth:
                        # strip any stray override block before saving.
                        cells_data_substituted += 1
                        migrated_cells[-1]["source"] = [_strip_data_recovery_block(current_code)]
                        migration_notes.append(
                            f"Cell {i}: OK_DATA_SUBSTITUTED — code validated on cluster "
                            f"using dates substituted from upstream table; "
                            f"customer's original date filter saved unchanged"
                        )
                    elif attempt > 0:
                        cells_fixed += 1
                        migrated_cells[-1]["source"] = [current_code]
                        migration_notes.append(f"Cell {i}: auto-fixed (attempt {attempt})")

                    match_detail = None
                    if orig_output:
                        if " ".join(orig_output.strip().split()) == " ".join((output or "").strip().split()):
                            match_detail = "exact match"
                        else:
                            match_detail = "differs"

                    cell_results.append({
                        "cell": i, "status": ("OK_DATA_SUBSTITUTED" if recovery_override else "ok"),
                        "attempts": attempt + 1, "fixed": (attempt > 0 and not recovery_override),
                        "data_substituted": bool(recovery_override),
                        "code": current_code[:2000], "output": (output or "")[:3000],
                        "original_output": (orig_output[:1000] if orig_output else None),
                        "output_match": match_detail,
                    })
                    cells_ok += 1
                    if recovery_override:
                        log.log(f"Cell {i}/{total_cells}: OK_DATA_SUBSTITUTED (dates from upstream table; saved code unchanged)")
                    else:
                        fix_note = f" (fixed attempt {attempt})" if attempt > 0 else ""
                        log.log(f"Cell {i}/{total_cells}: OK{fix_note}")

                    # Update accumulated cell context
                    output_preview = _unwrap_aidp_text(output[:200]) if output else ""
                    code_preview = current_code.strip()[:80].replace('\n', ' ')
                    cell_context.add_cell(i, total_cells, code_preview, output_preview, "OK",
                        fixes=[f"attempt {attempt}"] if attempt > 0 else None)

                    # Append notes to fix log and record in history
                    if _current_cell_notes:
                        note_block = "\n".join(f"# NOTE: {n}" for n in _current_cell_notes)
                        if "# === AIDP MIGRATION FIX LOG ===" in current_code:
                            current_code = current_code.rstrip() + "\n" + note_block
                        else:
                            current_code = current_code.rstrip() + "\n# === AIDP MIGRATION FIX LOG ===\n" + note_block
                        migrated_cells[-1]["source"] = [current_code]

                    # Append to job-wide cell history
                    cell_summary = (cell_plan.get("description", "") or
                                    current_code.strip()[:100].replace("\n", " "))[:200]
                    _cell_history.append({
                        "index":          len(_cell_history),
                        "notebook_path":  notebook_path,
                        "cell_idx":       i,
                        "summary":        cell_summary,
                        "final_code":     current_code[:3000],
                        "output_preview": (output or "")[:300],
                        "status":         "ok",
                        "is_child":       False,
                        "last_note":      _current_cell_notes[-1] if _current_cell_notes else "",
                    })
                    _current_cell_notes.clear()
                    break

                # ── Verification failed - fix with Opus ──

                # Rate-limit / CircuitBreaker pre-check
                # ----------------------------------------
                # If the failure is OCI Object Storage 429 / SDK CircuitBreaker
                # OPEN, it is almost always TRANSIENT -- the cluster is fine,
                # the bucket is just rate-limiting. Burning a fix attempt on
                # this guarantees Opus rewrites code that was correct. Sleep
                # past the CB open-state window and retry without incrementing
                # ``attempt``. Capped to ``_MAX_RATE_LIMIT_RETRIES`` per cell.
                _MAX_RATE_LIMIT_RETRIES = 5
                if _detect_rate_limit is not None and not DIRECT_EXECUTE:
                    rl_attempts = locals().get("_rl_attempts", 0)
                    rl_directive = _detect_rate_limit(output or "", attempt=rl_attempts + 1)
                    if rl_directive.detected and rl_attempts < _MAX_RATE_LIMIT_RETRIES:
                        coord = _get_throttle_coord()
                        if coord is not None:
                            try:
                                snap = coord.record_cb_event(label=f"{job_name}/{notebook_path}")
                                log.log(
                                    f"  [throttle] CB event recorded: budget={snap.get('budget')} "
                                    f"in_flight={snap.get('in_flight')} "
                                    f"events_in_window={snap.get('cb_events_in_window')}"
                                )
                            except Exception as _exc:
                                log.log(f"  [throttle] failed to record CB event: {_exc}")
                        log.log(
                            f"Cell {i}/{total_cells}: {rl_directive.reason} detected "
                            f"(bucket={rl_directive.bucket or 'unknown'}) "
                            f"-- sleeping {rl_directive.backoff_sec}s and retrying "
                            f"(rl_retry {rl_attempts + 1}/{_MAX_RATE_LIMIT_RETRIES})"
                        )
                        await asyncio.sleep(rl_directive.backoff_sec)
                        _rl_attempts = rl_attempts + 1
                        continue  # retry same attempt without incrementing fix counter

                # Auto-install missing Python packages before handing to Opus
                # (max MAX_AUTO_INSTALLS = 10 per notebook — module-level constant, see top of file).
                # Fix 7f (2026-07-25): promoted to module constant + raised from 3 to 10.
                # Real workflows (Navi AutoFL) needed 4 modules — brotli, tqdm,
                # slack_sdk, matplotlib. Old cap of 3 would have fallen through
                # to Opus for the 4th, potentially triggering the fix-loop-hang
                # scenario. 10 gives comfortable headroom while `_auto_installed_modules`
                # dedup still prevents infinite install loops.
                #
                # NOTE: Fix 7f v2 (fail-fast on install-then-re-fire) was REVERTED
                # on 2026-07-25 — it prevented Opus from applying rewrite rules
                # for legacy imports (aidp_dbutils → aidp_compat via the
                # transform rule in agent_migrate.py:1301). Falling through to
                # Opus on the second sighting is the historical behavior and
                # correctly handles the "package name changed" migration case.
                _mnf_match = re.search(r"No module named ['\"]?(\w+)['\"]?", output or "")
                if _mnf_match and _mnf_match.group(1) in _AWS_SDK_MODULES:
                    # D (2026-08-05): AWS SDK — never auto-install (can't run on
                    # OCI, no internet). Skip and fall through to the Opus fix
                    # loop, which converts to OCI-native APIs. See _AWS_SDK_MODULES.
                    log.log(f"  [auto-install] '{_mnf_match.group(1)}' is an AWS SDK — skipping install "
                            f"(cannot run on OCI); routing to Opus for OCI-native conversion.")
                elif _mnf_match and len(_auto_installed_modules) < MAX_AUTO_INSTALLS:
                    _missing_mod = _mnf_match.group(1)
                    if _missing_mod not in _auto_installed_modules:
                        _auto_installed_modules.add(_missing_mod)
                        try:
                            from cluster_lifecycle import install_missing_package
                            job_output_path = f"{OUTPUT_BASE}/{job_name}"
                            log.log(f"  [auto-install] Missing module '{_missing_mod}' — installing via job_requirements.txt ({len(_auto_installed_modules)}/{MAX_AUTO_INSTALLS})...")
                            _installed = await install_missing_package(
                                session.cluster_id, session, _missing_mod,
                                job_output_path, timeout=600,
                                notebook_paths=[notebook_path])
                            if _installed:
                                log.log(f"  [auto-install] {_missing_mod} installed — retrying cell")
                                continue  # retry same attempt without incrementing
                        except Exception as _install_err:
                            log.log(f"  [auto-install] Failed: {_install_err}")
                elif _mnf_match and len(_auto_installed_modules) >= MAX_AUTO_INSTALLS:
                    _missing_mod = _mnf_match.group(1)
                    log.log(f"  [auto-install] Skipped '{_missing_mod}' — reached MAX_AUTO_INSTALLS ({MAX_AUTO_INSTALLS}). Add to cluster libraries manually or increase the constant.")

                consecutive_failures += 1
                issue_summary = "; ".join(verification_issues)
                # Classify the FIRST failure (attempt 0) as empty-data or
                # not. This tag drives the terminal-failure branch below —
                # empty-data → DATA_UNAVAILABLE_AT_MIGRATION (continue with
                # code-only), code error → FAILED (existing terminal-stop).
                if attempt == 0 and not original_failure_was_empty_data:
                    if _is_empty_data_failure(
                        output or "", current_code, issue_summary
                    ):
                        original_failure_was_empty_data = True
                log.log(f"Cell {i}/{total_cells}: VERIFY FAIL (attempt {attempt+1}/{MAX_CELL_RETRIES}): {issue_summary[:300]}")
                if output:
                    # Log full output for debugging
                    for line in (output or "").split("\n")[:20]:
                        if line.strip():
                            log.log(f"  OUTPUT: {line[:200]}")

                # ── Fix A: large-DBFS-single-file spark.read → oci:// (reactive) ──
                # Same reactive shape as the pyspark-autoimport self-heal below: a
                # FAILED cell that contains an un-wrapped spark.read gets its read
                # path(s) wrapped with dbfs_oci._aidp_read_dbfs(...) + retried BEFORE
                # Opus. The helper is a SAFE PASS-THROUGH — it redirects ONLY a large
                # single DBFS file (>1 GiB) to the oci:// volume backing (splittable
                # native connector, resolved per-instance via DESCRIBE VOLUME); small
                # files, directories (parquet/hudi part-dirs), table reads, and
                # non-DBFS paths are returned unchanged (normal /Volumes). So this is
                # a no-op for everything except the one case the /Volumes FUSE mount
                # cannot do (a >2 GB single file → non-splittable → 2 GB partition
                # cap). Clean/passing cells are NEVER touched (AS-IS preserved). The
                # marker check makes it fire at most once → falls through to Opus if
                # the wrap did not resolve the failure. Deterministic (not Opus).
                if ("spark.read" in current_code and dbfs_oci.HELPER_MARKER not in current_code
                        and _cell_is_python(current_code)):
                    _dbfs_wrapped = dbfs_oci.wrap_spark_reads(current_code)
                    if _dbfs_wrapped != current_code:
                        current_code = dbfs_oci.DBFS_READ_HELPER_SRC + "\n" + _dbfs_wrapped
                        log.log(f"  [dbfs-read-oci] Cell {i}/{total_cells}: wrapped spark.read "
                                f"with _aidp_read_dbfs (large DBFS single-file → oci:// backing; "
                                f"pass-through otherwise) — retrying")
                        continue

                # ─── BEGIN: skip-cells-on-connection-died (opt-in) ────────────────
                # Introduced 2026-07-20 for Navi long-cell tolerance.
                #
                # When SKIP_ON_CONNECTION_DIED is set and the current cell's failure
                # is a WebSocket ConnectionDied (server closed the WS after ~15 min
                # of no data on the wire — see reference_aidp_ws_long_shuffle memory):
                #
                #   1. Retries won't help — the cell will hit the same server-side
                #      idle timeout on every attempt (~15-30 min wasted per attempt).
                #   2. The migrated code is ALREADY SAVED (Opus rewrote it before
                #      execution) → cloned workflow gets the correct code.
                #   3. At production runtime, AIDP's workflow-task engine executes
                #      the cell — no WS involved at that layer, no idle timeout.
                #
                # So we mark this cell MIGRATED_NOT_VALIDATED (like data-unavailable
                # handling below) and set task_validation_stop → remaining cells
                # are code-only migrated. The whole notebook still gets migrated;
                # only validation-time execution is skipped for the affected cells.
                #
                # To revert this feature entirely:
                #   1. Remove this block (BEGIN ... END).
                #   2. Remove SKIP_ON_CONNECTION_DIED constant near line ~186.
                #   3. Remove --skip-cells-on-connection-died from
                #      scripts/job_migrate_from_workflow.py (search matching markers).
                _is_connection_died = _detect_connection_died(output, issue_summary, raw_outputs)
                if SKIP_ON_CONNECTION_DIED and _is_connection_died:
                    _connection_died_skipped = True  # Fix C: defer to skip-cells, don't whole-task-retry
                    log.log(f"Cell {i}/{total_cells}: CONNECTION_DIED_SKIP — WS died mid-execution; "
                            f"marking cell MIGRATED_NOT_VALIDATED, task switching to code-only mode")
                    cell_results.append({
                        "cell": i, "status": "MIGRATED_NOT_VALIDATED",
                        "code": current_code[:1000],
                        "note": "WS ConnectionDied — skipped per --skip-cells-on-connection-died",
                    })
                    cells_not_validated += 1
                    task_validation_stop = True
                    migration_notes.append(
                        f"Cell {i}: skipped due to WS ConnectionDied (--skip-cells-on-connection-died). "
                        f"Migrated code is saved; runtime workflow will execute normally."
                    )
                    _cell_history.append({
                        "index":          len(_cell_history),
                        "notebook_path":  notebook_path,
                        "cell_idx":       i,
                        "summary":        "SKIPPED: WS ConnectionDied — code-only migration",
                        "final_code":     current_code[:3000],
                        "output_preview": "",
                        "status":         "migrated_not_validated",
                        "is_child":       False,
                        "last_note":      "",
                    })
                    break  # exit retry loop; outer per-cell loop moves on
                # ─── END: skip-cells-on-connection-died ───────────────────────────

                # Circuit breaker for systemic issues
                if consecutive_failures >= CONSECUTIVE_FAIL_THRESHOLD and attempt == 0:
                    recent_errors = [cr.get("output", "") for cr in cell_results[-3:] if cr.get("status") == "error"]
                    recent_errors.append(issue_summary)
                    verdict, diagnosis = await monitor_analyze_failures(recent_errors, notebook_path)
                    monitor_decisions.append({"cell": i, "verdict": verdict, "diagnosis": diagnosis})
                    log.log(f"MONITOR: {verdict} - {diagnosis[:150]}")
                    if verdict == "systemic":
                        if session_pool and "unknown error" in (output or "").lower():
                            try:
                                await session_pool.release(session)
                                session = await session_pool.acquire()
                                await session.execute(bootstrap, timeout=30)
                                await session.execute(AIDP_TOPANDAS_SAFETY, timeout=30)
                                if parameters: await session.execute(params_code, timeout=30)
                                consecutive_failures = 0
                                log.log("Reconnected - retrying")
                                continue
                            except: pass
                        job_should_stop = True
                        cell_results.append({"cell": i, "status": "error", "code": current_code[:1000], "output": (output or "")[:2000], "monitor": diagnosis})
                        cells_failed += 1
                        break

                if DIRECT_EXECUTE:
                    # No AI fixing in direct-execute mode — just record the failure and move on
                    break

                # Early exit: OCI permission errors are unfixable by Opus — skip retries immediately
                _has_oci_perm_error = any("OCI PERMISSION ERROR" in v for v in verification_issues)
                if _has_oci_perm_error:
                    log.log(f"Cell {i}/{total_cells}: OCI permission error — cannot be fixed by migration tool. Check cluster IAM/bucket policies.")
                    cells_failed += 1
                    cell_results.append({"cell": i, "status": "error", "code": current_code[:1000],
                                         "output": (output or "")[:2000], "note": "OCI permission error"})
                    _cell_history.append({
                        "index": len(_cell_history), "notebook_path": notebook_path,
                        "cell_idx": i, "summary": "FAILED: OCI permission error (unfixable)",
                        "final_code": current_code[:3000], "output_preview": (output or "")[:300],
                        "status": "error", "is_child": False,
                        "last_note": issue_summary[:500],
                    })
                    _current_cell_notes.clear()
                    break

                # Explicit validation-time data blockers are not code defects.
                # Preserve the customer's tested logic and continue code-only;
                # retrying or changing business filters would manufacture data.
                _has_data_unavailable_note = _notes_indicate_data_unavailable(
                    _current_cell_notes
                )
                _has_evaluator_data_unavailable = (
                    "DATA_UNAVAILABLE_AT_MIGRATION:" in issue_summary.upper()
                    and current_code.strip() == migrated_code.strip()
                )
                if ((_has_data_unavailable_note and attempt >= 1)
                        or _has_evaluator_data_unavailable):
                    log.log(
                        f"Cell {i}/{total_cells}: DATA_UNAVAILABLE_AT_MIGRATION "
                        "confirmed — preserving code and skipping further validation"
                    )
                    # Keep deterministic AIDP compatibility rewrites, but
                    # discard AI-authored business-logic edits made only to
                    # work around migration-time data gaps.
                    current_code = migrated_code
                    migrated_cells[-1]["source"] = [migrated_code]
                    cells_data_unavailable += 1
                    task_validation_stop = True
                    cell_results.append({
                        "cell": i,
                        "status": "DATA_UNAVAILABLE_AT_MIGRATION",
                        "code": current_code[:1000],
                        "output": (output or "")[:2000],
                        "note": (
                            _current_cell_notes[-1]
                            if _current_cell_notes
                            else issue_summary[:500]
                        ),
                    })
                    migration_notes.append(
                        f"Cell {i}: DATA_UNAVAILABLE_AT_MIGRATION; validation "
                        "data was unavailable, so migrated code was preserved "
                        "and subsequent cells were migrated code-only."
                    )
                    _cell_history.append({
                        "index": len(_cell_history), "notebook_path": notebook_path,
                        "cell_idx": i,
                        "summary": "DATA_UNAVAILABLE: explicit migration-time data blocker",
                        "final_code": current_code[:3000], "output_preview": (output or "")[:300],
                        "status": "data_unavailable", "is_child": False,
                        "last_note": _current_cell_notes[-1] if _current_cell_notes else "",
                    })
                    _current_cell_notes.clear()
                    break

                # ── Fix 7h (2026-07-25): fail-fast on undefined-symbol NameError ──
                # If cell stderr says `NameError: name 'X' is not defined` AND
                # X isn't in the notebook's static symbol scope (own cells +
                # cached %run children), Opus cannot invent a value for it.
                # Skip the Opus retries and mark PARAMETER_MISSING with a
                # diagnostic that names likely culprits (unresolved star
                # imports, un-cached %run targets). See `_check_name_error_
                # can_recover` docstring for the safety carve-outs (dynamic
                # injection, symbol IS in scope but runtime-uninitialised).
                # Checked BEFORE data-recovery so a NameError-only failure
                # exits fast; data-recovery only fires on empty-data failures
                # which are a disjoint failure mode.
                # Scope is recomputed HERE (not reused from process_notebook
                # entry) so it sees %run children populated into
                # _notebook_content_cache by prior cells in this same task —
                # otherwise a legit symbol provided by an earlier %run would
                # look unresolved and false-positive fail-fast.
                _ne_scope = _resolve_symbol_scope(notebook_path, cells)
                _ne_verdict = _check_name_error_can_recover(output or "", _ne_scope)
                if _ne_verdict is not None:
                    # ── pyspark auto-import self-heal (reactive, deterministic) ──
                    # Before halting, check whether the missing symbol is a real
                    # pyspark.sql.functions/types export (Databricks-implicit
                    # symbol used bare). If so, inject the specific import into
                    # THIS cell and retry — the saved notebook keeps the import so
                    # it runs standalone. Only touches an already-failing cell;
                    # builtins are excluded; genuinely-missing symbols fall through
                    # to the PARAMETER_MISSING halt below. Idempotent: once the
                    # import is in current_code we don't re-inject (prevents a loop
                    # if the import somehow doesn't resolve the symbol).
                    _autoimp = await _resolve_pyspark_import(_ne_verdict["symbol"], session)
                    if _autoimp and _autoimp.split("#")[0].strip() not in current_code:
                        current_code = _autoimp + "\n" + current_code
                        log.log(
                            f"  [pyspark-autoimport] Cell {i}/{total_cells}: injected "
                            f"'{_ne_verdict['symbol']}' ({_autoimp.split('#')[0].strip()}) "
                            f"— retrying"
                        )
                        continue
                    log.log(
                        f"Cell {i}/{total_cells}: {_ne_verdict['kind']}: "
                        f"{_ne_verdict['diagnostic']} — skipping Opus retries. "
                        f"Fix upstream (add missing widget/param, ensure the "
                        f"%run dep is exported, or export the missing sibling "
                        f".py module)."
                    )
                    cells_failed += 1
                    cell_results.append({
                        "cell": i,
                        "status": "PARAMETER_MISSING",
                        "code": current_code[:1000],
                        "output": (output or "")[:2000],
                        "missing_symbol": _ne_verdict["symbol"],
                        "diagnostic": _ne_verdict["diagnostic"],
                    })
                    _cell_history.append({
                        "index": len(_cell_history), "notebook_path": notebook_path,
                        "cell_idx": i,
                        "summary": f"FAILED: PARAMETER_MISSING '{_ne_verdict['symbol']}'",
                        "final_code": current_code[:3000],
                        "output_preview": (output or "")[:300],
                        "status": "error", "is_child": False,
                        "last_note": _current_cell_notes[-1] if _current_cell_notes else "",
                    })
                    _current_cell_notes.clear()
                    # Set task_validation_stop so downstream cells switch to
                    # code-only mode (kernel state is inconsistent — subsequent
                    # cells will keep hitting the same NameError cascade).
                    task_validation_stop = True
                    break

                # ── Data-recovery attempt (ONE-SHOT, READ-ONLY cells only) ─
                # If this is an empty-data failure and we haven't tried
                # recovery yet, ask Opus to identify the date variable and
                # the upstream table, query the table for actually available
                # dates, and build an EXEC-only override block. The override
                # is prepended to the cell on retry; the saved cell stays
                # byte-identical to the customer's original.
                # READ_ONLY restriction: WRITE cells (saveAsTable, .write.*,
                # etc.) are NEVER given substituted dates — a write with
                # wrong dates would corrupt destinations.
                if (not recovery_attempted
                        and _is_empty_data_failure(output or "", current_code)
                        and not _is_write_cell(current_code)
                        and not DIRECT_EXECUTE):
                    recovery_attempted = True
                    log.log(f"Cell {i}/{total_cells}: empty-data failure detected — attempting data recovery")
                    try:
                        _override = await attempt_data_recovery(
                            current_code, output or "", session,
                            notebook_path=notebook_path, log_fn=log.log,
                        )
                    except Exception as _rec_err:
                        log.log(f"Cell {i}/{total_cells}: data recovery error: {str(_rec_err)[:200]}")
                        _override = None
                    if _override:
                        recovery_override = _override
                        log.log(f"Cell {i}/{total_cells}: recovery override built, retrying with substituted dates")
                        # Re-enter the loop — exec_code will be recomputed
                        # with the override prepended for execution. attempt
                        # increments naturally (Python for-loop semantics).
                        continue
                    else:
                        log.log(f"Cell {i}/{total_cells}: data recovery did not yield a viable override; falling through to call_fix")
                        # Fall through to call_fix below in case the cell ALSO
                        # has a code-side issue that Opus can fix.

                if attempt < MAX_CELL_RETRIES - 1:
                    try:
                        spark_logs = fetch_recent_spark_errors(session.cluster_id, minutes_back=2)
                        orig_context = f"\n\nOriginal Databricks output:\n```\n{orig_output[:2000]}\n```" if orig_output else ""
                        # Include bucket mapping context for path fixes
                        bucket_ctx = get_bucket_mapping_context()
                        # TODO: table names are same on AIDP (just default. prefix), full catalog not needed
                        # Full catalog: fix_context = f"{bucket_ctx}\n\n{catalog_context}\n\n..."
                        fix_context = f"{bucket_ctx}\n\n{catalog_context[:5000]}\n\n{dependent_context[:5000]}\n\n{analysis[:3000]}{orig_context}"
                        if spark_logs:
                            fix_context += f"\n\n{spark_logs}"
                        fix_context += f"\n\nVerification issues: {issue_summary}"
                        # Local-module mirror — Opus must patch the MIRROR, not the customer source
                        if local_mirror_root_dst:
                            fix_context += (
                                "\n\n=== LOCAL MODULE SOURCE MIRROR ===\n"
                                f"Customer source tree (READ-ONLY, NEVER MODIFY): {local_mirror_root_orig}\n"
                                f"Mirror copy (writable, ALL patches go here): {local_mirror_root_dst}\n"
                                f"- sys.path already loads local modules from {local_mirror_root_dst}.\n"
                                "- If you need to patch a local .py file (syntax fix, comment out Databricks-only code),\n"
                                f"  rewrite the path to point at the mirror, replacing the '{local_mirror_root_orig}' prefix with '{local_mirror_root_dst}'.\n"
                                f"- NEVER write to any path that starts with {local_mirror_root_orig}.\n"
                            )
                        # Include evaluator's fix suggestion
                        eval_fix = locals().get('eval_fix_suggestion', '')
                        if eval_fix:
                            fix_context += f"\n\nEvaluator suggested fix: {eval_fix}"
                        _pre_neuter_code = current_code
                        _fix_candidate = await call_fix(current_code, _compact_output_for_llm(output) or issue_summary, executed_code, attempt + 1, extra_context=fix_context, session=session, log_fn=log.log, notebook_path=notebook_path)
                        if _introduces_migration_time_data_guard(migrated_code, _fix_candidate):
                            log.log(
                                "    [fix] rejected persisted migration-time empty-data guard; "
                                "preserving deterministic translation"
                            )
                            current_code = migrated_code
                        else:
                            current_code = _fix_candidate
                        current_code = _fix_path_replace_idempotency(current_code)
                        current_code = _detect_table_to_path_regression(source, current_code)
                        current_code = _detect_path_returning_to_identifier_regression(source, current_code)
                        current_code = _reject_neutered_fix(source, _pre_neuter_code, current_code, log.log, f"Cell {i}: ")
                        # OCI namespace authoritative from source/mapping — never let
                        # Opus change it (e.g. bm5q8tugc2bl -> bmhoofc0wv5e).
                        current_code = _apply_namespace_from_mapping(current_code)
                        total_tokens += 500
                    except Exception as _fix_e:
                        # Narrowed from a bare `except` (which also swallowed
                        # KeyboardInterrupt / SystemExit). Surface what failed
                        # instead of silently breaking the retry loop.
                        log.log(f"    [fix] fix/transform step errored "
                                f"({type(_fix_e).__name__}: {_fix_e}); stopping retries for this cell")
                        break
                else:
                    # MAX_CELL_RETRIES exhausted. Branch on whether the
                    # original failure was a data issue vs a code error.
                    if original_failure_was_empty_data:
                        # Data-side failure (table/data unavailable for the
                        # specified dates). Code is correctly migrated; we
                        # just couldn't VALIDATE execution. Set
                        # task_validation_stop so subsequent cells in this
                        # task switch to code-only mode (saved notebook is
                        # complete; execution isn't re-attempted).
                        log.log(f"Cell {i}/{total_cells}: DATA_UNAVAILABLE_AT_MIGRATION after {MAX_CELL_RETRIES} attempts — switching task to code-only continuation for remaining cells")
                        cell_results.append({
                            "cell": i, "status": "DATA_UNAVAILABLE_AT_MIGRATION",
                            "attempts": MAX_CELL_RETRIES,
                            "code": current_code[:1000],
                            "output": (output or "")[:2000],
                            "recovery_attempted": recovery_attempted,
                        })
                        cells_data_unavailable += 1
                        task_validation_stop = True
                        migration_notes.append(
                            f"Cell {i}: DATA_UNAVAILABLE_AT_MIGRATION — upstream data not available for "
                            f"the cell's date filter; code is migrated but execution wasn't validated. "
                            f"Subsequent cells in this task are migrated code-only."
                        )
                        cell_summary = (cell_plan.get("description", "") or
                                        current_code.strip()[:100].replace("\n", " "))[:200]
                        _cell_history.append({
                            "index":          len(_cell_history),
                            "notebook_path":  notebook_path,
                            "cell_idx":       i,
                            "summary":        f"DATA_UNAVAILABLE: {cell_summary}",
                            "final_code":     current_code[:3000],
                            "output_preview": (output or "")[:300],
                            "status":         "data_unavailable",
                            "is_child":       False,
                            "last_note":      _current_cell_notes[-1] if _current_cell_notes else "",
                        })
                        _current_cell_notes.clear()
                    else:
                        log.log(f"Cell {i}/{total_cells}: FAILED after {MAX_CELL_RETRIES} attempts - FAILING JOB")
                        cell_results.append({"cell": i, "status": "error", "attempts": MAX_CELL_RETRIES, "code": current_code[:1000], "output": (output or "")[:2000]})
                        cells_failed += 1
                        job_should_stop = True  # fail the job after retries on a single cell
                        # Record failure in history
                        cell_summary = (cell_plan.get("description", "") or
                                        current_code.strip()[:100].replace("\n", " "))[:200]
                        _cell_history.append({
                            "index":          len(_cell_history),
                            "notebook_path":  notebook_path,
                            "cell_idx":       i,
                            "summary":        cell_summary,
                            "final_code":     current_code[:3000],
                            "output_preview": (output or "")[:300],
                            "status":         "error",
                            "is_child":       False,
                            "last_note":      _current_cell_notes[-1] if _current_cell_notes else "",
                        })
                        _current_cell_notes.clear()

            if job_should_stop:
                # Real code error: stop executing further cells, but still apply
                # deterministic code-only migration (S3→OCI paths, workspace path
                # rewrites, missing imports, regression detectors) to the remaining
                # cells so the saved artifact is fully translated rather than half
                # Databricks / half AIDP. Opus is NOT called on these cells —
                # verification is impossible after a hard failure, so we keep
                # things cheap/fast and rely on deterministic transforms only.
                # Customer can hand-polish anything tricky after data is restored.
                remaining = total_cells - i - 1
                log.log(f"JOB FAILED: stopping execution, code-only migrating {remaining} remaining cells (no Opus, no execution)")
                for j in range(i + 1, total_cells):
                    _orig_cell = cells[j]
                    _new_cell = dict(_orig_cell)
                    if _orig_cell.get("cell_type") == "code":
                        _src = "".join(_orig_cell.get("source", []))
                        if _src.strip():
                            try:
                                _migrated = _apply_s3_translations(_src)
                                _migrated = _apply_dbfs_translations(_migrated)
                                _migrated = _rewrite_internal_paths(_migrated, MIGRATED_BASE, notebook_path, dep_path_map)
                                _migrated = _fix_path_replace_idempotency(_migrated)
                                _migrated = _detect_table_to_path_regression(_src, _migrated)
                                _migrated = _detect_path_returning_to_identifier_regression(_src, _migrated)
                                _migrated = _add_missing_imports(
                                    _migrated, _task_symbol_scope
                                )
                                _new_cell["source"] = [_migrated]
                            except Exception as _e:
                                # On any transform error, keep the original cell as-is —
                                # safer than emitting partially-mangled code.
                                log.log(f"  [post-fail] Cell {j}: transform error: {str(_e)[:200]} — preserving as-is")
                    cell_results.append({"cell": j, "status": "blocked_code_only"})
                    migrated_cells.append(_new_cell)
                break

        cells_skipped = skip_markdown + skip_raw + skip_empty

        # ── Mid-task state-loss detection ──
        # If the cluster session was destroyed and recreated (fresh session)
        # during this task's cell loop, all in-memory state (globals, imports,
        # DataFrames) was lost. Cells that failed after the loss may have been
        # "fixed" by Opus around missing globals — those migrations should not
        # be trusted. Annotate the task's migration_notes so the user sees a
        # clear warning in the migration_report.md and can rerun this task
        # manually. Passive annotation only — no control-flow change.
        _state_loss_delta = 0
        try:
            from cluster_session import cluster as _cluster_singleton
            _state_loss_delta = (_cluster_singleton._state_loss_count
                                 - _task_start_state_loss_count)
        except Exception:
            pass
        _state_recovery_delta = 0
        _state_recovery_failure_delta = 0
        try:
            from cluster_session import cluster as _cluster_singleton
            _state_recovery_delta = (
                _cluster_singleton._state_recovery_count
                - _task_start_state_recovery_count
            )
            _state_recovery_failure_delta = (
                _cluster_singleton._state_recovery_failures
                - _task_start_state_recovery_failures
            )
        except Exception:
            pass

        _unrecovered_state_losses = max(
            0, _state_loss_delta - _state_recovery_delta
        )
        _state_loss_warning = False
        if _state_recovery_delta > 0:
            _recovery_note = (
                f"RECOVERED [STATE_REPLAYED]: restored kernel state "
                f"{_state_recovery_delta} time(s) after WebSocket loss; "
                "prerequisite cells were replayed before retrying the interrupted cell."
            )
            log.log(_recovery_note)
            migration_notes.append(_recovery_note)
        if _unrecovered_state_losses > 0 or _state_recovery_failure_delta > 0:
            _state_loss_warning = True
            _warn = (
                f"WARNING [STATE_LOST]: {_unrecovered_state_losses} state loss(es) "
                f"and {_state_recovery_failure_delta} replay failure(s) remained "
                "unrecovered. Kernel globals may be incomplete; rerun this task."
            )
            log.log(_warn)
            migration_notes.append(_warn)

        # Task outcome — precedence: FAIL > PARTIAL > PARTIAL_DATA_UNAVAILABLE
        # > PASS_DATA_SUBSTITUTED > PASS. The new data-flow outcomes are
        # distinct from the existing PASS/PARTIAL/FAIL so downstream tooling
        # can tell "code-validated end-to-end" from "validated with date
        # substitution" from "validated up to a data-availability cliff."
        # Fix C (recovery half): if the kernel was WIPED mid-task by a ConnectionDied
        # (ClusterSession created a fresh session → _state_loss_count incremented →
        # _state_loss_delta > 0), every cell run after the loss is untrustworthy — Opus
        # may have "fixed" cells around missing globals. Signal the caller to re-run the
        # WHOLE task ONCE on a clean kernel (natural-order state rebuild, NOT a fixup_cell
        # replay); if it recurs the caller FAILs the migration so the submitter restarts.
        # Highest precedence. Execution mode only (code-only deps never execute → delta 0).
        # A same-kernel WS reconnect does NOT increment _state_loss_count, so the
        # long-shuffle skip-cell path (delta == 0) is completely unaffected — no regression.
        if not run_all:
            overall = "CONVERTED_NOT_VALIDATED"
        elif _kernel_state_lost(run_all, _state_loss_delta, _connection_died_skipped):
            overall = "CONNECTION_DIED_KERNEL_LOST"
        elif cells_ok == 0 and cells_data_substituted == 0:
            overall = "FAIL"
        elif cells_failed > 0:
            overall = "PARTIAL"
        elif cells_data_unavailable > 0 or cells_not_validated > 0:
            overall = "PARTIAL_DATA_UNAVAILABLE"
        elif cells_data_substituted > 0:
            overall = "PASS_DATA_SUBSTITUTED"
        else:
            overall = "PASS"

        # State-loss demotes PASS-family outcomes to PARTIAL — user must rerun.
        # (Superseded by the CONNECTION_DIED_KERNEL_LOST branch above for run_all;
        # retained as a safety net for any non-execution path where delta could be >0.)
        if _state_loss_warning and overall in ("PASS", "PASS_DATA_SUBSTITUTED"):
            overall = "PARTIAL_STATE_LOST"

        # Cell count validation: migrated notebook should have >= original cells
        if len(migrated_cells) < total_cells:
            log.log(f"WARNING: migrated notebook has {len(migrated_cells)} cells, original has {total_cells} — possible cell loss")

        # ── Optional acceptance contract (post-cell-pass drain check) ──
        # Pattern adapted from codex-plugin-oci-aidp-migration-workbench
        # aidp-batch-stream-acceptance skill. Runs only when (a) caller passed
        # a contract dict, (b) all cells passed, and (c) execution is live
        # (run_all=True). Maintains back-compat: absent contract = no-op.
        contract_result = None
        if acceptance_contract_dict and run_all and overall == "PASS":
            try:
                from acceptance_contract import (
                    AcceptanceContract, run_contract, ContractParseError,
                )
                contract = AcceptanceContract.from_dict(acceptance_contract_dict)
            except ContractParseError as _pe:
                log.log(f"[acceptance] contract parse error: {_pe} — skipping (treating as PASS)")
                contract = None
            except ImportError as _ie:
                log.log(f"[acceptance] module not available ({_ie}) — skipping")
                contract = None

            if contract is not None:
                # Adapter: run pending_count_sql via the same AIDPSession the
                # notebook used. Returns first column of first row as int.
                async def _probe_sql(sql: str) -> int:
                    _wrapper = (
                        "import json as _ac_json\n"
                        f"_ac_rows = spark.sql({sql!r}).collect()\n"
                        "if not _ac_rows: print(_ac_json.dumps({'count': 0}))\n"
                        "else: print(_ac_json.dumps({'count': int(list(_ac_rows[0].asDict().values())[0])}))\n"
                    )
                    _ac_res = await session.execute(_wrapper, timeout=120)
                    for _o in _ac_res.get("outputs", []):
                        if isinstance(_o, dict) and _o.get("text"):
                            for _line in _o["text"].splitlines():
                                _line = _line.strip()
                                if _line.startswith("{") and "count" in _line:
                                    import json as _jj
                                    return int(_jj.loads(_line)["count"])
                    raise RuntimeError("acceptance probe SQL returned no parseable output")

                log.log(f"[acceptance] contract starting for {task_key}")
                contract_result = await run_contract(contract, _probe_sql, log_fn=lambda m: log.log(f"[acceptance] {m}"))
                if not contract_result.passed:
                    # Demote PASS -> ACCEPTANCE_CONTRACT_VIOLATED
                    overall = "ACCEPTANCE_CONTRACT_VIOLATED"
                    log.log(f"[acceptance] {contract_result.reason}")
                    log.log(f"[acceptance] diagnostic: {contract_result.diagnostic}")
                else:
                    log.log(f"[acceptance] {contract_result.reason}")

        _end_replay_scope = getattr(session, "end_task_replay_scope", None)
        if _end_replay_scope is not None:
            try:
                await _end_replay_scope()
            except Exception as _scope_error:
                log.log(
                    f"[state-recovery] replay-scope cleanup warning: "
                    f"{str(_scope_error)[:120]}"
                )

        log.log(
            f"RESULT: {overall} | OK:{cells_ok} Fail:{cells_failed} "
            f"Skip:{cells_skipped} (md:{skip_markdown} raw:{skip_raw} empty:{skip_empty}) "
            f"Fix:{cells_fixed} "
            f"DataSub:{cells_data_substituted} DataUnavail:{cells_data_unavailable} "
            f"NotValidated:{cells_not_validated}"
            + (f" | acceptance: {contract_result.status} ({contract_result.attempts} attempts)" if contract_result else "")
        )

        # ── Build reports ──
        test_report = f"""# Test Report: {notebook_path}
## Job: {job_name} | Task: {task_key}
## Result: **{overall}**

| Metric | Count |
|--------|-------|
| Total cells | {total_cells} |
| Code cells executed | {cells_ok} OK, {cells_failed} failed |
| Auto-fixed | {cells_fixed} |
| Data-substituted (validated with dates from upstream table) | {cells_data_substituted} |
| Data-unavailable at migration | {cells_data_unavailable} |
| Migrated code-only (after data-unavailable) | {cells_not_validated} |
| Skipped: markdown | {skip_markdown} |
| Skipped: raw | {skip_raw} |
| Skipped: empty | {skip_empty} |
| Parameters | {json.dumps(parameters)} |
| Dependent notebooks | {len(deps)} ({len(downloaded_deps)} loaded) |
| Claude tokens | {total_tokens:,} |
| Date | {datetime.now().isoformat()} |

"""
        if monitor_decisions:
            test_report += "## Monitor Decisions\n"
            for md in monitor_decisions:
                test_report += f"- Cell {md['cell']}: **{md['verdict']}** - {md['diagnosis']}\n"
            test_report += "\n"

        # ── Write-redirect summary (tool-only writes that never touched production) ──
        _wr = get_write_redirect_summary()
        if _wr["tables"] or _wr["paths"]:
            test_report += "## Write Redirects (Tool-Only)\n"
            test_report += (
                "Every write/INSERT/UPDATE/DELETE/MERGE/CREATE/DROP during tool execution was "
                "redirected to a tool-owned destination so customer production data was never touched. "
                "The saved notebook KEEPS the customer's original paths/tables — these redirects "
                "applied to cluster execution only.\n\n"
            )
            if _wr["tables"]:
                test_report += "**Tables redirected:**\n\n"
                test_report += "| Original | Redirected | Source operation |\n"
                test_report += "|---|---|---|\n"
                # Use the audit log for source-op info; dedupe by redirected target
                _seen = set()
                for entry in _wr["log"]:
                    if entry["kind"] != "table" or entry["redirected"] in _seen:
                        continue
                    _seen.add(entry["redirected"])
                    test_report += f"| `{entry['original']}` | `{entry['redirected']}` | {entry['op']} |\n"
                test_report += "\n"
            if _wr["paths"]:
                test_report += "**Paths redirected:**\n\n"
                test_report += "| Original | Redirected | Source operation |\n"
                test_report += "|---|---|---|\n"
                _seen = set()
                for entry in _wr["log"]:
                    if entry["kind"] != "path" or entry["redirected"] in _seen:
                        continue
                    _seen.add(entry["redirected"])
                    test_report += f"| `{entry['original']}` | `{entry['redirected']}` | {entry['op']} |\n"
                test_report += "\n"
            if _wr["collisions"]:
                test_report += "**Redirect collisions — review:**\n\n"
                for c in _wr["collisions"]:
                    test_report += f"- {c['kind']}: `{c['redirected']}` <- {c['originals']}. {c['note']}\n"
                test_report += "\n"

        test_report += "## Cell Results\n"
        for cr in cell_results:
            ci = cr["cell"]
            st = cr.get("status", "?")
            reason = cr.get("reason", "")

            if st == "skipped":
                test_report += f"\n### Cell {ci} - SKIPPED ({reason})\n"
                continue
            if st == "blocked":
                test_report += f"\n### Cell {ci} - BLOCKED\n"
                continue

            test_report += f"\n### Cell {ci} - {st.upper()}\n"
            if cr.get("note"):
                test_report += f"\n> **Note:** {cr['note']}\n"
            if cr.get("fixed"):
                test_report += f"*Auto-fixed on attempt {cr.get('attempts')}*\n"
            if cr.get("code"):
                test_report += f"\n```python\n{cr['code']}\n```\n"
            if cr.get("output"):
                out = cr['output']
                if len(out) > 1000:
                    out = out[:500] + f"\n\n... [{len(out) - 1000:,} chars truncated] ...\n\n" + out[-500:]
                test_report += f"\n**Output:**\n```\n{out}\n```\n"
            if cr.get("original_output"):
                test_report += f"\n**Original output:** `{cr['original_output'][:300]}`\n"
            if cr.get("output_match"):
                test_report += f"**Match:** {cr['output_match']}\n"
            if cr.get("monitor"):
                test_report += f"\n**Monitor:** {cr['monitor']}\n"

        # Fix C: a CONNECTION_DIED_KERNEL_LOST outcome is an ABORT the caller retries
        # (whole task, clean kernel). Do NOT save-back / upload the untrusted post-wipe
        # artifact or write the registry — otherwise a double-loss would leave an
        # uploaded notebook + a registry status that diverge from the caller's FAIL
        # (and a --skip-migrated resume could reuse it). The retry (or a clean rerun)
        # produces the real artifact/registry. The caller (_run_task_with_kernel_retry)
        # only reads "status" from this dict, then re-runs — so a minimal dict is safe.
        # (_kernel_state_lost already requires run_all to ever set this status, so
        # no redundant run_all re-check here.)
        if overall == "CONNECTION_DIED_KERNEL_LOST":
            log.log(f"DONE: {overall} (save-back + registry skipped — task will be retried)")
            return {
                "path": notebook_path, "task": task_key, "job": job_name,
                "status": overall, "ok": cells_ok, "failed": cells_failed,
                "skipped": cells_skipped, "fixed": cells_fixed,
                "total_cells": total_cells, "code_cells": code_cells,
                "tokens": total_tokens, "job_should_stop": job_should_stop,
            }

        # Save and upload artifacts
        try:
            analysis_path = os.path.join(tmpdir, "analysis_report.md")
            with open(analysis_path, 'w') as f:
                f.write(f"# Analysis: {notebook_path}\n\n{analysis}")

            migration_report_path = os.path.join(tmpdir, "migration_report.md")
            with open(migration_report_path, 'w') as f:
                notes = "\n".join(f"- {n}" for n in migration_notes)
                f.write(f"# Migration Report: {notebook_path}\n\n## Changes\n{notes}\n")

            test_report_path = os.path.join(tmpdir, "test_report.md")
            with open(test_report_path, 'w') as f:
                f.write(test_report)

            final_nb_path = os.path.join(tmpdir, "final.ipynb")
            final_nb = copy.deepcopy(nb)
            # (AIDP perf-config cell is intentionally NOT prepended to migrated
            # notebooks — we don't add any spark.conf configuration cell.)
            # Strip cell outputs before saving — execution outputs (e.g. Optuna trial
            # logs) can bloat the notebook to 100+ MB, causing multi-hour uploads via
            # base64 chunks over WebSocket.  The migrated notebook only needs correct code;
            # the customer will produce their own outputs when they run it.
            stripped_cells = []
            for cell in migrated_cells:
                cell = dict(cell)
                cell["outputs"] = []
                cell["execution_count"] = None
                # Strip internal fix-log comments — these are migration debug
                # artifacts and should not appear in the delivered notebook.
                # Also strip any AIDP_DATA_RECOVERY override block (defense-
                # in-depth: it should never reach migrated_cells[]["source"]
                # in the first place, but if a code path leaked it, drop it
                # here so the customer never sees test-only substitutions).
                if cell.get("cell_type") == "code":
                    src = "".join(cell.get("source", []))
                    src = src.split("\n# === AIDP MIGRATION FIX LOG ===")[0].rstrip()
                    src = _strip_data_recovery_block(src)
                    cell["source"] = [src]
                stripped_cells.append(cell)
            # Ensure aidp_compat import is in first code cell if dbutils is used anywhere.
            # Pass native language so the helper can no-op for scala/sql notebooks —
            # aidp_compat is Python-only, and any bare Scala cell in such a notebook
            # will be promoted to %scala at child-inline time; a Python import
            # prepended here would break the promoted cell's compilation.
            stripped_cells = _ensure_dbutils_import(stripped_cells, _native_lang_from_nb(nb))
            # Complementary Scala-side: if any %scala cell uses dbutils.fs.ls,
            # inject the OCI SDK helper + rewrite the calls to `OciFs.ls`.
            # AIDP Scala kernel has no native dbutils, so without this the cell
            # errors with `not found: value dbutils`. Idempotent + no-op when
            # no %scala cell references dbutils.fs.ls.
            stripped_cells = _ensure_oci_fs_ls_helper(stripped_cells)
            # Inject inlined run_job_and_wait helper if any cell uses it (so the
            # migrated notebook is self-contained, no /Workspace/dbc dependency).
            stripped_cells = _ensure_invoke_job_helper(stripped_cells)

            # Artifact-time sys.path cell — only added when local modules were
            # detected. Hardcodes the absolute mirror paths so the cloned/
            # deployed workflow can resolve `from modules.config import ...`
            # without any external setup. Mirror lives under the migration
            # output dir which the customer retains.
            prepend_cells = []  # no AIDP perf-config cell prepended
            if local_module_src_roots:
                syspath_src = (
                    "# AIDP local-module sys.path — added automatically by migration tool.\n"
                    "# Mirrors the customer's in-tree .py source so package-style imports\n"
                    "# (e.g. `from modules.config import system_config`) resolve when this\n"
                    "# notebook is cloned/executed.\n"
                    "import sys as _sys\n"
                    + "".join(
                        f"if {root!r} not in _sys.path: _sys.path.insert(0, {root!r})\n"
                        for root in local_module_src_roots
                    )
                )
                local_syspath_cell = {
                    "cell_type": "code",
                    "source": [syspath_src],
                    "outputs": [],
                    "metadata": {},
                    "execution_count": None,
                }
                prepend_cells.append(local_syspath_cell)
            final_nb["cells"] = prepend_cells + stripped_cells
            # A source-replacement notebook must retain the customer's physical
            # cell topology.  Existing output-mode behaviour may prepend a
            # sys.path bootstrap cell; leave that behaviour untouched for output
            # artifacts, but do not silently publish such a topology change back
            # over the source notebook.
            lifecycle_topology_ok = (
                not lifecycle or (
                    len(final_nb["cells"]) == len(nb.get("cells", [])) and
                    all(a.get("cell_type") == b.get("cell_type")
                        for a, b in zip(final_nb["cells"], nb.get("cells", [])))
                )
            )
            if lifecycle and lifecycle_topology_ok:
                from notebook_grouping import attach_group_metadata
                attach_group_metadata(final_nb, conversion_groups,
                                      lifecycle["source_path"], lifecycle["source_sha256"])
            elif lifecycle:
                log.log("LIFECYCLE: final notebook changed cell topology; source publish will be blocked")
            with open(final_nb_path, 'w') as f:
                json.dump(final_nb, f, indent=1)

            # Update the visible work notebook with the reconstructed notebook
            # before publishing.  It is always a normal .ipynb and keeps cells
            # in their original order; only source code and metadata change.
            if lifecycle:
                staged_final_text = json.dumps(final_nb, indent=1)
                await _workspace_write_text_atomic(session, lifecycle["inpro_path"], staged_final_text)
                await _verify_workspace_notebook(
                    session, lifecycle["inpro_path"],
                    hashlib.sha256(staged_final_text.encode("utf-8")).hexdigest())
                log.log(f"Lifecycle in-progress notebook saved: {lifecycle['inpro_path']}")

            log_path = os.path.join(tmpdir, "execution_log.txt")
            with open(log_path, 'w') as f:
                f.write(log.text())

            log.log("Uploading artifacts...")

            # Save migrated notebook to MIGRATED_BASE so child deps can find it
            nb_norm = normalize_nb_path(notebook_path)
            if not nb_norm.endswith(".ipynb"):
                nb_norm += ".ipynb"
            migrated_nb_path = f"{MIGRATED_BASE}/{nb_norm}"

            # Cache notebook content in memory so _inline_child_notebook can read it
            # without relying on FUSE (os.path.exists can fail even seconds after upload).
            with open(final_nb_path, 'r') as f:
                _notebook_content_cache[migrated_nb_path] = f.read()

            # Upload to both the job output dir AND the migrated-notebooks dir
            upload_targets = [
                (final_nb_path, migrated_nb_path),  # migrated notebook for dep resolution
            ]

            UPLOAD_MAX_RETRIES = 5
            UPLOAD_DELAYS = [10, 20, 30, 45, 60]  # seconds between retries

            for upload_attempt in range(UPLOAD_MAX_RETRIES):
                try:
                    await session.execute(f"import os; os.makedirs('{output_dir}', exist_ok=True)", timeout=30)
                    await session.execute(f"import os; os.makedirs(os.path.dirname('{migrated_nb_path}'), exist_ok=True)", timeout=30)

                    for local_file, remote_name in [
                        (analysis_path, "analysis_report.md"),
                        (migration_report_path, "migration_report.md"),
                        (test_report_path, "test_report.md"),
                        (final_nb_path, "final.ipynb"),
                        (log_path, "execution_log.txt"),
                    ]:
                        with open(local_file, 'r') as f:
                            content_str = f.read()
                        b64 = base64.b64encode(content_str.encode('utf-8')).decode('ascii')
                        remote_path = f"{output_dir}/{remote_name}"

                        CHUNK = 45000
                        if len(b64) <= CHUNK:
                            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
""", timeout=60)
                        else:
                            chunks = [b64[i:i+CHUNK] for i in range(0, len(b64), CHUNK)]
                            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=60)
                            for chunk in chunks[1:]:
                                await session.execute(f"""
import base64, builtins
with builtins.open('{remote_path}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=60)

                        log.log(f"  Uploaded: {remote_name} ({len(content_str):,} chars)")
                        if len(content_str) > 40000:
                            if not await verify_upload(session, remote_path, log_fn=log.log):
                                raise RuntimeError(f"FUSE verification failed: {remote_path}")

                    # Upload migrated notebook to MIGRATED_BASE for dep resolution
                    for local_file, remote_target in upload_targets:
                        with open(local_file, 'r') as f:
                            content_str = f.read()
                        b64 = base64.b64encode(content_str.encode('utf-8')).decode('ascii')
                        CHUNK = 45000
                        if len(b64) <= CHUNK:
                            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_target}'), exist_ok=True)
with builtins.open('{remote_target}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
""", timeout=60)
                        else:
                            chunks = [b64[j:j+CHUNK] for j in range(0, len(b64), CHUNK)]
                            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_target}'), exist_ok=True)
with builtins.open('{remote_target}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=60)
                            for chunk in chunks[1:]:
                                await session.execute(f"""
import base64, builtins
with builtins.open('{remote_target}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=60)
                        log.log(f"  Uploaded migrated notebook to: {remote_target}")
                        if not await verify_upload(session, remote_target, log_fn=log.log):
                            raise RuntimeError(f"FUSE verification failed: {remote_target}")

                    # ── Fix 7q (2026-07-26): copy sibling .py modules to migrated tree ──
                    # dbx_export/Fix 7i uploads sibling .py files (e.g. HelperFunctions/
                    # constants.py) to the export tree next to their sibling notebooks.
                    # BUT the migration pipeline only writes .ipynb files to MIGRATED_BASE
                    # — sibling .py files were being LEFT BEHIND in the dbx_export tree.
                    # When a task or dep notebook runs from MIGRATED_BASE and does
                    # `from HelperFunctions.constants import *`, Python walks sys.path
                    # (see Fix 7p) but the ancestor entries under MIGRATED_BASE don't have
                    # constants.py — it only exists under dbx_export/. Import fails
                    # silently → NameErrors on every downstream constant reference.
                    #
                    # Fix: after uploading the migrated notebook to MIGRATED_BASE, also
                    # copy every .py file from the source notebook's folder to the
                    # corresponding MIGRATED_BASE folder. Runs on the cluster (uses FUSE
                    # /Workspace mount — no HTTP roundtrips). Idempotent — shutil.copy2
                    # overwrites; subsequent notebooks sharing the same folder just re-do
                    # the copy (fast, no-op for identical content).
                    # Normalise source dir to absolute — `notebook_path` for deps
                    # comes in as workspace-relative (e.g. `testing/nishant/…`),
                    # but the cluster's cwd isn't guaranteed to be `/Workspace`, so
                    # `os.path.isdir("testing/…")` inside the shell block returns
                    # False and the copy silently no-ops. Prepend `/Workspace/` for
                    # non-absolute inputs. `migrated_nb_path` is always absolute
                    # (built from MIGRATED_BASE which starts with `/Workspace/…`),
                    # so no fix needed on the dest side.
                    _src_dir_for_siblings = os.path.dirname(notebook_path)
                    if _src_dir_for_siblings and not _src_dir_for_siblings.startswith("/"):
                        _src_dir_for_siblings = "/Workspace/" + _src_dir_for_siblings.lstrip("/")
                    _dst_dir_for_siblings = os.path.dirname(migrated_nb_path)
                    if _src_dir_for_siblings and _src_dir_for_siblings != _dst_dir_for_siblings:
                        _sibling_copy_code = f"""
import os as _os_sib, shutil as _shutil_sib
_src_sib = {_src_dir_for_siblings!r}
_dst_sib = {_dst_dir_for_siblings!r}
_copied_sib = []
_skipped_sib = []
if _os_sib.path.isdir(_src_sib):
    _os_sib.makedirs(_dst_sib, exist_ok=True)
    for _f_sib in _os_sib.listdir(_src_sib):
        if _f_sib.endswith('.py'):
            _sp_sib = _os_sib.path.join(_src_sib, _f_sib)
            _dp_sib = _os_sib.path.join(_dst_sib, _f_sib)
            if _os_sib.path.isfile(_sp_sib):
                try:
                    _shutil_sib.copy2(_sp_sib, _dp_sib)
                    _copied_sib.append(_f_sib)
                except Exception as _e_sib:
                    _skipped_sib.append(f'{{_f_sib}}:{{type(_e_sib).__name__}}')
print(f'[Fix 7q] sibling-py copy from {{_src_sib!r}} to {{_dst_sib!r}}: copied={{_copied_sib}} skipped={{_skipped_sib}}')
"""
                        try:
                            await session.execute(_sibling_copy_code, timeout=30)
                        except Exception as _sib_e:
                            # Non-fatal — sibling-copy failure only affects notebooks that
                            # actually import a workspace .py module. Log loudly and let
                            # the migration continue; if a downstream cell needs the
                            # missing module, Fix 7h will fail-fast with a clear diagnostic.
                            log.log(f"  [Fix 7q] sibling-py copy raised {type(_sib_e).__name__}: {str(_sib_e)[:200]}")

                    log.log("Upload complete")
                    upload_ok = True
                    break  # success — exit retry loop

                except Exception as upload_err:
                    delay = UPLOAD_DELAYS[min(upload_attempt, len(UPLOAD_DELAYS) - 1)]
                    if upload_attempt < UPLOAD_MAX_RETRIES - 1:
                        log.log(f"Upload failed (attempt {upload_attempt + 1}/{UPLOAD_MAX_RETRIES}): {str(upload_err)[:200]} — retrying in {delay}s...")
                        await asyncio.sleep(delay)
                    else:
                        upload_ok = False
                        log.log(f"Upload FAILED after {UPLOAD_MAX_RETRIES} attempts: {str(upload_err)[:200]}")

        except Exception as outer_err:
            upload_ok = False
            log.log(f"Upload setup failed: {str(outer_err)[:200]}")

        # Fallback: upload to OCI Object Storage if workspace write failed
        if not upload_ok:
            log.log("Workspace upload failed — attempting OCI Object Storage backup...")
            try:
                ocs_files = [
                    (analysis_path, "analysis_report.md"),
                    (migration_report_path, "migration_report.md"),
                    (test_report_path, "test_report.md"),
                    (final_nb_path, "final.ipynb"),
                    (log_path, "execution_log.txt"),
                ]
                ocs_ok = fallback_upload_to_ocs(
                    ocs_files, output_dir, migrated_nb_path, log_fn=log.log)
                if ocs_ok:
                    log.log("OCI Object Storage backup succeeded")
                    upload_ok = True  # treat as success so registry gets updated
            except Exception as ocs_err:
                log.log(f"OCI Object Storage backup also failed: {str(ocs_err)[:200]}")

        # Update migration registry only if upload succeeded
        if upload_ok:
            # Publish is the sole destructive lifecycle action.  It is gated by
            # a clean PASS, an exact source fingerprint (to protect concurrent
            # edits), a verified numbered backup, and unchanged cell topology.
            if lifecycle and NOTEBOOK_LIFECYCLE == "replace-source":
                publish_allowed = overall == "PASS" and lifecycle_topology_ok
                if not publish_allowed:
                    log.log(f"LIFECYCLE: source not replaced (status={overall}, topology_ok={lifecycle_topology_ok})")
                else:
                    try:
                        live_source = await download_notebook_async(lifecycle["source_path"])
                        if not live_source or hashlib.sha256(live_source).hexdigest() != lifecycle["source_sha256"]:
                            raise RuntimeError("source changed since lifecycle staging; refusing overwrite")
                        with open(final_nb_path, "r", encoding="utf-8") as final_file:
                            publish_text = final_file.read()
                        await _workspace_write_text_atomic(session, lifecycle["source_path"], publish_text)
                        await _verify_workspace_notebook(
                            session, lifecycle["source_path"],
                            hashlib.sha256(publish_text.encode("utf-8")).hexdigest())
                        log.log(f"LIFECYCLE: source replaced; backup retained at {lifecycle['backup_path']}")
                    except Exception as publish_error:
                        # The final artifact remains under MIGRATED_BASE and the
                        # original remains protected.  Surface the publish failure
                        # in the task result rather than claiming replacement.
                        log.log(f"LIFECYCLE PUBLISH FAILED: {publish_error}")
                        overall = "PUBLISH_FAILED_SOURCE_UNCHANGED"
            try:
                await registry_update(session, notebook_path, migrated_nb_path, job_name, overall)
                log.log(f"  Registry updated: {registry_key(notebook_path)} -> {migrated_nb_path}")
            except Exception as reg_err:
                log.log(f"  Registry update failed (non-fatal): {str(reg_err)[:200]}")

        log.log(f"DONE: {overall}")
        return {
            "path": notebook_path, "task": task_key, "job": job_name,
            "status": overall, "ok": cells_ok, "failed": cells_failed,
            "skipped": cells_skipped, "fixed": cells_fixed,
            "skip_markdown": skip_markdown, "skip_raw": skip_raw, "skip_empty": skip_empty,
            "total_cells": total_cells, "code_cells": code_cells,
            "tokens": total_tokens, "job_should_stop": job_should_stop,
            "monitor_decisions": monitor_decisions,
            "cell_results": [cr for cr in cell_results if cr.get("note")],
        }

    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


# ─── Dependency Scanner & Recursive Migration ────────────────────────

# MIGRATED_BASE is set per-job in process_job(): {OUTPUT_BASE}/{job_name}/notebooks
MIGRATED_BASE = f"{OUTPUT_BASE}/notebooks"  # default, overridden per job
# Track what's been migrated: path -> migrated_path
_migration_cache: Dict[str, str] = {}

# Clusters whose runtime pins (pandas/numpy) have been verified this run, so the
# check fires once per distinct cluster (first task AND every cluster switch)
# without re-running on every task pinned to the same cluster.
_runtime_pins_checked: set = set()


async def _verify_cluster_runtime_pins(task_cluster: str, session) -> None:
    """Verify (once per cluster) that the migration cluster honors the pinned
    triad. Fail-fast on a violation — a wrong pandas silently corrupts the
    migration ~100 cells in. Set AIDP_NO_STRICT_RUNTIME_PINS=1 to downgrade the
    abort to a WARN (mirrors the AIDP_NO_AGGRESSIVE_AUTOSCALE opt-out from #42)."""
    if task_cluster in _runtime_pins_checked:
        return
    from cluster_lifecycle import verify_runtime_pins
    status, msg = await verify_runtime_pins(task_cluster, session)
    _runtime_pins_checked.add(task_cluster)
    if status == "violation":
        if os.environ.get("AIDP_NO_STRICT_RUNTIME_PINS") == "1":
            tprint(f"  [WARN] runtime pin check on {task_cluster[:12]}: {msg} "
                   f"(continuing — AIDP_NO_STRICT_RUNTIME_PINS=1)")
        else:
            raise RuntimeError(
                f"Cluster {task_cluster[:12]} runtime pin check failed — {msg} "
                f"(override with AIDP_NO_STRICT_RUNTIME_PINS=1)")

# ─── notebook.run child inlining cache (2026-07-21) ────────────────────────
# Tracks which notebook.run child paths have been inlined (executed + fixed
# in the parent kernel) at least once during this job. First encounter of a
# child inlines it via _inline_child_notebook — same as %run treatment.
# Subsequent encounters (e.g., loop iterations dispatching the same child
# with different cohort values) are SKIPPED for inline; the parent cell's
# real AIDP notebook.run() dispatch at production runtime handles the rest.
# Cleared per-job in process_job().
_inlined_nb_run_children: Set[str] = set()

# Manifest-driven dep resolution override.
# Populated by job_migrate_from_workflow.py at startup from the validated manifest:
#   { parent_notebook_path : [ resolved_full_child_paths ] }
# Used as a fallback by _resolve_relative_dep when naive parent_dir+relative
# resolution produces a path that does not exist on the cluster (e.g., source
# notebook has a stale `%run ./X` whose actual file is in a sibling folder).
# Empty dict = override disabled (legacy behavior).
_DEP_RESOLUTION: Dict[str, List[str]] = {}


def set_dep_resolution(mapping: Dict[str, List[str]]) -> None:
    """Install a parent->[resolved_children] map from a validated manifest.
    Replaces any prior map. Pass {} to disable."""
    global _DEP_RESOLUTION
    _DEP_RESOLUTION = mapping or {}


def _resolve_relative_dep(parent_path: str, naive_resolved: str) -> str:
    """Return the manifest-listed path for `naive_resolved` if (a) the parent
    has a manifest entry, (b) `naive_resolved` is missing from the manifest's
    children for that parent, and (c) exactly one manifest child has the
    same basename. Otherwise return `naive_resolved` unchanged.

    The override only kicks in when the source notebook's `%run ./X` resolves
    to a path that doesn't match anything the manifest validated for that
    parent. Avoids touching the 95% happy-path."""
    if not _DEP_RESOLUTION:
        return naive_resolved
    children = _DEP_RESOLUTION.get(parent_path)
    if not children:
        return naive_resolved
    # Exact match — naive resolution is correct, no override
    if naive_resolved in children:
        return naive_resolved
    # Fall back to basename match against manifest children for this parent
    bn = os.path.basename(naive_resolved)
    matches = [c for c in children if os.path.basename(c) == bn]
    if len(matches) == 1:
        tprint(f"[manifest-resolved] {naive_resolved} -> {matches[0]} (parent={parent_path})")
        return matches[0]
    # 0 or 2+ matches — leave unchanged so existing failure paths trigger
    return naive_resolved

# ── Databricks job_id → AIDP job_key mapping (per-job) ────────────────
# Populated from manifest field "db_to_aidp_job_map" at job start.
# Used by _normalize_job_triggers to rewrite Databricks job-trigger calls
# (job_call/job_calling/call_job_internal/requests.post run-now) into the
# AIDP equivalent: run_job_and_wait("<aidp_uuid>", <converted_params>).
_db_to_aidp_job_map: Dict[str, str] = {}
# Set of int job_ids that were referenced in code but missing from the map.
# Surfaced in JOB_REPORT.md so the user can fill them in and re-run.
_unmapped_db_job_ids: set = set()
# In-memory cache of migrated notebook content: migrated_path -> notebook JSON string.
# Bypasses FUSE entirely for _inline_child_notebook — files written to /Workspace via
# builtins.open() can become invisible to os.path.exists() within seconds on AIDP's
# NFS/FUSE mount (verified: file uploaded and confirmed at 12:53:28, os.path.exists
# returned False at 12:53:52 — same kernel, same session, 24 seconds apart).
_notebook_content_cache: Dict[str, str] = {}

# ─── Migration Registry (cross-job skip) ─────────────────────────────
# Per-job registry file at {OUTPUT_BASE}/{job_name}/migration_registry.json.
# Each job writes only to its own file — no cross-job write conflicts.
# Lookup scans ALL job directories to find previously migrated notebooks.
# Key = normalized source notebook path, Value = {migrated_path, job_name, status, timestamp}

_registry_cache: Dict[str, Dict] = {}  # job_name -> registry dict (for writes)
_all_registries_loaded = False  # True once we've scanned all job dirs for lookup
_all_registries_merged: Dict[str, Dict] = {}  # merged view of all registries (for reads)


def _registry_path_for_job(job_name: str) -> str:
    """Return the registry file path for a given job."""
    return f"{OUTPUT_BASE}/{job_name}/migration_registry.json"


async def _load_one_registry(session: "AIDPSession", registry_path: str) -> Dict:
    """Load a single registry JSON file from cluster. Returns dict (empty if not found)."""
    try:
        result = await session.execute(f"""
import json, builtins, os, time
_p = '{registry_path}'
try:
    with builtins.open(_p) as f:
        _data = json.load(f)
    print(json.dumps(_data))
except FileNotFoundError:
    print('{{}}')
except Exception as _e:
    # Corrupt/partial JSON (e.g. interrupted save). DON'T return {{}} silently —
    # that would disable skip-migrated AND let save_registry overwrite the file
    # with a smaller dict, losing entries. Quarantine the corrupt file so it's
    # preserved and the original path is free for a clean rewrite.
    _q = _p + '.corrupt.' + str(int(time.time()))
    try:
        os.rename(_p, _q)
        print(json.dumps({{"__registry_corrupt__": _q, "error": str(_e)[:200]}}))
    except Exception as _e2:
        print(json.dumps({{"__registry_corrupt__": _p, "error": str(_e2)[:200]}}))
""", timeout=30)
        raw = format_outputs(result.get("outputs", []))
        from context_tools import _unwrap_aidp_text
        raw = _unwrap_aidp_text(raw)
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "__registry_corrupt__" in parsed:
            tprint(f"  [registry] ERROR: corrupt registry quarantined -> "
                   f"{parsed['__registry_corrupt__']} ({parsed.get('error')}). "
                   f"Starting fresh; skip-migrated disabled this run, no data overwritten.")
            return {}
        return parsed
    except Exception as e:
        tprint(f"  [registry] WARNING: failed to read registry {registry_path}: {e!r}")
        return {}


async def _load_all_registries(session: "AIDPSession") -> Dict:
    """Scan all {OUTPUT_BASE}/*/migration_registry.json and merge into one dict.
    Called once per run on first registry_lookup."""
    global _all_registries_loaded, _all_registries_merged
    if _all_registries_loaded:
        return _all_registries_merged
    try:
        # List job directories under OUTPUT_BASE
        result = await session.execute(f"""
import os, json
base = '{OUTPUT_BASE}'
dirs = []
if os.path.isdir(base):
    for d in os.listdir(base):
        rp = os.path.join(base, d, 'migration_registry.json')
        if os.path.isfile(rp):
            dirs.append(rp)
print(json.dumps(dirs))
""", timeout=30)
        raw = format_outputs(result.get("outputs", []))
        from context_tools import _unwrap_aidp_text
        raw = _unwrap_aidp_text(raw)
        registry_files = json.loads(raw)
        tprint(f"  [registry] Found {len(registry_files)} registry file(s) across jobs")
    except Exception as e:
        tprint(f"  [registry] WARNING: failed to list registries: {e!r}")
        registry_files = []

    # Load all registry files in parallel
    regs = await asyncio.gather(*[_load_one_registry(session, rp) for rp in registry_files])

    # Merge with timestamp-aware conflict resolution (most recent wins)
    merged = {}
    for reg in regs:
        for path, entry in reg.items():
            existing = merged.get(path)
            if not existing or entry.get("timestamp", "") >= existing.get("timestamp", ""):
                merged[path] = entry

    _all_registries_merged = merged
    _all_registries_loaded = True
    return _all_registries_merged


async def load_registry(session: "AIDPSession", job_name: str) -> Dict:
    """Load the current job's registry (for writing). Cached per job_name."""
    if job_name in _registry_cache:
        return _registry_cache[job_name]
    rp = _registry_path_for_job(job_name)
    reg = await _load_one_registry(session, rp)
    _registry_cache[job_name] = reg
    return reg


async def save_registry(session: "AIDPSession", job_name: str, registry: Dict) -> None:
    """Write the current job's registry file."""
    _registry_cache[job_name] = registry
    rp = _registry_path_for_job(job_name)
    try:
        registry_json = json.dumps(registry, indent=1)
        b64 = base64.b64encode(registry_json.encode('utf-8')).decode('ascii')
        CHUNK = 45000
        if len(b64) <= CHUNK:
            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{rp}'), exist_ok=True)
with builtins.open('{rp}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
""", timeout=30)
        else:
            chunks = [b64[i:i+CHUNK] for i in range(0, len(b64), CHUNK)]
            await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{rp}'), exist_ok=True)
with builtins.open('{rp}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=30)
            for chunk in chunks[1:]:
                await session.execute(f"""
import base64, builtins
with builtins.open('{rp}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=30)
        tprint(f"  [registry] Saved {len(registry)} entries to {rp}")
    except Exception as e:
        tprint(f"  [registry] WARNING: failed to save registry: {e!r}")


async def registry_update(session: "AIDPSession", original_path: str,
                           migrated_path: str, job_name: str, status: str) -> None:
    """Add/update an entry in the current job's registry and persist it.

    `original_path` is the FULL original notebook path (e.g.
    "/Workspace/Users/<email>/foo.ipynb"). It is canonicalized via
    registry_key() before being stored so every entry has the same shape
    regardless of which job migrated it. Callers may also pass legacy
    JOB_ROOT-relative or normalize_nb_path-stripped forms; registry_key()
    re-expands them. Always writes — progress is recorded regardless of
    --skip-migrated."""
    key = registry_key(original_path)
    registry = await load_registry(session, job_name)
    registry[key] = {
        "migrated_path": migrated_path,
        "job_name": job_name,
        "status": status,
        "timestamp": datetime.now().isoformat(),
    }
    await save_registry(session, job_name, registry)
    # Also update the merged view so subsequent lookups in the same run see it
    _all_registries_merged[key] = registry[key]


async def registry_lookup(session: "AIDPSession", original_path: str) -> Optional[str]:
    """Check all job registries for a previously migrated notebook.

    `original_path` is canonicalized via registry_key() before lookup. To
    remain backward-compatible with older registries that stored entries
    under the legacy normalize_nb_path() form (JOB_ROOT-stripped, no
    /Workspace/ prefix), we fall back to that form if the canonical
    lookup misses.

    Returns the migrated_path if found and still VALID on cluster, else
    None. Only active when --skip-migrated is set."""
    if not SKIP_MIGRATED:
        return None
    merged = await _load_all_registries(session)
    # Try canonical full-path key first
    canonical = registry_key(original_path)
    entry = merged.get(canonical)
    if not entry:
        # Backward-compat: try the legacy JOB_ROOT-stripped form
        legacy = normalize_nb_path(original_path)
        entry = merged.get(legacy)
    if not entry:
        return None
    # A file produced by a PARTIAL / data-unavailable run is an artifact, not
    # a completed migration.  Resume mode must retry it instead of silently
    # promoting it to PASS merely because the JSON file exists.
    if str(entry.get("status") or "").upper() != "PASS":
        return None
    migrated_path = entry["migrated_path"]
    # Validate the file still exists and is valid on cluster
    try:
        check_result = await session.execute(f"""
import os, json
p = '{migrated_path}'
if os.path.exists(p):
    try:
        with open(p) as _f:
            nb = json.load(_f)
        if nb.get('cells') and len(nb['cells']) > 0:
            print('VALID')
        else:
            print('EMPTY')
    except:
        print('CORRUPT')
else:
    print('MISSING')
""", timeout=15)
        check_output = format_outputs(check_result.get("outputs", []))
        if "VALID" in check_output:
            return migrated_path
    except Exception:
        pass
    return None


def scan_for_run_deps(notebook_content: bytes) -> List[Tuple[str, Dict[str, str]]]:
    """Scan notebook for %run, dbutils.notebook.run, and oidlUtils.notebook.run dependencies.
    Returns list of (notebook_path, parameters_dict)."""
    try:
        nb = json.loads(notebook_content.decode('utf-8', errors='replace'))
    except:
        return []

    from context_tools import (notebook_default_language, detect_cell_language,
                               strip_comment_lines)
    _default_lang = notebook_default_language(nb)

    # The loose literal scan exists only for genuinely dynamic
    # ``notebook.run(path_var, ...)`` dispatch.  Running it unconditionally
    # misclassifies ordinary workspace data paths as notebooks.  BSRISK, for
    # example, stores a model-artifact directory in
    # ``model_scaling_files_path``; the old scan invented an
    # ``artifacts.ipynb`` dependency from that value.  Detect dynamic dispatch
    # once across the notebook so work-list literals and the call may live in
    # different cells, while notebooks with no dynamic dispatch remain clean.
    _dynamic_notebook_run = re.compile(
        r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*(?!["\'])'
    )
    _active_sources = []
    for _cell in nb.get("cells", []):
        if _cell.get("cell_type") != "code":
            continue
        _raw = "".join(_cell.get("source", []))
        _lang = detect_cell_language(_raw, _default_lang)
        _active_sources.append(strip_comment_lines(_raw, _lang))
    _has_dynamic_notebook_run = any(
        _dynamic_notebook_run.search(_source) for _source in _active_sources
    )

    deps = []
    for cell in nb.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        raw_source = "".join(cell.get("source", []))
        # Filter out commented lines — commented-out %run / notebook.run() is dead
        # code. Use the cell's LANGUAGE-SPECIFIC comment syntax (Python/R '#',
        # Scala/Java '//', SQL '--') based on the notebook default + any per-cell
        # %magic, rather than blindly stripping every marker.
        _lang = detect_cell_language(raw_source, _default_lang)
        source = strip_comment_lines(raw_source, _lang)

        # %run /path $param1 $param2  (also matches relative: %run ../foo, %run ./foo)
        for match in re.finditer(r'%run\s+([^\n]+)', source):
            run_line = match.group(1).strip()
            if not run_line:
                continue
            # Handle quoted paths (e.g. %run "/path/with spaces/Utils")
            if run_line.startswith('"') or run_line.startswith("'"):
                q = run_line[0]
                end = run_line.find(q, 1)
                path = run_line[1:end] if end > 0 else run_line[1:].rstrip(q)
                rest = run_line[end+1:].strip() if end > 0 else ""
            else:
                parts = run_line.split()
                path = parts[0]
                rest = " ".join(parts[1:])
            # Extract $param references
            params = {}
            for p in rest.split():
                if p.startswith("$"):
                    params[p[1:]] = ""  # param name without $
            # Clean path
            path = re.sub(r'\$\w+', '', path).strip().rstrip("/")
            if not path:
                continue
            if not path.endswith(".ipynb"):
                path += ".ipynb"
            deps.append((path, params))

        # dbutils.notebook.run("path", ...) or oidlUtils.notebook.run("path", ...)
        for match in re.finditer(r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*["\']([^"\']+)["\']', source):
            path = match.group(1).rstrip("/")
            if not path:
                continue
            if not path.endswith(".ipynb"):
                path += ".ipynb"
            deps.append((path, {}))

        # ─── BEGIN: loose path-literal scan (added 2026-07-20) ────────────
        # Catches notebook.run(var, ...) where var comes from tuples inside
        # list comprehensions, function args, or any other indirection the
        # strict regex above can't trace. Mirrors the loose scan in
        # dbx_export/dependency_resolver.extract_run_targets so build-time
        # and migration-time dep discovery stay in sync.
        #
        # Sigmoid-style pattern where paths live in tuples inside list comps:
        #     _work_items = [(nm, "./NB1", "./NB2") for nm in models] + ...
        #     dbutils.notebook.run(path, 0, {...})
        # would otherwise silently drop the dynamic children — master's cell
        # then fails at runtime because the child was never migrated.
        #
        # Filter tightly (must be a plausible notebook path shape) so we
        # don't over-match config strings / data URIs. Downstream ensure_
        # migrated + registry check will 404 gracefully on any false-match.
        try:
            import ast as _ast
            _tree = _ast.parse(source)
        except SyntaxError:
            _tree = None
        if _tree is not None and _has_dynamic_notebook_run:
            _NON_NB_EXTS = (".py", ".jar", ".whl", ".csv", ".json", ".pkl",
                            ".parquet", ".txt", ".yaml", ".yml", ".sh", ".sql",
                            ".zip", ".tar.gz", ".html", ".md", ".xml")
            _PATH_PREFIXES = ("./", "../", "/Workspace/", "/Users/",
                              "/Repos/", "/GIT/", "/Shared/")
            for _node in _ast.walk(_tree):
                if not (isinstance(_node, _ast.Constant)
                        and isinstance(_node.value, str)):
                    continue
                _v = _node.value.strip()
                if len(_v) <= 3 or not _v.startswith(_PATH_PREFIXES):
                    continue
                if "://" in _v or _v.endswith("/"):
                    continue
                if any(_v.lower().endswith(ext) for ext in _NON_NB_EXTS):
                    continue
                _p = _v if _v.endswith(".ipynb") else (_v + ".ipynb")
                deps.append((_p, {}))
        # ─── END: loose path-literal scan ─────────────────────────────────

    return deps


# ─── BEGIN: notebook.run cohort-mapping parser (2026-07-21) ─────────────────
# Statically parse a notebook (typically master.ipynb) for the Sigmoid-style
# pattern where notebook.run targets live in tuples inside list comprehensions:
#     [(_, "./child_path", "./other_child", ...) for _ in cohort_var_name]
# Produces {child_path (raw form): cohort_var_name}. Used by the notebook.run
# inline block to (a) locate the cohort variable that drives dispatch, and
# (b) query the kernel for its first value to inline the child with a real
# runtime parameter.
# ─── Fix 5b (2026-07-25): widget/parameter availability pre-flight ────────────
#
# Rationale — Navi AutoFL 2026-07-25 incident:
#   The AutoFL_App_Raw_Data.ipynb notebook opens with
#     base_data = eval(dbutils.widgets.get("base_data"))
#   In DBX production, an external orchestrator (Airflow / another notebook)
#   passes `base_data` at trigger time. At migration time we don't have that
#   orchestrator. `dbutils.widgets.get("base_data")` returns None. `eval(None)`
#   raises TypeError. Every downstream cell that expects SOURCE_NAME/SOURCES
#   cascades with NameError.
#
#   Currently the migration tool enters an Opus fix loop on the failing cells,
#   which cannot fix data-availability problems (there IS no value to fix TO).
#   In the AutoFL case Opus wasted ~1.5 hours before we killed the run.
#
# Fix: BEFORE the per-cell migration loop, scan the notebook for widget reads
# and verify each read name has a value provided by the caller. Missing widgets
# → fail-fast with `PARAM_MISSING` status. No Opus retries, no cell execution,
# no wasted cluster time.
#
# Applied ONLY to top-level tasks (`task_key` does not start with "dep_").
# Dep notebooks called via %run share the parent's namespace; those called
# via notebook.run get their widget values injected as locals during inlining.
# Applying the check to deps would produce false MISSING flags.
#
# Widget-read regex covers ALL these patterns (case-insensitive):
#   - dbutils.widgets.get("X")                         # DBX source
#   - dbutils.widgets.get('X')
#   - oidlUtils.notebook.get_parameters().get("X")     # migrated form
#   - oidlUtils.parameters.getParameter("X")           # migrated form (2-arg)
#   - oidlUtils.parameters.getParameter("X", "def")    # HAS default → skip
#
# Widget declarations (satisfy the read via in-source default) covered:
#   - dbutils.widgets.text("X", "default", ...)
#   - dbutils.widgets.dropdown("X", "default", [...])
#   - dbutils.widgets.combobox("X", "default", [...])
#   - dbutils.widgets.multiselect("X", "default", [...])
#
# Dynamic widget access is FLAGGED but not treated as MISSING:
#   - dbutils.widgets.get(var_name)                    # unresolvable
#   - dbutils.widgets.get(f"prefix_{env}")             # unresolvable
#   These are recorded so operator can review, but we don't fail-fast — we
#   have no way to know if the caller provides `var_name` or `prefix_dev` etc.

_WIDGET_READ_PATTERNS = [
    # (regex, group_idx_of_name, has_default_at_call_site)
    # dbutils.widgets.get("X")  — no default → MISSING if unresolved
    (re.compile(r'''dbutils\.widgets\.get\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*\)'''), 2, False),
    # oidlUtils.notebook.get_parameters().get("X")  — no default → MISSING if unresolved
    (re.compile(r'''oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*\)'''), 2, False),
    # oidlUtils.parameters.getParameter("X")  — no default arg → MISSING if unresolved
    # NOTE: this regex requires exactly one string arg + close paren; getParameter("X","def") won't match
    (re.compile(r'''oidlUtils\.parameters\.getParameter\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*\)'''), 2, False),
    # dict.get("X") on get_parameters() 2-arg form: has default → OK; matched but not treated as MISSING
    (re.compile(r'''oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*,'''), 2, True),
    (re.compile(r'''oidlUtils\.parameters\.getParameter\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*,'''), 2, True),
]

_WIDGET_DECL_PATTERN = re.compile(
    r'''dbutils\.widgets\.(?:text|dropdown|combobox|multiselect)\s*\(\s*(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*,\s*(['"])([^'"]*)\3'''
)


def extract_widget_reads_and_decls(cells: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Scan notebook cells for widget reads and declarations.

    Returns:
      {
        'required': set[str],      # widget names that MUST be provided by caller
                                   # (reads without call-site default and not
                                   # declared with default in-source)
        'declared_defaults': {name: default_value},   # in-source widgets.text(K,D)
        'reads_with_default': set[str],  # reads that HAVE a call-site default
        'dynamic_reads': set[str],       # e.g. widgets.get(var_name) — unresolvable
        'per_cell': list[{cell, missing, declared, dynamic}]  # for diagnostics
      }

    Uses `_active_lines()` to strip `#`-commented lines before matching so
    a commented `# dbutils.widgets.get("test")` is not counted.
    """
    all_reads_no_default = set()   # widget names read WITHOUT a call-site default
    reads_with_default = set()     # widget names read WITH a call-site default
    dynamic_reads = set()          # widgets.get(var) — variable name, unresolvable
    declared_defaults: Dict[str, str] = {}
    per_cell = []

    # Detect dynamic widget access: widgets.get(<non-quoted>)
    _dynamic_pattern = re.compile(
        r'''(?:dbutils\.widgets\.get|oidlUtils\.notebook\.get_parameters\s*\(\s*\)\s*\.get|oidlUtils\.parameters\.getParameter)\s*\(\s*([A-Za-z_][A-Za-z0-9_]*|f['"])'''
    )

    for i, cell in enumerate(cells):
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
        if not src.strip():
            continue
        active = _active_lines(src)  # strip # comments

        cell_missing = []
        cell_declared = []
        cell_dynamic = []

        # Widget declarations first — they resolve later reads in this notebook
        for m in _WIDGET_DECL_PATTERN.finditer(active):
            name = m.group(2)
            default = m.group(4)
            declared_defaults[name] = default
            cell_declared.append(name)

        # Widget reads (2 kinds: no-default → required; has-default → OK)
        for pattern, name_idx, has_default in _WIDGET_READ_PATTERNS:
            for m in pattern.finditer(active):
                name = m.group(name_idx)
                if has_default:
                    reads_with_default.add(name)
                else:
                    all_reads_no_default.add(name)
                    if name not in cell_missing:
                        cell_missing.append(name)

        # Dynamic reads: variable / f-string name
        for m in _dynamic_pattern.finditer(active):
            snippet = m.group(1)
            if snippet.startswith(("'", '"')):
                continue  # was a string literal, already handled above
            dynamic_reads.add(f"<dynamic:{snippet}>")
            cell_dynamic.append(snippet)

        if cell_missing or cell_declared or cell_dynamic:
            per_cell.append({
                "cell": i,
                "missing": cell_missing,
                "declared": cell_declared,
                "dynamic": cell_dynamic,
            })

    # A widget with an in-source declared default is satisfied by that default —
    # it's NOT missing even if the caller doesn't provide it.
    required = all_reads_no_default - set(declared_defaults.keys())

    return {
        "required": required,
        "declared_defaults": declared_defaults,
        "reads_with_default": reads_with_default,
        "dynamic_reads": dynamic_reads,
        "per_cell": per_cell,
    }


def check_widget_availability(
    cells: List[Dict[str, Any]],
    parameters: Dict[str, str],
    task_key: str,
) -> Tuple[List[str], Dict[str, Any]]:
    """Check whether the notebook's required widgets are all provided.

    Returns (missing, report) where:
      missing: list of widget names read by the notebook that are NOT in
               `parameters` and are NOT satisfied by an in-source
               widgets.text(K, D) declaration.
      report:  full dict from extract_widget_reads_and_decls() plus the diff.

    Callers should:
      - if `missing` is empty → proceed with migration normally
      - if `missing` is non-empty → mark task PARTIAL_PARAM_MISSING, skip
        Opus retries. `report` shows the operator exactly which widgets to
        provide via --param and which cells reference them.
    """
    report = extract_widget_reads_and_decls(cells)
    provided = set((parameters or {}).keys())
    # A widget in `parameters` overrides even an in-source declared default,
    # matching Databricks semantics.
    missing = sorted(w for w in report["required"] if w not in provided)
    report["provided_by_caller"] = sorted(provided)
    report["missing"] = missing
    report["task_key"] = task_key
    return missing, report


# ─── Fix 7h (2026-07-25): fail-fast on NameError for undefined symbol ────────
#
# Rationale — Navi AutoFL 2026-07-25 continuation of the Fix 5b incident:
#   Even after Fix 5b catches missing WIDGETS, a notebook can still hit NameError
#   on a symbol that comes from a Python .py module (e.g. `from X import *`),
#   a %run dep whose export was incomplete, or a global set by task-launch
#   metadata we didn't preserve. The AutoFL_App_Raw_Data.ipynb cell 1 has
#     SOURCE_NAME = APP_SOURCE_NAME
#   where APP_SOURCE_NAME comes from HelperFunctions.constants (a .py module).
#   dbx_export exported the .ipynb siblings but not the .py, so the star-import
#   fails silently on the cluster and APP_SOURCE_NAME never enters the kernel.
#   Cell 1 raises NameError, cell N raises the same NameError, and the Opus
#   fix loop cannot invent a value — the correct value is upstream in a file
#   we don't have.
#
#   Without this fix each fix attempt takes 15-20 minutes on a busy /Workspace
#   FUSE mount (Opus explores paths, hits recursive scans, etc.). 5 retries
#   × 20+ tasks = full-day-long hang.
#
# What this does:
#   1. `_parse_name_error_symbol()` — extracts the missing symbol from stderr.
#   2. `_scan_cells_for_defined_symbols()` — AST-scan for top-level names.
#   3. `_resolve_symbol_scope()` — recursive scan of notebook + its %run chain
#      via _notebook_content_cache (best-effort, cache-only; %run children we
#      can't load are recorded under `unresolved_run_targets` for the diag).
#   4. `_check_name_error_can_recover()` — returns None if we should let Opus
#      try (symbol found, or scope has dynamic injection making static
#      guarantees unsafe), else a verdict dict with the missing symbol and a
#      diagnostic naming likely culprits (unresolved star-imports / %run).
#
# Applied at TWO sites, both BEFORE call_fix is invoked:
#   - process_notebook (task-cell fix loop) — abort with PARTIAL_PARAM_MISSING,
#     matching the Fix 5b pattern.
#   - _inline_child_notebook (child-cell fix loop) — return status="error"
#     with kind="PARAMETER_MISSING"; parent's %run handler stops the task.
#
# Safety — when NOT to fail-fast:
#   - Symbol IS present in the scope's `defined` set — Opus's fix might be
#     about a runtime ordering issue (an earlier cell failed to set it),
#     which the fix loop CAN address.
#   - `has_dynamic_injection` is True (`globals()[]=`, `exec()`) — the
#     symbol MIGHT be injected we can't statically see; safer to let Opus
#     try than to false-positive.
#
# NOT a replacement for Fix 7i (dbx_export exports .py siblings) — that's the
# root fix. Fix 7h is the safety net that makes the failure fast and readable.

_NAME_ERROR_RE = re.compile(
    r"""NameError:\s*name\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]\s*is not defined"""
)

# Regex matching a `%run` magic line. Whitespace-lenient at line start; captures
# the target path (with or without surrounding quotes). Stops at whitespace,
# quote, `#`, or newline so trailing `$param` refs and comments don't pollute
# the path.
_RUN_MAGIC_RE = re.compile(
    r'^\s*%run\s+["\']?([^\s"\'#\n]+)',
    re.MULTILINE,
)


def _parse_name_error_symbol(output: str) -> Optional[str]:
    """Extract the missing-symbol name from a cell's stderr.

    Returns None if no NameError is present. When multiple NameErrors are
    stacked (e.g. stderr accumulation across retries), returns the LAST one —
    that's the freshest failure, most relevant to what Opus should fix.

    Only matches quoted `name '<X>'` (Python's standard format). Won't match
    `NameError: X` without quotes (non-standard, unlikely).
    """
    if not output:
        return None
    matches = _NAME_ERROR_RE.findall(output)
    return matches[-1] if matches else None


def _extract_run_targets_from_source(src: str) -> List[str]:
    """List `%run` targets in a code cell source, one entry per line.
    Returns raw path strings as they appear in the notebook (may be relative
    like `../HelperFunctions/HelperFunctions` or absolute like `/Workspace/...`).
    """
    return [m.group(1).strip() for m in _RUN_MAGIC_RE.finditer(src or "")]


def _scan_cells_for_defined_symbols(cell_sources: List[str]) -> Dict[str, Any]:
    """AST-scan a list of code-cell sources; return statically-defined names.

    Names collected:
      * `X = ...`, `X: T = ...`, `X += ...`     (Assign / AnnAssign / AugAssign)
      * `def X(...):`, `async def X(...):`, `class X:`
      * `import X`, `import X as Y`             (adds `X` or `Y`)
      * `from mod import X`, `from mod import X as Y`  (adds `X` or `Y`)
      * `for X in ...:`, `with ... as X:`       (loop / context-manager targets)
      * Tuple / starred targets are recursed.

    Returned dict fields:
      - 'defined': set[str]   — union of all statically defined names.
      - 'star_import_targets': list[str] — modules on the RHS of
                                `from <mod> import *`. Kept for diagnostics
                                (they MAY inject symbols we can't see).
      - 'run_targets': list[str] — raw `%run` target paths seen in the cells.
      - 'has_dynamic_injection': bool — True if `globals()[...]` write or
                                `exec(...)` appears. Signals unsafe fail-fast.

    `%pip`, `%run`, `!`-shell, and other magic lines are stripped before
    ast.parse so they don't cause a whole-cell SyntaxError. A cell that STILL
    can't parse (mixed-language, unusual constructs) is silently skipped — its
    symbols simply won't be in the scan; caller must handle the uncertainty.
    """
    defined: Set[str] = set()
    star_import_targets: List[str] = []
    run_targets: List[str] = []
    has_dynamic_injection = False

    def _collect_names(target):
        if isinstance(target, ast.Name):
            defined.add(target.id)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for elt in target.elts:
                _collect_names(elt)
        elif isinstance(target, ast.Starred):
            _collect_names(target.value)

    for src in cell_sources:
        # Collect %run targets (magic — invisible to ast) and dynamic-injection
        # markers on the raw source BEFORE magic-stripping.
        run_targets.extend(_extract_run_targets_from_source(src))
        if "globals()[" in src or re.search(r'\bexec\s*\(', src):
            has_dynamic_injection = True

        # Strip magic-only lines so ast.parse can process the rest of the cell.
        # We keep everything ELSE, including lines with inline `#` comments —
        # ast handles those natively.
        clean_lines = []
        for ln in src.splitlines():
            s = ln.lstrip()
            if s.startswith(("%", "!")):
                continue
            clean_lines.append(ln)
        stripped = "\n".join(clean_lines)
        if not stripped.strip():
            continue
        try:
            tree = ast.parse(stripped)
        except SyntaxError:
            # Mixed-language cell (e.g. Scala without a %scala magic), or a
            # partial cell we can't parse. Skip silently — caller will treat
            # any resulting NameError as potentially recoverable via Opus.
            continue

        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defined.add(node.name)
            elif isinstance(node, ast.Assign):
                for t in node.targets:
                    _collect_names(t)
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                defined.add(node.target.id)
            elif isinstance(node, ast.AugAssign) and isinstance(node.target, ast.Name):
                defined.add(node.target.id)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    # `import X.Y.Z` binds `X` in the local namespace; `import
                    # X.Y.Z as W` binds `W`. Match Python semantics.
                    defined.add(alias.asname or alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name == "*":
                        star_import_targets.append(node.module or "")
                    else:
                        defined.add(alias.asname or alias.name)
            elif isinstance(node, ast.For):
                _collect_names(node.target)
            elif isinstance(node, ast.With):
                for item in node.items:
                    if item.optional_vars is not None:
                        _collect_names(item.optional_vars)

    return {
        "defined": defined,
        "star_import_targets": star_import_targets,
        "run_targets": run_targets,
        "has_dynamic_injection": has_dynamic_injection,
    }


def _cell_sources_for_scan(cells) -> List[str]:
    """Normalise cell input for `_scan_cells_for_defined_symbols`.

    Accepts BOTH forms found in this file:
      - list[dict]  — raw notebook cells with `cell_type` and `source`
                      (as produced by json.loads of a .ipynb file).
      - list[str]   — already-flattened code-cell sources
                      (as used inside `_inline_child_notebook`).

    Returns list[str] of non-empty code-cell sources.
    """
    out: List[str] = []
    for c in cells or []:
        if isinstance(c, dict):
            if c.get("cell_type") != "code":
                continue
            src = c.get("source", "")
            if isinstance(src, list):
                src = "".join(src)
            src = src or ""
        else:
            src = str(c) if c is not None else ""
        if src.strip():
            out.append(src)
    return out


def _resolve_symbol_scope(
    notebook_path: str,
    cells,
    max_depth: int = 6,
) -> Dict[str, Any]:
    """Build a UNION symbol scope across notebook + its %run-transitive chain.

    Reads child notebooks from `_notebook_content_cache` only (no cluster /
    filesystem access — this runs synchronously inside the fix loop and must
    be cheap). A %run target that isn't cached is added to
    `unresolved_run_targets` and its symbols aren't included in the union.

    Returns dict with:
      - 'defined': set[str] — union of statically-defined names across the
                              whole chain.
      - 'star_import_targets': list[str] — union of `from X import *` targets.
      - 'run_targets': list[str] — union of raw `%run` paths seen (before
                                   resolution).
      - 'unresolved_run_targets': list[str] — %run paths we couldn't load
                                              from cache; their symbols aren't
                                              in `defined`. Used for the
                                              fail-fast diagnostic message.
      - 'has_dynamic_injection': bool — True if any notebook in the chain has
                                        `globals()[]=` / `exec()`.
      - 'visited_paths': list[str] — paths successfully scanned (for diag).
    """
    seen_paths: Set[str] = set()
    union_defined: Set[str] = set()
    star_targets: List[str] = []
    all_run_targets: List[str] = []
    unresolved: List[str] = []
    visited: List[str] = []
    dyn = False

    def _visit(path: str, path_cells, depth: int):
        nonlocal dyn
        if depth > max_depth:
            unresolved.append(f"{path or '<root>'} (depth limit)")
            return
        norm = path or "<root>"
        if norm in seen_paths:
            return
        seen_paths.add(norm)
        visited.append(norm)

        sources = _cell_sources_for_scan(path_cells)
        scan = _scan_cells_for_defined_symbols(sources)
        union_defined.update(scan["defined"])
        star_targets.extend(scan["star_import_targets"])
        all_run_targets.extend(scan["run_targets"])
        if scan["has_dynamic_injection"]:
            dyn = True

        # Recurse into %run children via _notebook_content_cache only.
        parent_dir = ""
        if path and "/" in path:
            parent_dir = path.rsplit("/", 1)[0]

        for raw in scan["run_targets"]:
            target = raw
            if not target.endswith(".ipynb"):
                target += ".ipynb"
            # Candidate paths to look up in the cache — mirror the resolution
            # used at execute time (%run supports both absolute and relative).
            candidates: List[str] = [target]
            # Fix 7s: DBX bare-abs prefixes (Users/, Repos/, Shared/) are
            # absolute; add `/Workspace/<raw>` as an additional candidate so
            # scope-scan finds notebooks referenced with the bare form.
            # PR-34, 2026-07-27: bare `Workspace/…` is NOT in _DBX_ABS_PREFIXES.
            if not target.startswith("/") and any(
                    target.startswith(p) for p in _DBX_ABS_PREFIXES):
                candidates.append("/Workspace/" + target)
            if not target.startswith("/") and parent_dir:
                joined = f"{parent_dir}/{target}"
                candidates.append(joined)
                # Normalise `../` sequences so the cache-key match matches
                # the way `_inline_child_notebook` stored the entry.
                candidates.append(os.path.normpath(joined).replace("\\", "/"))

            child_cells = None
            resolved_path = None
            for cand in candidates:
                content = _notebook_content_cache.get(cand)
                if content:
                    try:
                        nb = json.loads(content)
                        child_cells = nb.get("cells", [])
                        resolved_path = cand
                        break
                    except Exception:
                        # Corrupt cache entry — treat as unresolved and move on.
                        continue

            if child_cells is not None:
                _visit(resolved_path, child_cells, depth + 1)
            else:
                unresolved.append(raw)

    _visit(notebook_path, cells, 0)

    return {
        "defined": union_defined,
        "star_import_targets": star_targets,
        "run_targets": all_run_targets,
        "unresolved_run_targets": unresolved,
        "has_dynamic_injection": dyn,
        "visited_paths": visited,
    }


async def _resolve_pyspark_import(symbol: str, session) -> Optional[str]:
    """Reactive self-heal for a Databricks-implicit pyspark symbol.

    Databricks notebooks routinely use bare `get_json_object(...)`, `col(...)`,
    `explode(...)`, `FloatType()`, `StructType()`, … without importing them. On
    AIDP those raise NameError, and the PARAMETER_MISSING gate would then treat
    the symbol as an unresolvable upstream-dep symbol and SKIP the fix loop,
    halting the task. When that happens, this checks — on the LIVE kernel, so it
    always matches the cluster's pyspark version — whether `symbol` is a real
    export of pyspark.sql.functions or pyspark.sql.types. If so, it returns the
    specific import line to inject into (and persist in) the failing cell, so the
    saved notebook runs standalone. Returns None otherwise (→ genuine
    PARAMETER_MISSING halt, unchanged).

    SAFETY: only ever consulted for a cell that ALREADY NameErrored, so it cannot
    affect a passing cell. Python builtins are explicitly excluded (`hasattr(
    builtins, sym)` → None), so sum/max/min/abs/round/filter are never injected
    and no builtin shadowing can occur (they also never NameError, so this is
    belt-and-suspenders). Only a single specific symbol is imported — never a
    star-import — so nothing else in the cell's namespace changes.
    """
    if not symbol or not symbol.isidentifier():
        return None
    probe = (
        "import json as _json, builtins as _bi\n"
        f"_sym = {symbol!r}\n"
        "_mod = None\n"
        "if not hasattr(_bi, _sym):\n"
        "    try:\n"
        "        import pyspark.sql.functions as _F\n"
        "        if hasattr(_F, _sym): _mod = 'pyspark.sql.functions'\n"
        "    except Exception: pass\n"
        "    if _mod is None:\n"
        "        try:\n"
        "            import pyspark.sql.types as _T\n"
        "            if hasattr(_T, _sym): _mod = 'pyspark.sql.types'\n"
        "        except Exception: pass\n"
        "print('PYSPARK_IMPORT_MOD=' + _json.dumps(_mod))\n"
    )
    try:
        result = await session.execute(probe, timeout=30)
        raw = format_outputs(result.get("outputs", [])) or ""
    except Exception:
        return None
    m = re.search(r'PYSPARK_IMPORT_MOD=("pyspark\.sql\.(?:functions|types)"|null)', raw)
    if not m or m.group(1) == "null":
        return None
    mod = m.group(1).strip('"')
    return (
        f"from {mod} import {symbol}"
        f"  # Oracle tool modification: Databricks-implicit pyspark symbol used "
        f"bare; import added so the migrated notebook runs standalone on AIDP"
    )


def _check_name_error_can_recover(
    output: str,
    scope: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Decide whether to fail-fast on a NameError based on scope evidence.

    Args:
      output: cell stderr / execution output text.
      scope:  result of `_resolve_symbol_scope()`.

    Returns:
      - None → not a NameError, or symbol IS in scope, or scope has dynamic
              injection. Caller should proceed with the Opus fix loop.
      - {'kind': 'PARAMETER_MISSING', 'symbol': 'X', 'diagnostic': '<msg>'}
              → symbol truly missing. Caller should ABORT the fix loop, log
              the diagnostic, and mark task/child as PARAMETER_MISSING.
    """
    sym = _parse_name_error_symbol(output)
    if not sym:
        return None
    if sym in scope.get("defined", set()):
        # Symbol exists statically. The runtime NameError implies an earlier
        # cell failed to actually EXECUTE the assignment (recovery is possible
        # via the fix loop on the upstream cell). Don't fail-fast here.
        return None
    if scope.get("has_dynamic_injection"):
        # `globals()[...] = X` / `exec("X = ...")` — symbol COULD be injected
        # in a way static scan can't see. Don't false-positive; let Opus try.
        return None

    star = scope.get("star_import_targets") or []
    unres = scope.get("unresolved_run_targets") or []
    # Build a diagnostic naming likely culprits so the operator can act.
    parts = [
        f"'{sym}' referenced but never defined in the notebook, its %run "
        f"deps, or any resolvable import"
    ]
    if star:
        parts.append(
            f"star-imports that could theoretically provide it "
            f"(check whether the target module was exported): {star[:5]}"
        )
    if unres:
        parts.append(
            f"unresolved %run targets (not in notebook cache, symbols not "
            f"scanned): {unres[:5]}"
        )
    return {
        "kind": "PARAMETER_MISSING",
        "symbol": sym,
        "diagnostic": ". ".join(parts) + ".",
    }


def extract_notebook_run_cohort_map(nb_dict: Dict[str, Any]) -> Dict[str, str]:
    """Parse a notebook AST for list-comp cohort → child_path mappings.

    Returns {child_path (raw ./form as it appears in source): cohort_var_name}.
    Non-list-comp cohort→child patterns (e.g., a literal `notebook.run("./x", …)`
    in a simple for-loop) are already handled by the strict scanner in
    scan_for_run_deps and don't need cohort variables. This parser addresses
    ONLY the dynamic-dispatch case where var-based paths flow through tuples
    in list comprehensions.
    """
    import ast as _ast
    mapping: Dict[str, str] = {}
    for _cell in nb_dict.get("cells", []):
        if _cell.get("cell_type") != "code":
            continue
        _src = "".join(_cell.get("source", []))
        try:
            _tree = _ast.parse(_src)
        except SyntaxError:
            continue
        for _node in _ast.walk(_tree):
            if not isinstance(_node, _ast.ListComp):
                continue
            if not _node.generators:
                continue
            _gen = _node.generators[0]
            if not isinstance(_gen.iter, _ast.Name):
                continue
            _cohort = _gen.iter.id
            for _sub in _ast.walk(_node.elt):
                if not (isinstance(_sub, _ast.Constant)
                        and isinstance(_sub.value, str)):
                    continue
                _v = _sub.value.strip()
                if len(_v) <= 3:
                    continue
                if not _v.startswith(("./", "../", "/GIT/", "/Workspace/GIT/")):
                    continue
                if "://" in _v or _v.endswith("/"):
                    continue
                _vl = _v.lower()
                if any(_vl.endswith(_e) for _e in (".py", ".jar", ".whl",
                        ".csv", ".json", ".pkl", ".parquet", ".txt",
                        ".yaml", ".yml", ".sh", ".sql", ".zip")):
                    continue
                mapping[_v] = _cohort
    return mapping
# ─── END: notebook.run cohort-mapping parser ────────────────────────────────


# ─── BEGIN: kernel introspection helper (2026-07-21) ────────────────────────
# Given a live session that has master's variable-setup cells executed (so
# cohort_var_names are populated), extract the first value from each cohort.
# Returns {cohort_var_name: first_value_or_None}.
async def extract_cohort_samples(session,
                                  cohort_var_names: List[str],
                                  log_fn=None) -> Dict[str, Any]:
    """Read the first value of each named variable from the kernel.

    cohort_var_names: list of variable names to introspect. Values are
    JSON-serialized with default=str to survive non-str types. Missing /
    uniterable / empty vars → None (best-effort; never raises).
    """
    if not cohort_var_names:
        return {}
    _log = log_fn or tprint
    _lines = ["import json as _json_ex", "_result = {}"]
    for _name in cohort_var_names:
        _lines.append(f"try:")
        _lines.append(f"    _v = {_name}")
        _lines.append(f"    if _v is None:")
        _lines.append(f"        _result[{_name!r}] = None")
        _lines.append(f"    else:")
        _lines.append(f"        _iter = iter(_v)")
        _lines.append(f"        _first = next(_iter, None)")
        _lines.append(f"        _result[{_name!r}] = _first")
        _lines.append(f"except NameError:")
        _lines.append(f"    _result[{_name!r}] = None")
        _lines.append(f"except (TypeError, StopIteration):")
        _lines.append(f"    _result[{_name!r}] = None")
    _lines.append("print(_json_ex.dumps(_result, default=str))")
    _code = "\n".join(_lines) + "\n"
    try:
        _result_raw = await session.execute(_code, timeout=30)
    except Exception as _e:
        _log(f"[cohort-introspect] session.execute failed: {_e!r}")
        return {n: None for n in cohort_var_names}
    _out = format_outputs(_result_raw.get("outputs", []))
    from context_tools import _unwrap_aidp_text
    _out = _unwrap_aidp_text(_out).strip()
    _json_line = ""
    for _ln in _out.splitlines()[::-1]:
        _ln = _ln.strip()
        if _ln.startswith("{") and _ln.endswith("}"):
            _json_line = _ln
            break
    if not _json_line:
        _log(f"[cohort-introspect] no JSON dict in output: {_out[:200]!r}")
        return {n: None for n in cohort_var_names}
    try:
        _parsed = json.loads(_json_line)
    except json.JSONDecodeError as _je:
        _log(f"[cohort-introspect] JSON parse failed: {_je} raw={_json_line[:200]!r}")
        return {n: None for n in cohort_var_names}
    return {n: _parsed.get(n) for n in cohort_var_names}
# ─── END: kernel introspection helper ───────────────────────────────────────


def normalize_nb_path(path: str) -> str:
    """Normalize a notebook path to workspace-relative form.
    Strips /Workspace/ prefix only — preserves the rest of the path as-is
    (Users/..., Repos/..., Git/..., or whatever subtree the customer uses).
    Replaces spaces with underscores for the *normalized* (key) form;
    actual file lookups via download_notebook() try both space and underscore
    variants, so the source filename can have either."""
    path = path.rstrip("/")
    if path.endswith("/.ipynb"):
        path = path[:-len("/.ipynb")] + ".ipynb"
    if path.startswith("/Workspace/"):
        path = path[len("/Workspace/"):]
    if path.startswith("/"):
        path = path[1:]
    # Normalized (canonical) form uses underscores. Lookups handle both.
    path = path.replace(" ", "_")
    # When migrating an exported job, collapse the export base so the migrated
    # tree mirrors the original user tree (Users/...) — and so a notebook
    # referenced as raw OR export-rooted normalizes to the SAME key (one cache
    # entry, one output location). No-op when EXPORT_BASE is unset.
    if EXPORT_BASE:
        eb = EXPORT_BASE.strip("/").replace(" ", "_")
        if eb and path.startswith(eb + "/"):
            path = path[len(eb) + 1:]
    return path


def registry_key(path: str) -> str:
    """Canonical registry-key form: FULL /Workspace/<full>/path.ipynb path.

    Unlike normalize_nb_path() which strips JOB_ROOT (producing different
    keys for the same notebook across jobs with different roots), this
    function preserves the full workspace path so every registry entry
    has one canonical, unambiguous key.

    Handles inputs in various shapes:
      - "/Workspace/Users/<email>/foo.ipynb"  → kept as-is
      - "Users/<email>/foo.ipynb"             → "/Workspace/Users/<email>/foo.ipynb"
      - "/Users/<email>/foo.ipynb"            → "/Workspace/Users/<email>/foo.ipynb"
      - JOB_ROOT-relative (e.g. ".bundle/x.ipynb") → re-prepended with
        "/Workspace/" + JOB_ROOT if JOB_ROOT is set; bare "/Workspace/x" otherwise.

    Spaces are normalised to underscores (AIDP convention — paths on the
    cluster use underscores even when the source filename has spaces).
    """
    if not path:
        return path
    p = path.strip().replace(" ", "_")
    # Collapse an export-base ref to its raw workspace form so a notebook
    # referenced as raw OR export-rooted shares one registry key. No-op when
    # EXPORT_BASE is unset.
    if EXPORT_BASE:
        eb = "/Workspace/" + EXPORT_BASE.strip("/").replace(" ", "_") + "/"
        if p.startswith(eb):
            p = "/Workspace/" + p[len(eb):]
    if p.startswith("/Workspace/"):
        return p
    # Strip leading slash so we can compose cleanly
    p = p.lstrip("/")
    # Workspace-relative path (e.g. "Users/alice@x.com/foo.ipynb") — just
    # add the /Workspace/ prefix
    if p.startswith("Users/"):
        return "/Workspace/" + p
    # Otherwise it might be JOB_ROOT-relative — re-attach JOB_ROOT if set
    # and the path doesn't already include it
    if JOB_ROOT:
        root = JOB_ROOT.strip("/").replace(" ", "_")
        if root and not p.startswith(root + "/") and p != root:
            return "/Workspace/" + root + "/" + p
    return "/Workspace/" + p


async def ensure_migrated(
    notebook_path: str,
    session: AIDPSession,
    depth: int = 0,
    job_name: str = "_deps",
) -> Optional[str]:
    """Recursively ensure a notebook and all its %run deps are migrated.
    Returns the migrated path, or None if migration failed.

    Flow:
    1. Check if already migrated (cache) → return cached path
    2. Download the notebook
    3. Scan for %run dependencies
    4. Recursively ensure_migrated for each dep (depth-first)
    5. Migrate this notebook (replacing %run paths with migrated paths)
    6. Test on cluster
    7. Save migrated version to MIGRATED_BASE
    8. Cache the result
    """
    normalized = normalize_nb_path(notebook_path)
    if not normalized.endswith(".ipynb"):
        normalized += ".ipynb"
    indent = "  " * depth

    # download_path: strip /Workspace/ only, keep JOB_ROOT (API needs full workspace-relative path)
    download_path = notebook_path.lstrip("/")
    if download_path.startswith("Workspace/"):
        download_path = download_path[len("Workspace/"):]
    if not download_path.endswith(".ipynb"):
        download_path += ".ipynb"
    # When migrating an exported job, ALWAYS source from under the export base —
    # never from the raw /Workspace/Users original a notebook may reference. The
    # exported copy is the migration's source of truth (and `normalized` has the
    # base already stripped). No-op when EXPORT_BASE is unset.
    if EXPORT_BASE:
        download_path = EXPORT_BASE.strip("/") + "/" + normalized

    # The migrated path is where the notebook will be saved
    migrated_path = f"{MIGRATED_BASE}/{normalized}"

    # Check cache
    if normalized in _migration_cache:
        tprint(f"{indent}[dep] Already migrated: {normalized}")
        return _migration_cache[normalized]

    # Check migration registry — only when skipping already-migrated.
    # With --no-skip-migrated we FORCE re-migration, so ignore prior results
    # (the in-memory _migration_cache above still dedups within this run).
    #
    # ONLY accept in-job hits (path under THIS job's MIGRATED_BASE). Cross-job
    # hits (a copy under another job's tree) are rejected: reusing them
    # (a) leaks a peer job's namespace into this job's %run cells, and
    # (b) is fragile because AIDP's FUSE mount serves cold cross-tree lookups
    # unreliably — a "VALID" answer from _load_all_registries can still turn
    # into `os.path.exists() -> False` at inline-time, causing CHILD FAILED.
    # Falling through migrates a fresh copy under this job's namespace.
    if SKIP_MIGRATED:
        registry_hit = await registry_lookup(session, notebook_path)
        if registry_hit and registry_hit.startswith(MIGRATED_BASE.rstrip("/") + "/"):
            tprint(f"{indent}[dep] Found in migration registry (in-job): {normalized} -> {registry_hit}")
            _migration_cache[normalized] = registry_hit
            return registry_hit
        elif registry_hit:
            tprint(f"{indent}[dep] Cross-job registry hit ignored ({registry_hit}) — will migrate fresh under {MIGRATED_BASE}")

    # Check if already migrated on workspace (brief lock for cluster I/O only)
    check_path = migrated_path
    try:
        # Brief lock: just the exists check on cluster
        check_result = await session.execute(f"""
import os, json
p = '{check_path}'
if os.path.exists(p):
    try:
        with open(p) as _f:
            nb = json.load(_f)
        if nb.get('cells') and len(nb['cells']) > 0:
            print('VALID')
        else:
            print('EMPTY')
    except:
        print('CORRUPT')
else:
    print('MISSING')
""", timeout=15)
        check_output = format_outputs(check_result.get("outputs", []))
        if "VALID" in check_output and SKIP_MIGRATED:
            tprint(f"{indent}[dep] Found existing migration: {check_path}")
            _migration_cache[normalized] = check_path
            return check_path
        elif "CORRUPT" in check_output or "EMPTY" in check_output:
            tprint(f"{indent}[dep] Found CORRUPT migration, will re-migrate: {check_path}")
            # Own try: a failed remove (perm / FUSE) must be surfaced, otherwise
            # the stale file persists and the next iteration loops on it.
            try:
                await session.execute(f"import os; os.remove('{check_path}')", timeout=10)
            except Exception as _rm_e:
                tprint(f"{indent}[dep] WARNING: could not remove corrupt migration "
                       f"{check_path}: {_rm_e!r} — may re-loop until cleared manually")
    except Exception as _chk_e:
        # Narrowed from a bare `except: pass` — log instead of swallowing.
        tprint(f"{indent}[dep] WARNING: existence/corruption check failed for "
               f"{check_path}: {_chk_e!r}")
    # Lock released here - Opus API calls below run WITHOUT holding the lock

    tprint(f"{indent}[dep] Migrating dependency: {normalized}")

    # Download (no lock needed - uses AIDP REST API, not cluster session)
    # Use download_path (full workspace-relative) not normalized (JOB_ROOT stripped)
    # Retry on transient failures (Bad Gateway, network blips) before giving up.
    content = None
    for _attempt in range(3):
        content = download_notebook(download_path)
        if content:
            break
        if _attempt < 2:
            tprint(f"{indent}[dep] download retry {_attempt + 1}/3 for {normalized}")
            time.sleep(2 * (_attempt + 1))
    if not content:
        tprint(f"{indent}[dep] CANNOT DOWNLOAD: {normalized} (tried: {download_path})")
        # Do NOT cache None — caching a failure here permanently blocks retries
        # by the backfill pass and by sibling tasks that reference the same dep.
        # Transient failures (Bad Gateway, throttling) must be retryable.
        return None

    # Scan for sub-dependencies
    sub_deps = scan_for_run_deps(content)
    # Resolve relative paths against this notebook's directory
    nb_dir = os.path.dirname(notebook_path) or os.path.dirname(normalized)
    resolved_sub_deps = []
    for dep_path, dep_params in sub_deps:
        # Fix 7s: DBX bare-abs prefixes are absolute, not relative.
        if not dep_path.startswith("/") and any(
                dep_path.startswith(p) for p in _DBX_ABS_PREFIXES):
            dep_path = "/Workspace/" + dep_path
        if not dep_path.startswith("/"):
            dep_path = os.path.normpath(os.path.join(nb_dir, dep_path))
        # Manifest override: when naive resolution produces a path the manifest
        # didn't validate for this parent, swap it for the manifest's basename
        # match (if unique). No-op when the manifest is empty or the path is
        # already a known child of this parent.
        dep_path = _resolve_relative_dep(notebook_path, dep_path)
        resolved_sub_deps.append((dep_path, dep_params))
    if resolved_sub_deps:
        tprint(f"{indent}[dep] {normalized} has {len(resolved_sub_deps)} sub-deps: {[d[0] for d in resolved_sub_deps]}")

    # Deduplicate sub-deps
    seen = set()
    unique_sub_deps = []
    for dep_path, dep_params in resolved_sub_deps:
        if dep_path not in seen:
            seen.add(dep_path)
            unique_sub_deps.append((dep_path, dep_params))

    # Migrate sub-deps (parallel for code-only)
    dep_path_map = {}
    # Historically a module-level Semaphore(5) wrapped _migrate_one_dep to bound
    # concurrent Opus dep migrations. That was WRONG for a recursive walk: the
    # permit was held for the ENTIRE recursive descent, so when the outer level
    # took N permits and recursed, grandchildren blocked forever waiting for a
    # permit the ancestors were holding while THEY waited for the same
    # grandchildren. Deadlock at fanout >= sem_size at any level (5 concurrent
    # parents each recursing into 1+ children with only 5 permits total).
    #
    # Fix: don't hold ANY semaphore across recursion here. Opus API bursts are
    # naturally bounded by:
    #   - the Anthropic 429-retry loop in agent_migrate.call_opus_with_tools
    #   - ClusterSession's asyncio.Lock serializing WS execute() calls
    #   - realistic dep-tree shapes (Sigmoid: level-0 fanout 2-3, depth <= 2)
    # A proper Opus-call-site semaphore (bounding across the whole tree, not
    # just this level) is tracked as a follow-up.
    async def _migrate_one_dep(dep_path, dep_params):
        dep_normalized = normalize_nb_path(dep_path)
        return dep_path, dep_normalized, await ensure_migrated(
            dep_path, session, depth + 1, job_name)

    if len(unique_sub_deps) > 1:  # Parallel safe: callers use singleton, not session refs. Threshold >1 so any multi-dep notebook parallelizes.
        # Parallel: first batch-check which deps already exist (one cluster call),
        # then run Opus migrations in parallel for the ones that need it.
        tprint(f"{indent}[dep] Batch-checking {len(unique_sub_deps)} sub-deps...")

        # Single cluster call to check all paths at once
        paths_to_check = []
        for dp, _ in unique_sub_deps:
            n = normalize_nb_path(dp)
            if not n.endswith(".ipynb"):
                n += ".ipynb"
            paths_to_check.append((dp, n, f"{MIGRATED_BASE}/{n}"))

        check_code = "import os, json\nresults = {}\n"
        for _, _, check_path in paths_to_check:
            safe = check_path.replace("'", "\\'")
            check_code += f"try:\n  p = '{safe}'\n  if os.path.exists(p):\n    nb=json.load(open(p));results[p]='VALID' if nb.get('cells') else 'EMPTY'\n  else:\n    results[p]='MISSING'\nexcept:\n  results[p]='CORRUPT'\n"
        check_code += "print(json.dumps(results))"

        try:
            from context_tools import _unwrap_aidp_text
            # Use run_stateless (pool session) — avoids lock contention with health ping
            # and is more reliable at startup than the main session.
            check_result = await session.run_stateless(check_code, timeout=60)
            raw = format_outputs(check_result.get("outputs", []))
            check_output = _unwrap_aidp_text(raw)
            # If unwrap returned the AIDP JSON wrapper itself, extract first chunk value
            if check_output.startswith('[{"type"'):
                outputs = check_result.get("outputs", [])
                if outputs:
                    check_output = _unwrap_aidp_text(outputs[0].get("text", ""))
            exists_map = json.loads(check_output)
        except Exception as _bce:
            tprint(f"{indent}[dep] Batch-check failed: {_bce!r}")
            exists_map = {}

        # Split into already-done and need-migration.
        # Only treat existing-on-disk files as "already done" when SKIP_MIGRATED
        # is True. Otherwise --no-skip-migrated silently reuses stale outputs
        # from prior runs (root cause of the v15/v16/v17 stuck-all_utils bug —
        # a stale all_utils.ipynb from a v14-era run had the buggy `%run
        # Users/...` path baked into cell 30 and got reused instead of
        # being re-migrated with Fix 7s applied).
        needs_migration = []
        for dp, dp_norm, check_path in paths_to_check:
            status = exists_map.get(check_path, "MISSING")
            if status == "VALID" and SKIP_MIGRATED:
                _migration_cache[dp_norm] = check_path
                dep_path_map[dp] = check_path
                dep_path_map[dp_norm] = check_path
            else:
                needs_migration.append((dp, None))

        skipped = len(unique_sub_deps) - len(needs_migration)
        tprint(f"{indent}[dep] {skipped} already exist, {len(needs_migration)} need migration "
               f"(parallel, unbounded — Opus bursts throttled by 429 retry)...")

        # Run Opus dep-migrations concurrently. Each dep is idempotent (writes
        # to a unique output path); shared-state writes are keyed by unique
        # normalized path so no race on _migration_cache / dep_path_map.
        # Exceptions per dep are caught locally so one flaky dep does not
        # cancel siblings (asyncio.gather without return_exceptions=True
        # would otherwise propagate the first exception and cancel the rest).
        async def _run_one_dep(dp, dpar):
            try:
                return await _migrate_one_dep(dp, dpar)
            except Exception as e:
                tprint(f"{indent}[dep] Dep migration failed for {dp}: {e}")
                return None

        results = await asyncio.gather(
            *[_run_one_dep(dp, dpar) for dp, dpar in needs_migration]
        )

        for _r in results:
            if _r is None:
                continue
            dep_path, dep_normalized, migrated_dep = _r
            if migrated_dep:
                dep_path_map[dep_path] = migrated_dep
                dep_path_map[dep_normalized] = migrated_dep
                if dep_path.endswith(".ipynb"):
                    dep_path_map[dep_path[:-6]] = migrated_dep
                if not dep_path.startswith("/Workspace/"):
                    dep_path_map[f"/Workspace/{dep_normalized}"] = migrated_dep
    else:
        # Serial for deeper levels or single deps
        for dep_path, dep_params in unique_sub_deps:
            dep_normalized = normalize_nb_path(dep_path)
            migrated_dep = await ensure_migrated(
                dep_path, session, depth + 1, job_name)
            if migrated_dep:
                dep_path_map[dep_path] = migrated_dep
                dep_path_map[dep_normalized] = migrated_dep
                if dep_path.endswith(".ipynb"):
                    dep_path_map[dep_path[:-6]] = migrated_dep
                if not dep_path.startswith("/Workspace/"):
                    dep_path_map[f"/Workspace/{dep_normalized}"] = migrated_dep

    # Now migrate this notebook - deps are code-only (no execution)
    # They'll be executed in the parent's namespace via oidlUtils.notebook.run()
    # Pass download_path (full workspace-relative) so process_notebook can
    # download via the AIDP API.  normalized has JOB_ROOT stripped which the
    # downloadFileMeta endpoint doesn't recognise.
    result = await process_notebook(
        download_path, session, job_name, f"dep_{os.path.basename(normalized)}",
        parameters={}, run_all=False, session_pool=None,
        dep_path_map=dep_path_map,
    )

    if result.get("status") in ("PASS", "PARTIAL", "CONVERTED_NOT_VALIDATED"):
        _migration_cache[normalized] = migrated_path
        await registry_update(session, notebook_path, migrated_path, job_name, result["status"])
        tprint(f"{indent}[dep] Registry updated: {registry_key(notebook_path)}")
        tprint(f"{indent}[dep] Migrated OK (code-only): {normalized} -> {migrated_path}")
        return migrated_path
    else:
        tprint(f"{indent}[dep] MIGRATION FAILED: {normalized}")
        # Don't cache None — backfill pass / sibling tasks should be allowed
        # to retry. Re-running ensure_migrated() is idempotent.
        return None


async def backfill_missing_deps(
    session: AIDPSession,
    job_name: str,
    max_iterations: int = 4,
) -> dict:
    """Scan all migrated notebooks under MIGRATED_BASE for %run / notebook.run
    references that point at paths which are NOT yet migrated, then migrate
    them. Repeats until a fixed point (no new missing deps) or max_iterations.

    Catches transitive cross-user deps that ``ensure_migrated()`` may have
    skipped because of:
      - earlier transient download failures (Bad Gateway, throttling)
      - deps introduced only after a parent was rewritten by Opus
      - manifest run_deps that did not enumerate the full transitive tree

    Returns: {"scanned": int, "missing": int, "migrated": int, "failed": list}
    """
    from context_tools import _unwrap_aidp_text

    tprint(f"\n[backfill] Scanning migrated notebooks for unmigrated %run targets...")

    stats = {"scanned": 0, "missing": 0, "migrated": 0, "failed": []}
    seen_attempted: set = set()

    for iteration in range(max_iterations):
        # 1) List every migrated notebook in MIGRATED_BASE
        list_code = (
            "import os, json\n"
            f"_root = '{MIGRATED_BASE}'\n"
            "_out = []\n"
            "for dp, _, fns in os.walk(_root):\n"
            "  for fn in fns:\n"
            "    if fn.endswith('.ipynb'):\n"
            "      _out.append(os.path.join(dp, fn))\n"
            "print(json.dumps(_out))"
        )
        try:
            list_result = await session.run_stateless(list_code, timeout=60)
            raw = format_outputs(list_result.get("outputs", []))
            list_output = _unwrap_aidp_text(raw)
            if list_output.startswith('[{"type"'):
                outs = list_result.get("outputs", [])
                if outs:
                    list_output = _unwrap_aidp_text(outs[0].get("text", ""))
            # AIDP sometimes DUPLICATES cell stdout ("[...]\n[...]"), so a plain
            # json.loads() raises "Extra data: line 2 column 1". Use raw_decode to
            # take the first complete JSON value and ignore any duplicated trailer.
            list_output = list_output.strip()
            try:
                migrated_files = json.loads(list_output)
            except json.JSONDecodeError:
                migrated_files, _idx = json.JSONDecoder().raw_decode(list_output)
        except Exception as e:
            tprint(f"[backfill] list failed: {e!r} — aborting backfill")
            return stats

        if not migrated_files:
            tprint(f"[backfill] No migrated notebooks under {MIGRATED_BASE}")
            return stats

        stats["scanned"] = len(migrated_files)

        # 2) For each migrated notebook, read it on-cluster and scan for %run targets
        # Use the same cluster (cheap, avoids re-downloading).
        scan_code = (
            "import os, json, re\n"
            "_files = " + json.dumps(migrated_files) + "\n"
            "_run_re = re.compile(r'%run\\s+([^\\n]+)')\n"
            "_nb_re  = re.compile(r'(?:dbutils|oidlUtils)\\.notebook\\.run\\s*\\(\\s*[\"\\']([^\"\\']+)[\"\\']')\n"
            "_results = []\n"
            "for _p in _files:\n"
            "  try:\n"
            "    with open(_p) as _f:\n"
            "      _nb = json.load(_f)\n"
            "  except Exception:\n"
            "    continue\n"
            "  for _c in _nb.get('cells', []):\n"
            "    if _c.get('cell_type') != 'code':\n"
            "      continue\n"
            "    _src = ''.join(_c.get('source', []))\n"
            "    _src = '\\n'.join(_l for _l in _src.splitlines() if _l.strip() and not _l.strip().startswith(('#', '//', '--')))\n"
            "    for _m in _run_re.finditer(_src):\n"
            "      _line = _m.group(1).strip()\n"
            "      if _line.startswith('\"') or _line.startswith(\"'\"):\n"
            "        _q = _line[0]; _e = _line.find(_q, 1)\n"
            "        _t = _line[1:_e] if _e > 0 else _line[1:].rstrip(_q)\n"
            "      else:\n"
            "        _t = _line.split()[0] if _line.split() else ''\n"
            "      _t = re.sub(r'\\$\\w+', '', _t).strip()\n"
            "      if _t:\n"
            "        _results.append((_p, _t))\n"
            "    for _m in _nb_re.finditer(_src):\n"
            "      _results.append((_p, _m.group(1)))\n"
            "print(json.dumps(_results))"
        )
        try:
            scan_result = await session.run_stateless(scan_code, timeout=120)
            raw = format_outputs(scan_result.get("outputs", []))
            scan_output = _unwrap_aidp_text(raw)
            if scan_output.startswith('[{"type"'):
                outs = scan_result.get("outputs", [])
                if outs:
                    scan_output = _unwrap_aidp_text(outs[0].get("text", ""))
            # AIDP may DUPLICATE cell stdout ("[...]\n[...]") → json.loads raises
            # "Extra data". Take the first complete JSON value via raw_decode.
            scan_output = scan_output.strip()
            try:
                run_refs = json.loads(scan_output)
            except json.JSONDecodeError:
                run_refs, _idx = json.JSONDecoder().raw_decode(scan_output)
        except Exception as e:
            tprint(f"[backfill] scan failed: {e!r} — aborting backfill")
            return stats

        # 3) Identify which targets are NOT under MIGRATED_BASE and not yet migrated
        # Target is "missing" if:
        #   - it's not already a path under MIGRATED_BASE, AND
        #   - the migrated equivalent (MIGRATED_BASE/<normalized>) doesn't exist
        missing_targets: list = []
        for parent_file, target in run_refs:
            # If reference is already a MIGRATED_BASE path, nothing to do
            if target.startswith(MIGRATED_BASE):
                continue
            # Skip relative paths (they're resolved by _fix_run, not real cross-user deps).
            # Fix 7s: DBX bare-abs prefixes (Users/, Repos/, Shared/) are absolute
            # — don't drop them as "relative", they need cross-user migration.
            if not target.startswith("/") and not any(
                    target.startswith(p) for p in _DBX_ABS_PREFIXES):
                # Resolve relative to the parent's *original* dir is hard from migrated state;
                # _fix_run already converts these to absolute migrated paths during migration.
                # If a relative path leaked through unfixed, it implies a parent that wasn't
                # fully rewritten — surface it but don't try to migrate (no source path).
                #
                # PR-34 review (2026-07-27): a bare `Workspace/foo` target hits
                # this branch (Workspace/ is deliberately not in _DBX_ABS_PREFIXES
                # anymore, so it's classified as relative here). Log it so a
                # dropped bare-`Workspace/` reference doesn't silently vanish
                # from backfill — matches the [WARN][7s'] surfaced by _fix_run.
                if target.startswith("Workspace/"):
                    tprint(
                        f"[backfill][7s'] skipping bare-'Workspace/' target "
                        f"{target!r} in {parent_file!r} (treated as relative "
                        f"per PR-34; _fix_run should have rewritten it — if "
                        f"it appears here, the parent notebook was not fully "
                        f"rewritten or the target is genuinely relative)."
                    )
                continue
            # Fix 7s: bare-abs form → prepend /Workspace/ before further processing
            if not target.startswith("/") and any(
                    target.startswith(p) for p in _DBX_ABS_PREFIXES):
                target = "/Workspace/" + target

            normalized = normalize_nb_path(target)
            if not normalized.endswith(".ipynb"):
                normalized += ".ipynb"
            target_migrated = f"{MIGRATED_BASE}/{normalized}"

            if normalized in seen_attempted:
                continue
            missing_targets.append((parent_file, target, normalized, target_migrated))

        if not missing_targets:
            tprint(f"[backfill] iteration {iteration + 1}: fixed point reached, no missing deps")
            return stats

        # 4) Batch-check existence on cluster
        check_code = (
            "import os, json\n"
            "_paths = " + json.dumps([m[3] for m in missing_targets]) + "\n"
            "print(json.dumps({_p: os.path.exists(_p) for _p in _paths}))"
        )
        try:
            check_result = await session.run_stateless(check_code, timeout=60)
            raw = format_outputs(check_result.get("outputs", []))
            check_output = _unwrap_aidp_text(raw)
            if check_output.startswith('[{"type"'):
                outs = check_result.get("outputs", [])
                if outs:
                    check_output = _unwrap_aidp_text(outs[0].get("text", ""))
            exists_map = json.loads(check_output)
        except Exception as e:
            tprint(f"[backfill] exists-check failed: {e!r}")
            exists_map = {}

        truly_missing = [
            m for m in missing_targets
            if not exists_map.get(m[3], False)
        ]

        if not truly_missing:
            tprint(f"[backfill] iteration {iteration + 1}: all referenced deps already migrated")
            return stats

        stats["missing"] += len(truly_missing)
        tprint(f"[backfill] iteration {iteration + 1}: {len(truly_missing)} unmigrated dep(s) found")

        # 5) Migrate each missing dep through ensure_migrated()
        for parent_file, target, normalized, target_migrated in truly_missing:
            seen_attempted.add(normalized)
            tprint(f"[backfill]   migrating {target}  (referenced by {os.path.basename(parent_file)})")
            try:
                migrated = await ensure_migrated(target, session, depth=0, job_name=job_name)
                if migrated:
                    stats["migrated"] += 1
                    tprint(f"[backfill]   OK -> {migrated}")
                else:
                    stats["failed"].append(target)
                    tprint(f"[backfill]   FAILED: {target}")
            except Exception as e:
                stats["failed"].append(target)
                tprint(f"[backfill]   FAILED ({e!r}): {target}")

        # Loop again — newly-migrated deps may themselves reference more deps
        # which were also missed. Cap by max_iterations to avoid runaway.

    tprint(f"[backfill] hit max_iterations={max_iterations}, stopping")
    return stats


def _collect_missing_run_deps(deps_list: list) -> list:
    """Recursively collect external run_dep paths where exists=False."""
    result = []
    for rd in deps_list:
        if rd.get("location") == "external" and rd.get("exists") is False:
            result.append(rd["path"])
        result.extend(_collect_missing_run_deps(rd.get("nested_deps", [])))
    return result


def _kernel_state_lost(run_all: bool, state_loss_delta: int, connection_died_skipped: bool) -> bool:
    """Fix C: decide whether a task's kernel was WIPED mid-run (→ whole-task retry).

    True only when ALL hold:
      - run_all (execution mode; code-only deps never execute → can't lose state),
      - state_loss_delta > 0 (ClusterSession._do_fresh_session ran during THIS task —
        the only path that increments _state_loss_count; a same-kernel WS reconnect
        does not), AND
      - the --skip-cells-on-connection-died handler did NOT fire this task. A long
        single-cell shuffle can make the recycle loop escalate reconnect→fresh-session
        (kernel judged execution-hung), bumping the counter even though skip-cells
        already handled the drop as MIGRATED_NOT_VALIDATED. Deferring to skip-cells
        there prevents regressing the long-shuffle feature into a wasted retry+FAIL.

    Known bounded edge: the flag is task-wide, so if a task suffers BOTH a genuine
    early wipe AND a later long-shuffle skip, the retry is suppressed for the early
    wipe. Impact is bounded — the task still ends PARTIAL_DATA_UNAVAILABLE (user is
    warned to rerun) — and the co-occurrence is contrived, so we accept it."""
    return bool(run_all and state_loss_delta > 0 and not connection_died_skipped)


async def _run_task_with_kernel_retry(run_once, task_key: str, nb_path: str) -> dict:
    """Fix C (recovery half): run a task, retrying the WHOLE task ONCE if a
    ConnectionDied wiped the kernel mid-run.

    `run_once` is a zero-arg coroutine factory that performs one full
    ``process_notebook`` execution and returns its result dict. When the kernel
    state was destroyed mid-task, ``process_notebook`` returns
    status ``CONNECTION_DIED_KERNEL_LOST`` (driven by ``ClusterSession
    ._state_loss_count``). We then re-run the entire task ONCE from cell 0 on the
    (now fresh) kernel — a natural-order rebuild, NOT a ``fixup_cell`` replay from an
    arbitrary index. CAVEAT: this is a whole-task RE-RUN, so any non-idempotent
    side effect in the already-passed cells (e.g. ``CREATE TABLE`` without ``IF NOT
    EXISTS``, appends, counter/file writes) re-executes — the same exposure the
    manual ``--start-task`` rerun path has always had. It avoids the fixup_cell
    replay hazard, not general non-idempotency. If the retry ALSO loses the kernel,
    we FAIL the migration so the submitter restarts the run.

    A same-kernel WS reconnect never yields this status (the long-shuffle
    skip-cell path returns MIGRATED_NOT_VALIDATED and delta==0), so that feature is
    unaffected. Any non-kernel-lost status is returned unchanged on the first try."""
    _hist_mark = len(_cell_history)
    result = await run_once()
    if (result or {}).get("status") != "CONNECTION_DIED_KERNEL_LOST":
        return result
    # Fix C: reset the per-kernel state trackers so the retry is a genuine clean
    # rebuild on the fresh kernel.
    #   (a) _cell_history — drop this task's failed-attempt entries (status='error'
    #       post-wipe workaround code). The last 100 entries are prepended to every
    #       Opus call, so leaving them would bias the retry toward re-emitting
    #       workarounds the clean kernel no longer needs. Prior-task entries (valid
    #       records) are kept.
    #   (b) _inlined_nb_run_children — the kernel wipe destroyed EVERY inlined
    #       notebook.run child's globals, but this job-scoped dedup set still marks
    #       them "inlined", so the retry would `continue`-skip re-inlining them and
    #       leave their globals undefined (NameError). Clear it wholesale: after a
    #       fresh session nothing is inlined on the kernel, so the retry (and any
    #       later task) must re-inline the children it references.
    # Both are mutated (not rebound) shared objects; per-job clears live elsewhere.
    _pruned = len(_cell_history) - _hist_mark if len(_cell_history) > _hist_mark else 0
    del _cell_history[_hist_mark:]
    _inlined_nb_run_children.clear()
    tprint(f"  [{task_key}] CONNECTION_DIED_KERNEL_LOST — kernel state wiped mid-task; "
           f"pruned {_pruned} failed-attempt history entrie(s) + reset notebook.run inline "
           f"cache; retrying the WHOLE task ONCE on a clean kernel")
    result = await run_once()
    if (result or {}).get("status") == "CONNECTION_DIED_KERNEL_LOST":
        tprint(f"  [{task_key}] kernel state lost AGAIN on the retry — failing migration "
               f"(submitter should restart the run)")
        return {"path": nb_path, "task": task_key, "status": "FAIL",
                "error": "ConnectionDied wiped kernel state on both the original run and "
                         "the one retry — kernel unrecoverable; restart the migration"}
    tprint(f"  [{task_key}] whole-task retry recovered (status={(result or {}).get('status')})")
    return result


def _flatten_manifest_run_deps(deps_list: list) -> list:
    """Recursively flatten manifest run_deps into a list of paths (depth-first).
    Includes nested deps so the full dependency tree is migrated."""
    result = []
    for rd in deps_list:
        path = rd.get("path")
        if path and rd.get("exists") is not False:
            # Depth-first: migrate nested deps before the parent
            result.extend(_flatten_manifest_run_deps(rd.get("nested_deps", [])))
            result.append(path)
    return result


_WORKFLOW_WRITABLE_FIELDS = (
    "name", "description", "schedule", "continuous", "maxConcurrentRuns",
    "gitConfig", "queue", "path", "jobClusters", "tasks", "parameters",
    "timeoutSeconds", "jobTag", "runAs",
)


def _repoint_workflow_to_migrated(job: dict, task_results: dict) -> dict:
    """Point a completed AIDP workflow at this job's migrated notebooks.

    ``dbx_export`` intentionally creates the workflow against the immutable
    export snapshot so Pass-2 has a stable source.  Once every root task is
    fully migrated, leaving those paths unchanged makes the deployed workflow
    execute raw Databricks code.  Repoint atomically only after all task
    notebooks are PASS/ALREADY_MIGRATED and verify the saved paths.
    """
    workflow_key = job.get("workflow_job_key") or job.get("job_id")
    if job.get("source") != "aidp_workflow" or not workflow_key:
        return {"status": "NOT_APPLICABLE"}

    # Code-only conversion deliberately produces unvalidated notebooks. Never
    # promote an executable workflow to those paths until a later validation
    # run has proved every root task.
    if CODE_ONLY:
        return {"status": "DEFERRED_CODE_ONLY"}

    # A task-scoped/gated run intentionally leaves the non-selected workflow
    # tasks untouched.  Whole-workflow promotion is therefore neither safe nor
    # an execution failure: defer it until an unscoped run has proved every
    # root task.  Without this guard, the selected task can PASS while the
    # launcher exits non-zero solely because the intentionally skipped tasks
    # are reported as incomplete.
    if ONLY_TASKS:
        return {
            "status": "DEFERRED_SCOPED",
            "selected_tasks": sorted(ONLY_TASKS),
        }

    accepted = {"PASS", "ALREADY_MIGRATED"}
    incomplete = {
        task.get("task_key"): (task_results.get(task.get("task_key"), {}) or {}).get("status")
        for task in job.get("tasks", [])
        if (task_results.get(task.get("task_key"), {}) or {}).get("status") not in accepted
    }
    if incomplete:
        return {
            "status": "BLOCKED_INCOMPLETE",
            "incomplete_tasks": incomplete,
        }

    target_by_task = {}
    for task in job.get("tasks", []):
        task_key = task.get("task_key")
        source_path = task.get("notebook_path") or task.get("resolved_path") or ""
        normalized = normalize_nb_path(source_path)
        if normalized and not normalized.endswith(".ipynb"):
            normalized += ".ipynb"
        target_by_task[task_key] = f"{MIGRATED_BASE}/{normalized}"

    url = (
        f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/"
        f"{WORKSPACE_ID}/jobs/{workflow_key}"
    )
    response = http_requests.get(url, auth=signer(), timeout=60)
    response.raise_for_status()
    before = response.json()
    live_by_key = {
        task.get("taskKey"): task
        for task in before.get("tasks", []) or []
    }
    missing = sorted(set(target_by_task) - set(live_by_key))
    if missing:
        return {"status": "ERROR", "error": f"workflow tasks missing: {missing}"}

    changes = []
    for task_key, target in target_by_task.items():
        live_task = live_by_key[task_key]
        old = live_task.get("notebookPath")
        if old != target:
            live_task["notebookPath"] = target
            changes.append({"task": task_key, "from": old, "to": target})

    if changes:
        payload = {
            key: before[key]
            for key in _WORKFLOW_WRITABLE_FIELDS
            if key in before and before[key] is not None
        }
        update = http_requests.put(
            url, auth=signer(), json=payload, timeout=60
        )
        update.raise_for_status()

    verify = http_requests.get(url, auth=signer(), timeout=60)
    verify.raise_for_status()
    verified = {
        task.get("taskKey"): task.get("notebookPath")
        for task in verify.json().get("tasks", []) or []
    }
    mismatches = {
        key: {"expected": target, "actual": verified.get(key)}
        for key, target in target_by_task.items()
        if verified.get(key) != target
    }
    if mismatches:
        return {"status": "ERROR", "mismatches": mismatches}
    return {
        "status": "UPDATED" if changes else "ALREADY_MIGRATED",
        "workflow_key": workflow_key,
        "changes": changes,
    }


# ─── Job Processing ──────────────────────────────────────────────────

async def process_job(job: dict, session: AIDPSession) -> dict:
    """Process one job, respecting DAG layer ordering.

    Acquires a wave-concurrency lease via ``ThrottleCoordinator`` before
    starting real work. The lease is process-level and file-locked, so
    multiple concurrent ``run_migration.sh`` invocations share a single
    wave budget (``AIDP_THROTTLE_BUDGET`` / ``AIDP_WAVE_SIZE``, default
    48). Soft-fails to no-op if the coordinator module is unavailable.
    """
    global MIGRATED_BASE, JOB_ROOT
    job_name = job["job_name"]

    # A new launcher must not inherit task values from an older run. This is
    # executed once per job; reconnect bootstrap never resets the file.
    task_value_file = reset_task_value_store(OUTPUT_BASE, job_name)
    tprint(f"Task-value store reset for this launch: {task_value_file}")

    # Acquire wave-concurrency lease BEFORE doing any per-job setup or
    # logging so blocked jobs accumulate quietly. Released on completion
    # via try/finally below.
    _wave_coord = _get_throttle_coord()
    _lease_id = None
    if _wave_coord is not None:
        try:
            _lease_id = _wave_coord.acquire(label=job_name)
        except Exception as _e:
            tprint(f"[throttle] lease acquire failed ({_e}) -- proceeding without wave cap")
            _lease_id = None
    try:
        return await _process_job_inner(job, session)
    finally:
        if _wave_coord is not None and _lease_id is not None:
            try:
                _wave_coord.release(_lease_id)
            except Exception:
                pass


async def _process_job_inner(job: dict, session: AIDPSession) -> dict:
    """Inner per-job logic. Wrapped by ``process_job`` for concurrency control."""
    global MIGRATED_BASE, JOB_ROOT
    job_name = job["job_name"]
    layers = job.get("execution_layers", [])
    tasks_by_key = {t["task_key"]: t for t in job["tasks"]}
    parameters = job.get("parameters", {})

    # Set MIGRATED_BASE and JOB_ROOT per job
    MIGRATED_BASE = f"{OUTPUT_BASE}/{job_name}/notebooks"
    JOB_ROOT = job.get("root", "")

    # Reset the tool-only write-redirect map for this job. The map is
    # shared across tasks within the job so cross-task reads of tool-
    # written tables/paths resolve to the redirected target — but a NEW
    # job starts with a clean slate (so two parallel migrations of
    # different jobs in the same Python process can't collide).
    clear_write_redirect_map()

    tprint(f"\n{'='*60}")
    tprint(f"JOB: {job_name} ({len(job['tasks'])} tasks, {len(layers)} layers)")
    tprint(f"Parameters: {json.dumps(parameters)}")
    tprint(f"Output: {OUTPUT_BASE}/{job_name}/")
    tprint(f"Notebooks: {MIGRATED_BASE}/")
    tprint(f"{'='*60}")

    # NOTE: the write-redirect sandbox schema is ensured PER TASK, right after
    # that task's cluster connect (see the connect block below) — not here.
    # Each task may run on a different cluster, and this point has no live
    # connection in the per-task-connect (no --cluster) path, so a create here
    # would silently no-op. _ensure_redirect_schema is idempotent per cluster.

    task_results = {}
    consecutive_nb_failures = 0
    task_counter = 0  # for numbered directory prefixes

    # Clear job-wide cell history and package tracking at start of each job
    _cell_history.clear()
    clear_installed_packages()
    _inlined_nb_run_children.clear()

    # Register job manifest for get_job_parameters tool
    set_job_manifest(job)

    # Populate Databricks→AIDP job_id map from manifest. Keys are stringified
    # so callers can lookup with either int or str. Empty dict if absent.
    global _db_to_aidp_job_map, _unmapped_db_job_ids
    raw_map = job.get("db_to_aidp_job_map", {}) or {}
    _db_to_aidp_job_map = {str(k): str(v) for k, v in raw_map.items() if v}
    _unmapped_db_job_ids = set()
    if _db_to_aidp_job_map:
        tprint(f"  [job_map] loaded {len(_db_to_aidp_job_map)} Databricks→AIDP job mappings")

    # --start-task: skip tasks until we find the one matching START_TASK (substring match on task_key)
    _skipping = bool(START_TASK)

    _job_halted = None  # None = running; str = halt reason ("circuit_breaker")

    for layer_idx, layer in enumerate(layers):
        if _job_halted:
            for tk in layer:
                task_results[tk] = {"task": tk, "status": "BLOCKED", "blocked_by": _job_halted}
            continue

        tprint(f"\n  Layer {layer_idx}: {layer}")

        for task_key in layer:
            task_counter += 1

            # Resume from --start-task
            if _skipping:
                if START_TASK in task_key:
                    _skipping = False
                    tprint(f"  [--start-task] Resuming from {task_key} (matched '{START_TASK}')")
                else:
                    tprint(f"  [--start-task] Skipping {task_key}")
                    task_results[task_key] = {"task": task_key, "status": "SKIPPED"}
                    continue

            # --only-tasks: run only matching tasks
            if ONLY_TASKS and not any(t in task_key for t in ONLY_TASKS):
                tprint(f"  [--only-tasks] Skipping {task_key}")
                task_results[task_key] = {"task": task_key, "status": "SKIPPED"}
                continue

            task = tasks_by_key.get(task_key)
            if not task:
                task_results[task_key] = {"task": task_key, "status": "MISSING_TASK"}
                continue

            # Track current task for get_job_parameters tool
            set_current_task_key(task_key)

            # ── Cluster switching: connect or switch if task needs a different cluster ──
            task_cluster = (task.get("cluster_id")
                            or job.get("default_cluster")
                            or session.cluster_id)
            if not task_cluster:
                tprint(f"  ERROR {task_key}: no cluster_id in task/manifest and no --cluster default")
                task_results[task_key] = {"task": task_key, "status": "ERROR",
                                          "error": "No cluster_id available"}
                continue
            if session.cluster_id is None:
                # First task, no cluster connected yet (--cluster not specified)
                tprint(f"  Connecting to cluster {task_cluster[:12]}... for first task")
                from cluster_lifecycle import (
                    ensure_cluster_running,
                    ensure_aidp_compat_installed,
                    ensure_baseline_jars_installed,
                    ensure_pinned_requirements_installed,
                )
                # Stage baseline JARs + the pinned runtime triad BEFORE starting so
                # they take effect on boot (no restart needed). Installing
                # default_requirements.txt here is the CURE for the root cause: the
                # cluster otherwise keeps stock pandas 3.0.x and migrations die with
                # a cryptic ArrowString dtype('O') error ~100 cells in.
                await ensure_baseline_jars_installed(task_cluster)
                await ensure_pinned_requirements_installed(task_cluster)
                await ensure_cluster_running(task_cluster)
                await ensure_aidp_compat_installed(task_cluster)
                await session.connect(cluster_id=task_cluster,
                                      session_name=f"aidp_mig_{job_name}_{task_key}")
                _bootstrap_snippets = [
                    "from aidp_compat import dbutils, displayHTML, sql, translate_path",
                    f"import os; os.makedirs('{OUTPUT_BASE}', exist_ok=True)",
                    build_oidlutils_bridge_snippet(OUTPUT_BASE, job_name),
                ]
                for _bs in _bootstrap_snippets:
                    await session.execute(_bs, timeout=30)
                    session.register_bootstrap(_bs)
                # GUARD: fail-fast if the pin still didn't take (verifies the cure).
                await _verify_cluster_runtime_pins(task_cluster, session)
                tprint(f"  Cluster {task_cluster[:12]}... ready.")
            elif task_cluster != session.cluster_id:
                tprint(f"  Switching cluster: {session.cluster_id[:12]}... -> {task_cluster[:12]}...")
                await session.switch_cluster(task_cluster,
                                             session_name=f"aidp_mig_{job_name}_{task_key}")
                # Same silent-pin failure can bite any cluster past the first —
                # verify the switched-to cluster too (once per distinct cluster).
                await _verify_cluster_runtime_pins(task_cluster, session)
                tprint(f"  Cluster {task_cluster[:12]}... ready.")

            # Ensure the write-redirect sandbox schema on THIS task's (now live)
            # cluster before any redirected write runs. Idempotent per cluster —
            # runs once per distinct cluster the job touches. Must be here (live
            # connection), not job-level, since each task may use a different
            # cluster and the no-cluster path has no connection until now.
            if not CODE_ONLY:
                await _ensure_redirect_schema(session)

            nb_path = task.get("resolved_path", task.get("notebook_path", ""))
            if task.get("resolution_status") == "NOT_FOUND":
                tprint(f"  SKIP {task_key}: notebook not found ({nb_path})")
                task_results[task_key] = {"path": nb_path, "task": task_key, "status": "NOT_FOUND"}
                continue

            # Check if dependencies passed.
            # Fix 5b (2026-07-25): PARTIAL_PARAM_MISSING is a terminal-failure
            # status for the dep (task couldn't run because a widget param was
            # missing). Downstream tasks depending on it must cascade to BLOCKED
            # just like FAIL/NOT_FOUND/etc. — they will hit the same missing
            # runtime data. Add PARTIAL_PARAM_MISSING to the blocking-statuses
            # set so the DAG order correctly halts the cascade.
            blocked = False
            for dep in task.get("depends_on", []):
                dep_result = task_results.get(dep, {})
                if dep_result.get("status") in ("FAIL", "NOT_FOUND", "BLOCKED",
                                                 "DOWNLOAD_FAILED",
                                                 "PARTIAL_PARAM_MISSING"):
                    tprint(f"  BLOCKED {task_key}: dependency {dep} failed")
                    task_results[task_key] = {"path": nb_path, "task": task_key, "status": "BLOCKED", "blocked_by": dep}
                    blocked = True
                    break
            if blocked:
                continue

            # Check if any external %run deps are missing (from manifest run_deps)
            missing_deps = _collect_missing_run_deps(task.get("run_deps", []))
            if missing_deps:
                tprint(f"  SKIP {task_key}: {len(missing_deps)} external dep(s) missing: {missing_deps}")
                task_results[task_key] = {"path": nb_path, "task": task_key, "status": "SKIP_MISSING_DEPS",
                                          "missing_deps": missing_deps}
                continue

            # Merge task params with job params (job-level wins on conflict)
            merged_params = dict(task.get("base_parameters", {}))
            merged_params.update(parameters)
            set_current_task_params(merged_params)

            # Check if already migrated — filesystem check then registry
            nb_norm_check = normalize_nb_path(nb_path)
            if not nb_norm_check.endswith(".ipynb"):
                nb_norm_check += ".ipynb"

            # Filesystem check: does migrated notebook already exist in this job's output?
            if SKIP_MIGRATED:
                target_path = f"{MIGRATED_BASE}/{nb_norm_check}"
                try:
                    fs_check = await session.execute(f"""
import os, json
p = '{target_path}'
if os.path.exists(p) and os.path.getsize(p) > 0:
    with open(p) as f:
        nb = json.load(f)
    cells = nb.get('cells', [])
    print(f'VALID:{{len(cells)}}')
else:
    print('MISSING')
""", timeout=15)
                    fs_out = format_outputs(fs_check.get("outputs", []))
                    if fs_out.strip().startswith("VALID:"):
                        _job_registry = await load_registry(session, job_name)
                        _existing_entry = (
                            _job_registry.get(registry_key(nb_path))
                            or _job_registry.get(normalize_nb_path(nb_path))
                        )
                        _existing_status = str(
                            (_existing_entry or {}).get("status") or ""
                        ).upper()
                        if _existing_status and _existing_status != "PASS":
                            tprint(
                                f"  [{task_key}] RETRY: target exists but registry "
                                f"status is {_existing_status} -> {target_path}"
                            )
                        else:
                            cell_count = fs_out.strip().split(":")[1]
                            tprint(f"  [{task_key}] SKIP: already exists in target ({cell_count} cells) -> {target_path}")
                            task_results[task_key] = {"path": nb_path, "task": task_key,
                                                      "status": "ALREADY_MIGRATED",
                                                      "migrated_path": target_path}
                            # Ensure skipped notebooks are recorded in registry
                            await registry_update(session, nb_path, target_path, job_name, "PASS")
                            continue
                except Exception:
                    pass  # fall through to registry check

                # Registry check: was it migrated in THIS job on a prior run?
                # Only accept in-job hits (path under this job's MIGRATED_BASE).
                # Cross-job hits are rejected — reusing a peer job's copy leaks
                # its namespace into this job's clone workflow (bronze/weekly
                # both %run 00_setup_params.ipynb; if we skipped weekly's
                # migration because bronze already migrated it, weekly's clone
                # ended up pointing at bronze's notebook tree and failed at
                # runtime with FileNotFound when the two jobs ran concurrently).
                registry_hit = await registry_lookup(session, nb_path)
                if registry_hit and registry_hit.startswith(MIGRATED_BASE.rstrip("/") + "/"):
                    tprint(f"  [{task_key}] SKIP: already migrated in this job (registry) -> {registry_hit}")
                    task_results[task_key] = {"path": nb_path, "task": task_key,
                                              "status": "ALREADY_MIGRATED",
                                              "migrated_path": registry_hit}
                    continue
                elif registry_hit:
                    tprint(f"  [{task_key}] Cross-job registry hit ignored ({registry_hit}) — will migrate fresh under {MIGRATED_BASE}")

            # Step 1: Scan and migrate deps (depth-first, serial)
            tprint(f"  [{task_key}] Scanning for %run dependencies...")
            nb_content = download_notebook(nb_path)
            dep_path_map = {}
            if nb_content:
                run_deps = scan_for_run_deps(nb_content)
                # Resolve relative paths against the notebook's directory
                nb_dir = os.path.dirname(nb_path)
                resolved_deps = []
                for dep_path, dep_params in run_deps:
                    # Fix 7s: DBX bare-abs prefixes are absolute, not relative.
                    if not dep_path.startswith("/") and any(
                            dep_path.startswith(p) for p in _DBX_ABS_PREFIXES):
                        dep_path = "/Workspace/" + dep_path
                    if not dep_path.startswith("/"):
                        dep_path = os.path.normpath(os.path.join(nb_dir, dep_path))
                    dep_path = _resolve_relative_dep(nb_path, dep_path)
                    resolved_deps.append((dep_path, dep_params))
                # Deduplicate
                seen = set()
                unique_deps = []
                for dep_path, dep_params in resolved_deps:
                    if dep_path not in seen:
                        seen.add(dep_path)
                        unique_deps.append((dep_path, dep_params))

                if unique_deps:
                    tprint(f"  [{task_key}] Found {len(unique_deps)} unique %run deps: {[d[0] for d in unique_deps]}")
                    for dep_path, dep_params in unique_deps:
                        migrated = await ensure_migrated(
                            dep_path, session, depth=1, job_name=job_name)
                        if migrated:
                            dep_path_map[dep_path] = migrated
                            dep_norm = normalize_nb_path(dep_path)
                            dep_path_map[dep_norm] = migrated
                            if dep_path.endswith(".ipynb"):
                                dep_path_map[dep_path[:-6]] = migrated
                            if not dep_path.startswith("/Workspace/"):
                                dep_path_map[f"/Workspace/{dep_norm}"] = migrated
                    tprint(f"  [{task_key}] Dep migration complete: {len(dep_path_map)} paths mapped")
                else:
                    tprint(f"  [{task_key}] No %run dependencies")

            # Use manifest run_deps to fill gaps — migrate any deps that scan_for_run_deps missed
            manifest_deps = _flatten_manifest_run_deps(task.get("run_deps", []))
            manifest_extra = 0
            for mdep_path in manifest_deps:
                # Normalize for comparison against what scan already found
                mdep_norm = normalize_nb_path(mdep_path)
                already_mapped = any(
                    mdep_path == k or mdep_norm == k or
                    mdep_path == v or mdep_norm == normalize_nb_path(v or "")
                    for k, v in dep_path_map.items()
                )
                if not already_mapped:
                    tprint(f"  [{task_key}] Manifest dep not found by scan — migrating: {mdep_path}")
                    migrated = await ensure_migrated(
                        mdep_path, session, depth=1, job_name=job_name)
                    if migrated:
                        dep_path_map[mdep_path] = migrated
                        dep_norm = normalize_nb_path(mdep_path)
                        dep_path_map[dep_norm] = migrated
                        if mdep_path.endswith(".ipynb"):
                            dep_path_map[mdep_path[:-6]] = migrated
                        if not mdep_path.startswith("/Workspace/"):
                            dep_path_map[f"/Workspace/{dep_norm}"] = migrated
                        manifest_extra += 1
            if manifest_extra:
                tprint(f"  [{task_key}] Manifest filled {manifest_extra} deps missed by scan")

            # Enrich dep_path_map with corrected paths from manifest (e.g. space <-> underscore)
            for rd in task.get("run_deps", []):
                orig = rd.get("original_path")
                corrected = rd.get("path")
                if orig and corrected and orig != corrected:
                    migrated = dep_path_map.get(corrected)
                    if migrated:
                        dep_path_map[orig] = migrated
                        tprint(f"  [{task_key}] Path correction from manifest: {orig} -> {corrected}")

            # Enrich dep_path_map with ALL transitive deps from _migration_cache.
            # ensure_migrated() recursively migrates sub-deps and caches them in
            # _migration_cache, but only returns the top-level migrated path.
            # Without this, _inline_child_notebook can't resolve nested %run paths
            # (e.g. 00_Parameters.ipynb -> %run ./Job_Slack_Utils) because they're
            # not direct deps of the task notebook.
            transitive_added = 0
            for cached_norm, cached_path in _migration_cache.items():
                if cached_path and cached_norm not in dep_path_map:
                    dep_path_map[cached_norm] = cached_path
                    # Also add /Workspace/ prefixed variant
                    if not cached_norm.startswith("/Workspace/"):
                        ws_key = f"/Workspace/{cached_norm}"
                        if ws_key not in dep_path_map:
                            dep_path_map[ws_key] = cached_path
                    # Also add without .ipynb
                    if cached_norm.endswith(".ipynb"):
                        bare = cached_norm[:-6]
                        if bare not in dep_path_map:
                            dep_path_map[bare] = cached_path
                    transitive_added += 1
            if transitive_added:
                tprint(f"  [{task_key}] Added {transitive_added} transitive deps from cache ({len(dep_path_map)} total paths)")

            # Step 2: Migrate this notebook with dep paths mapped
            numbered_key = f"{task_counter:02d}_{task_key}"
            # Optional acceptance contract: pulled from per-task manifest entry first,
            # falling back to job-level. Absent = no-op (back-compat).
            _ac_dict = task.get("acceptance_contract") or job.get("acceptance_contract")
            try:
                # Fix C: whole-task retry-once-then-fail on mid-task kernel loss.
                result = await _run_task_with_kernel_retry(
                    lambda: process_notebook(
                        nb_path, session, job_name, numbered_key, merged_params,
                        run_all=not CODE_ONLY, session_pool=None, dep_path_map=dep_path_map,
                        acceptance_contract_dict=_ac_dict,
                    ),
                    task_key, nb_path,
                )
            except Exception as e:
                tprint(f"  [{task_key}] ERROR: {e}")
                result = {"path": nb_path, "task": task_key, "status": "ERROR", "error": str(e)[:200]}

            task_results[task_key] = result

            if result.get("status") == "FAIL":
                consecutive_nb_failures += 1
            else:
                consecutive_nb_failures = 0

            if consecutive_nb_failures >= CONSECUTIVE_NB_FAIL_THRESHOLD:
                tprint(f"  CIRCUIT BREAKER: {consecutive_nb_failures} consecutive failures in {job_name}")
                _job_halted = "circuit_breaker"
                break  # stop current layer too — cascading failures

            if result.get("job_should_stop"):
                tprint(f"  [{task_key}] job_should_stop — cell exhausted retries, but migration continues for remaining tasks")
                # Don't block future layers — migration should attempt all notebooks.
                # Only circuit_breaker (consecutive FAIL notebooks) halts the job.

    # ── Backfill pass: migrate any transitive %run targets that slipped through ──
    # Catches cross-user deps that were missed because of transient download
    # failures, manifest gaps, or post-Opus-rewrite-introduced references.
    backfill_stats = {"scanned": 0, "missing": 0, "migrated": 0, "failed": []}
    if not _job_halted and DEPENDENCY_BACKFILL:
        try:
            backfill_stats = await backfill_missing_deps(session, job_name)
            if backfill_stats["migrated"] or backfill_stats["failed"]:
                tprint(f"[backfill] summary: scanned={backfill_stats['scanned']} "
                       f"missing={backfill_stats['missing']} "
                       f"migrated={backfill_stats['migrated']} "
                       f"failed={len(backfill_stats['failed'])}")
        except Exception as _bf_err:
            tprint(f"[backfill] aborted: {_bf_err!r}")

    # The exported workflow is the immutable Pass-2 source.  Promote it to the
    # migrated task paths only after every root task completed cleanly.  Run the
    # signed REST calls in a worker thread so a slow control-plane response does
    # not block notebook WebSocket housekeeping.
    try:
        workflow_repoint = await asyncio.to_thread(
            _repoint_workflow_to_migrated, job, task_results
        )
    except Exception as _wf_err:
        workflow_repoint = {
            "status": "ERROR",
            "error": f"{type(_wf_err).__name__}: {str(_wf_err)[:500]}",
        }
    tprint(f"[workflow-repoint] {workflow_repoint}")

    # Generate job report
    job_report = f"# Job Report: {job_name}\n\n"
    job_report += f"- Date: {datetime.now().isoformat()}\n"
    job_report += f"- Tasks: {len(job['tasks'])}\n"
    job_report += f"- Parameters: {json.dumps(parameters)}\n\n"
    job_report += "## Task Results\n\n"
    job_report += "| Task | Status | OK | Failed | Fixed | Tokens |\n|------|--------|-----|--------|-------|--------|\n"

    failed_notes = []  # collect error notes for summary
    _job_total_tokens = 0
    for task in job["tasks"]:
        tk = task["task_key"]
        r = task_results.get(tk, {})
        st = r.get("status", "?")
        ok = r.get("ok", "-")
        fail = r.get("failed", "-")
        fix = r.get("fixed", "-")
        _task_tokens = r.get("tokens", 0) or 0
        _job_total_tokens += _task_tokens
        job_report += f"| {tk} | {st} | {ok} | {fail} | {fix} | {_task_tokens:,} |\n"
        # Collect per-cell failure notes for this task
        for cr in r.get("cell_results", []):
            if cr.get("note") and cr.get("status") == "error":
                failed_notes.append(f"- **{tk}** cell {cr['cell']}: {cr['note']}")

    # Grand total tokens across all tasks. Uses combined input+output count as
    # tracked in existing tally (see total_tokens accumulator in process_notebook).
    job_report += f"\n**Total tokens across all tasks:** {_job_total_tokens:,} "
    job_report += "(sum of input+output; cost estimate = tokens × Opus rate).\n"

    # Errors & warnings section (surfaces notes that would otherwise be silent)
    if failed_notes:
        job_report += "\n## Errors & Warnings\n\n"
        job_report += "The following cells failed with actionable notes:\n\n"
        job_report += "\n".join(failed_notes) + "\n"

    # Append unmapped Databricks job_ids (job-trigger calls without an AIDP UUID)
    if _unmapped_db_job_ids:
        job_report += "\n## Unmapped Databricks Job Triggers\n\n"
        job_report += "The following Databricks job_ids were referenced in code but missing\n"
        job_report += "from the manifest's `db_to_aidp_job_map`. Migrated cells stub them with\n"
        job_report += "`raise RuntimeError(...)` so failures are loud. Add the AIDP UUID for each\n"
        job_report += "to the manifest and re-run the affected tasks with `--start-task`.\n\n"
        job_report += "Manifest field shape:\n"
        job_report += "```json\n"
        job_report += '"db_to_aidp_job_map": {\n'
        for jid in sorted(_unmapped_db_job_ids):
            job_report += f'  "{jid}": "<aidp-job-uuid>",\n'
        job_report += "}\n"
        job_report += "```\n"

    # Append backfill summary (transitive cross-user deps caught after main pass)
    if backfill_stats.get("scanned"):
        job_report += "\n## Dependency Backfill\n\n"
        job_report += f"- Scanned migrated notebooks: {backfill_stats['scanned']}\n"
        job_report += f"- Unmigrated %run targets found: {backfill_stats['missing']}\n"
        job_report += f"- Migrated by backfill: {backfill_stats['migrated']}\n"
        if backfill_stats.get("failed"):
            job_report += f"- Failed: {len(backfill_stats['failed'])}\n"
            job_report += "\n```\n" + "\n".join(backfill_stats["failed"]) + "\n```\n"

    job_report += "\n## Workflow Promotion\n\n"
    job_report += f"- Status: {workflow_repoint.get('status')}\n"
    if workflow_repoint.get("workflow_key"):
        job_report += f"- Workflow key: {workflow_repoint['workflow_key']}\n"
    if workflow_repoint.get("changes"):
        job_report += f"- Task paths updated: {len(workflow_repoint['changes'])}\n"
    if workflow_repoint.get("error"):
        job_report += f"- Error: {workflow_repoint['error']}\n"
    if workflow_repoint.get("incomplete_tasks"):
        job_report += (
            "- Incomplete tasks: "
            + json.dumps(workflow_repoint["incomplete_tasks"], sort_keys=True)
            + "\n"
        )

    # Append required packages section
    packages = get_installed_packages()
    if packages:
        job_report += "\n## Required Packages\n\n"
        job_report += "The following packages were pip-installed during migration.\n"
        job_report += "Add these to your cluster libraries configuration to persist across restarts:\n\n"
        job_report += "```\n"
        job_report += "\n".join(packages)
        job_report += "\n```\n"

    # Upload job report
    job_report_path = f"{OUTPUT_BASE}/{job_name}/JOB_REPORT.md"
    pkg_path = f"{OUTPUT_BASE}/{job_name}/REQUIRED_PACKAGES.txt"
    try:
        b64 = base64.b64encode(job_report.encode('utf-8')).decode('ascii')
        await session.run_stateless(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{job_report_path}'), exist_ok=True)
with builtins.open('{job_report_path}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
""", timeout=60)

        # Upload REQUIRED_PACKAGES.txt if any packages were installed
        if packages:
            pkg_content = "# Required pip packages installed during AIDP migration\n"
            pkg_content += "# Add these to your cluster library configuration\n"
            pkg_content += f"# Generated: {datetime.now().isoformat()}\n"
            pkg_content += f"# Job: {job_name}\n\n"
            pkg_content += "\n".join(packages) + "\n"
            pkg_b64 = base64.b64encode(pkg_content.encode('utf-8')).decode('ascii')
            await session.run_stateless(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{pkg_path}'), exist_ok=True)
with builtins.open('{pkg_path}', 'wb') as f:
    f.write(base64.b64decode('{pkg_b64}'))
""", timeout=60)
            tprint(f"  [packages] Wrote {len(packages)} packages to {pkg_path}")

    except Exception as jr_err:
        tprint(f"  Job report workspace upload failed: {str(jr_err)[:200]} — trying OCI Object Storage...")
        try:
            import tempfile as _tmpmod
            with _tmpmod.TemporaryDirectory() as _jr_tmp:
                # Write JOB_REPORT.md locally
                jr_local = os.path.join(_jr_tmp, "JOB_REPORT.md")
                with open(jr_local, 'w') as f:
                    f.write(job_report)
                jr_key = job_report_path
                if jr_key.startswith("/Workspace/"):
                    jr_key = jr_key[len("/Workspace/"):]
                upload_to_object_storage(jr_local, jr_key, log_fn=tprint)

                # Write REQUIRED_PACKAGES.txt if any
                if packages:
                    pkg_local = os.path.join(_jr_tmp, "REQUIRED_PACKAGES.txt")
                    with open(pkg_local, 'w') as f:
                        pkg_content = "# Required pip packages installed during AIDP migration\n"
                        pkg_content += "# Add these to your cluster library configuration\n"
                        pkg_content += f"# Generated: {datetime.now().isoformat()}\n"
                        pkg_content += f"# Job: {job_name}\n\n"
                        pkg_content += "\n".join(packages) + "\n"
                        f.write(pkg_content)
                    pkg_key = pkg_path
                    if pkg_key.startswith("/Workspace/"):
                        pkg_key = pkg_key[len("/Workspace/"):]
                    upload_to_object_storage(pkg_local, pkg_key, log_fn=tprint)
        except Exception as ocs_jr_err:
            tprint(f"  Job report OCI backup also failed: {str(ocs_jr_err)[:200]}")

    _task_rs = [r for r in task_results.values() if isinstance(r, dict)]
    return {
        "job_name": job_name,
        "task_results": task_results,
        "workflow_repoint": workflow_repoint,
        "total_ok":      sum(r.get("ok", 0) for r in _task_rs),
        "total_failed":  sum(r.get("failed", 0) for r in _task_rs),
        "total_fixed":   sum(r.get("fixed", 0) for r in _task_rs),
        # task-level non-cell failures: ERROR (exception), DOWNLOAD_FAILED, NOT_FOUND, BLOCKED
        # SKIP_MISSING_DEPS is a graceful skip, not an error — excluded from this count.
        "total_errored": sum(
            1 for r in _task_rs
            if r.get("status") in ("ERROR", "DOWNLOAD_FAILED", "NOT_FOUND",
                                   "BLOCKED", "MISSING_TASK")
        ) + (1 if workflow_repoint.get("status") in
             ("ERROR", "BLOCKED_INCOMPLETE") else 0),
        "total_skipped": sum(
            1 for r in _task_rs if r.get("status") == "SKIP_MISSING_DEPS"
        ),
    }


# ─── Main ────────────────────────────────────────────────────────────

async def main():
    global AIDP_BASE, DATALAKE_OCID, WORKSPACE_ID, OCI_PROFILE, OUTPUT_BASE, DOWNLOAD_META_URL, _SIGNER, START_TASK, ONLY_TASKS, SKIP_MIGRATED, DEPENDENCY_BACKFILL, DIRECT_EXECUTE, CODE_ONLY, NOTEBOOK_LIFECYCLE
    parser = argparse.ArgumentParser(description="Job Migration Orchestrator")
    parser.add_argument("--parallel", type=int, default=20)
    parser.add_argument("--cluster", default=None,
                        help="AIDP cluster ID. If not specified, uses per-task cluster_id from manifest.")
    parser.add_argument("--jobs", help="Comma-separated job names to process (default: all)")
    parser.add_argument("--manifest", default=os.path.join(PROJECT_DIR, "reports", "job_manifest.json"))
    parser.add_argument("--bucket-mapping", default=None,
                        help="(Deprecated/ignored) OCI namespace mapping now comes from "
                             "config/oci_bucket_tenancy_mapping.json; the old "
                             "s3_to_oci_bucket_mapping.csv no longer exists.")
    # AIDP environment — override these for non-Navi deployments
    parser.add_argument("--aidp-base", default=AIDP_BASE,
                        help="AIDP REST endpoint base URL (default: %(default)s)")
    parser.add_argument("--datalake-ocid", default=DATALAKE_OCID, required=DATALAKE_OCID is None,
                        help="AIDP data lake OCID (required)")
    parser.add_argument("--workspace-id", default=WORKSPACE_ID, required=WORKSPACE_ID is None,
                        help="AIDP workspace UUID (required)")
    parser.add_argument("--oci-profile", default=OCI_PROFILE,
                        help="OCI config profile name in ~/.oci/config (default: %(default)s)")
    parser.add_argument("--output-base", default=OUTPUT_BASE,
                        help="Workspace path for migrated notebooks and reports (default: %(default)s)")
    parser.add_argument("--start-task", default="",
                        help="Skip all tasks before this task_key (substring match). "
                             "Useful for resuming a run that was interrupted mid-job.")
    parser.add_argument("--only-tasks", default="",
                        help="Comma-separated task names to run (substring match on task_key). "
                             "Only matching tasks are executed, all others are skipped. "
                             "Example: --only-tasks '02_BaseData_UPI,05_UPI_Feature'")
    parser.add_argument("--no-dependency-backfill", action="store_false",
                        dest="dependency_backfill", default=True,
                        help="Do not scan notebooks outside the selected task(s) for missing dependencies.")
    # ── skip-migrated: DEFAULT FLIPPED TO DISABLED (2026-08-05) ───────────────
    # REVIEWER NOTE: the default is now --no-skip-migrated (skip OFF). Why the
    # flip: --skip-migrated reuses previously-migrated notebooks to save time,
    # but it is unsafe for jobs with nested %run util deps. A dep such as
    # SaveTableUtils that gets child-inlined can be served from its execute-first
    # (UN-converted) copy rather than its Opus-dep-migrated version — so
    # Databricks-only APIs inside it (boto3/Glue, dbutils, etc.) are never
    # converted and every downstream task that %runs it fails. Forcing fresh
    # migration guarantees every dep, including nested %run children, is
    # Opus-converted. --skip-migrated is still available as a resume
    # optimization, but only when a prior run FULLY migrated every dep; to scope
    # a resume, prefer --start-task / --only-tasks (which keep migration fresh).
    # default=False set on BOTH actions so the shared dest resolves
    # unambiguously to False regardless of argparse action-ordering.
    _skip_grp = parser.add_mutually_exclusive_group()
    _skip_grp.add_argument("--skip-migrated", action="store_true", dest="skip_migrated", default=False,
                           help="Reuse notebooks already migrated (default: DISABLED). Only safe as a "
                                "resume optimization when a prior run FULLY migrated every dep, including "
                                "nested %%run children — otherwise use --start-task / --only-tasks instead.")
    _skip_grp.add_argument("--no-skip-migrated", action="store_false", dest="skip_migrated", default=False,
                           help="Force re-migration of all notebooks, even if already migrated (DEFAULT).")
    _mode_grp = parser.add_mutually_exclusive_group()
    _mode_grp.add_argument("--direct-execute", action="store_true",
                        help="Skip AI analysis/migration and execute notebook cells as-is. "
                             "Useful for testing WebSocket resilience without ANTHROPIC_API_KEY.")
    _mode_grp.add_argument("--code-only", action="store_true",
                        help="Convert every root and dependency notebook without executing cells. "
                             "Results are marked CONVERTED_NOT_VALIDATED and workflows are not promoted.")
    parser.add_argument(
        "--notebook-lifecycle", choices=("output", "staged", "replace-source"),
        default="output",
        help="Notebook delivery mode: output keeps current separate migrated copies; "
             "staged creates <name>_bkpvN.ipynb and <name>_inpro.ipynb beside each "
             "top-level source; replace-source additionally replaces the source only "
             "after a verified PASS. Default: output.",
    )
    parser.add_argument("--wave-size", type=int, default=None,
                        help="Max concurrent migration processes per wave (cross-process via "
                             "ThrottleCoordinator). Drives the OCI Object Storage hardening "
                             "profile injected into each notebook's bootstrap: <=8 conservative, "
                             "9-200 balanced, >200 aggressive. Default: AIDP_WAVE_SIZE env "
                             "(48 if unset). Set to 0 to disable wave-concurrency capping.")
    args = parser.parse_args()

    # Wave size: explicit flag overrides env. Propagate to env so the
    # hardening cell injected into each notebook bootstrap picks the same
    # profile, and ThrottleCoordinator uses the same budget.
    if args.wave_size is not None:
        os.environ["AIDP_WAVE_SIZE"] = str(args.wave_size)
        os.environ["AIDP_THROTTLE_BUDGET"] = str(max(1, args.wave_size)) if args.wave_size > 0 else "999999"

    # Apply environment config — must happen before any code uses these globals
    DATALAKE_OCID   = args.datalake_ocid
    # Derive AIDP_BASE from the datalake OCID region unless explicitly overridden
    if args.aidp_base != AIDP_BASE:
        AIDP_BASE = args.aidp_base  # explicit --aidp-base wins
    else:
        from aidp_executor import get_region_from_ocid
        _region = get_region_from_ocid(DATALAKE_OCID)
        AIDP_BASE = f"https://aidp.{_region}.oci.oraclecloud.com/20240831"
    WORKSPACE_ID    = args.workspace_id
    OCI_PROFILE     = args.oci_profile
    # Strip trailing slash(es) so downstream f-strings like
    # f"{OUTPUT_BASE}/{job_name}/..." don't produce a doubled slash (//), which
    # leaks into migrated paths, the registry, task_values.json, and %run rewrites.
    # Guard None: --output-base is not required here (defaults to None).
    OUTPUT_BASE     = args.output_base.rstrip("/") if args.output_base else args.output_base

    # The cell-execution session (cluster_session → AIDPSession) is created with
    # only cluster_id and otherwise falls back to aidp_executor's module defaults.
    # Override them to this run's target so execution hits the right lake/
    # workspace/profile (session endpoint auto-derives from the lake region).
    import aidp_executor as _ae
    _ae.DEFAULT_LAKE_OCID = DATALAKE_OCID
    _ae.DEFAULT_WORKSPACE_ID = WORKSPACE_ID
    _ae.DEFAULT_OCI_PROFILE = OCI_PROFILE

    DOWNLOAD_META_URL = (f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/{WORKSPACE_ID}"
                         f"/actions/downloadFileMeta")
    _SIGNER = None  # reset so signer() picks up new OCI_PROFILE
    START_TASK = args.start_task.strip()
    ONLY_TASKS = [t.strip() for t in args.only_tasks.split(",") if t.strip()] if args.only_tasks else []
    SKIP_MIGRATED = args.skip_migrated
    DEPENDENCY_BACKFILL = args.dependency_backfill
    DIRECT_EXECUTE = args.direct_execute
    CODE_ONLY = args.code_only
    NOTEBOOK_LIFECYCLE = args.notebook_lifecycle
    if NOTEBOOK_LIFECYCLE == "replace-source" and CODE_ONLY:
        raise StrictPreflightError("--notebook-lifecycle replace-source cannot be used with --code-only")
    # Propagate into agent_migrate (separate module with its own copies)
    import agent_migrate as _am
    _am.AIDP_BASE     = AIDP_BASE
    _am.DATALAKE_OCID = DATALAKE_OCID
    _am.WORKSPACE_ID  = WORKSPACE_ID
    _am.OCI_PROFILE   = OCI_PROFILE
    _am.DOWNLOAD_META_URL = DOWNLOAD_META_URL
    _am.UPLOAD_FOLDER_URL = (f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}/workspaces/{WORKSPACE_ID}"
                              f"/objects")
    _am.SIGNER = None  # reset cached signer

    # Load bucket mapping
    from context_tools import load_bucket_mapping
    mapping = load_bucket_mapping(args.bucket_mapping)
    tprint(f"Bucket mapping: {len(mapping)} S3 buckets loaded from {args.bucket_mapping}")
    if not mapping:
        raise StrictPreflightError(
            "STRICT_PREFLIGHT: bucket mapping is missing or empty; refusing notebook conversion"
        )
    _runtime_bucket_bootstrap = _aidp_compat_bucket_bootstrap_code(mapping)

    # Load manifest
    with open(args.manifest) as f:
        manifest = json.load(f)

    jobs = manifest["jobs"]
    if args.jobs:
        selected = set(args.jobs.split(","))
        jobs = [j for j in jobs if j["job_name"] in selected]
    if not jobs:
        raise StrictPreflightError("STRICT_PREFLIGHT: job selection is empty")
    for _strict_job in jobs:
        normalize_job_parameter_strings(_strict_job)
        _strict_selected = validate_requested_task_scope(
            _strict_job, START_TASK, ONLY_TASKS
        )
        tprint(
            "STRICT_PREFLIGHT task scope PASS: "
            + ", ".join(_strict_selected)
        )

    tprint(f"{'='*60}")
    tprint(f"Job Migration Orchestrator (serial)")
    tprint(f"{'='*60}")
    tprint(f"Jobs: {len(jobs)}")
    tprint(f"Cluster: {args.cluster or '(per-task from manifest)'}")
    tprint(f"Output: {OUTPUT_BASE}")
    tprint(f"Notebook lifecycle: {NOTEBOOK_LIFECYCLE}")
    tprint(f"Started: {datetime.now().isoformat()}")

    # Propagate AIDP config into cluster_lifecycle module
    import cluster_lifecycle as _cl
    _cl.AIDP_BASE = AIDP_BASE
    _cl.DATALAKE_OCID = DATALAKE_OCID
    _cl.WORKSPACE_ID = WORKSPACE_ID
    _cl.OCI_PROFILE = OCI_PROFILE
    _cl._SIGNER = None  # reset cached signer after profile change

    # Create singleton cluster session
    from cluster_session import cluster

    # Define bootstrap snippets (replayed on every fresh connect / cluster switch)
    _bootstrap_snippets = [
        "from aidp_compat import dbutils, displayHTML, sql, translate_path",
        f"import os; os.makedirs('{OUTPUT_BASE}', exist_ok=True)",
    ]
    if not CODE_ONLY:
        _bootstrap_snippets.append(_runtime_bucket_bootstrap)

    async def _connect_and_bootstrap(cluster_id: str, job_name: str = "default"):
        """Connect to a cluster and run bootstrap snippets."""
        from cluster_lifecycle import (
            ensure_cluster_running,
            ensure_aidp_compat_installed,
            ensure_baseline_jars_installed,
            ensure_pinned_requirements_installed,
        )
        # Stage baseline JARs BEFORE starting so they load on JVM boot.
        await ensure_baseline_jars_installed(cluster_id)
        await ensure_pinned_requirements_installed(cluster_id)
        await ensure_cluster_running(cluster_id)
        await ensure_aidp_compat_installed(cluster_id)
        _session_name = f"aidp_mig_{job_name}"
        await cluster.connect(cluster_id=cluster_id, session_name=_session_name)
        for snippet in _bootstrap_snippets:
            _bootstrap_result = await cluster.execute(snippet, timeout=30)
            if snippet is _runtime_bucket_bootstrap:
                assert_strict_preflight_result(_bootstrap_result)
            cluster.register_bootstrap(snippet)
        tprint(f"Session ready on cluster {cluster_id[:12]}...")

    if args.cluster:
        # Explicit --cluster: connect immediately (original behavior)
        await _connect_and_bootstrap(args.cluster, jobs[0]['job_name'] if jobs else "default")

    # 'session' is now the singleton - all functions that take 'session' use this
    session = cluster

    # Process jobs one at a time
    job_results = []
    for job in jobs:
        try:
            result = await process_job(job, session)
            job_results.append(result)
        except Exception as e:
            print(f"  JOB ERROR: {job['job_name']}: {e}")
            job_results.append({"job_name": job["job_name"], "error": str(e)})

        # Singleton handles its own recycling every 5 min - no manual reconnect needed

    # Summary
    tprint(f"\n{'='*60}")
    tprint(f"MIGRATION COMPLETE")
    print(f"{'='*60}")
    for result in job_results:
        name = result.get("job_name", "?")
        if "error" in result:
            print(f"  {name}: ERROR - {result['error']}")
        else:
            ok      = result.get("total_ok", 0)
            fail    = result.get("total_failed", 0)
            fix     = result.get("total_fixed", 0)
            errored  = result.get("total_errored", 0)
            skipped  = result.get("total_skipped", 0)
            line = f"  {name}: Cells OK={ok} Failed={fail} Fixed={fix}"
            if errored:
                line += f" | Tasks errored={errored}"
            if skipped:
                line += f" | Tasks skipped={skipped}"
            print(line)

    await session.close()


if __name__ == "__main__":
    asyncio.run(main())
