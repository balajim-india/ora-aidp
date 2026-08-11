#!/usr/bin/env python3
"""
Check Data Availability for a Workflow
=========================================
Scans notebooks in an AIDP workflow for READ data dependencies (storage paths
and table references), maps S3/DBFS paths to OCI equivalents, and verifies
availability on the AIDP cluster.

Produces a per-notebook data readiness report to help decide whether to
proceed with migration.

Usage:
    # Check data for a workflow job
    python3 check_data_availability_for_workflow.py \\
        --job-key <JOB-KEY> \\
        --cluster <CLUSTER-ID>

    # From a pre-built manifest
    python3 check_data_availability_for_workflow.py \\
        --manifest reports/behavioral_workflow_manifest_1.json \\
        --cluster <CLUSTER-ID>

    # Check only specific tasks
    python3 check_data_availability_for_workflow.py \\
        --job-key <JOB-KEY> --cluster <CLUSTER-ID> \\
        --only-tasks "02_BaseData_UPI,05_UPI_Feature"
"""

import argparse
import asyncio
import json
import os
import re
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from aidp_executor import AIDPSession, get_oci_signer
from build_dag_from_workflow import (
    fetch_job_definition,
    extract_tasks_from_job,
)
from data_check_extract import extract_from_notebook

import requests as _http_requests  # local notebook fetch via AIDP downloadFileMeta

# ─── Defaults ───────────────────────────────────────────────────────

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_OCI_PROFILE = "NAVI"

# ─── Bucket → Namespace Mapping ────────────────────────────────────

_BUCKET_NS: dict = {}


def load_bucket_ns_mapping(json_path: str = None):
    """Load {bucket_name: namespace} from oci_bucket_tenancy_mapping.json."""
    global _BUCKET_NS
    if json_path is None:
        json_path = os.path.join(PROJECT_DIR, "config", "oci_bucket_tenancy_mapping.json")
    if not os.path.exists(json_path):
        print(f"WARNING: {json_path} not found — S3→OCI mapping unavailable")
        return
    with open(json_path) as f:
        _BUCKET_NS = json.load(f)
    print(f"[data-check] Loaded {len(_BUCKET_NS)} bucket→namespace mappings")


def map_to_oci_path(source_path: str) -> dict:
    """Map an S3/DBFS/mnt path to OCI path using bucket→namespace index.

    Returns: {
        "source": original path,
        "oci_path": mapped oci:// path or None,
        "bucket": extracted bucket name,
        "namespace": resolved namespace or None,
    }
    """
    bucket = None
    sub_path = ""

    if source_path.startswith("s3://") or source_path.startswith("s3a://"):
        m = re.match(r's3a?://([^/]+)(/.*)?', source_path)
        if m:
            bucket = m.group(1)
            sub_path = m.group(2) or "/"
    elif source_path.startswith("dbfs:/"):
        m = re.match(r'dbfs:/(?:mnt/)?([^/]+)(/.*)?', source_path)
        if m:
            bucket = m.group(1)
            sub_path = m.group(2) or "/"
    elif source_path.startswith("/mnt/"):
        m = re.match(r'/mnt/([^/]+)(/.*)?', source_path)
        if m:
            bucket = m.group(1)
            sub_path = m.group(2) or "/"

    if not bucket:
        return {"source": source_path, "oci_path": None, "bucket": None, "namespace": None}

    # Direct lookup in bucket→namespace mapping
    ns = _BUCKET_NS.get(bucket)
    if not ns:
        # Try with oci- prefix
        ns = _BUCKET_NS.get(f"oci-{bucket}")
        if ns:
            bucket = f"oci-{bucket}"
    if not ns:
        # Try stripping oci- prefix
        if bucket.startswith("oci-"):
            ns = _BUCKET_NS.get(bucket[4:])
            if ns:
                bucket = bucket[4:]

    oci_path = f"oci://{bucket}@{ns}{sub_path}" if ns else None
    return {"source": source_path, "oci_path": oci_path, "bucket": bucket, "namespace": ns}


# ─── Read vs Write Classification ──────────────────────────────────

# Patterns that indicate READ operations
_READ_PATTERNS = [
    r'spark\.read\.',
    r'spark\.table\s*\(',
    r'spark\.sql\s*\(\s*["\'](?:SELECT|SHOW|DESCRIBE|WITH)',
    r'pd\.read_',
    r'pandas\.read_',
    r'open\s*\([^)]*["\']r["\']',
    r'open\s*\([^)]*\)\s*(?!.*["\']w)',
    r'dbutils\.fs\.ls\s*\(',
    r'dbutils\.fs\.head\s*\(',
    r'\.load\s*\(',
    r'FROM\s+',
    r'JOIN\s+',
    r'\.option\(.*\.load\(',
    r'sc\.textFile\s*\(',
    r'sc\.wholeTextFiles\s*\(',
]

# Patterns that indicate WRITE operations
_WRITE_PATTERNS = [
    r'\.write\.',
    r'\.save\s*\(',
    r'\.saveAsTable\s*\(',
    r'INSERT\s+(?:INTO|OVERWRITE)',
    r'CREATE\s+TABLE',
    r'dbutils\.fs\.put\s*\(',
    r'dbutils\.fs\.mkdirs\s*\(',
    r'dbutils\.fs\.cp\s*\(',
    r'dbutils\.fs\.mv\s*\(',
    r'open\s*\([^)]*["\']w["\']',
    r'\.to_csv\s*\(',
    r'\.to_parquet\s*\(',
    r'\.to_json\s*\(',
]


def classify_path_usage(source_code: str, path: str) -> str:
    """Classify whether a path is used for READ or WRITE in the given code.

    Returns 'read', 'write', or 'unknown'.
    Looks at the lines containing the path to determine context.
    """
    lines_with_path = []
    for line in source_code.splitlines():
        if path in line or (len(path) > 10 and path[:10] in line):
            lines_with_path.append(line)

    if not lines_with_path:
        return "unknown"

    context = "\n".join(lines_with_path)

    is_read = any(re.search(p, context, re.IGNORECASE) for p in _READ_PATTERNS)
    is_write = any(re.search(p, context, re.IGNORECASE) for p in _WRITE_PATTERNS)

    if is_write and not is_read:
        return "write"
    if is_read and not is_write:
        return "read"
    if is_read and is_write:
        return "read"  # if both, treat as read (conservative)
    return "unknown"


def classify_table_usage(source_code: str, table: str) -> str:
    """Classify whether a table is READ or WRITE."""
    lines_with_table = [l for l in source_code.splitlines() if table in l]
    if not lines_with_table:
        return "unknown"

    context = "\n".join(lines_with_table)

    write_patterns = [
        r'INSERT\s+(?:INTO|OVERWRITE)\s+' + re.escape(table),
        r'CREATE\s+TABLE.*' + re.escape(table),
        r'\.saveAsTable\s*\(\s*["\']' + re.escape(table),
        r'\.write\.',
    ]
    read_patterns = [
        r'FROM\s+' + re.escape(table),
        r'JOIN\s+' + re.escape(table),
        r'spark\.table\s*\(\s*["\']' + re.escape(table),
        r'spark\.read\.table\s*\(\s*["\']' + re.escape(table),
        r'SELECT.*FROM.*' + re.escape(table),
    ]

    is_write = any(re.search(p, context, re.IGNORECASE) for p in write_patterns)
    is_read = any(re.search(p, context, re.IGNORECASE) for p in read_patterns)

    if is_write and not is_read:
        return "write"
    if is_read:
        return "read"
    return "unknown"


# ─── AIDP Output Helpers ────────────────────────────────────────────

def _unwrap(raw: str) -> str:
    """Unwrap AIDP JSON output wrapper.

    AIDP wraps display output as [{"type": ..., "value": ...}]; an empty
    wrapper [] carries no value and must be dropped, otherwise it gets
    concatenated ahead of real stdout (e.g. "[]{...json...}") and breaks the
    json.loads() at the call sites.
    """
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            if not parsed:
                return ""  # empty wrapper — no value
            if "value" in parsed[0]:
                return parsed[0]["value"]
    except Exception:
        pass
    return raw


def unwrap_outputs(outputs: list) -> str:
    """Extract text from AIDP session outputs."""
    text = ""
    seen = set()
    for o in outputs:
        raw = ""
        if o.get("type") == "stream":
            raw = o.get("text", "")
        elif o.get("type") == "execute_result":
            raw = o.get("data", {}).get("text/plain", "")
        val = _unwrap(raw)
        if val and val not in seen:
            text += val
            seen.add(val)
    return text


def parse_cluster_json(output: str) -> dict:
    """Parse the result object from concatenated cluster stdout.

    Every cluster block here ends with exactly one `print(json.dumps(<dict>))`,
    but Spark job-progress events (JSON arrays like [{"stageStatus":"running"}])
    and empty [] display wrappers get interleaved into the stream ahead of it.
    Since every real result is a JSON OBJECT ({...}) and the noise is arrays,
    scan for the LAST top-level {...} span (string-aware brace matching; objects
    nested inside arrays are ignored) and parse that. Raises ValueError if none.
    """
    try:
        v = json.loads(output)
        if isinstance(v, dict):
            return v
    except Exception:
        pass

    spans = []
    depth = 0
    obj_start = None
    in_str = False
    esc = False
    quote = ""
    for i, ch in enumerate(output):
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == quote:
                in_str = False
            continue
        if ch in ('"', "'"):
            in_str = True
            quote = ch
        elif ch in "{[":
            if ch == "{" and depth == 0:
                obj_start = i
            depth += 1
        elif ch in "}]":
            if depth > 0:
                depth -= 1
                if depth == 0 and ch == "}" and obj_start is not None:
                    spans.append((obj_start, i + 1))
                    obj_start = None
    for s, e in reversed(spans):
        try:
            return json.loads(output[s:e])
        except Exception:
            continue
    raise ValueError("no top-level JSON object found in cluster output")


# ─── Data Reference Extraction ──────────────────────────────────────

def _download_notebook_json(signer, aidp_base: str, lake_ocid: str,
                            workspace_id: str, aidp_path: str) -> dict:
    """Download a notebook from AIDP workspace via `downloadFileMeta` + PAR
    URL and return the parsed JSON. Returns None on any failure — caller
    treats missing notebooks as empty extraction (matches prior scanner
    behaviour where a missing file silently skipped).

    All I/O is via the AIDP `/actions/downloadFileMeta` endpoint (same
    pattern used by `scripts/enumerate_and_download.py`) — no cluster,
    no FUSE, no `os.path.exists` on `/Workspace`.
    """
    # AIDP downloadFileMeta expects the workspace-relative path (no
    # leading /Workspace/). Strip if present.
    p = aidp_path
    if p.startswith("/Workspace/"):
        p = p[len("/Workspace/"):]
    elif p.startswith("/"):
        p = p[1:]
    if not p.endswith(".ipynb"):
        p = p + ".ipynb"

    url = f"{aidp_base}/dataLakes/{lake_ocid}/workspaces/{workspace_id}/actions/downloadFileMeta"
    headers = {"Content-Type": "application/json", "path": p, "type": "NOTEBOOK"}
    try:
        r = _http_requests.post(url, auth=signer, headers=headers, data="", timeout=30)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    par_url = (r.json() or {}).get("parUrl")
    if not par_url:
        return None
    try:
        r2 = _http_requests.get(par_url, timeout=60)
    except Exception:
        return None
    if r2.status_code != 200:
        return None
    try:
        return json.loads(r2.content)
    except Exception:
        return None


async def extract_data_refs(session, notebook_paths: list,
                            aidp_base: str = None, lake_ocid: str = None,
                            workspace_id: str = None,
                            oci_profile: str = DEFAULT_OCI_PROFILE) -> dict:
    """Extract storage paths and table references from notebooks LOCALLY.

    Downloads each notebook via the AIDP workspace API (not the cluster's
    FUSE mount) and runs the extraction in-process via
    `data_check_extract.extract_from_notebook`. Cluster session is still
    accepted for API compatibility but is not used here — cluster is only
    needed later in `classify_refs_on_cluster` for existence checks.

    Returns per-notebook dict (unchanged public shape + new fields):
    {
        notebook_path: {
            "paths": [str, ...],
            "tables": [str, ...],
            "unresolved": [str, ...],   # variable-based reads + f-string URLs
            "python_imports": [str, ...],
            "scala_imports": [str, ...],
            "spark_reads": [{"api", "arg", "arg_is_literal"}, ...],   # NEW
            "spark_writes": [{"api", "arg", "arg_is_literal"}, ...],  # NEW
            "boto3_s3": [str, ...],     # NEW: boto3.client('s3') sightings
        }
    }
    """
    # Resolve auth + endpoints from module defaults if caller didn't pass
    aidp_base = aidp_base or f"https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
    lake_ocid = lake_ocid or DEFAULT_LAKE_OCID
    workspace_id = workspace_id or DEFAULT_WORKSPACE_ID
    _, signer = get_oci_signer(oci_profile)
    # ── Local extraction — no cluster round-trip ─────────────────────
    # Each notebook is fetched via AIDP downloadFileMeta (bounded, ~200ms/nb)
    # and parsed in-process by `data_check_extract.extract_from_notebook`.
    # Cluster session is kept on the parameter for API compatibility with
    # existing callers but is not used here — the extraction is pure Python
    # regex + state-machine work that has no reason to run on a cluster.
    #
    # This replaced a ~200-line f-string that was inlined into
    # `session.execute()` and had 3 historical bugs (comment stripper eating
    # URLs, variable-based `spark.read/write` calls not captured,
    # boto3.client('s3') not detected). See `scripts/data_check_extract.py`
    # and `tests/test_check_data_availability.py` for the rewrite.
    classified: dict = {}
    for nb_path in notebook_paths:
        nb_json = _download_notebook_json(signer, aidp_base, lake_ocid, workspace_id, nb_path)
        if nb_json is None:
            # Notebook missing / unreadable — preserve empty entry to match
            # historical scanner's silent-skip behaviour.
            classified[nb_path] = {
                "paths": [], "tables": [], "unresolved": [],
                "python_imports": [], "scala_imports": [],
                "spark_reads": [], "spark_writes": [], "boto3_s3": [],
            }
            continue
        agg = extract_from_notebook(nb_json)
        classified[nb_path] = {
            "paths": agg["paths"],
            "tables": agg["tables"],
            "unresolved": agg["unresolved"],
            "python_imports": agg["python_imports"],
            "scala_imports": agg["scala_imports"],
            "spark_reads": agg["spark_reads"],
            "spark_writes": agg["spark_writes"],
            "boto3_s3": agg["boto3_s3"],
        }
    return classified


async def classify_refs_on_cluster(session, notebook_paths: list, refs: dict) -> dict:
    """Classify paths and tables as read/write by running regex on cluster.

    Returns same structure with usage field added.
    """
    # Build classification request — send paths/tables per notebook
    # and let the cluster do the regex classification
    classify_input = {}
    for nb_path in notebook_paths:
        nb_refs = refs.get(nb_path, {})
        if nb_refs.get("paths") or nb_refs.get("tables"):
            classify_input[nb_path] = {
                "paths": nb_refs.get("paths", []),
                "tables": nb_refs.get("tables", []),
            }

    if not classify_input:
        return refs

    input_json = json.dumps(classify_input)
    result = await session.execute(f"""
import json, os, re

classify_input = {input_json}
results = {{}}

# Read patterns
READ_P = [r'spark\\.read\\.', r'spark\\.table\\s*\\(', r'pd\\.read_',
          r'\\.load\\s*\\(', r'FROM\\s+', r'JOIN\\s+',
          r'sc\\.textFile', r'sc\\.wholeTextFiles', r'dbutils\\.fs\\.ls']
# Write patterns
WRITE_P = [r'\\.write\\.', r'\\.save\\s*\\(', r'\\.saveAsTable',
           r'INSERT\\s+(?:INTO|OVERWRITE)', r'CREATE\\s+TABLE',
           r'dbutils\\.fs\\.put', r'\\.to_csv\\s*\\(', r'\\.to_parquet']

for nb_path, data in classify_input.items():
    candidates = [nb_path]
    if not nb_path.startswith("/Workspace"):
        candidates.append("/Workspace" + nb_path)
    if not nb_path.endswith(".ipynb"):
        candidates = [c + ".ipynb" for c in candidates] + candidates

    def _strip_comments(code):
        code = re.sub(r'(\\\"\\\"\\\"[\\s\\S]*?\\\"\\\"\\\")', '', code)
        code = re.sub(r"(\\\'\\\'\\\'[\\s\\S]*?\\\'\\\'\\\')", '', code)
        code = re.sub(r'/\\*[\\s\\S]*?\\*/', '', code)
        code = re.sub(r'#[^\\n]*', '', code)
        code = re.sub(r'//[^\\n]*', '', code)
        return code

    source = ""
    for path in candidates:
        if os.path.exists(path):
            try:
                with open(path) as fh:
                    nb = json.load(fh)
                for cell in nb.get("cells", []):
                    source += _strip_comments("".join(cell.get("source", []))) + "\\n"
            except:
                pass
            break

    nb_result = {{"paths": [], "tables": []}}

    for p in data["paths"]:
        lines = [l for l in source.splitlines() if p in l]
        ctx = "\\n".join(lines)
        is_r = any(re.search(rp, ctx, re.IGNORECASE) for rp in READ_P)
        is_w = any(re.search(wp, ctx, re.IGNORECASE) for wp in WRITE_P)
        if is_w and not is_r:
            usage = "write"
        else:
            usage = "read"
        nb_result["paths"].append({{"path": p, "usage": usage}})

    _qt = chr(39) + chr(34)  # quotes: ' and "
    for t in data["tables"]:
        lines = [l for l in source.splitlines() if t in l]
        ctx = "\\n".join(lines)
        # Insert-style writes: table must exist
        insert_pats = [r'INSERT\\s+(?:INTO|OVERWRITE)\\s+' + re.escape(t)]
        # Create-style writes: table will be created
        create_pats = [r'CREATE\\s+TABLE.*' + re.escape(t),
                       r'\\.saveAsTable\\s*\\(\\s*[' + _qt + r']' + re.escape(t)]
        r_pats = [r'FROM\\s+' + re.escape(t),
                   r'JOIN\\s+' + re.escape(t),
                   r'spark\\.table\\s*\\(\\s*[' + _qt + r']' + re.escape(t)]
        is_r = any(re.search(rp, ctx, re.IGNORECASE) for rp in r_pats)
        is_insert = any(re.search(wp, ctx, re.IGNORECASE) for wp in insert_pats)
        is_create = any(re.search(wp, ctx, re.IGNORECASE) for wp in create_pats)
        if is_r:
            usage = "read"
        elif is_insert and not is_create:
            usage = "write_insert"
        elif is_create:
            usage = "write_create"
        else:
            usage = "read"
        nb_result["tables"].append({{"table": t, "usage": usage}})

    results[nb_path] = nb_result

print(json.dumps(results))
""", timeout=120)
    output = unwrap_outputs(result.get("outputs", []))
    try:
        classified = parse_cluster_json(output)
    except Exception as e:
        # Do NOT default to "read". A write misclassified as read slips past the
        # write-guard that redirects customer-data writes to the tmp bucket —
        # too dangerous to swallow. Fail loud so the operator can rerun.
        raise RuntimeError(
            "Read/write classification parse failed; refusing to default to 'read' "
            "(would risk treating a customer-data write as a read). "
            f"Raw cluster output (first 500): {output[:500]}"
        ) from e

    # Merge classification into refs
    for nb_path, data in classified.items():
        if nb_path in refs:
            refs[nb_path]["paths"] = data.get("paths", [])
            refs[nb_path]["tables"] = data.get("tables", [])
            refs[nb_path]["unresolved"] = refs[nb_path].get("unresolved", [])
    return refs


# ─── Availability Checks ────────────────────────────────────────────

async def check_tables_describe(session, tables: list) -> dict:
    """Check table availability using DESCRIBE TABLE. Returns {table: result}."""
    if not tables:
        return {}

    tables_json = json.dumps(tables)
    result = await session.execute(f"""
import json
tables = {tables_json}
results = {{}}
for table in tables:
    # Try 2-part and 3-part names
    candidates = [table]
    parts = table.split(".")
    if len(parts) == 2:
        candidates.append(f"default.{{table}}")

    found = False
    for t in candidates:
        try:
            desc = spark.sql(f"DESCRIBE TABLE {{t}}")
            cols = desc.collect()
            schema_info = [f"{{r['col_name']}} {{r['data_type']}}" for r in cols[:10]]
            results[table] = {{"exists": True, "resolved": t,
                              "columns": len(cols),
                              "schema_preview": schema_info}}
            found = True
            break
        except Exception as e:
            err = str(e)[:150]
            if "not found" in err.lower() or "does not exist" in err.lower():
                continue
            results[table] = {{"exists": False, "error": err}}
            found = True
            break

    if not found:
        results[table] = {{"exists": False}}

print(json.dumps(results))
""", timeout=300)
    output = unwrap_outputs(result.get("outputs", []))
    try:
        return parse_cluster_json(output)
    except Exception:
        print(f"WARNING: Table check failed: {output[:300]}")
        return {}


async def check_oci_paths(session, paths: list) -> dict:
    """Check OCI path availability via fs.listStatus() with timeout.
    Returns {path: result}."""
    if not paths:
        return {}

    paths_json = json.dumps(paths)
    result = await session.execute(f"""
import json
paths = {paths_json}
results = {{}}
for path in paths:
    try:
        jvm = spark._jvm
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        uri = jvm.java.net.URI(path)
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
        p = jvm.org.apache.hadoop.fs.Path(path)
        exists = fs.exists(p)
        if exists:
            try:
                status = fs.listStatus(p)
                count = 0
                for s in status:
                    count += 1
                    if count > 100:
                        break
                results[path] = {{"exists": True, "items": count}}
            except:
                results[path] = {{"exists": True, "items": "?"}}
        else:
            results[path] = {{"exists": False}}
    except Exception as e:
        err = str(e)[:150]
        if "AccessDenied" in err or "403" in err:
            results[path] = {{"exists": "access_denied", "error": err}}
        else:
            results[path] = {{"exists": False, "error": err}}
print(json.dumps(results))
""", timeout=60)
    output = unwrap_outputs(result.get("outputs", []))
    try:
        return parse_cluster_json(output)
    except Exception:
        print(f"WARNING: OCI path check failed: {output[:300]}")
        return {}


async def check_local_paths(session, paths: list) -> dict:
    """Check Volume/Workspace paths via ls on cluster.
    Returns {path: result}."""
    if not paths:
        return {}

    paths_json = json.dumps(paths)
    result = await session.execute(f"""
import json, subprocess
paths = {paths_json}
results = {{}}
for path in paths:
    try:
        r = subprocess.run(["ls", path], capture_output=True, timeout=10, text=True)
        if r.returncode == 0:
            items = [x for x in r.stdout.strip().splitlines() if x]
            results[path] = {{"exists": True, "items": len(items)}}
        else:
            results[path] = {{"exists": False, "error": r.stderr.strip()[:100]}}
    except subprocess.TimeoutExpired:
        results[path] = {{"exists": "timeout"}}
    except Exception as e:
        results[path] = {{"exists": False, "error": str(e)[:100]}}
print(json.dumps(results))
""", timeout=60)
    output = unwrap_outputs(result.get("outputs", []))
    try:
        return parse_cluster_json(output)
    except Exception:
        print(f"WARNING: Local path check failed: {output[:300]}")
        return {}


def _scala_class_forname_candidates(cls: str) -> list:
    """Return the ordered list of Class.forName candidates to try for `cls`.

    The extractor's `spark._jvm.<chain>` regex greedily captures method
    invocations and static-field / nested-object accesses alongside the class
    name, e.g. `spark._jvm.com.foo.Utils.getDate(ts)` yields
    ``"com.foo.Utils.getDate"`` — a method chain that Class.forName can never
    resolve. To handle that (plus Scala-object.method chains like
    ``functions.col``) without a fragile lowercase-tail heuristic in the
    extractor, also try the one-segment-shorter form.

    Candidates, in order:
      1. `cls`             — as extracted (matches bare classes)
      2. `cls$`            — Scala object form for `cls`
      3. `cls[:-last]`     — parent (matches method / static-field chains) if ≥ 2 segments remain
      4. `cls[:-last]$`    — Scala object form for the parent
    """
    cands = [cls, cls + "$"]
    if "." in cls:
        trimmed = cls.rsplit(".", 1)[0]
        if "." in trimmed:  # need at least X.Y to be a plausible FQN
            cands.extend([trimmed, trimmed + "$"])
    return cands


async def check_libraries(session, python_imports: list, scala_imports: list) -> dict:
    """Check library availability on cluster. Auto-installs missing Python packages via pip.

    Returns {"python": {module: {"available": bool, "installed": bool, "error": str}},
             "scala":  {class:  {"available": bool, "error": str}}}
    Only missing/failed entries are returned — available packages are omitted from report.
    """
    result = {"python": {}, "scala": {}}
    if not python_imports and not scala_imports:
        return result

    py_json = json.dumps(python_imports)
    sc_json = json.dumps(scala_imports)
    check_result = await session.execute(f"""
import json, importlib, subprocess

py_imports = {py_json}
sc_imports = {sc_json}
results = {{"python": {{}}, "scala": {{}}}}

# Fix 7j (2026-07-25): keep BOTH the top-level dedup (for install decisions —
# submodules like slack_sdk.errors share the same pip package as slack_sdk)
# AND the FULL dotted list (for submodule-presence checks). Without the full
# list, `from HelperFunctions.constants import *` passes the top-level check
# because `HelperFunctions` folder exists as a workspace package — but the
# `.constants` submodule is missing, and the notebook fails at runtime with
# ModuleNotFoundError. That's the Navi AutoFL APP_SOURCE_NAME cascade root
# cause: sibling constants.py wasn't exported (Fix 7i in dbx_export).
py_imports_full = sorted(set(py_imports))
py_imports = sorted({{m.split(".")[0] for m in py_imports}})

# Step 1: Check Python imports, collect missing
missing_py = []
for mod in py_imports:
    top = mod.split(".")[0]
    try:
        importlib.import_module(top)
    except ImportError:
        missing_py.append(mod)
    except Exception:
        missing_py.append(mod)

# Step 2: Try pip install for missing packages
installed = []
for mod in missing_py:
    top = mod.split(".")[0]
    # Map common import names to pip package names
    pip_name = {{"sklearn": "scikit-learn", "cv2": "opencv-python",
                "pil": "Pillow", "yaml": "pyyaml", "attr": "attrs",
                "dateutil": "python-dateutil", "bs4": "beautifulsoup4",
                "crypto": "pycryptodome"}}.get(top.lower(), top)
    try:
        r = subprocess.run(["pip", "install", "--quiet", pip_name],
                           capture_output=True, text=True, timeout=120)
        if r.returncode == 0:
            installed.append(mod)
    except Exception:
        pass

# Step 3: Re-check everything that was missing
for mod in missing_py:
    top = mod.split(".")[0]
    try:
        importlib.import_module(top)
        if mod in installed:
            results["python"][mod] = {{"available": True, "installed": True}}
        else:
            results["python"][mod] = {{"available": True}}
    except ImportError as e:
        results["python"][mod] = {{"available": False, "error": str(e)[:200]}}
    except Exception as e:
        results["python"][mod] = {{"available": False, "error": str(e)[:200]}}

# Step 4: (Fix 7j 2026-07-25) submodule-presence check.
# For every FULL dotted import like `pkg.sub.leaf`, try to import the full
# path. If the top-level succeeded but the full path fails, the submodule
# is MISSING (e.g. `HelperFunctions.constants` — the folder was exported
# but the .py wasn't). We can't auto-install submodules (they'd come from
# the same package as the top-level), so this is a hard-fail signal for
# the operator to act on: export the missing sibling .py OR provide the
# submodule via requirements.txt.
# Skips: single-segment names (already handled by top-level step) and
# entries whose top-level failed (submodule failure is implied by parent
# failure; no need to re-report).
for full in py_imports_full:
    if "." not in full:
        continue
    top = full.split(".")[0]
    # If top-level failed OR was never checked (available), the submodule
    # status is implied — skip to avoid noisy duplicate entries.
    if top in results["python"] and not results["python"][top].get("available", True):
        continue
    try:
        importlib.import_module(full)
    except ImportError as e:
        # Distinguish "submodule doesn't exist" from "top-level is fine but
        # this specific leaf isn't shipped". Reporter treats it as a hard
        # miss requiring an upstream fix.
        results["python"][full] = {{
            "available": False,
            "submodule_missing": True,
            "error": str(e)[:200],
        }}
    except Exception as e:
        # Other import-time errors (module runs code at import time and
        # raises) — surface them separately since they're a different
        # class of failure.
        results["python"][full] = {{
            "available": False,
            "import_error": True,
            "error": str(e)[:200],
        }}

# Scala/JVM classes — no auto-install possible. Class.forName cannot resolve
# wildcard/group imports or Scala type aliases (e.g. DataFrame = Dataset[Row]),
# and core platform namespaces are always present on the cluster — verify only
# genuine third-party classes to avoid false "missing" reports.
_CORE_JVM = ("java.", "javax.", "scala.", "org.apache.spark.", "spark.")
for cls in sc_imports:
    # Wildcard (pkg._), group (pkg.{{A,B}} -> captured as "pkg.") and trailing-dot
    # imports name a package, not a class — skip.
    if cls.endswith(".") or cls.endswith("._") or "{{" in cls or "}}" in cls:
        continue
    # Core platform classes are guaranteed present.
    if cls.startswith(_CORE_JVM):
        continue
    # Candidate list — MUST match _scala_class_forname_candidates() on the
    # laptop side (that helper is the unit-tested source of truth). Handles
    # extractor-captured method chains + Scala-object.method forms.
    _cands = [cls, cls + "$"]
    if "." in cls:
        _trim = cls.rsplit(".", 1)[0]
        if "." in _trim:
            _cands += [_trim, _trim + "$"]
    loaded = False
    for cand in _cands:
        try:
            spark._jvm.java.lang.Class.forName(cand)
            loaded = True
            break
        except Exception:
            pass
    if not loaded:
        results["scala"][cls] = {{"available": False, "error": f"Class not found: {{cls}}"}}

print(json.dumps(results))
""", timeout=300)
    output = unwrap_outputs(check_result.get("outputs", []))
    try:
        return parse_cluster_json(output)
    except Exception:
        print(f"WARNING: Library check failed: {output[:300]}")
        return result


# ─── Report Generation ──────────────────────────────────────────────

def tprint(*args, **kwargs):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}]", *args, **kwargs)


def generate_report(refs: dict, table_results: dict, oci_results: dict,
                    local_results: dict, lib_results: dict, job_name: str) -> dict:
    """Generate per-notebook data readiness report.

    Returns report dict and prints human-readable summary.
    """
    report = {
        "job_name": job_name,
        "generated_at": datetime.now().isoformat(),
        "summary": {"tables_found": 0, "tables_missing": 0,
                     "paths_found": 0, "paths_missing": 0,
                     "paths_unmapped": 0, "unresolved": 0,
                     "libs_installed": 0, "libs_missing": 0},
        "notebooks": {},
    }

    py_lib_results = lib_results.get("python", {})
    sc_lib_results = lib_results.get("scala", {})

    for nb_path, data in refs.items():
        nb_name = os.path.basename(nb_path)
        nb_report = {"read_tables": [], "read_paths": [], "unresolved": data.get("unresolved", []),
                     "write_tables": [], "write_paths": [], "libraries": []}

        # Tables
        for t_entry in data.get("tables", []):
            table = t_entry["table"] if isinstance(t_entry, dict) else t_entry
            usage = t_entry.get("usage", "unknown") if isinstance(t_entry, dict) else "unknown"
            if usage == "write_create":
                nb_report["write_tables"].append(table)
                continue

            info = table_results.get(table, {})
            entry = {"table": table, "exists": info.get("exists", False)}
            # resolved_name only when it actually differs (e.g. resolved via default.)
            if info.get("resolved") and info["resolved"] != table:
                entry["resolved_name"] = info["resolved"]
            if info.get("columns"):
                entry["columns"] = info["columns"]
            if info.get("error"):
                entry["error"] = info["error"]
            nb_report["read_tables"].append(entry)

            if info.get("exists") is True:
                report["summary"]["tables_found"] += 1
            else:
                report["summary"]["tables_missing"] += 1

        # Paths
        for p_entry in data.get("paths", []):
            path = p_entry["path"] if isinstance(p_entry, dict) else p_entry
            usage = p_entry.get("usage", "unknown") if isinstance(p_entry, dict) else "unknown"
            if usage == "write":
                nb_report["write_paths"].append(path)
                continue

            entry = {"source": path}

            if path.startswith("oci://"):
                info = oci_results.get(path, {})
                entry["type"] = "oci"
                entry["oci_path"] = path
                entry["exists"] = info.get("exists", False)
                if info.get("items"):
                    entry["items"] = info["items"]
                if info.get("error"):
                    entry["error"] = info["error"]
            elif path.startswith("/Volumes/") or path.startswith("/Workspace/"):
                info = local_results.get(path, {})
                entry["type"] = "volume" if path.startswith("/Volumes/") else "workspace"
                entry["exists"] = info.get("exists", False)
                if info.get("items"):
                    entry["items"] = info["items"]
                if info.get("error"):
                    entry["error"] = info["error"]
            else:
                # S3/DBFS/mnt — map to OCI
                mapped = map_to_oci_path(path)
                entry["type"] = "s3" if "s3" in path else "dbfs" if "dbfs" in path else "mnt"
                entry["oci_path"] = mapped["oci_path"]
                if mapped["oci_path"]:
                    info = oci_results.get(mapped["oci_path"], {})
                    entry["exists"] = info.get("exists", False)
                    if info.get("items"):
                        entry["items"] = info["items"]
                    if info.get("error"):
                        entry["error"] = info["error"]
                else:
                    entry["exists"] = "unmapped"
                    report["summary"]["paths_unmapped"] += 1

            if entry.get("exists") is True:
                report["summary"]["paths_found"] += 1
            elif entry.get("exists") != "unmapped":
                report["summary"]["paths_missing"] += 1

            nb_report["read_paths"].append(entry)

        # Libraries — only report items that needed attention
        for mod in data.get("python_imports", []):
            info = py_lib_results.get(mod)
            if info is None:
                # Was already available — skip from report
                continue
            entry = {"module": mod, "type": "python", "available": info.get("available", False)}
            if info.get("installed"):
                entry["installed"] = True
                report["summary"]["libs_installed"] += 1
            if info.get("error"):
                entry["error"] = info["error"]
            # Fix 7j: surface submodule-specific failure kind so operator sees
            # `mod` failed because the SUBMODULE isn't installed (a different
            # class of miss than "package X not on cluster") — needs an
            # upstream fix (export the sibling .py, or ship as part of the
            # package), not a pip install of X.
            if info.get("submodule_missing"):
                entry["submodule_missing"] = True
            if info.get("import_error"):
                entry["import_error"] = True
            nb_report["libraries"].append(entry)
            if not info.get("available"):
                report["summary"]["libs_missing"] += 1
        for cls in data.get("scala_imports", []):
            info = sc_lib_results.get(cls)
            if info is None:
                # Was already on classpath — skip from report
                continue
            entry = {"module": cls, "type": "scala", "available": info.get("available", False)}
            if info.get("error"):
                entry["error"] = info["error"]
            nb_report["libraries"].append(entry)
            if not info.get("available"):
                report["summary"]["libs_missing"] += 1

        report["summary"]["unresolved"] += len(nb_report["unresolved"])
        # Only include notebooks that actually have something to report — skip
        # the ones whose buckets are all empty (most notebooks) to cut noise.
        if any(nb_report[k] for k in ("read_tables", "read_paths", "write_tables",
                                      "write_paths", "unresolved", "libraries")):
            report["notebooks"][nb_path] = nb_report

    return report


def print_report(report: dict):
    """Print human-readable report to console."""
    summary = report["summary"]

    for nb_path, nb_data in report["notebooks"].items():
        nb_name = os.path.basename(nb_path)
        tables = nb_data.get("read_tables", [])
        paths = nb_data.get("read_paths", [])
        unresolved = nb_data.get("unresolved", [])
        libraries = nb_data.get("libraries", [])

        if not tables and not paths and not unresolved and not libraries:
            continue

        print(f"\n{'─'*60}")
        print(f"  {nb_name}")
        print(f"{'─'*60}")

        if tables:
            print(f"\n  TABLES ({len(tables)}):")
            for t in tables:
                table = t["table"]
                resolved = t.get("resolved_name", "")
                resolved_str = f" → {resolved}" if resolved and resolved != table else ""
                if t.get("exists") is True:
                    cols = t.get("columns", "?")
                    print(f"    EXISTS ({cols} cols)  {table}{resolved_str}")
                elif t.get("error"):
                    print(f"    ERROR            {table}")
                    print(f"                     {t['error']}")
                else:
                    print(f"    MISSING          {table}")

        if paths:
            print(f"\n  STORAGE PATHS ({len(paths)} reads):")
            for p in paths:
                source = p["source"]
                oci = p.get("oci_path", "")
                exists = p.get("exists", False)

                if p.get("type") in ("s3", "dbfs", "mnt"):
                    print(f"    Source: {source}")
                    if oci:
                        status = "EXISTS" if exists is True else "ACCESS DENIED" if exists == "access_denied" else "MISSING"
                        items = f" ({p['items']} items)" if p.get("items") else ""
                        print(f"    OCI:    {oci}")
                        print(f"    Status: {status}{items}")
                    else:
                        print(f"    OCI:    UNMAPPED (bucket not in mapping)")
                    print()
                elif p.get("type") == "oci":
                    status = "EXISTS" if exists is True else "ACCESS DENIED" if exists == "access_denied" else "MISSING"
                    items = f" ({p['items']} items)" if p.get("items") else ""
                    print(f"    {status}{items}  {source}")
                else:
                    status = "EXISTS" if exists is True else "TIMEOUT" if exists == "timeout" else "MISSING"
                    items = f" ({p['items']} items)" if p.get("items") else ""
                    print(f"    {status}{items}  {source}")

        # Write targets (create-style, not checked — table will be created)
        write_tables = nb_data.get("write_tables", [])
        write_paths = nb_data.get("write_paths", [])
        if write_tables or write_paths:
            print(f"\n  WRITE TARGETS (create-style, not checked):")
            for t in write_tables:
                print(f"    TABLE  {t}")
            for p in write_paths:
                print(f"    PATH   {p}")

        if unresolved:
            print(f"\n  UNRESOLVED ({len(unresolved)}) — dynamic paths, needs execution:")
            for u in unresolved:
                print(f"    {u}")

        # Libraries — only show items that needed attention
        missing_libs = [l for l in libraries if not l.get("available")]
        installed_libs = [l for l in libraries if l.get("available") and l.get("installed")]
        if missing_libs:
            print(f"\n  LIBRARIES — MISSING ({len(missing_libs)}):")
            for l in missing_libs:
                ltype = l["type"].upper()
                print(f"    MISSING  [{ltype}]  {l['module']}")
                if l.get("error"):
                    print(f"             {l['error']}")
        if installed_libs:
            print(f"\n  LIBRARIES — auto-installed ({len(installed_libs)}):")
            for l in installed_libs:
                print(f"    INSTALLED  [PYTHON]  {l['module']}")

    # Overall summary
    print(f"\n{'='*60}")
    print(f"  DATA AVAILABILITY SUMMARY: {report['job_name']}")
    print(f"{'='*60}")
    print(f"  Tables:     {summary['tables_found']} found, {summary['tables_missing']} missing")
    print(f"  Paths:      {summary['paths_found']} found, {summary['paths_missing']} missing, {summary['paths_unmapped']} unmapped")
    print(f"  Libraries:  {summary['libs_installed']} auto-installed, {summary['libs_missing']} missing")
    print(f"  Unresolved: {summary['unresolved']} (dynamic/parameterized)")
    total_missing = summary["tables_missing"] + summary["paths_missing"]
    libs_missing = summary["libs_missing"]
    if total_missing == 0 and summary["paths_unmapped"] == 0 and libs_missing == 0:
        print(f"\n  RESULT: ALL DEPENDENCIES AVAILABLE — ready to migrate")
    elif libs_missing > 0:
        print(f"\n  RESULT: {libs_missing} library(s) MISSING — install before migrating")
        if total_missing > 0:
            print(f"          {total_missing} data source(s) also MISSING")
    elif total_missing == 0:
        print(f"\n  RESULT: DATA AVAILABLE (but {summary['paths_unmapped']} paths unmapped — check manually)")
    else:
        print(f"\n  RESULT: {total_missing} data source(s) MISSING — review before migrating")
    print(f"{'='*60}")


# ─── Main ────────────────────────────────────────────────────────────

async def main():
    parser = argparse.ArgumentParser(
        description="Check data availability for notebooks in an AIDP workflow")

    parser.add_argument("--job-key",
                        help="AIDP job key (UUID) from the workflow")
    parser.add_argument("--manifest",
                        help="Pre-built manifest JSON (skips API fetch)")
    parser.add_argument("--cluster", required=True,
                        help="AIDP cluster ID (required — no default)")
    parser.add_argument("--only-tasks", default="",
                        help="Comma-separated task_key substrings to check")
    parser.add_argument("--output",
                        help="Save JSON report to file (optional)")
    parser.add_argument("--bucket-mapping",
                        default=os.path.join(PROJECT_DIR, "config", "oci_bucket_tenancy_mapping.json"),
                        help="Path to bucket→namespace JSON (default: %(default)s)")

    # AIDP environment
    parser.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID)
    parser.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID)
    parser.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE)

    args = parser.parse_args()

    if not args.manifest and not args.job_key:
        parser.error("Either --job-key or --manifest is required")

    # Load bucket mapping
    load_bucket_ns_mapping(args.bucket_mapping)

    # ── Extract notebook paths ──
    if args.manifest:
        tprint(f"Loading manifest from {args.manifest}")
        with open(args.manifest) as f:
            manifest = json.load(f)
        job = manifest["jobs"][0]
        tasks = job["tasks"]
        job_name = job.get("job_name", "unknown")
    else:
        tprint(f"Fetching workflow: {args.job_key}")
        job_data = fetch_job_definition(
            args.workspace_id, args.job_key,
            lake_ocid=args.lake_ocid, oci_profile=args.oci_profile)
        job_name = job_data.get("name", "").replace(".job", "") or args.job_key
        tasks = extract_tasks_from_job(job_data)

    if not tasks:
        print("ERROR: No notebook tasks found")
        sys.exit(1)

    # Filter tasks
    only_tasks = [t.strip() for t in args.only_tasks.split(",") if t.strip()] if args.only_tasks else []
    if only_tasks:
        tasks = [t for t in tasks if any(ot in t["task_key"] for ot in only_tasks)]
        tprint(f"Filtered to {len(tasks)} task(s)")

    # Collect notebook paths (tasks + deps, recursively flattening nested_deps)
    def _flatten_deps(dep_list, out):
        for dep in dep_list:
            dp = dep if isinstance(dep, str) else dep.get("path", "")
            if dp and dp not in out:
                out.append(dp)
            if isinstance(dep, dict) and dep.get("nested_deps"):
                _flatten_deps(dep["nested_deps"], out)

    notebook_paths = []
    for t in tasks:
        nb = t.get("notebook_path", "")
        if nb and nb not in notebook_paths:
            notebook_paths.append(nb)
        _flatten_deps(t.get("run_deps", []), notebook_paths)

    tprint(f"Workflow: {job_name} ({len(tasks)} tasks, {len(notebook_paths)} notebooks)")

    # ── Connect to cluster ──
    tprint(f"Connecting to cluster {args.cluster[:12]}...")
    session = AIDPSession(lake_ocid=args.lake_ocid, workspace_id=args.workspace_id,
                          cluster_id=args.cluster, oci_profile=args.oci_profile,
                          session_name=f"data_check_{job_name}")
    await session.connect()

    # ── Step 1: Extract data references ──
    tprint("Extracting data references from notebooks...")
    refs = await extract_data_refs(session, notebook_paths)
    total_paths = sum(len(r.get("paths", [])) for r in refs.values())
    total_tables = sum(len(r.get("tables", [])) for r in refs.values())
    tprint(f"Found {total_paths} storage paths, {total_tables} table references")

    # ── Step 2: Classify read vs write ──
    tprint("Classifying read vs write operations...")
    refs = await classify_refs_on_cluster(session, notebook_paths, refs)

    # Count read-only refs
    read_tables = set()
    read_oci_paths = []
    read_local_paths = []
    read_s3_mapped_oci = []

    for nb_path, data in refs.items():
        for t_entry in data.get("tables", []):
            if isinstance(t_entry, dict) and t_entry.get("usage") not in ("write_create",):
                # Check read tables AND write_insert tables (INSERT INTO needs table to exist)
                read_tables.add(t_entry["table"])
            elif isinstance(t_entry, str):
                read_tables.add(t_entry)

        for p_entry in data.get("paths", []):
            path = p_entry["path"] if isinstance(p_entry, dict) else p_entry
            usage = p_entry.get("usage", "unknown") if isinstance(p_entry, dict) else "unknown"
            if usage == "write":
                continue

            if path.startswith("oci://"):
                read_oci_paths.append(path)
            elif path.startswith("/Volumes/") or path.startswith("/Workspace/"):
                read_local_paths.append(path)
            else:
                mapped = map_to_oci_path(path)
                if mapped["oci_path"]:
                    read_s3_mapped_oci.append(mapped["oci_path"])

    # Deduplicate
    read_tables = sorted(read_tables)
    read_oci_paths = sorted(set(read_oci_paths + read_s3_mapped_oci))
    read_local_paths = sorted(set(read_local_paths))

    # Gather library imports across all notebooks (deduplicated)
    all_python_imports = set()
    all_scala_imports = set()
    for nb_path, data in refs.items():
        all_python_imports.update(data.get("python_imports", []))
        all_scala_imports.update(data.get("scala_imports", []))
    all_python_imports = sorted(all_python_imports)
    all_scala_imports = sorted(all_scala_imports)

    tprint(f"Read dependencies: {len(read_tables)} tables, "
           f"{len(read_oci_paths)} OCI paths, {len(read_local_paths)} local paths")
    tprint(f"Library imports: {len(all_python_imports)} Python, {len(all_scala_imports)} Scala/JVM")

    # ── Step 3: Check availability ──
    tprint("Checking table availability (DESCRIBE TABLE)...")
    table_results = await check_tables_describe(session, read_tables)

    tprint("Checking OCI path availability (fs.listStatus)...")
    oci_results = await check_oci_paths(session, read_oci_paths)

    tprint("Checking Volume/Workspace paths (ls)...")
    local_results = await check_local_paths(session, read_local_paths)

    tprint("Checking library availability (import/Class.forName)...")
    lib_results = await check_libraries(session, all_python_imports, all_scala_imports)

    await session.close()

    # ── Step 4: Generate report ──
    report = generate_report(refs, table_results, oci_results, local_results, lib_results, job_name)
    print_report(report)

    # Save JSON report if requested
    if args.output:
        os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
        with open(args.output, "w") as f:
            json.dump(report, f, indent=2)
        tprint(f"Report saved to {args.output}")


if __name__ == "__main__":
    asyncio.run(main())
