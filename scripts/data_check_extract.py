"""Pure-Python extraction logic for the data-availability check.

Runs LOCALLY (no cluster). `check_data_availability_for_workflow.py` imports
this module directly, downloads each notebook via AIDP `downloadFileMeta`,
and calls `extract_from_notebook(nb_json)` on the parsed result. Cluster is
only used later for the existence checks (paths on Object Storage, table
lookups) that require the Spark session.

Public API:
  strip_comments(code, lang)     -> code with comments removed but strings/URLs preserved
  extract_from_source(src, lang) -> dict of paths/tables/unresolved/spark_reads/spark_writes/boto3_s3
  extract_from_notebook(nb_json) -> aggregated dict for the whole notebook

Bugs this module fixes vs. the historical cluster-side scanner:
  #1 Old scanner did `re.sub(r'//[^\n]*', '', code)` which killed every
     `s3://…`, `oci://…`, `dbfs://…` URL — the `//` after the scheme was
     treated as a Scala line comment.
  #2 Old scanner only matched `spark.read/write` with LITERAL string args.
     `spark.read.load(CUST_DEVICE_PATH)` was invisible.
  #3 `boto3.client('s3')` wasn't detected at all.
  #4 Chained calls like `spark.read.format("hudi").option(...).load(var)`
     didn't match — the read regex only allowed a single optional `.format`.
  #5 `.write.mode("overwrite").parquet(path)` — dominant PySpark write
     pattern — didn't match at all.
  #6 Triple-quoted string bodies were deleted, losing URLs inside
     `spark.sql(\"\"\"...\"\"\")`.
  #7 Comment strip was not quote-aware — `x = "abc#def"` produced `x = "abc`.
  #8 `fr"..."` / `rf"..."` string prefixes were misclassified.
"""
import re
from typing import Any, Dict, List


# ─── STRING PREFIX HANDLING ──────────────────────────────────────────
# Python string prefixes: any combination of r/R, b/B, f/F, u/U, up to 3 chars.
# https://docs.python.org/3/reference/lexical_analysis.html#string-and-bytes-literals
_STRING_PREFIX_RE = re.compile(r'[rRbBfFuU]{0,3}$')


def _at_string_start(code: str, i: int) -> int:
    """If `code[i]` is a quote possibly preceded by a valid string prefix,
    return the length of the prefix (0-3). Otherwise return -1.

    Rule: Python allows [rR] [bB] [fF] [uU] in any order, 0-3 total, followed
    by a quote. Bare quote (no prefix) is length 0 — still a string start.
    """
    if i >= len(code) or code[i] not in ('"', "'"):
        return -1
    # Look back up to 3 chars for a valid prefix
    look_start = max(0, i - 3)
    prefix = code[look_start:i]
    m = _STRING_PREFIX_RE.search(prefix)
    if m:
        # Prefix must be immediately adjacent to the quote AND not preceded
        # by an identifier char (otherwise `myfr'x'` would false-positive
        # as a prefixed string starting at 'r').
        pre_len = len(m.group(0))
        prefix_start = i - pre_len
        if prefix_start > 0:
            prior = code[prefix_start - 1]
            if prior.isalnum() or prior == '_':
                return 0  # not a prefix — quote stands alone
        return pre_len
    return 0


# ─── COMMENT-STRIPPING STATE MACHINE ─────────────────────────────────


def strip_comments(code: str, lang: str = "python") -> str:
    """Strip source comments while preserving string literals and URLs.

    State machine walks the source char-by-char and tracks whether we're
    currently inside a single/double/triple-quoted string. Comments are only
    stripped OUTSIDE string boundaries.

      lang="python"  : strip `#` line comments. `//` is NOT stripped
                       (Python integer division, not a comment).
      lang="scala"   : strip `//` line comments AND `/* … */` block
                       comments. `#` is NOT stripped (not a Scala comment).
      lang="sql"     : strip `--` line comments AND `/* … */` block
                       comments. `#` is stripped (some SQL dialects).
      lang="r"       : strip `#` line comments.
      lang=""/unknown: strip `#` (Python-style), skip `//` (Python-ish
                       default — safer to preserve than to destroy).

    This fixes the historical bug where the scanner destroyed every URL
    like `s3://…` — the `//` was treated as a Scala comment. Now:
      - Python cells: `//` is never a comment (integer division).
      - Scala cells: `//` inside `scheme://…` is protected by the string
        state machine — we only see it AFTER the enclosing quote closes.

    Triple-quoted string bodies are PRESERVED (previously stripped), so
    URLs inside `spark.sql(\"\"\"…s3://bucket/…\"\"\")` still surface.
    """
    if not code:
        return code

    out: List[str] = []
    i = 0
    n = len(code)
    in_str: str = ""  # "" (not in string), "'", '"', "'''", '"""'

    strip_hash = lang in ("", "python", "r", "sql")
    # Python integer division `x // y` — do NOT treat `//` as a comment
    strip_slash_slash = lang in ("scala",)
    strip_dash_dash = lang in ("sql",)
    strip_block_c = lang in ("scala", "sql")

    while i < n:
        c = code[i]

        # (1) In-string state — emit chars until the closing quote is found.
        if in_str:
            # Escape handling: `\<any>` inside string is a 2-char sequence
            # and cannot end the string on the second char.
            if c == '\\' and i + 1 < n:
                out.append(c)
                out.append(code[i + 1])
                i += 2
                continue
            out.append(c)
            # Triple-quote close?
            if len(in_str) == 3 and code[i:i + 3] == in_str:
                # We just emitted the first `'` — emit the next two, close.
                if i + 1 < n:
                    out.append(code[i + 1])
                if i + 2 < n:
                    out.append(code[i + 2])
                i += 3
                in_str = ""
                continue
            # Single-quote close?
            if len(in_str) == 1 and c == in_str:
                in_str = ""
            i += 1
            continue

        # (2) Not in a string. Check for comment starts first (they cannot
        #     be preceded by a valid string prefix — those need a quote next).
        if strip_hash and c == '#':
            # Python `#` line comment
            j = code.find('\n', i)
            if j == -1:
                break  # end-of-source — everything left is comment
            i = j
            continue
        if strip_slash_slash and c == '/' and i + 1 < n and code[i + 1] == '/':
            j = code.find('\n', i)
            if j == -1:
                break
            i = j
            continue
        if strip_dash_dash and c == '-' and i + 1 < n and code[i + 1] == '-':
            j = code.find('\n', i)
            if j == -1:
                break
            i = j
            continue
        if strip_block_c and c == '/' and i + 1 < n and code[i + 1] == '*':
            end = code.find('*/', i + 2)
            if end == -1:
                break
            i = end + 2
            continue

        # (3) Check for string start (with optional prefix).
        if c in ('"', "'"):
            pre_len = _at_string_start(code, i)
            # pre_len is 0 or more; either way we enter a string here
            if pre_len < 0:
                # not a quote — shouldn't happen given c check above
                out.append(c)
                i += 1
                continue
            # We've already emitted code up to before the prefix in prior
            # iterations, so we don't need to backtrack — just emit the quote.
            # Triple-quote check
            if code[i:i + 3] in ('"""', "'''"):
                in_str = code[i:i + 3]
                out.append(code[i])
                out.append(code[i + 1])
                out.append(code[i + 2])
                i += 3
                continue
            in_str = c
            out.append(c)
            i += 1
            continue

        # (4) Regular source char — emit and advance.
        out.append(c)
        i += 1

    return ''.join(out)


# ─── URL SCHEME PATTERNS ─────────────────────────────────────────────
_S3_URL_RE      = re.compile(r's3a?://[\w\-\.]+/[\w\-\./]*')
_OCI_URL_RE     = re.compile(r'oci://[\w\-\.]+@[\w]+/[\w\-\./]*')
_DBFS_URL_RE    = re.compile(r'dbfs:/[\w\-\./]+')
_MNT_URL_RE     = re.compile(r'/mnt/[\w\-\./]+')
_VOLUMES_URL_RE = re.compile(r'/Volumes/[\w\-\./]+')

_URL_SCANNERS = [
    ("s3",      _S3_URL_RE),
    ("oci",     _OCI_URL_RE),
    ("dbfs",    _DBFS_URL_RE),
    ("mnt",     _MNT_URL_RE),
    ("volumes", _VOLUMES_URL_RE),
]

# f-string URL literal (all Python prefix variants: f, F, rf, fr, Fr, Rf, etc.)
_FSTRING_URL_RE = re.compile(
    r'(?:[fF][rR]?|[rR][fF])["\']((?:s3|oci|dbfs|/mnt|/Volumes)[^"\']*)["\']'
)


# ─── VARIABLE-BASED SPARK READ / WRITE ───────────────────────────────
# Real customer forms these capture that the OLD scanner missed:
#   spark.read.load(var)
#   spark.read.parquet(var)
#   spark.read.format("hudi").load(var)
#   spark.read.format("parquet").option("k","v").option("k2","v2").load(var)
#   spark.read.option("k","v").parquet(var)
#   df.write.mode("overwrite").parquet(var)              ← dominant write
#   df.write.mode("append").partitionBy("dt").parquet(var)
#   df.write.format("delta").mode("overwrite").save(var)
#
# The `(?:\.\w+\s*\([^()]*\))*` middle allows zero-or-more chained method
# calls like `.format(...)`, `.option(...)`, `.mode(...)`, `.partitionBy(...)`
# between `.read`/`.write` and the terminal API. `[^()]*` is deliberately
# ungreedy on nested parens — realistic chained args are simple literals.
_READ_APIS  = "load|parquet|json|csv|orc|text|table|jdbc|delta|avro"
_WRITE_APIS = "save|saveAsTable|parquet|json|csv|orc|text|insertInto|jdbc|delta|avro"

_SPARK_READ_RE = re.compile(
    rf'spark\.read(?:\s*\.\w+\s*\([^()]*\))*\s*\.({_READ_APIS})\s*\(\s*([^)]*?)\s*\)',
    re.DOTALL,
)
_SPARK_WRITE_RE = re.compile(
    rf'\.write(?:\s*\.\w+\s*\([^()]*\))*\s*\.({_WRITE_APIS})\s*\(\s*([^)]*?)\s*\)',
    re.DOTALL,
)


def _arg_is_literal_string(arg: str) -> bool:
    r"""Return True if the captured arg is a string literal.

    Accepts every valid Python prefix combination: r, R, b, B, f, F, u, U
    (0-3 chars) followed by a quote (single, double, or triple).
    """
    a = arg.strip()
    if not a:
        return False
    if a[0] in ('"', "'"):
        return True
    # Check for prefix (up to 3 chars) followed by a quote
    m = re.match(r'^[rRbBfFuU]{1,3}["\']', a)
    return m is not None


# ─── BOTO3 S3 CALLS ──────────────────────────────────────────────────
_BOTO3_S3_RE = re.compile(r"boto3\.(?:client|resource)\s*\(\s*['\"]s3['\"]")


# ─── TABLE PATTERNS ──────────────────────────────────────────────────
_SQL_KW_TABLE_RE = re.compile(
    r'(?:FROM|JOIN|INTO|TABLE|OVERWRITE)\s+(\w+\.\w+)',
    re.IGNORECASE,
)
_SPARK_TABLE_LITERAL_RE = re.compile(r"""spark\.(?:sql|table|read\.table)\s*\(\s*['"]([\w]+\.[\w]+)""")
_SAVE_AS_TABLE_RE       = re.compile(r"""\.saveAsTable\s*\(\s*['"]([\w]+\.[\w]+)""")
_INSERT_INTO_RE         = re.compile(r"""\.insertInto\s*\(\s*['"]([\w]+\.[\w]+)""")

_SQL_TABLE_SKIP_LHS = frozenset(("self", "spark", "dbutils", "sc", "np", "pd", "plt"))


# ─── IMPORT SKIP-LISTS ───────────────────────────────────────────────
_SKIP_PY = frozenset({
    "os", "sys", "json", "re", "math", "time", "datetime",
    "collections", "functools", "itertools", "typing", "abc",
    "io", "copy", "pickle", "csv", "pathlib", "shutil", "hashlib",
    "base64", "uuid", "socket", "http", "urllib", "logging",
    "warnings", "subprocess", "multiprocessing", "threading",
    "importlib", "operator", "string", "struct", "enum",
    "contextlib", "textwrap", "traceback", "inspect", "gc",
    "signal", "tempfile", "glob", "fnmatch", "stat",
    "builtins", "__future__", "array", "bisect", "heapq",
    "decimal", "fractions", "random", "statistics",
    "pprint", "reprlib", "types", "weakref",
    "codecs", "unicodedata", "locale", "gettext",
    "argparse", "configparser", "secrets", "hmac",
    "xml", "html", "email", "mimetypes",
    "concurrent", "asyncio", "queue",
    "ctypes", "platform", "sysconfig",
    "unittest", "doctest", "pdb",
    "zipfile", "gzip", "bz2", "lzma", "tarfile",
    "sqlite3", "dbm", "shelve",
    "IPython", "ipykernel", "ipywidgets",
    "pyspark", "pandas", "numpy", "scipy", "sklearn",
    "matplotlib", "seaborn", "plotly",
    "pyarrow", "koalas", "delta",
    "mlflow", "hyperopt",
    "requests", "boto3", "botocore",
    "oci", "azure", "google",
    "py4j", "six", "dateutil", "pytz",
    "setuptools", "pip", "pkg_resources", "wheel",
})
_JVM_ROOTS = frozenset({"java", "javax", "scala", "com", "org", "net", "io", "akka"})
_MAGIC_LANG = {"py": "python", "python": "python", "scala": "scala", "sql": "sql", "r": "r"}


# ─── EXTRACTION API ──────────────────────────────────────────────────


def extract_from_source(src: str, cell_lang: str = "python") -> Dict[str, List[Any]]:
    """Extract data-availability signals from a single (already-comment-stripped)
    cell source.

    Returns:
        paths          : list of literal scheme:// URLs / /mnt paths
        tables         : list of `schema.table` references
        unresolved     : list of unresolved refs (f-string with vars OR
                          spark.read/write with variable path)
        spark_reads    : list of {"api": ..., "arg": ..., "arg_is_literal": bool}
        spark_writes   : same shape as spark_reads
        boto3_s3       : list of one-line context strings for each sighting
    """
    out: Dict[str, List[Any]] = {
        "paths": [], "tables": [], "unresolved": [],
        "spark_reads": [], "spark_writes": [], "boto3_s3": [],
    }

    # (1) Literal URL paths
    for _label, regex in _URL_SCANNERS:
        for m in regex.findall(src):
            out["paths"].append(m)

    # (2) f-string URL with variable interpolation → unresolved
    for m in _FSTRING_URL_RE.findall(src):
        if "{" in m:
            out["unresolved"].append(m)

    # (3) Variable-based spark.read.<api>(<arg>) → unresolved
    for m in _SPARK_READ_RE.finditer(src):
        api = m.group(1)
        arg = (m.group(2) or "").strip()
        is_lit = _arg_is_literal_string(arg)
        out["spark_reads"].append({
            "api": api, "arg": arg[:120], "arg_is_literal": is_lit,
        })
        if arg and not is_lit:
            out["unresolved"].append(f"spark.read.{api}({arg[:80]})")

    # (4) Variable-based .write.<api>(<arg>) → unresolved
    for m in _SPARK_WRITE_RE.finditer(src):
        api = m.group(1)
        arg = (m.group(2) or "").strip()
        is_lit = _arg_is_literal_string(arg)
        out["spark_writes"].append({
            "api": api, "arg": arg[:120], "arg_is_literal": is_lit,
        })
        if arg and not is_lit:
            out["unresolved"].append(f".write.{api}({arg[:80]})")

    # (5) boto3.client('s3') / .resource('s3') — hard migration signal
    for m in _BOTO3_S3_RE.finditer(src):
        line_start = src.rfind('\n', 0, m.start()) + 1
        line_end = src.find('\n', m.end())
        if line_end == -1:
            line_end = len(src)
        out["boto3_s3"].append(src[line_start:line_end].strip()[:120])

    # (6) Tables via SQL keywords (skip Python imports on same line)
    for line in src.splitlines():
        stripped = line.strip()
        if re.match(r'^(?:from|import)\s+', stripped, re.IGNORECASE):
            continue
        for m in _SQL_KW_TABLE_RE.findall(line):
            if m.split(".")[0] not in _SQL_TABLE_SKIP_LHS:
                out["tables"].append(m)

    # (7) Tables via Spark API with literal argument
    for m in _SPARK_TABLE_LITERAL_RE.findall(src):
        out["tables"].append(m)
    for m in _SAVE_AS_TABLE_RE.findall(src):
        out["tables"].append(m)
    for m in _INSERT_INTO_RE.findall(src):
        out["tables"].append(m)

    return out


def _cell_language(default_lang: str, raw_src: str) -> str:
    """Return the effective cell language given the notebook default and any
    leading `%magic` in the cell source."""
    first_line = next((l.strip() for l in raw_src.splitlines() if l.strip()), "")
    lm = re.match(r'^%(\w+)', first_line)
    if lm:
        return _MAGIC_LANG.get(lm.group(1).lower(), lm.group(1).lower())
    return default_lang


def _recover_magic_wrapped(raw_src: str) -> str:
    """Databricks exports sometimes wrap a non-default-language cell body as
    `# MAGIC <code>` on each line. Recover the real code."""
    if "# MAGIC" not in raw_src and "#MAGIC" not in raw_src:
        return raw_src
    return "\n".join(
        (re.match(r'^#\s*MAGIC ?(.*)$', l).group(1)
         if re.match(r'^#\s*MAGIC', l) else l)
        for l in raw_src.splitlines()
    )


def extract_from_notebook(nb: Dict[str, Any]) -> Dict[str, Any]:
    """Aggregate `extract_from_source` across all code cells in a parsed
    notebook JSON. Preserves the report schema of the original scanner
    (adds `spark_reads`, `spark_writes`, `boto3_s3`)."""
    default_lang = (
        nb.get("metadata", {})
          .get("language_info", {})
          .get("name", "") or "python"
    ).lower()

    agg: Dict[str, List[Any]] = {
        "paths": [], "tables": [], "unresolved": [],
        "python_imports": [], "scala_imports": [],
        "spark_reads": [], "spark_writes": [], "boto3_s3": [],
        "cells_source": "",
    }

    for cell in nb.get("cells", []):
        if cell.get("cell_type") != "code":
            continue

        raw_src = "".join(cell.get("source", []))
        raw_src = _recover_magic_wrapped(raw_src)
        cell_lang = _cell_language(default_lang, raw_src)

        # State-machine comment strip (per-cell language)
        src = strip_comments(raw_src, lang=cell_lang)
        agg["cells_source"] += src + "\n"

        cell_out = extract_from_source(src, cell_lang)
        for k in ("paths", "tables", "unresolved",
                  "spark_reads", "spark_writes", "boto3_s3"):
            agg[k].extend(cell_out[k])

        # Imports (per-cell language)
        for line in src.splitlines():
            stripped = line.strip()
            if cell_lang == "python":
                py_from = re.match(r'^from\s+([\w\.]+)\s+import', stripped)
                py_imp = re.match(r'^import\s+([\w\.]+)', stripped)
                if py_from:
                    top = py_from.group(1).split(".")[0]
                    if top not in _SKIP_PY and top not in _JVM_ROOTS:
                        agg["python_imports"].append(py_from.group(1))
                elif py_imp:
                    top = py_imp.group(1).split(".")[0]
                    if top not in _SKIP_PY and top not in _JVM_ROOTS:
                        agg["python_imports"].append(py_imp.group(1))
            elif cell_lang == "scala":
                sc_imp = re.match(r'^import\s+([\w\.]+)', stripped)
                if sc_imp:
                    agg["scala_imports"].append(sc_imp.group(1))
            # PySpark → JVM access, any cell language
            for jvm_m in re.findall(r'spark\._jvm\.([\w\.]+)', stripped):
                agg["scala_imports"].append(jvm_m)

    # Order-preserving dedup
    def _dedup(xs: List[Any]) -> List[Any]:
        seen = set()
        result = []
        for x in xs:
            key = repr(x) if isinstance(x, dict) else x
            if key not in seen:
                seen.add(key)
                result.append(x)
        return result

    for k in ("paths", "tables", "unresolved",
              "python_imports", "scala_imports",
              "spark_reads", "spark_writes", "boto3_s3"):
        agg[k] = _dedup(agg[k])

    return agg
