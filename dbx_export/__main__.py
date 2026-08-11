"""dbx_export CLI — Databricks Job → AIDP Workflow EXPORTER.

Copies DBX artifacts to AIDP for later migration. Does not rewrite code.

Run with:
    python3 -m dbx_export --job-id <dbx_job_id> [options]

Three-phase flow:
  Phase 1 — Discover + download from DBX + validate locally (no AIDP writes)
  PRE-FLIGHT — print plan; failed support-files become warnings, not aborts
  Phase 2 — Upload notebooks + files to AIDP with read-back validation
  Phase 3 — Create AIDP cluster + workflow definitions
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from datetime import datetime
from enum import IntEnum
from typing import Any, Dict, List, Optional, Set, Tuple

from . import placeholder as ph_mod
from . import sanitizer
from .aidp_client import AidpClient, AidpConfig, AidpApiError
from .auth import (
    DEFAULT_LAKE_OCID,
    DEFAULT_OCI_PROFILE,
    DEFAULT_WORKSPACE_ID,
    get_oci_signer,
)
from .cluster_converter import (
    ShapeCapacityError,
    build_library_install_items,
    convert_dbx_cluster,
    learn_limits_and_renormalize,
)
from .dbx_client import DbxClient, DbxConfig, DbxExportError
from .dependency_resolver import DependencyResolver, Graph
from .job_converter import convert_dbx_job
from .param_analysis import analyze_task_params
from .report import (
    FileResult,
    JobResult,
    NotebookResult,
    Report,
    render_pre_flight,
)
from .sanitizer import (
    KIND_NOTEBOOK,
    KIND_INIT_SCRIPT,
    KIND_JAR,
    KIND_WHL,
    KIND_REQUIREMENTS,
    KIND_CONFIG,
    dbx_to_aidp_path,
    sanitize_cluster_name,
    sanitize_workflow_name,
    validate_target_base,
)
from .validator import (
    cell_diff,
    cell_fingerprint,
    file_sha256,
    parse_notebook_bytes,
)


# ─── Exit codes (the process's machine-readable API) ────────────────


class ExitCode(IntEnum):
    """Named, collision-free exit codes so CI/cron can react without parsing
    logs. Keep values stable — they are a public contract."""
    OK = 0
    BAD_ARGS = 2
    ROOT_JOB_FETCH_FAILED = 3
    STRICT_TASK_FAILED = 5
    STRICT_DEPS_FAILED = 6
    STRICT_TASK_UPLOAD_FAILED = 8
    MANDATORY_FILE_UPLOAD_FAILED = 9
    JOB_CREATE_FAILED = 10
    PROBE_FAILED = 11
    OPTIONAL_FILE_UPLOAD_FAILED = 12   # JAR soft-fail
    SPARK_TUNING_DROPPED = 14


# File kinds whose upload failure is RECOVERABLE (operator can attach later).
# Everything else is a mandatory dependency and must fail loud. Single source
# of truth so the upload + integrity paths can never disagree.
RECOVERABLE_FILE_KINDS = frozenset({"jar"})

_AIDP_SPADE_161_FALLBACK = (
    "/Workspace/Databricks Jars/Production Jar/spade-assembly-1.6.1-fixed.jar"
)


def _known_aidp_file_fallback(uri: str, kind: str) -> Optional[str]:
    """Return an AIDP substitute for a known unavailable source artifact."""
    basename = uri.rsplit("/", 1)[-1].lower()
    if kind == "jar" and re.search(r"^spade.*1\.6\.1.*\.jar$", basename):
        return os.getenv("AIDP_SPADE_161_FALLBACK_PATH", _AIDP_SPADE_161_FALLBACK)
    return None


# ─── Logging ────────────────────────────────────────────────────────


def tprint(*args, **kwargs):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}]", *args, **kwargs)


# ─── Phase 1 — Discover + download + validate ───────────────────────


def phase1_discover(dbx: DbxClient, root_job_id: str, max_depth: int) -> Graph:
    tprint(f"Phase 1: discovering job {root_job_id} (max depth {max_depth})…")
    resolver = DependencyResolver(dbx, max_depth=max_depth, log=tprint)
    graph = resolver.resolve(root_job_id)
    tprint(
        f"Phase 1: discovered "
        f"{len(graph.jobs)} jobs, "
        f"{len(graph.notebooks)} notebooks, "
        f"{len(graph.files)} files, "
        f"{len(graph.external_refs)} external refs"
    )
    return graph


def phase1_fetch_files(dbx: DbxClient, graph: Graph) -> None:
    """Download every non-external file referenced in graph (jars / init / whl)."""
    for uri, node in graph.files.items():
        if node.content is not None or node.fetch_error is not None:
            continue
        try:
            content, src_type = dbx.fetch_file_uri(uri)
            if src_type == "external":
                node.fetch_error = "external_uri_skipped"
                node.error_detail = f"Cannot fetch {uri} (s3/http); record-only"
            else:
                node.content = content
        except DbxExportError as e:
            node.fetch_error = e.reason
            node.error_detail = e.detail
            tprint(f"  [file-fetch-fail] {uri}: {e.reason}")


# ─── Fix 7c (2026-07-25): extract pip deps from notebook %pip cells ──
#
# Rationale — Navi AutoFL 2026-07-25 continuation:
#   DBX cluster spec has hand-curated requirements files (e.g. the ref cluster
#   b2f3e53c has /Workspace/dbc/initScript/AutoFL_Feature_Generation_NTL_
#   requirement.txt listing brotli, matplotlib, tqdm, slack_sdk, etc.). Our
#   dbx_export ALREADY captures cluster library.requirements entries (see
#   _classify_library_entry in dependency_resolver.py). What it MISSED was
#   notebooks that self-install via `%pip install X` inside a cell — those
#   packages aren't in the cluster spec but ARE needed at runtime.
#
#   Without this fix, `%pip install` inside a cell fires DURING the
#   migration run, which:
#     (a) Fails on AIDP (no outbound internet from cluster → pip errors)
#     (b) OR gets intercepted by our Fix 7f auto-install-on-ModuleNotFoundError
#         handler that installs via cluster-libraries API AFTER the cell
#         has already failed — expensive round trips and race conditions
#         with the running kernel (brotli C-extension case).
#
# What this does:
#   1. Scan every exported notebook for `%pip install X ...` and
#      `!pip install X ...` lines (skips magic-only lines like %run).
#   2. Aggregate unique package specs (handles version pins, extras, alt
#      syntax; skips flags like `-r` / `--upgrade`).
#   3. Synthesise a FileNode with kind="requirements" containing the
#      aggregated requirements.txt bytes. Registers under a synthetic
#      URI so phase2_upload_files uploads it and phase3 attaches it as a
#      cluster library (WORKSPACE_FILE requirements install).
#
# Effect on AutoFL: matplotlib / brotli / tqdm / slack_sdk get bundled
# into the workflow's synthetic requirements file at export time, uploaded
# to AIDP, and attached as a WORKSPACE_FILE library on the fresh cluster.
# When the notebook's %pip cell fires at runtime, the packages are already
# installed → no-op → no failed install / no fix-loop churn.

_PIP_MAGIC_RE = re.compile(
    r'''^\s*(?:%|!)pip\s+install\s+(.+?)$''',
    re.MULTILINE,
)

# ─── Fix 7c-ext (2026-07-28): subprocess / os.system pip install detection ─
#
# Rationale — Model_Monitoring_Generic_Job 2026-07-27 hang:
#   Customer notebook `001_library_importing.ipynb` had:
#       def import_libraries():
#         try:
#           from slack_sdk.webhook import WebhookClient
#           ...
#         except:
#           for lib in ["slack_sdk", "knockknock", "openpyxl"]:
#             try:
#               subprocess.check_call([sys.executable, '-m', 'pip', 'install', lib])
#             except: ...
#           import_libraries()   # RECURSION on failure
#
#   The `_PIP_MAGIC_RE` above only catches `%pip` / `!pip` — NOT subprocess-based
#   pip invocation. So slack_sdk/knockknock/openpyxl never made it into
#   pip_deps.txt, the cluster libs didn't have them, and the notebook's
#   runtime subprocess.check_call fired against AIDP (no outbound). Result:
#   17-minute cell hang, until manual cluster-library patch broke the loop.
#
#   These regexes catch the additional pip-install patterns so their package
#   specs are aggregated into the same pip_deps.txt as %pip installs, then
#   installed on the cluster at export time.

# subprocess.<method>([..., 'pip', 'install', <arg1>, <arg2>, ...])
# Matches: check_call, check_output, run, call, Popen
# Captures the FULL arg list content (between the outer brackets) so a
# downstream parser can extract literal string args after 'install'.
_SUBPROCESS_PIP_RE = re.compile(
    r"""subprocess\.(?:check_call|check_output|run|call|Popen)\s*\(\s*
        \[                                  # start of arg list
        ([^\[\]]*?                          # args (non-nested; nested lists rare)
        ['"]pip['"]\s*,\s*['"]install['"]   # anchor tokens
        [^\[\]]*?)                          # remaining args
        \]""",
    re.VERBOSE | re.DOTALL,
)

# os.system("pip install X Y")   or   os.system(f"pip install {var}")
# Captures the string content — parser then finds 'pip install' inside.
_OS_SYSTEM_PIP_RE = re.compile(
    r"""os\.system\s*\(\s*[fFrRbB]{0,2}['"]([^'"]*?pip\s+install\s+[^'"]+)['"]\s*\)""",
)

# pip.main(['install', ...]) — rare but seen in older notebooks. Two forms:
#   pip.main(['install', 'X'])                     — positional
#   pip.main(args=['install', 'X'])                — kwarg (P2-4 fix)
# The optional `args=` prefix accommodates both.
_PIP_MAIN_RE = re.compile(
    r"""pip\.main\s*\(\s*(?:args\s*=\s*)?\[\s*['"]install['"]\s*,\s*([^\[\]]*?)\]""",
    re.DOTALL,
)


def _is_static_pkg_spec(spec: str) -> bool:
    """Reject specs that contain f-string interpolation placeholders — they
    aren't valid pip identifiers and would fail at cluster install time.
    Also reject empty, whitespace-only, and specs that look like URIs
    (http://, git+, etc. are legitimate pip specs but not our target here —
    keep this filter narrow to interpolations only)."""
    if not spec or not spec.strip():
        return False
    # `{name}` / `{name!r}` / nested braces → f-string interpolation
    if "{" in spec or "}" in spec:
        return False
    return True


def _parse_subprocess_pip_args(arg_list_text: str) -> List[str]:
    """Extract package specs from a subprocess pip install arg list.

    Input is the raw text between the outer `[` and `]` — e.g.
    `sys.executable, '-m', 'pip', 'install', 'slack_sdk', '--quiet'`.

    Strategy: pull every quoted string literal, drop tokens up to and
    including 'install', then filter flags (--quiet, -U, etc.) and
    non-package tokens (sys.executable, '-m', 'pip'). Reject f-string
    interpolation specs (`{lib}==...`) — those aren't valid pip
    identifiers and would poison pip_deps.txt.
    """
    # Extract all quoted string literals (single or double).
    literals = re.findall(r"""['"]([^'"]*)['"]""", arg_list_text)
    if not literals:
        return []
    try:
        install_idx = literals.index("install")
    except ValueError:
        return []
    tail = literals[install_idx + 1:]
    specs = []
    i = 0
    while i < len(tail):
        tok = tail[i]
        if not tok:
            i += 1
            continue
        if tok.startswith("-"):
            if tok in ("-r", "--requirement", "-e", "--editable",
                       "-c", "--constraint", "-f", "--find-links",
                       "-i", "--index-url", "--extra-index-url"):
                i += 2
                continue
            i += 1
            continue
        if tok in ("pip", "-m", "python", "python3"):
            i += 1
            continue
        if _is_static_pkg_spec(tok):
            specs.append(tok)
        i += 1
    return specs


def _extract_subprocess_pip_specs(src: str) -> List[str]:
    """Scan a cell source for subprocess.<method>([...pip install...]) calls
    and return the aggregated package specs.

    Also catches the common variable-list-in-loop pattern:
      libraries = ["slack_sdk", "knockknock", "openpyxl"]
      for lib in libraries:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', lib])
    → returns ['slack_sdk', 'knockknock', 'openpyxl'].
    """
    specs: List[str] = []

    # Case A: literal arg list directly in subprocess call.
    for m in _SUBPROCESS_PIP_RE.finditer(src):
        specs.extend(_parse_subprocess_pip_args(m.group(1)))

    # Case B: variable loop pattern. Detection:
    #   1. Find `NAME = [<literal string list>]`
    #   2. If we find a `subprocess.<...>(...pip install <LOOPVAR>...)` where
    #      LOOPVAR came from `for LOOPVAR in NAME:`, extract the list.
    # A conservative, common-shape detector — covers the exact Navi case
    # without a full AST walker.
    _list_re = re.compile(
        r"""(\w+)\s*=\s*\[\s*((?:['"][^'"]*['"]\s*,?\s*)+)\]""",
        re.MULTILINE,
    )
    # `for LV in NAME:` — LV and NAME are bare identifiers. Extended-form
    # iterables (sorted(libs), libs[:2], libs.values(), func(x)) are NOT
    # matched here — those are P2 gaps documented in the review. Adding a
    # generic expression matcher risks over-matching (false positives via
    # substring like `for lib in libs.something():`), so keep the shape
    # narrow — deterministic tools optimize for zero false positives over
    # marginal recall.
    _for_re = re.compile(
        r"""for\s+(\w+)\s+in\s+(\w+)\s*:""",
    )
    # 1. Build name → [specs] map for all string-only list literals.
    name_to_items: dict = {}
    for m in _list_re.finditer(src):
        name = m.group(1)
        items = re.findall(r"""['"]([^'"]*)['"]""", m.group(2))
        if items:
            name_to_items[name] = items
    if not name_to_items:
        return specs
    # 2. Any `for LV in NAME:` block that contains a subprocess call whose
    # arg list has LV as an UNQUOTED argument AFTER 'install'?
    #
    # P2-1 fix: the loose "loop_var in block" check false-positives on
    # short LVs (e.g. `for i in xs: print(i)` + unrelated subprocess pip
    # → 'i' matched by `\bi\b` inside `print(i)`). Stricter test — LV must
    # appear as an unquoted arg to the pip install call itself, which is
    # the concrete signal that the loop feeds the subprocess.
    for m in _for_re.finditer(src):
        loop_var, name = m.group(1), m.group(2)
        if name not in name_to_items:
            continue
        # Search the 500 chars after the `for` line for a subprocess pip
        # install call whose arg list contains LV as an unquoted arg.
        block = src[m.end() : m.end() + 500]
        matched = False
        for spm in _SUBPROCESS_PIP_RE.finditer(block):
            args_text = spm.group(1)
            # Split on comma at top level (list is flat — no nested lists).
            # Discard string literals + boilerplate, then check for an
            # unquoted `loop_var` argument.
            # An unquoted arg is a bare identifier surrounded by `,`/`[`/`]`.
            # Match: `, LV ,` or `, LV ]` or `[ LV ,` etc.
            arg_re = re.compile(
                r"(?:^|,)\s*" + re.escape(loop_var) + r"\s*(?:,|$)",
            )
            if arg_re.search(args_text):
                matched = True
                break
        if matched:
            specs.extend(name_to_items[name])
    return specs


def _extract_os_system_pip_specs(src: str) -> List[str]:
    """os.system("pip install X Y") → ['X', 'Y']."""
    specs: List[str] = []
    for m in _OS_SYSTEM_PIP_RE.finditer(src):
        # Reuse the shared pip-args parser via a leading 'pip install' token
        # stripped off; only pass the packages.
        text = m.group(1)
        # Take everything after 'pip install' (which the regex already matched).
        pip_idx = text.lower().find("pip install")
        if pip_idx < 0:
            continue
        args_text = text[pip_idx + len("pip install"):].strip()
        specs.extend(_parse_pip_install_line(args_text))
    return specs


def _extract_pip_main_specs(src: str) -> List[str]:
    """pip.main(['install', 'X', ...]) → ['X', ...]."""
    specs: List[str] = []
    for m in _PIP_MAIN_RE.finditer(src):
        # Content is the args AFTER 'install',' — parse quoted literals.
        specs.extend(re.findall(r"""['"]([^'"]*)['"]""", m.group(1)))
    return [s for s in specs if _is_static_pkg_spec(s) and not s.startswith("-")]


def _parse_pip_install_line(args_text: str) -> List[str]:
    """Parse a pip install command's arguments into package specs.

    Handles:
      - `matplotlib brotli tqdm` → 3 specs
      - `matplotlib==3.7.0 brotli` → 2 specs
      - `-r reqs.txt matplotlib` → 1 spec (matplotlib; -r skipped)
      - `--upgrade pip matplotlib` → 1 spec (matplotlib; --upgrade skipped)

    Returns list of raw package specs (with version pins if present). Caller
    dedupes and emits.
    """
    specs = []
    tokens = args_text.strip().split()
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        # Notebook magics commonly quote version constraints, e.g.
        # ``%pip install 'urllib3<2'``.  A requirements file must contain
        # ``urllib3<2`` without the shell quotes; retaining them makes the
        # AIDP cluster-library installer reject the entire generated file.
        tok = tok.strip("'\"")
        if tok.startswith("-"):
            # Flag; skip. `-r file.txt` swallows the next token as its arg.
            if tok in ("-r", "--requirement", "-e", "--editable",
                       "-c", "--constraint", "-f", "--find-links",
                       "-i", "--index-url", "--extra-index-url"):
                i += 2
                continue
            i += 1
            continue
        # Trailing shell operators / semicolons / comments cut the spec off.
        if tok.startswith("#") or tok in (";", "&&", "||"):
            break
        if _is_static_pkg_spec(tok):
            specs.append(tok)
        i += 1
    return specs


# ── pip spec conflict resolution ──────────────────────────────────────────
# Databricks %pip is notebook-scoped, so two notebooks can pin different
# versions of the same package. Aggregated into ONE AIDP cluster-library
# requirements file they must be mutually consistent — two hard pins of the same
# package (xgboost==1.7.6 + xgboost==2.0.3) make pip's resolver fail
# ("ResolutionImpossible"). Policy (confirmed with operator, 2026-08-05): keep
# the HIGHEST pinned version, drop the rest, and report every collapse so the
# choice is never silent. Edit the source notebooks if a lower version is truly
# required.
_PIP_NAME_RE = re.compile(r'^\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*(?:\[[^\]]*\])?\s*(.*)$')
_PIP_EXACT_RE = re.compile(r'^==\s*([A-Za-z0-9][A-Za-z0-9._!+-]*)')


def _pip_spec_name_version(spec: str):
    """Return (canonical_name, exact_version) for a pip spec.

    canonical_name is PEP 503-normalized (lowercase, runs of ._- -> -) for
    GROUPING only — the original spec text is preserved in output. exact_version
    is set only for '==' pins. Returns (None, None) for specs we won't touch
    (flags, URLs, git+, 'pkg @ url', editable installs) so they pass through
    verbatim."""
    s = (spec or "").strip()
    if (not s or s.startswith("-") or "://" in s
            or s.startswith("git+") or " @ " in s):
        return None, None
    m = _PIP_NAME_RE.match(s)
    if not m:
        return None, None
    name = re.sub(r"[._-]+", "-", m.group(1).lower())
    em = _PIP_EXACT_RE.match(m.group(2).strip())
    return name, (em.group(1) if em else None)


def _pip_version_key(v: str):
    """Sortable version key. Uses packaging.Version when available; falls back to
    an (int, str)-per-part tuple so mixed numeric/alpha parts never TypeError."""
    try:
        from packaging.version import Version
        return Version(v)
    except Exception:
        return tuple((int(p), "") if p.isdigit() else (0, p)
                     for p in re.split(r"[._-]+", v))


def _resolve_pip_spec_conflicts(specs):
    """Collapse the spec set to one entry per package so a single cluster-level
    requirements file installs cleanly.

    Returns (resolved_sorted, conflicts, dedups):
      resolved_sorted : list[str]  — one spec per package + untouched passthrough
                                     (sorted → byte-identical across re-runs)
      conflicts       : list[dict] — {name, versions:[...], chosen} for >=2 distinct == pins
      dedups          : list[dict] — {name, specs:[...], chosen} for bare+pin / duplicate collapses
    """
    from collections import defaultdict
    grouped = defaultdict(list)      # canonical name -> [original specs]
    passthrough = []                 # specs with no parseable name (urls, flags…)
    for spec in specs:
        name, _ = _pip_spec_name_version(spec)
        if name is None:
            passthrough.append(spec)
        else:
            grouped[name].append(spec)

    resolved, conflicts, dedups = [], [], []
    for name, group in grouped.items():
        uniq = sorted(set(group))
        if len(uniq) == 1:
            resolved.append(uniq[0])
            continue
        pinned = [(s, _pip_spec_name_version(s)[1]) for s in uniq]
        pinned = [(s, v) for s, v in pinned if v]
        chosen = (max(pinned, key=lambda sv: _pip_version_key(sv[1]))[0]
                  if pinned else uniq[-1])
        resolved.append(chosen)
        distinct = sorted({v for _, v in pinned})
        if len(distinct) >= 2:
            conflicts.append({"name": name, "versions": distinct, "chosen": chosen})
        else:
            dedups.append({"name": name, "specs": uniq, "chosen": chosen})
    conflicts.sort(key=lambda c: c["name"])
    dedups.sort(key=lambda d: d["name"])
    return sorted(resolved + passthrough), conflicts, dedups


def discover_notebook_pip_deps(graph: Graph, target_base: str, root_job_id: str,
                               report=None) -> Optional[str]:
    """Scan notebooks for `%pip install` / `!pip install` and emit a
    synthetic requirements FileNode. Returns the synthetic URI if created,
    None if no pip installs were found.

    The URI is a fixed identifier — later phases key on it to distinguish
    the generated file from workspace-referenced ones.
    """
    from dbx_export.dependency_resolver import FileNode

    seen_specs: Set[str] = set()
    referenced_by: List[str] = []

    for dbx_path, nb_node in graph.notebooks.items():
        if not nb_node.is_notebook or nb_node.nb_dict is None:
            continue
        for i, cell in enumerate(nb_node.nb_dict.get("cells", [])):
            if cell.get("cell_type") != "code":
                continue
            src = cell.get("source", "")
            if isinstance(src, list):
                src = "".join(src)
            for m in _PIP_MAGIC_RE.finditer(src):
                specs = _parse_pip_install_line(m.group(1))
                for spec in specs:
                    if spec and spec not in seen_specs:
                        seen_specs.add(spec)
                        referenced_by.append(f"{dbx_path}:cell{i}")

            # Fix 7c-ext (2026-07-28): also detect subprocess pip install,
            # os.system("pip install ..."), and pip.main() patterns. Catches
            # runtime self-install patterns (like the Navi
            # `import_libraries()` recursion) so their packages get bundled
            # into pip_deps.txt and installed as cluster libraries at
            # export time — avoiding the 17-minute pip-hang on AIDP.
            for extractor in (_extract_subprocess_pip_specs,
                              _extract_os_system_pip_specs,
                              _extract_pip_main_specs):
                for spec in extractor(src):
                    if spec and spec not in seen_specs:
                        seen_specs.add(spec)
                        referenced_by.append(f"{dbx_path}:cell{i}[non-magic]")

    if not seen_specs:
        return None

    # Synthetic URI — unique per root job. Uses a path form so
    # `posixpath.basename` produces a clean filename (colons in the URI
    # would land inside the destination filename on AIDP → API quirks).
    # The `/dbx_export_generated/` prefix disambiguates from workspace refs.
    _safe_job = re.sub(r'[^A-Za-z0-9_.-]', '_', str(root_job_id))
    synthetic_uri = f"/dbx_export_generated/pip_deps_{_safe_job}.txt"
    # Collapse to one spec per package so the aggregated cluster-library
    # requirements file installs cleanly (see _resolve_pip_spec_conflicts).
    resolved_specs, conflicts, dedups = _resolve_pip_spec_conflicts(seen_specs)

    # Sorted so re-runs produce byte-identical content (deterministic upload).
    header = [
        "# Auto-generated by dbx_export Fix 7c (2026-07-25).",
        f"# Aggregated %pip install specs from workflow {root_job_id}.",
        "# Regenerated on every export — edit the source notebooks, not this file.",
    ]
    for c in conflicts:
        header.append(
            f"# CONFLICT: {c['name']} pinned to {', '.join(c['versions'])} across "
            f"notebooks — kept highest ({c['chosen']}).")
    lines = header + [""] + resolved_specs
    content = ("\n".join(lines) + "\n").encode("utf-8")

    graph.files[synthetic_uri] = FileNode(
        dbx_source=synthetic_uri,
        kind="requirements",
        referenced_by=referenced_by[:20],  # cap to keep report readable
        content=content,       # pre-populated → phase1_fetch_files skips it
        fetch_error=None,
    )
    tprint(f"[Fix 7c] extracted {len(seen_specs)} unique %pip install spec(s) "
           f"across {len(referenced_by)} notebook cell reference(s); resolved to "
           f"{len(resolved_specs)} package line(s)")
    for c in conflicts:
        msg = (f"pip version conflict: {c['name']} pinned to "
               f"{', '.join(c['versions'])} — kept highest ({c['chosen']}), dropped "
               f"the rest. Edit source notebooks if a different version is required.")
        tprint(f"  [Fix 7c][conflict][WARN] {msg}")
        if report is not None:
            report.errors.append(f"WARN pip-conflict: {msg}")
    for d in dedups:
        tprint(f"  [Fix 7c][dedup] {d['name']}: {', '.join(d['specs'])} -> {d['chosen']}")
    for _s in resolved_specs[:10]:
        tprint(f"           - {_s}")
    if len(resolved_specs) > 10:
        tprint(f"           ... and {len(resolved_specs) - 10} more")
    return synthetic_uri


def phase1_discover_init_script_artifacts(dbx: DbxClient, graph: Graph) -> None:
    """Scan downloaded init scripts for /Workspace/... JAR/wheel references
    and enqueue them as additional files to fetch. This catches dependencies
    that init scripts copy at runtime but aren't listed in libraries[]."""
    from dbx_export.cluster_converter import find_artifact_refs_in_script
    from dbx_export.dependency_resolver import FileNode
    newly_enqueued: List[str] = []
    for uri, node in list(graph.files.items()):
        if node.kind != "init_script" or not node.content:
            continue
        try:
            text = node.content.decode("utf-8", errors="replace")
        except Exception:
            continue
        for ref in find_artifact_refs_in_script(text):
            if ref in graph.files:
                graph.files[ref].referenced_by.append(f"init_script:{uri}")
                continue
            # Infer kind from extension.
            low = ref.lower()
            kind = "jar" if low.endswith(".jar") else (
                "whl" if low.endswith((".whl", ".egg")) else "config"
            )
            graph.files[ref] = FileNode(
                dbx_source=ref, kind=kind,
                referenced_by=[f"init_script:{uri}"],
            )
            newly_enqueued.append(ref)
    if newly_enqueued:
        tprint(f"  [init-scripts] discovered {len(newly_enqueued)} artifact ref(s) inside init scripts:")
        for r in newly_enqueued:
            tprint(f"      - {r}")
        # Fetch the newly-enqueued ones.
        phase1_fetch_files(dbx, graph)


# ─── Phase 2 — Upload ──────────────────────────────────────────────


_FILE_LIBRARY_KEYS = ("jar", "whl", "egg", "requirements")
_HEALTHY_LIBRARY_STATES = {
    "INSTALLED", "RESOLVED", "INSTALL_ON_RESTART", "PENDING", "RESOLVING",
}


def _task_file_library_refs(
    settings: Dict[str, Any],
    *,
    job_cluster_key: Optional[str] = None,
    existing_cluster_id: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Collect unique file-backed libraries used by tasks on one cluster.

    Databricks stores notebook-task libraries on ``tasks[].libraries`` rather
    than inside ``job_clusters[].new_cluster``. Cluster provisioning must merge
    them explicitly or customer JARs are uploaded but never attached.
    """
    refs: List[Dict[str, Any]] = []
    seen: Set[Tuple[str, str]] = set()
    for task in settings.get("tasks", []) or []:
        if job_cluster_key is not None:
            if task.get("job_cluster_key") != job_cluster_key:
                continue
        elif existing_cluster_id is not None:
            if task.get("existing_cluster_id") != existing_cluster_id:
                continue
        else:
            continue
        for lib in task.get("libraries", []) or []:
            match = next(
                ((key, lib.get(key)) for key in _FILE_LIBRARY_KEYS if lib.get(key)),
                None,
            )
            if match is None:
                continue
            key, value = match
            marker = (key, str(value))
            if marker in seen:
                continue
            seen.add(marker)
            refs.append({key: value})
    return refs


def _extend_unique_file_library_refs(
    destination: List[Dict[str, Any]], refs: List[Dict[str, Any]],
) -> None:
    seen = {
        (key, str(lib.get(key)))
        for lib in destination
        for key in _FILE_LIBRARY_KEYS
        if lib.get(key)
    }
    for lib in refs:
        match = next(
            ((key, lib.get(key)) for key in _FILE_LIBRARY_KEYS if lib.get(key)),
            None,
        )
        if match is None:
            continue
        marker = (match[0], str(match[1]))
        if marker not in seen:
            destination.append(lib)
            seen.add(marker)


def _unmapped_file_library_refs(
    refs: List[Dict[str, Any]], uri_to_aidp: Dict[str, str],
) -> List[str]:
    return [
        str(lib[key])
        for lib in refs
        for key in _FILE_LIBRARY_KEYS
        if lib.get(key) and not uri_to_aidp.get(lib[key])
    ]


def _library_install_identity(item: Dict[str, Any]) -> Tuple[str, str]:
    lib_type = str(item.get("type") or "").upper()
    value = item.get("path") or item.get("package") or item.get("coordinates") or ""
    return lib_type, str(value)


def _reconcile_cluster_library_items(
    aidp: AidpClient,
    cluster_key: str,
    desired_items: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Install only desired attachments absent from an exporter-owned cluster."""
    current = aidp.get_cluster_libraries(cluster_key)
    present = {
        _library_install_identity(item)
        for item in current
        if str(item.get("status") or "").upper() in _HEALTHY_LIBRARY_STATES
    }
    missing = [
        item for item in desired_items
        if _library_install_identity(item) not in present
    ]
    if missing:
        aidp.install_cluster_libraries(cluster_key, missing)
    return missing


def _reconcile_task_file_libraries(
    aidp: AidpClient,
    cluster_key: str,
    refs: List[Dict[str, Any]],
    uri_to_aidp: Dict[str, str],
    report: Report,
    label: str,
) -> List[Dict[str, Any]]:
    """Attach task-scoped file libraries when an AIDP cluster is reused.

    Databricks task libraries are not part of the cluster spec.  This helper is
    deliberately called for named-cluster reuse *and* ``--cluster-key``
    overrides; otherwise an E2E rerun can produce valid notebooks on a cluster
    that is still missing the customer's JARs.
    """
    unmapped = _unmapped_file_library_refs(refs, uri_to_aidp)
    if unmapped:
        msg = f"task libraries not exported for {label}: " + ", ".join(unmapped)
        tprint(f"    [WARN] {msg}")
        report.errors.append(f"library-artifact-missing: {msg}")
    desired = build_library_install_items(refs, uri_to_aidp)
    if not desired:
        return []
    missing = _reconcile_cluster_library_items(aidp, cluster_key, desired)
    tprint(
        f"    [library-reconcile] {label}: "
        f"{len(missing)} missing attachment(s) submitted"
    )
    return missing


def _path_for_notebook(
    dbx_path: str,
    target_base: str,
    is_git: bool = False,
    extension: str = ".ipynb",
) -> str:
    return dbx_to_aidp_path(dbx_path, target_base, KIND_NOTEBOOK,
                            is_git=is_git, extension=extension)


def _path_for_file(uri: str, kind: str, target_base: str) -> str:
    # Any kind not explicitly bucketed (e.g. .sh / .zip / .tar.gz / .so files
    # referenced by init scripts) falls back to KIND_CONFIG → configs/ bucket.
    kind_to_sanitizer = {
        "jar": KIND_JAR,
        "whl": KIND_WHL,
        "init_script": KIND_INIT_SCRIPT,
        "requirements": KIND_REQUIREMENTS,
        "config": KIND_CONFIG,
    }
    return dbx_to_aidp_path(uri, target_base, kind_to_sanitizer.get(kind, KIND_CONFIG))


def phase2_upload_notebooks(
    aidp: AidpClient,
    graph: Graph,
    target_base: str,
    overwrite: bool,
    run_id: str,
    root_job_id: str,
    report: Report,
) -> Tuple[Dict[str, str], List[str]]:
    """Upload every successfully-exported notebook.

    Failed exports get NO upload — the workflow task that references the
    canonical AIDP path is still created (AIDP allows a workflow with a
    dangling notebookPath; the task fails at runtime if anyone tries to
    run it). This avoids cluttering AIDP with placeholder notebooks.

    Returns:
        nb_target_paths: {dbx_path → aidp_path} (always populated for all
                         notebooks, even failed exports, so the workflow
                         payload uses the canonical path)
        failed_task_notebook_paths: list of dbx_path where role=task AND
                         the export OR upload failed (consumed by --strict)
    """
    nb_target_paths: Dict[str, str] = {}
    failed_task = []
    for dbx_path, node in graph.notebooks.items():
        is_git = bool(node.git_owner and node.git_repo)
        aidp_path = _path_for_notebook(
            dbx_path, target_base, is_git=is_git,
            extension=node.final_extension,
        )
        nb_target_paths[dbx_path] = aidp_path

        # Determine action: upload real, upload placeholder, or skip.
        # Defensive: if the BFS somehow skipped fetching this notebook (e.g.
        # discovered late and not re-queued), treat it as an export failure
        # so the rest of the pipeline doesn't crash on nb_dict=None.
        if node.export_error is None and node.content is None:
            node.export_error = "not_fetched"
            node.error_detail = "Notebook was discovered but never fetched from DBX (BFS gap)"
            tprint(f"  [WARN] {dbx_path}: discovered but never fetched")

        # Case A: notebook export failed → skip upload. The workflow task
        # still references the canonical AIDP path (computed above); AIDP
        # accepts dangling notebookPath values, the task just fails at
        # runtime if anyone runs it. No placeholder is created.
        if node.export_error is not None:
            tprint(f"  [SKIP] export failed, no upload: {dbx_path}  ({node.export_error})")
            if node.role == "task":
                failed_task.append(dbx_path)
            report.notebooks.append(NotebookResult(
                dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
                status="EXPORT_FAILED",
                placeholder_reason=node.export_error,   # reused field for the reason
                placeholder_detail=node.error_detail,
            ))
            continue

        # Case B: real export OK.
        # Utilities are FILE objects. Never probe them through the notebook
        # JSON endpoint: plain text and binary .py artifacts are not notebooks.
        if not node.is_notebook:
            if aidp.object_exists(aidp_path) and not overwrite:
                tprint(f"  SKIP utility (exists): {aidp_path}")
                report.notebooks.append(NotebookResult(
                    dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
                    status="SKIPPED_EXISTS",
                ))
                continue
        else:
            existing = None
            try:
                existing = aidp.get_notebook(aidp_path)
            except AidpApiError as e:
                report.errors.append(f"probe-failed: {aidp_path}: {e}")
            existing_is_placeholder = ph_mod.is_placeholder(existing)

        # Skip if real exists and not overwriting (but DO overwrite placeholders
        # left by older runs — that's the migration path).
        if node.is_notebook and existing is not None and not existing_is_placeholder and not overwrite:
            tprint(f"  SKIP notebook (exists): {aidp_path}")
            report.notebooks.append(NotebookResult(
                dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
                status="SKIPPED_EXISTS",
            ))
            continue

        # Utility (plain .py / .scala) — upload as a file with byte-level SHA
        # round-trip, not a notebook. No cell fingerprint applies.
        if not node.is_notebook:
            try:
                aidp.upload_file(aidp_path, node.content, overwrite=overwrite)
            except AidpApiError as e:
                tprint(f"  [FAIL] utility upload: {aidp_path}: {e}")
                if node.role == "task":
                    failed_task.append(dbx_path)
                report.errors.append(f"utility-upload-failed: {aidp_path}: {e}")
                continue
            local_sha = file_sha256(node.content)
            try:
                fetched = aidp.download_file(aidp_path)
                remote_sha = file_sha256(fetched)
            except AidpApiError as e:
                # Upload returned 200; the read-back GET failed → unverified,
                # not proven-broken. Record at the boundary (report + task
                # failure) instead of silently accepting, but don't hard-abort a
                # 200-confirmed upload over a verification blip.
                tprint(f"  [WARN] read-back of {aidp_path} failed ({e}); "
                       f"upload returned 200 but could not be verified")
                if node.role == "task":
                    failed_task.append(dbx_path)
                report.errors.append(f"utility-readback-unverified: {aidp_path}: {e}")
                continue
            if local_sha != remote_sha:
                tprint(f"  [FAIL] sha mismatch on utility {aidp_path}")
                if node.role == "task":
                    failed_task.append(dbx_path)
                report.errors.append(f"utility-sha-mismatch: {aidp_path}")
                continue
            tprint(f"  [OK] utility ({node.final_extension}): {aidp_path}  ({len(node.content)} bytes)")
            report.notebooks.append(NotebookResult(
                dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
                status="VALIDATED",
                dbx_fingerprint=local_sha, aidp_fingerprint=remote_sha,
                size_bytes=len(node.content),
            ))
            continue

        # Compute fingerprint before upload.
        dbx_fp = cell_fingerprint(node.nb_dict["cells"])
        try:
            aidp.put_notebook(aidp_path, node.nb_dict)
        except AidpApiError as e:
            tprint(f"  [FAIL] notebook upload: {aidp_path}: {e}")
            if node.role == "task":
                failed_task.append(dbx_path)
            report.errors.append(f"notebook-upload-failed: {aidp_path}: {e}")
            continue

        # Read-back validation.
        try:
            read_back = aidp.get_notebook(aidp_path)
            if read_back is None:
                raise AidpApiError("read_back", 0, "GET returned None right after PUT")
            aidp_fp = cell_fingerprint(read_back.get("cells", []))
        except AidpApiError as e:
            tprint(f"  [FAIL] read-back: {aidp_path}: {e}")
            if node.role == "task":
                failed_task.append(dbx_path)
            report.errors.append(f"notebook-readback-failed: {aidp_path}: {e}")
            continue

        if dbx_fp != aidp_fp:
            mismatches = cell_diff(node.nb_dict["cells"], read_back.get("cells", []))
            tprint(f"  [FAIL] fingerprint mismatch: {aidp_path}  ({len(mismatches)} mismatched cells)")
            report.errors.append(
                f"fingerprint-mismatch: {aidp_path}: {mismatches[:2]}"
            )
            # The notebook uploaded but didn't round-trip cleanly. Leave the
            # (possibly-corrupted) upload on AIDP and record the failure — no
            # placeholder. Workflow task still references the path.
            # NOTE (intentional): a task fingerprint-mismatch ALWAYS counts as a
            # failed task — deliberately NOT gated on --no-placeholder, so a
            # silently-corrupted task notebook surfaces regardless of that flag.
            if node.role == "task":
                failed_task.append(dbx_path)
            report.notebooks.append(NotebookResult(
                dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
                status="FINGERPRINT_MISMATCH",
                placeholder_reason="fingerprint_mismatch",
                placeholder_detail=str(mismatches[:2])[:500],
            ))
            continue

        tprint(f"  [OK] notebook: {aidp_path}  ({len(node.nb_dict.get('cells', []))} cells)")
        report.notebooks.append(NotebookResult(
            dbx_path=dbx_path, aidp_path=aidp_path, role=node.role,
            status="VALIDATED",
            dbx_fingerprint=dbx_fp, aidp_fingerprint=aidp_fp,
            cells=len(node.nb_dict.get("cells", [])),
            size_bytes=len(node.content) if node.content else None,
        ))

    return nb_target_paths, failed_task


def phase2_upload_files(
    aidp: AidpClient,
    graph: Graph,
    target_base: str,
    overwrite: bool,
    report: Report,
) -> Tuple[Dict[str, str], bool]:
    """Upload jars / init scripts / wheels. Returns (uri→aidp_path, any_cluster_file_failed).

    Init scripts get rewritten before upload: any /Workspace/...artifact path
    they reference is swapped for the AIDP destination where we uploaded that
    artifact, and DBX runtime paths (e.g. /databricks/jars/) are mapped to
    their AIDP equivalents.
    """
    from dbx_export.cluster_converter import rewrite_init_script

    uri_to_aidp: Dict[str, str] = {}
    cluster_file_failed = False

    # Pre-compute URI → AIDP destination for every file. We need this map
    # BEFORE uploading init scripts so we can rewrite their content.
    planned: Dict[str, str] = {}
    for uri, node in graph.files.items():
        if node.content is not None and node.fetch_error is None:
            planned[uri] = _path_for_file(uri, node.kind, target_base)

    for uri, node in graph.files.items():
        if node.fetch_error == "external_uri_skipped":
            report.files.append(FileResult(
                dbx_source=uri, aidp_path="", kind=node.kind,
                status="EXTERNAL_RECORD_ONLY",
                failure_reason=node.error_detail or "external",
            ))
            continue
        if node.fetch_error is not None:
            fallback = _known_aidp_file_fallback(uri, node.kind)
            if fallback:
                try:
                    fallback_bytes = aidp.download_file(fallback)
                except AidpApiError as e:
                    tprint(f"  [FAIL] configured fallback unavailable: {fallback}: {e}")
                else:
                    uri_to_aidp[uri] = fallback
                    tprint(f"  [OK] substituted unavailable source: {uri} -> {fallback}")
                    report.files.append(FileResult(
                        dbx_source=uri, aidp_path=fallback, kind=node.kind,
                        status="VALIDATED", sha256=file_sha256(fallback_bytes),
                        size_bytes=len(fallback_bytes),
                        failure_reason=(
                            f"source unavailable ({node.fetch_error}); "
                            "used verified AIDP fallback"
                        ),
                    ))
                    continue
            cluster_file_failed = True
            tprint(f"  [FAIL] file fetch: {uri}: {node.fetch_error}")
            report.files.append(FileResult(
                dbx_source=uri, aidp_path="", kind=node.kind,
                status="FAILED", failure_reason=node.fetch_error,
            ))
            continue

        aidp_path = planned.get(uri) or _path_for_file(uri, node.kind, target_base)
        # Auto-generated files (synthetic pip_deps, URI prefix /dbx_export_generated/)
        # are regenerated from the current source on every run — their content changes
        # (e.g. the pip conflict resolver dropping a pin). They must ALWAYS overwrite,
        # never be shadowed by a stale copy from a prior run, independent of the
        # --overwrite flag (which governs user-authored notebooks/jars we won't clobber).
        # Without this, a broken earlier run's pip_deps kept its conflicting pins and
        # got installed despite the resolver fixing them.
        is_generated = uri.startswith("/dbx_export_generated/")
        _exists = aidp.object_exists(aidp_path)
        if _exists and not overwrite and not is_generated:
            tprint(f"  SKIP file (exists): {aidp_path}")
            uri_to_aidp[uri] = aidp_path
            report.files.append(FileResult(
                dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
                status="SKIPPED_EXISTS",
                size_bytes=len(node.content) if node.content else 0,
            ))
            continue
        if _exists and is_generated:
            tprint(f"  [regenerated] overwriting stale generated file: {aidp_path}")

        # For init scripts: rewrite content using the planned URI→AIDP map.
        # The rewriter comments out lines that reference DBX runtime paths
        # (e.g. /databricks/, /dbfs/) because those don't exist on AIDP; the
        # JARs are installed via the libraries API instead.
        upload_content = node.content
        if node.kind == "init_script":
            try:
                text = node.content.decode("utf-8", errors="strict")
                new_text, replacements, became_no_op, partial = rewrite_init_script(text, planned)
                if became_no_op:
                    tprint(
                        f"  [SKIP init_script] {uri}: all logical lines were DBX-only; "
                        f"JARs installed via libraries API — not uploading or attaching"
                    )
                    node.skip_attach = True
                    report.files.append(FileResult(
                        dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
                        status="SKIPPED_REDUNDANT",
                        failure_reason="all-DBX-runtime — covered by AIDP libraries API",
                    ))
                    continue
                if replacements:
                    tprint(f"  [rewrite] {aidp_path}: {len(replacements)} substitution(s)")
                    for old, new in replacements:
                        tprint(f"      {old}  ->  {new}")
                    upload_content = new_text.encode("utf-8")
                if partial:
                    msg = (
                        f"init script {uri} partially exported — some DBX-specific "
                        f"lines were commented out but other commands survived. "
                        f"REVIEW {aidp_path} manually before relying on it."
                    )
                    tprint(f"  [WARN] {msg}")
                    report.errors.append(f"WARN partial-init-script: {msg}")
            except UnicodeDecodeError:
                tprint(f"  [rewrite] {aidp_path}: skipping (non-text init script)")

        try:
            aidp.upload_file(aidp_path, upload_content, overwrite=overwrite)
        except AidpApiError as e:
            # Only JARs are optional (operator can attach one manually later).
            # Wheels, init scripts and requirements.txt are mandatory deps:
            # a missing one silently produces ModuleNotFoundError / broken
            # cluster provisioning at runtime, so fail loud instead.
            if node.kind not in RECOVERABLE_FILE_KINDS:
                raise RuntimeError(
                    f"Cannot proceed: required {node.kind} upload failed: {aidp_path}: {e}")
            tprint(f"  [FAIL] upload: {aidp_path}: {e}")
            cluster_file_failed = True
            report.files.append(FileResult(
                dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
                status="FAILED", failure_reason=str(e),
            ))
            continue

        # Read-back SHA validation against the bytes we actually uploaded
        # (which differs from node.content for rewritten init scripts).
        sha_local = file_sha256(upload_content)
        try:
            fetched = aidp.download_file(aidp_path)
            sha_remote = file_sha256(fetched)
        except AidpApiError as e:
            # The upload PUT already returned 200 — the read-back is an
            # independent verification GET that can fail transiently even when
            # the object is fine. So this is "unverified", NOT "broken": record
            # it at the boundary (report + exit code) but do NOT abort a
            # 200-confirmed upload over a verification blip. (A provable sha
            # mismatch below is different — that raises for mandatory kinds.)
            tprint(f"  [WARN] read-back of {aidp_path} failed ({e}); "
                   f"upload returned 200 but could not be verified")
            cluster_file_failed = True
            report.errors.append(f"file-readback-unverified: {aidp_path} ({node.kind}): {e}")
            report.files.append(FileResult(
                dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
                status="UNVERIFIED", failure_reason=f"readback_unverified: {e}",
            ))
            continue
        if sha_remote != sha_local:
            if node.kind not in RECOVERABLE_FILE_KINDS:
                raise RuntimeError(
                    f"Cannot proceed: required {node.kind} upload corrupted "
                    f"(sha256 mismatch): {aidp_path}")
            tprint(f"  [FAIL] sha mismatch on {aidp_path}: {sha_local} != {sha_remote}")
            cluster_file_failed = True
            report.files.append(FileResult(
                dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
                status="FAILED", failure_reason="sha256_mismatch",
            ))
            continue

        uri_to_aidp[uri] = aidp_path
        tprint(f"  [OK] file: {aidp_path}  ({len(upload_content)} bytes)")
        report.files.append(FileResult(
            dbx_source=uri, aidp_path=aidp_path, kind=node.kind,
            status="VALIDATED", sha256=sha_local, size_bytes=len(upload_content),
        ))

    return uri_to_aidp, cluster_file_failed


# ─── Phase 3 helpers ───────────────────────────────────────────────


# Cap on shape-limits heal cycles per cluster create. AIDP validates OCPUs
# before memory, so a shape with no limits table yet (e.g. gpu.a10) NEEDS two
# cycles: cycle 1 learns the valid OCPU list, cycle 2 learns the memory list
# for the corrected OCPU count; 3 leaves one spare. Termination is additionally
# guaranteed by learn_limits_and_renormalize()'s contract — it signals a retry
# only when the payload actually mutated, so identical retries can't loop.
MAX_LIMITS_HEAL_CYCLES = 3


def _is_limits_validation_error(error_text: str) -> bool:
    """True for AIDP create errors that state shape limits we can learn from.
    Delegates to cluster_shape_mapping.is_limits_validation_error — defined
    via the SAME regexes as the parser, so the detector and the learner can
    never drift apart when AIDP rewords its messages."""
    from .cluster_shape_mapping import is_limits_validation_error
    return is_limits_validation_error(error_text)


def _limits_startup_gate(args) -> "Optional[ExitCode]":
    """Shape-limits table, validated BEFORE any conversion.

    One global table serves every region — live-probed identical across
    us-ashburn-1 / us-phoenix-1 / ap-mumbai-1 / ap-tokyo-1 on 2026-07-30
    (precedence: --shape-limits-path > $AIDP_SHAPE_LIMITS_PATH > the
    committed config/aidp_shape_limits.json). Discovery is NEVER run
    automatically — it sends create-API probes and may create/delete
    clusters, so it requires explicit operator intent.

    The gate applies ONLY to runs that can create clusters: --notebook-only
    exits before Phase 3, and --cluster-key reuses an existing cluster for
    every task — neither consumes shape limits, so a broken table must not
    block them.

    Returns an ExitCode to fail the run, or None to continue.
    """
    can_create_clusters = not args.notebook_only and not args.cluster_key
    if not can_create_clusters:
        return None
    from . import cluster_shape_mapping as _csm
    if args.shape_limits_path:
        # One authoritative override channel: the flag feeds the same env
        # var the module already resolves — no module-global state needed.
        os.environ["AIDP_SHAPE_LIMITS_PATH"] = str(args.shape_limits_path)
    check = _csm.check_limits_table()
    if check["status"] == "broken":
        print(f"ERROR: shape-limits table {check['path']} is corrupt — "
              f"refusing to run (and it will never be overwritten). "
              f"Fix or delete it, or restore the committed "
              f"config/aidp_shape_limits.json.", file=sys.stderr)
        return ExitCode.BAD_ARGS
    if check["status"] == "missing":
        print(f"WARNING: no shape-limits table exists ({check['path']}). "
              f"Continuing with lazy API-error learning — cluster specs "
              f"pass through unvalidated and learned limits build the "
              f"table incrementally (marked partial). The committed "
              f"config/aidp_shape_limits.json covers the standard shapes.")
    return None


def _create_with_limits_heal(aidp, payload, tprint_fn, report):
    """aidp.create_cluster with bounded shape-limits self-healing.

    OCPU/memory are pre-snapped onto the limits table
    (config/aidp_shape_limits.json) by the converter, but that table can
    lag reality (AIDP platform update, or a shape with no probe data yet
    like gpu.a10). Each time the create
    400s with a shape-validation message ("Valid values are: [...]"), learn
    the real limits from the error text via
    cluster_converter.learn_limits_and_renormalize() — which persists them to
    the limits file and re-snaps the payload — and try again, up to
    MAX_LIMITS_HEAL_CYCLES times. Convergence typically takes one cycle
    (stale table) or two (unknown shape: OCPU list, then memory list).

    Raises the underlying AidpApiError unchanged when the error isn't a
    limits message, nothing new could be learned, or the cycle cap is hit.
    """
    for cycle in range(MAX_LIMITS_HEAL_CYCLES + 1):
        try:
            return aidp.create_cluster(payload)
        except AidpApiError as e:
            if (not _is_limits_validation_error(str(e))
                    or cycle >= MAX_LIMITS_HEAL_CYCLES):
                raise
            learned_lines = learn_limits_and_renormalize(payload, str(e))
            if not learned_lines:
                raise  # nothing new / no mutation — a retry would be identical
            for line in learned_lines:
                tprint_fn(f"    [shape][WARN]{line}")
            # "WARN " prefix: Report.summary() counts bare entries as errors;
            # a SUCCESSFUL recovery is a warning, not an error.
            report.errors.append(
                f"WARN shape-limits-learned: create 400 on cluster "
                f"displayName={payload.get('displayName')!r}; limits file "
                f"updated from the API error and payload re-normalized "
                f"(heal cycle {cycle + 1})"
            )
    raise RuntimeError("unreachable: heal loop must return or raise")


def _create_cluster_with_intel_fallback(aidp, payload, tprint_fn, report):
    """Create a cluster with both recovery mechanisms layered.

    Shape-limits self-healing is handled by _create_with_limits_heal (bounded
    multi-cycle — see there). This wrapper adds the intel.generic →
    amd.generic shape-NAME fallback on top:

    `intel.generic` is unverified against AIDP at code-write time (no Intel
    clusters exist in the workspace we probed to verify shape names; docs
    mention Intel as a supported family but don't spell the shape string).
    If AIDP rejects the create with "shape is not supported" AND the payload
    used intel.generic, retry with amd.generic per the "when unsure, assume
    AMD" fallback rule — and that retry is itself heal-capable, so a limits
    400 on the amd-substituted payload still self-heals. WARN loudly so
    operators know the fallback fired.

    Any other create failure propagates unchanged (fail-loud).
    """
    try:
        return _create_with_limits_heal(aidp, payload, tprint_fn, report)
    except AidpApiError as e:
        msg = str(e).lower()
        used_intel = (
            payload.get("driverConfig", {}).get("driverShape") == "intel.generic"
            or payload.get("workerConfig", {}).get("workerShape") == "intel.generic"
        )
        if used_intel and "shape is not supported" in msg:
            # Fallback to amd.generic. Every shape selector must be replaced:
            # driverConfig carries BOTH driverShape and driverNodeType (the
            # cluster-create schema encodes the driver shape in driverNodeType
            # too) — leaving either behind sends an internally inconsistent
            # payload with AMD shape fields alongside an Intel selector.
            replaced = []
            for cfg_key, shape_key in (("driverConfig", "driverShape"),
                                       ("driverConfig", "driverNodeType"),
                                       ("workerConfig", "workerShape")):
                if payload.get(cfg_key, {}).get(shape_key) == "intel.generic":
                    payload[cfg_key][shape_key] = "amd.generic"
                    replaced.append(f"{cfg_key}.{shape_key}")
            if "nodeType" in payload and payload["nodeType"] == "intel.generic":
                payload["nodeType"] = "amd.generic"
                replaced.append("nodeType")
            tprint_fn(f"    [shape][WARN] AIDP rejected intel.generic — retrying "
                      f"with amd.generic (replaced: {', '.join(replaced)}). "
                      f"Compute stays x86-class but architecture family "
                      f"differs — review if Intel-specific perf mattered.")
            # "WARN " prefix: a successful fallback must not inflate the
            # report's error count (Report.summary() severity convention).
            report.errors.append(
                f"WARN shape-fallback: intel.generic → amd.generic ({', '.join(replaced)}) "
                f"on cluster displayName={payload.get('displayName')!r}"
            )
            return _create_with_limits_heal(aidp, payload, tprint_fn, report)
        raise


# ─── Phase 3 — Cluster + Workflow ──────────────────────────────────

# Marker prefix used on report.errors entries for Spark tuning that could not
# be translated to an AIDP equivalent and had to be dropped. main() scans for
# it to return a non-zero exit code so the operator acknowledges the change.
SPARK_TUNING_DROP_MARKER = "spark-tuning-dropped"


def _report_dropped_conf(conv, workflow_name: str, report: Report) -> None:
    """Log a cluster conversion's dropped/translated Spark settings.

    - translated: intent was preserved via an AIDP-native equivalent → INFO.
    - tuning drops with no AIDP equivalent: escalate to WARN + report.errors
      (dropping loses adaptive-partitioning intent → possible regression/OOM).
    - everything else: low-signal [drop].
    """
    for k, v, note in conv.translated_conf:
        tprint(f"    [translate] {k}={v}: {note}")
    for k, v, why in conv.dropped_env + conv.dropped_conf:
        if "no AIDP equivalent" in why:
            tprint(f"    [WARN] {k}={v} dropped — AIDP will use its default; "
                   f"verify workload performance (tuning intent lost)")
            report.errors.append(
                f"{SPARK_TUNING_DROP_MARKER}: {workflow_name}: {k}={v} ({why})")
        else:
            tprint(f"    [drop] {k}={v}  ({why})")


def phase3_create_clusters_and_workflows(
    aidp: AidpClient,
    dbx: DbxClient,
    graph: Graph,
    nb_target_paths: Dict[str, str],
    uri_to_aidp: Dict[str, str],
    target_base: str,
    prefix: str,
    overwrite_workflow: bool,
    cluster_override_key: Optional[str],
    report: Report,
    force_pause_schedule: bool = True,
) -> None:
    """For each job in the graph, build cluster registry + workflow payload, create."""
    for job_id, job_node in graph.jobs.items():
        if job_node.job_def is None:
            tprint(f"  [SKIP] no job def for {job_id}")
            report.jobs.append(JobResult(
                dbx_job_id=job_id, dbx_job_name="<unfetched>",
                aidp_workflow_name="<n/a>", status="FAILED",
                failure_reason=job_node.fetch_error or "no_job_def",
            ))
            continue
        settings = job_node.job_def.get("settings") or job_node.job_def
        dbx_name = settings.get("name") or f"dbx_job_{job_id}"
        aidp_workflow_name = sanitize_workflow_name(dbx_name, prefix)

        # Step A: clusters. Build dbx_cluster_key → aidp_cluster_key registry.
        dbx_key_to_aidp_key: Dict[str, str] = {}
        cluster_status_msgs = []
        cluster_create_failed = False

        for jc in settings.get("job_clusters", []) or []:
            jc_key = jc.get("job_cluster_key")
            new_cluster = jc.get("new_cluster") or {}
            task_file_refs = _task_file_library_refs(
                settings, job_cluster_key=jc_key,
            )
            # Fallback order: explicit cluster_name on the JobCluster, then
            # on the new_cluster, then the job_cluster_key (already a unique
            # identifier inside the DBX spec — usually descriptive enough).
            cluster_display = (
                jc.get("cluster_name")
                or new_cluster.get("cluster_name")
                or jc_key
                or f"{dbx_name}_default"
            )
            target_cluster_name = sanitize_cluster_name(cluster_display, prefix)

            if cluster_override_key:
                dbx_key_to_aidp_key[jc_key] = cluster_override_key
                try:
                    _reconcile_task_file_libraries(
                        aidp, cluster_override_key, task_file_refs,
                        uri_to_aidp, report, str(jc_key),
                    )
                except AidpApiError as e:
                    tprint(
                        f"    [WARN] library reconciliation on "
                        f"{cluster_override_key} failed: {e}"
                    )
                    report.errors.append(
                        f"library-reconcile: {cluster_override_key}: {e}"
                    )
                cluster_status_msgs.append(f"{jc_key} → REUSED override {cluster_override_key}")
                continue

            # Reuse if cluster with that name already exists (do NOT modify it).
            existing = aidp.find_cluster_by_name(target_cluster_name)
            if existing:
                existing_key = existing.get("key")
                dbx_key_to_aidp_key[jc_key] = existing_key
                if existing_key:
                    try:
                        _reconcile_task_file_libraries(
                            aidp, existing_key, task_file_refs,
                            uri_to_aidp, report, str(jc_key),
                        )
                    except AidpApiError as e:
                        tprint(
                            f"    [WARN] library reconciliation on "
                            f"{existing_key} failed: {e}"
                        )
                        report.errors.append(
                            f"library-reconcile: {existing_key}: {e}"
                        )
                cluster_status_msgs.append(f"{jc_key} → REUSED {target_cluster_name} ({existing.get('key')})")
                continue

            # Convert + create. Attach init scripts that were uploaded.
            try:
                conv = convert_dbx_cluster(
                    new_cluster=new_cluster,
                    cluster_display_name=cluster_display,
                    prefix=prefix,
                    extra_libraries=task_file_refs,
                )
            except ShapeCapacityError as e:
                # The DBX spec asks for more than the AIDP shape can provide.
                # Fail THIS cluster loudly (never clamp down — that defers
                # the failure to a runtime OOM) but keep exporting the rest.
                cluster_create_failed = True
                tprint(f"    [shape][ERROR] {jc_key}: {e}")
                cluster_status_msgs.append(f"{jc_key} → FAILED (shape capacity: {e})")
                report.errors.append(
                    f"ERROR shape-capacity: {aidp_workflow_name}/{jc_key}: {e}")
                continue
            # PR #30: driver + worker shape-mapping decisions so operators see
            # DBX → AIDP node-type conversion before the cluster is created.
            # Ambiguous/family-suffix mappings are prefixed [shape][WARN] by
            # format_mapping_log_line().
            for _line in conv.shape_mapping_log_lines:
                tprint(f"    {_line}")
            for _res, _role in ((conv.driver_shape_res, "driver"),
                                (conv.worker_shape_res, "worker")):
                if _res is None:
                    continue
                _severity = "WARN" if (_res.ambiguous or _res.resolution != "catalog") else "INFO"
                report.errors.append(
                    f"{_severity} shape-mapping: {jc_key}/{_role}: "
                    f"{_res.dbx_node_type or '(none)'} ({_res.dbx_arch}, "
                    f"{_res.dbx_vcpu}vCPU/{_res.dbx_mem_gb}GB) → "
                    f"{_res.aidp_shape} ({_res.ocpus}OCPU/{_res.memory_gb}GB) "
                    f"[{_res.resolution}{'; ambiguous' if _res.ambiguous else ''}]"
                )
            # PR #31: nuanced drop reporting — [translate] for AQE-preserved
            # intent, [WARN] + report.errors for un-translatable tuning drops,
            # [drop] for benign DBX-only removals.
            _report_dropped_conf(conv, aidp_workflow_name, report)
            # Drop init script refs whose content became a no-op after
            # rewriting (pure JAR-copy scripts — covered by libraries API).
            conv.init_script_refs = [
                u for u in conv.init_script_refs
                if not (u in graph.files and graph.files[u].skip_attach)
            ]
            # ─── Init scripts: UPLOAD + LOG, but do NOT attach to cluster ───
            # Rationale: init scripts are highly environment-specific (S3 paths,
            # DBX-only /databricks/... targets, custom bootstrap steps) and
            # frequently fail on the target AIDP environment even after our
            # in-script rewrites. Historically attaching them made the freshly
            # created AIDP cluster go straight to FAILED state on init-script
            # error (observed on Navi AutoFL export 2026-07-25 where
            # copy_resources_from_s3.sh exited code 1 and blocked all migration).
            # We now upload the scripts under <target-base>/init_scripts/ so the
            # operator can review + attach manually if needed, but leave the
            # cluster payload's clusterRuntimeConfig.initScripts = [] so cluster
            # creation is decoupled from init-script correctness.
            # See also: attach_init_scripts() still exists in cluster_converter.py
            # for callers that opt in explicitly (none in-tree at the moment).
            if conv.init_script_refs:
                tprint(f"    [init-scripts] {len(conv.init_script_refs)} script(s) uploaded to workspace but NOT attached to cluster")
                tprint(f"    [init-scripts] (environment-specific; review at target path and attach manually if needed)")
                for _uri in conv.init_script_refs:
                    _aidp = uri_to_aidp.get(_uri, "<not uploaded>")
                    tprint(f"    [init-scripts]   {_uri} -> {_aidp}")
            # Add init-script-discovered JARs/wheels to the cluster's libraries
            # so they get installed via the AIDP libraries API (the DBX-only
            # `cp ... /databricks/jars/` lines are commented out by the init
            # script rewriter — this is the AIDP-native replacement).
            _existing_lib_uris = set()
            for _lib in conv.library_refs:
                for _k in ("jar", "whl", "egg", "requirements"):
                    if _k in _lib and _lib[_k]:
                        _existing_lib_uris.add(_lib[_k])
            for _uri, _node in graph.files.items():
                if _node.kind not in ("jar", "whl") or _uri in _existing_lib_uris:
                    continue
                if not any(r.startswith("init_script:") for r in _node.referenced_by):
                    continue
                conv.library_refs.append({_node.kind: _uri})
                _aidp_path = uri_to_aidp.get(_uri, "<not uploaded>")
                tprint(f"    [lib-from-init] adding {_node.kind} to cluster libraries: {_aidp_path}")
            # Fix 7c: attach the synthetic requirements FileNode (generated
            # from notebook %pip install cells) to this cluster so its packages
            # are pre-installed at provision time — before ANY notebook cell
            # runs. Same shape as the init-script-driven lib pull above.
            # The URI prefix `/dbx_export_generated/pip_deps_` is the marker
            # (see discover_notebook_pip_deps for how the URI is constructed).
            for _uri, _node in graph.files.items():
                if _node.kind != "requirements" or _uri in _existing_lib_uris:
                    continue
                if not _uri.startswith("/dbx_export_generated/pip_deps_"):
                    continue
                conv.library_refs.append({"requirements": _uri})
                _aidp_path = uri_to_aidp.get(_uri, "<not uploaded>")
                tprint(f"    [lib-from-notebook-pip] adding requirements to cluster libraries: {_aidp_path}")
            try:
                created = _create_cluster_with_intel_fallback(
                    aidp, conv.aidp_payload, tprint, report,
                )
                aidp_key = created.get("key")
                dbx_key_to_aidp_key[jc_key] = aidp_key
                cluster_status_msgs.append(f"{jc_key} → CREATED {target_cluster_name} ({aidp_key})")
                # Install file-backed libs (best effort; non-fatal).
                items = build_library_install_items(conv.library_refs, uri_to_aidp)
                if items and aidp_key:
                    try:
                        aidp.install_cluster_libraries(aidp_key, items)
                        tprint(f"    libraries installed on {aidp_key}: {len(items)} items")
                    except AidpApiError as e:
                        tprint(f"    [WARN] library install on {aidp_key} failed: {e}")
                        report.errors.append(f"library-install: {aidp_key}: {e}")

                # ── Fix 7k (2026-07-25): install baseline migration-tool libs ──
                # Every freshly-created cluster needs the migration-tool's
                # baseline JARs and its default_requirements.txt pip set.
                # Historically these were only installed when `job_migrate` (or
                # `job_migrate_from_workflow`) ran — via
                # `cluster_lifecycle.ensure_baseline_jars_installed()`. That
                # meant every fresh cluster came up without them; the operator
                # had to either invoke setup separately or wait for the
                # migration-start hook. Fix 7k moves the install to
                # cluster-creation time so a dbx_export cluster is READY
                # immediately.
                #
                # Idempotency: `cluster_lifecycle.ensure_baseline_jars_installed`
                # at migration start still runs — it checks current status and
                # SKIPs if the baseline is already INSTALLED/RESOLVED/
                # INSTALL_ON_RESTART. So no duplicate installs.
                #
                # Path constants are duplicated from
                # `scripts/cluster_lifecycle.py::BASELINE_JARS` + `::AIDP_COMPAT_
                # DEPS_DIR + /default_requirements.txt` — same values, kept in
                # sync manually because `scripts/` isn't a Python package
                # (no __init__.py) so cross-module import from dbx_export
                # would require sys.path manipulation. If the source ever
                # changes, update both spots. The runtime install is
                # idempotent, so a drift is self-correcting on next migration
                # run.
                _BASELINE_TOOL_LIBS = [
                    "/Workspace/migration-dependencies/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
                    "/Workspace/migration-dependencies/jars/scala-logging_2.12-3.9.5.jar",
                    "/Workspace/migration-dependencies/default_requirements.txt",
                ]
                if aidp_key:
                    _baseline_items = [
                        {"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": p}
                        for p in _BASELINE_TOOL_LIBS
                    ]
                    try:
                        aidp.install_cluster_libraries(aidp_key, _baseline_items)
                        tprint(f"    [baseline] tool baseline libs installed on {aidp_key}: "
                               f"{len(_baseline_items)} items ({', '.join(p.rsplit('/', 1)[-1] for p in _BASELINE_TOOL_LIBS)})")
                    except AidpApiError as e:
                        # Non-fatal — migration-start hook
                        # (ensure_baseline_jars_installed) will retry. But log
                        # loudly so the operator can spot a systemic issue.
                        tprint(f"    [baseline] [WARN] baseline lib install on {aidp_key} failed: {e}")
                        report.errors.append(f"baseline-lib-install: {aidp_key}: {e}")
            except ShapeCapacityError as e:
                # Self-heal parsed API-stated limits that prove the request
                # impossible for this shape — fail, never clamp down.
                cluster_create_failed = True
                tprint(f"    [shape][ERROR] {jc_key}: {e}")
                cluster_status_msgs.append(f"{jc_key} → FAILED (shape capacity: {e})")
                report.errors.append(
                    f"ERROR shape-capacity: {aidp_workflow_name}/{jc_key}: {e}")
                continue
            except AidpApiError as e:
                cluster_create_failed = True
                tprint(f"    [FAIL] cluster create {target_cluster_name}: {e}")
                cluster_status_msgs.append(f"{jc_key} → FAILED ({e})")

        # Step A2: existing_cluster_id references. DBX tasks can directly point
        # at a standalone (non-job-scoped) DBX cluster by ID. For each unique
        # one referenced by any task, fetch its spec from DBX, convert it, and
        # create / reuse on AIDP — then map the DBX ID to the AIDP cluster key
        # so convert_dbx_task can resolve them.
        dbx_existing_to_aidp_key: Dict[str, str] = {}
        existing_ids = sorted({
            t.get("existing_cluster_id")
            for t in settings.get("tasks", [])
            if t.get("existing_cluster_id")
        })
        for existing_id in existing_ids:
            task_file_refs = _task_file_library_refs(
                settings, existing_cluster_id=existing_id,
            )
            if cluster_override_key:
                dbx_existing_to_aidp_key[existing_id] = cluster_override_key
                try:
                    _reconcile_task_file_libraries(
                        aidp, cluster_override_key, task_file_refs,
                        uri_to_aidp, report,
                        f"existing_cluster_id {existing_id}",
                    )
                except AidpApiError as e:
                    tprint(
                        f"    [WARN] library reconciliation on "
                        f"{cluster_override_key} failed: {e}"
                    )
                    report.errors.append(
                        f"library-reconcile: {cluster_override_key}: {e}"
                    )
                cluster_status_msgs.append(f"existing_cluster_id {existing_id} → REUSED override {cluster_override_key}")
                continue
            try:
                dbx_cluster = dbx.get_cluster(existing_id)
            except DbxExportError as e:
                tprint(f"    [WARN] could not fetch DBX cluster {existing_id}: {e.reason}")
                cluster_status_msgs.append(f"existing_cluster_id {existing_id} → FETCH_FAILED ({e.reason})")
                continue
            if not dbx_cluster:
                tprint(f"    [WARN] DBX cluster {existing_id} returned None")
                cluster_status_msgs.append(f"existing_cluster_id {existing_id} → NOT_FOUND")
                continue
            cluster_display = dbx_cluster.get("cluster_name") or f"existing_{existing_id}"
            target_cluster_name = sanitize_cluster_name(cluster_display, prefix)
            already_on_aidp = aidp.find_cluster_by_name(target_cluster_name)
            if already_on_aidp:
                existing_key = already_on_aidp.get("key")
                dbx_existing_to_aidp_key[existing_id] = existing_key
                if existing_key:
                    try:
                        _reconcile_task_file_libraries(
                            aidp, existing_key, task_file_refs,
                            uri_to_aidp, report,
                            f"existing_cluster_id {existing_id}",
                        )
                    except AidpApiError as e:
                        tprint(
                            f"    [WARN] library reconciliation on "
                            f"{existing_key} failed: {e}"
                        )
                        report.errors.append(
                            f"library-reconcile: {existing_key}: {e}"
                        )
                cluster_status_msgs.append(
                    f"existing_cluster_id {existing_id} → REUSED {target_cluster_name} "
                    f"({already_on_aidp.get('key')})"
                )
                continue
            # The full clusters/get response has the same shape that convert_dbx_cluster
            # already understands (autoscale, num_workers, spark_conf, init_scripts, etc.)
            try:
                conv = convert_dbx_cluster(
                    new_cluster=dbx_cluster,
                    cluster_display_name=cluster_display,
                    prefix=prefix,
                    extra_libraries=task_file_refs,
                )
            except ShapeCapacityError as e:
                # Same treatment as the job_clusters loop: fail this cluster
                # loudly rather than clamp the spec down, keep exporting.
                tprint(f"    [shape][ERROR] existing_cluster_id {existing_id}: {e}")
                cluster_status_msgs.append(
                    f"existing_cluster_id {existing_id} → FAILED (shape capacity: {e})")
                report.errors.append(
                    f"ERROR shape-capacity: {aidp_workflow_name}/"
                    f"existing_cluster_id {existing_id}: {e}")
                continue
            # PR #30: shape mapping log lines (driver/worker decisions).
            for _line in conv.shape_mapping_log_lines:
                tprint(f"    {_line}")
            # PR #31: nuanced drop reporting (translate / WARN-drop / [drop]).
            _report_dropped_conf(conv, aidp_workflow_name, report)
            # ─── Init scripts: UPLOAD + LOG, but do NOT attach to cluster ───
            # (mirror of the same treatment for job_clusters above — see that
            # site for full rationale. Same principle: environment-specific,
            # operator reviews before attaching manually.)
            if conv.init_script_refs:
                tprint(f"    [init-scripts] {len(conv.init_script_refs)} script(s) uploaded to workspace but NOT attached to cluster")
                tprint(f"    [init-scripts] (environment-specific; review at target path and attach manually if needed)")
                for _uri in conv.init_script_refs:
                    _aidp = uri_to_aidp.get(_uri, "<not uploaded>")
                    tprint(f"    [init-scripts]   {_uri} -> {_aidp}")
            try:
                created = _create_cluster_with_intel_fallback(
                    aidp, conv.aidp_payload, tprint, report,
                )
                aidp_key = created.get("key")
                dbx_existing_to_aidp_key[existing_id] = aidp_key
                cluster_status_msgs.append(
                    f"existing_cluster_id {existing_id} → CREATED {target_cluster_name} ({aidp_key})"
                )
                items = build_library_install_items(conv.library_refs, uri_to_aidp)
                if items and aidp_key:
                    try:
                        aidp.install_cluster_libraries(aidp_key, items)
                        tprint(f"    libraries installed on {aidp_key}: {len(items)} items")
                    except AidpApiError as e:
                        tprint(f"    [WARN] library install on {aidp_key} failed: {e}")
                        report.errors.append(f"library-install: {aidp_key}: {e}")
            except ShapeCapacityError as e:
                # Self-heal parsed API-stated limits that prove the request
                # impossible for this shape — fail, never clamp down.
                tprint(f"    [shape][ERROR] existing_cluster_id {existing_id}: {e}")
                cluster_status_msgs.append(
                    f"existing_cluster_id {existing_id} → FAILED (shape capacity: {e})")
                report.errors.append(
                    f"ERROR shape-capacity: {aidp_workflow_name}/"
                    f"existing_cluster_id {existing_id}: {e}")
                continue
            except AidpApiError as e:
                tprint(f"    [FAIL] cluster create {target_cluster_name}: {e}")
                cluster_status_msgs.append(f"existing_cluster_id {existing_id} → FAILED ({e})")

        # Step B: workflow.
        existing_wf = aidp.find_workflow_by_name(aidp_workflow_name)
        if existing_wf and not overwrite_workflow:
            tprint(f"  SKIP workflow (exists): {aidp_workflow_name}")
            report.jobs.append(JobResult(
                dbx_job_id=job_id, dbx_job_name=dbx_name,
                aidp_workflow_name=aidp_workflow_name,
                aidp_workflow_key=existing_wf.get("key"),
                status="SKIPPED_EXISTS",
                cluster_status="; ".join(cluster_status_msgs),
            ))
            continue

        default_cluster_key = cluster_override_key or (
            next(iter(dbx_key_to_aidp_key.values()), None)
            or next(iter(dbx_existing_to_aidp_key.values()), None)
        )

        # Last-resort fallback: AIDP rejects workflow create when any task has
        # cluster=null. If neither the override path nor the DBX-side cluster
        # resolution produced anything (e.g. DBX clusters/get is not reachable
        # from this PAT), scan AIDP for any existing cluster whose displayName
        # starts with our prefix and reuse it. Keeps the isolation guarantee
        # (prefix-only) and lets the workflow get created — user can swap in a
        # different cluster manually after the fact if needed.
        if not default_cluster_key:
            prefix_match_key = None
            prefix_match_name = None
            try:
                for c in aidp.list_clusters():
                    dn = c.get("displayName") or ""
                    if dn.startswith(f"{prefix}_"):
                        prefix_match_key = c.get("key")
                        prefix_match_name = dn
                        break
            except AidpApiError as e:
                tprint(f"    [WARN] list_clusters failed during fallback lookup: {e}")
            if prefix_match_key:
                default_cluster_key = prefix_match_key
                tprint(
                    f"  [WARN] no DBX cluster could be resolved — falling back to existing "
                    f"AIDP cluster '{prefix_match_name}' ({prefix_match_key}). "
                    f"Override with --cluster-key to pick a different one."
                )
                cluster_status_msgs.append(
                    f"fallback → REUSED {prefix_match_name} ({prefix_match_key})"
                )
                # Also fill in dbx_existing_to_aidp_key so per-task resolution
                # in convert_dbx_task uses the same fallback consistently.
                for _eid in existing_ids:
                    dbx_existing_to_aidp_key.setdefault(_eid, prefix_match_key)

        if not default_cluster_key:
            tprint(
                f"  [FAIL] no AIDP cluster available for {aidp_workflow_name} "
                f"and no existing '{prefix}_*' cluster to fall back on — "
                f"pass --cluster-key <existing-aidp-cluster-key> to override"
            )
            report.jobs.append(JobResult(
                dbx_job_id=job_id, dbx_job_name=dbx_name,
                aidp_workflow_name=aidp_workflow_name,
                status="FAILED",
                failure_reason="no_cluster_available",
                cluster_status="; ".join(cluster_status_msgs),
            ))
            continue
        # A job_cluster failed to create but another cluster resolved
        # (default_cluster_key is truthy): convert_dbx_job will rebind tasks
        # bound to the failed cluster onto the default cluster. That rebinding
        # is otherwise silent, so warn loudly (the failure is also captured in
        # cluster_status). Not a hard-fail — tasks not using the failed cluster
        # are unaffected — but the operator must review before running.
        if cluster_create_failed and not cluster_override_key:
            tprint(f"  [WARN] one or more job_clusters failed to create for "
                   f"{aidp_workflow_name}; tasks bound to them will be rebound to "
                   f"the default cluster '{default_cluster_key}'. Review cluster_status.")
            report.errors.append(
                f"cluster-create-failed: {aidp_workflow_name}: tasks rebound to {default_cluster_key}")
        # Q1/Q2 parameter analysis: scan each task's (already-parsed) notebook
        # for shared widget reads (→ hoist to job level) and taskValues set/get
        # (→ wire {{tasks.X.values.K}} references). Notebook code is otherwise
        # invisible to job_converter, which sees only the DBX job definition.
        _param_settings = job_node.job_def.get("settings") or job_node.job_def
        _nb_by_task: Dict[str, Any] = {}
        for _t in _param_settings.get("tasks", []) or []:
            _nb = _t.get("notebook_task") or {}
            _p = (_nb.get("notebook_path") or "").strip()
            _node = graph.notebooks.get(_p)
            if _node is not None and _node.nb_dict is not None:
                _nb_by_task[_t.get("task_key", "")] = _node.nb_dict
        param_plan = analyze_task_params(_param_settings, _nb_by_task, log=tprint)

        payload = convert_dbx_job(
            job_data=job_node.job_def,
            target_base=target_base,
            prefix=prefix,
            dbx_cluster_key_to_aidp_key=dbx_key_to_aidp_key,
            dbx_existing_cluster_id_to_aidp_key=dbx_existing_to_aidp_key,
            aidp_default_cluster_key=default_cluster_key,
            force_pause_schedule=force_pause_schedule,
            param_plan=param_plan,
        )

        # Surface schedule handling: pausing an otherwise-active DBX cron is the
        # single most expensive thing to get wrong (AIDP would keep launching
        # failing runs), so log it explicitly.
        _dbx_sched = (job_node.job_def.get("settings") or job_node.job_def).get("schedule") or {}
        if _dbx_sched.get("quartz_cron_expression"):
            if force_pause_schedule and _dbx_sched.get("pause_status") != "PAUSED":
                tprint(f"  [SCHEDULE] forcing PAUSED for {aidp_workflow_name} "
                       f"(DBX was {_dbx_sched.get('pause_status', 'UNPAUSED')}; "
                       f"use --preserve-schedule-status to keep it active)")
            elif not force_pause_schedule and _dbx_sched.get("pause_status") != "PAUSED":
                tprint(f"  [SCHEDULE] preserving ACTIVE schedule for {aidp_workflow_name} "
                       f"— AIDP will run this on its cron")

        # Note: we intentionally do NOT pre-check that every task's
        # notebookPath exists on AIDP. AIDP accepts workflows with dangling
        # paths — those tasks just fail at runtime with a clear "notebook
        # not found" error. Pre-checking would waste GETs and block the
        # workflow creation unnecessarily.

        try:
            if existing_wf and overwrite_workflow:
                # Workflow exists + --overwrite: PUT the new payload directly
                # onto the existing key. AIDP doesn't have a delete-and-recreate
                # path we use (per never-delete-files policy), and POST would
                # 409 on the duplicate name.
                wf_key = existing_wf.get("key")
                tprint(f"  [OVERWRITE] updating existing workflow: {aidp_workflow_name}  (key={wf_key})")
                aidp.update_workflow(wf_key, payload)
                status = "UPDATED"
            else:
                # New workflow: POST shell, then PUT tasks.
                shell = aidp.create_workflow_shell(
                    name=aidp_workflow_name,
                    description=payload.get("description", ""),
                )
                wf_key = shell.get("key")
                aidp.update_workflow(wf_key, payload)
                tprint(f"  [OK] workflow created: {aidp_workflow_name}  (key={wf_key})")
                status = "CREATED"
            report.jobs.append(JobResult(
                dbx_job_id=job_id, dbx_job_name=dbx_name,
                aidp_workflow_name=aidp_workflow_name,
                aidp_workflow_key=wf_key,
                status=status,
                cluster_status="; ".join(cluster_status_msgs),
            ))
        except AidpApiError as e:
            tprint(f"  [FAIL] workflow create {aidp_workflow_name}: {e}")
            report.jobs.append(JobResult(
                dbx_job_id=job_id, dbx_job_name=dbx_name,
                aidp_workflow_name=aidp_workflow_name,
                status="FAILED", failure_reason=str(e),
                cluster_status="; ".join(cluster_status_msgs),
            ))


# ─── Pre-flight gate ────────────────────────────────────────────────


def pre_flight(graph: Graph, target_base: str, prefix: str, root_job_id: str) -> str:
    root_job = graph.jobs.get(root_job_id)
    if root_job and root_job.job_def:
        dbx_name = (root_job.job_def.get("settings") or root_job.job_def).get("name", f"dbx_job_{root_job_id}")
    else:
        dbx_name = f"dbx_job_{root_job_id}"
    workflow_name = sanitize_workflow_name(dbx_name, prefix)

    # Cluster summary + per-cluster DBX→AIDP shape mapping decisions.
    # We run convert_dbx_cluster() up-front here (pure Python, no writes) so
    # the operator can review the shape mapping in --dry-run BEFORE any AIDP
    # cluster is created. Same decisions are re-printed at real create time
    # in phase3, so the two logs tie together.
    cluster_msgs = []
    cluster_shape_mappings: List[str] = []
    if root_job and root_job.job_def:
        for jc in (root_job.job_def.get("settings") or root_job.job_def).get("job_clusters", []) or []:
            _display = (jc.get("cluster_name")
                        or (jc.get("new_cluster") or {}).get("cluster_name")
                        or jc.get("job_cluster_key", "?"))
            cluster_msgs.append(sanitize_cluster_name(_display, prefix))
            # Compute the shape mapping for this job_cluster. Wrapped in
            # try/except so a malformed DBX cluster spec can't crash pre-flight
            # (the real phase3 create would surface the error clearly there).
            try:
                from .cluster_converter import convert_dbx_cluster
                _conv = convert_dbx_cluster(
                    new_cluster=jc.get("new_cluster") or {},
                    cluster_display_name=_display,
                    prefix=prefix,
                )
                for _line in _conv.shape_mapping_log_lines:
                    cluster_shape_mappings.append(f"[{_display}] {_line}")
            except Exception as _e:
                cluster_shape_mappings.append(
                    f"[{_display}] shape mapping failed to compute: "
                    f"{type(_e).__name__}: {_e}")

    notebooks_real = sum(
        1 for n in graph.notebooks.values() if n.role == "task" and n.export_error is None
    )
    notebooks_failed = [
        {"dbx_path": n.dbx_path, "reason": n.export_error or "?"}
        for n in graph.notebooks.values()
        if n.role == "task" and n.export_error is not None
    ]
    run_dep_real = sum(
        1 for n in graph.notebooks.values() if n.role == "run_dep" and n.export_error is None
    )
    run_dep_failed = [
        {"dbx_path": n.dbx_path, "reason": n.export_error or "?"}
        for n in graph.notebooks.values()
        if n.role == "run_dep" and n.export_error is not None
    ]
    files_ok = sum(1 for f in graph.files.values() if f.fetch_error is None)
    files_failed = [
        {"dbx_source": uri, "reason": n.fetch_error or "?"}
        for uri, n in graph.files.items()
        if n.fetch_error not in (None, "external_uri_skipped")
    ]
    child_jobs = [j for j in graph.jobs if j != root_job_id]

    return render_pre_flight(
        target_base=target_base,
        workflow_name=workflow_name,
        cluster_summary=cluster_msgs,
        cluster_shape_mappings=cluster_shape_mappings,
        notebooks_real=notebooks_real,
        notebooks_failed=notebooks_failed,
        run_dep_real=run_dep_real,
        run_dep_failed=run_dep_failed,
        files_ok=files_ok,
        files_failed=files_failed,
        child_jobs=child_jobs,
        external_refs=graph.external_refs,
    )


# ─── Main ───────────────────────────────────────────────────────────


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 -m dbx_export",
        description="Export a Databricks Job (notebooks + jobs + files + cluster spec) "
                    "to AIDP. Copies artifacts only — code-level migration runs later.",
    )
    p.add_argument("--job-id", help="Databricks job_id to export (required unless --probe)")
    p.add_argument("--probe", action="store_true",
                   help="Connectivity check only: hits DBX /api/2.2/jobs/list?limit=1 and exits.")
    p.add_argument(
        "--target-base", default="/Workspace/ai_dbx_exported",
        help="AIDP path under which ALL exported artifacts land. Default: /Workspace/ai_dbx_exported",
    )
    p.add_argument(
        "--prefix", default="ai_tool",
        help="Prefix applied to AIDP workflow + cluster names. Default: ai_tool",
    )
    # DBX side
    p.add_argument(
        "--dbx-host", default=os.environ.get("DATABRICKS_HOST"),
        help="DBX host (env: DATABRICKS_HOST). Mutually exclusive with --dbx-proxy.",
    )
    p.add_argument(
        "--dbx-token", default=os.environ.get("DATABRICKS_TOKEN"),
        help="DBX PAT (env: DATABRICKS_TOKEN). Required if --dbx-host is used.",
    )
    p.add_argument(
        "--dbx-proxy", default=os.environ.get("DBX_PROXY"),
        help="DBX proxy host:port for cluster-side runs (env: DBX_PROXY).",
    )
    # AIDP side
    p.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID)
    p.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID)
    p.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE)
    p.add_argument(
        "--oci-config-path", default=None,
        help="Path to OCI config file. Default: ~/.oci/config on laptop, "
             "/Workspace/sachin-connection-keys/Config on AIDP cluster.",
    )
    p.add_argument(
        "--cluster-key", default=None,
        help="Reuse an existing AIDP cluster key for ALL tasks instead of creating new ones.",
    )
    p.add_argument(
        "--shape-limits-path", default=None,
        help="Explicit shape-limits table (sets $AIDP_SHAPE_LIMITS_PATH). "
             "Default resolution: $AIDP_SHAPE_LIMITS_PATH, else the "
             "committed config/aidp_shape_limits.json.",
    )
    # Behavior
    p.add_argument("--overwrite", action="store_true",
                   help="Force re-upload of notebooks/files under <target_base> and re-create workflows.")
    p.add_argument("--strict", action="store_true",
                   help="Abort if any task notebook fails to export — refuses to create "
                        "a workflow with dangling notebookPath references.")
    p.add_argument("--strict-deps", action="store_true",
                   help="Abort if any %%run dep notebook or child job fails.")
    p.add_argument("--max-depth", type=int, default=10,
                   help="BFS depth cap for child-job recursion.")
    p.add_argument("--dry-run", action="store_true",
                   help="Phase 1 + pre-flight only; no AIDP writes.")
    p.add_argument("--notebook-only", action="store_true",
                   help="Upload the notebook tree (task + %%run dependency notebooks/scripts) "
                        "only, then stop. Skips file/jar/init-script/wheel uploads AND Phase 3 "
                        "(cluster creation + workflow creation). Nothing cluster-related is touched.")
    p.add_argument("--preserve-schedule-status", action="store_true",
                   help="Carry over the DBX schedule pause_status as-is. By default every "
                        "exported workflow's schedule is forced to PAUSED so AIDP does not "
                        "auto-launch (and bill for) runs before the job is verified.")
    p.add_argument("--report-dir", default="reports/dbx_export",
                   help="Where to write the JSON report.")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)

    # Validate target-base early (cheap, no I/O).
    try:
        target_base = validate_target_base(args.target_base)
    except sanitizer.TargetBaseViolation as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return ExitCode.BAD_ARGS

    if not args.dbx_host and not args.dbx_proxy:
        print("ERROR: one of --dbx-host (with --dbx-token) or --dbx-proxy is required", file=sys.stderr)
        return ExitCode.BAD_ARGS
    if args.dbx_host and not args.dbx_token:
        print("ERROR: --dbx-token (or env DATABRICKS_TOKEN) is required with --dbx-host", file=sys.stderr)
        return ExitCode.BAD_ARGS

    # Build clients.
    dbx = DbxClient(DbxConfig(host=args.dbx_host, token=args.dbx_token, proxy=args.dbx_proxy))

    # ─── Probe mode: just connectivity, exit. ──────────────────────
    if args.probe:
        mode = "proxy" if args.dbx_proxy else "host"
        endpoint = args.dbx_proxy or args.dbx_host
        tprint(f"Probing DBX ({mode} mode) at {endpoint} …")
        ok, status, detail = dbx.probe()
        if ok:
            print(f"[OK] DBX reachable (HTTP {status}). {detail}")
            return ExitCode.OK
        print(f"[FAIL] DBX probe failed (HTTP {status}). {detail}", file=sys.stderr)
        return ExitCode.PROBE_FAILED

    if not args.job_id:
        print("ERROR: --job-id is required (unless --probe is passed)", file=sys.stderr)
        return ExitCode.BAD_ARGS

    _, signer = get_oci_signer(profile=args.oci_profile, config_path=args.oci_config_path)
    aidp_cfg = AidpConfig(
        lake_ocid=args.lake_ocid, workspace_id=args.workspace_id,
        target_base=target_base, prefix=args.prefix,
    )
    aidp = AidpClient(signer=signer, config=aidp_cfg)

    _gate_rc = _limits_startup_gate(args)
    if _gate_rc is not None:
        return _gate_rc

    run_id = ph_mod.new_run_id()
    report = Report(
        run_id=run_id, dbx_root_job_id=str(args.job_id),
        target_base=target_base, prefix=args.prefix,
    )

    # ─── Phase 1: discover + download ──────────────────────────────
    graph = phase1_discover(dbx, str(args.job_id), max_depth=args.max_depth)
    if str(args.job_id) in graph.jobs:
        root_job = graph.jobs[str(args.job_id)]
        if root_job.fetch_error:
            print(f"ERROR: root job fetch failed: {root_job.fetch_error}", file=sys.stderr)
            return ExitCode.ROOT_JOB_FETCH_FAILED

    report.external_refs.extend(graph.external_refs)

    tprint("Phase 1: fetching library/init-script files…")
    phase1_fetch_files(dbx, graph)
    phase1_discover_init_script_artifacts(dbx, graph)

    # Fix 7c: extract %pip install specs from every notebook and bundle into
    # a synthetic requirements FileNode. Ensures pip deps declared inside
    # notebooks (not in the cluster spec) get installed at cluster provision
    # time instead of racing against %pip execution mid-migration. See the
    # docstring on `discover_notebook_pip_deps` for the failure mode this
    # prevents (Navi AutoFL brotli / matplotlib runtime-install churn).
    discover_notebook_pip_deps(graph, target_base, str(args.job_id), report=report)

    # ─── Pre-flight ────────────────────────────────────────────────
    plan_text = pre_flight(graph, target_base, args.prefix, str(args.job_id))
    print(plan_text)

    # Disqualifying failures
    task_failed = [n for n in graph.notebooks.values() if n.role == "task" and n.export_error is not None]
    run_dep_failed = [
        n for n in graph.notebooks.values()
        if n.role == "run_dep"
        and n.export_error is not None
        and n.strict_required
    ]
    file_failed = [n for n in graph.files.values() if n.fetch_error not in (None, "external_uri_skipped")]
    child_job_failed = [j for j in graph.jobs.values() if j.fetch_error is not None and j.dbx_job_id != str(args.job_id)]

    if file_failed:
        # This exporter copies things from DBX to AIDP; library install / init
        # script attach happens later. Failed file fetches are recorded in the
        # report and the export continues. The cluster may then start without
        # those JARs/init-scripts attached — that's a runtime concern for the
        # user, not an export concern.
        msg = (f"{len(file_failed)} file(s) failed to fetch from DBX. "
               f"Export will continue without them; "
               f"check the report and library/init-script install on AIDP manually.")
        tprint(f"[WARN] {msg}")
        for f in file_failed:
            tprint(f"        - {f.dbx_source}: {f.fetch_error}: {f.error_detail or ''}")
        report.errors.append(f"WARN file-fetch-failed: {msg}")

    if args.strict and task_failed:
        print(f"\nERROR (--strict): {len(task_failed)} task notebook(s) failed; refusing to create incomplete workflow.", file=sys.stderr)
        path = report.write(args.report_dir)
        print(f"Report: {path}", file=sys.stderr)
        return ExitCode.STRICT_TASK_FAILED

    if args.strict_deps and (run_dep_failed or child_job_failed):
        print(f"\nERROR (--strict-deps): %run dep or child job failure detected. Aborting.", file=sys.stderr)
        path = report.write(args.report_dir)
        print(f"Report: {path}", file=sys.stderr)
        return ExitCode.STRICT_DEPS_FAILED

    if args.dry_run:
        path = report.write(args.report_dir)
        print(f"\n--dry-run: no AIDP writes performed. Report: {path}")
        return ExitCode.OK

    # ─── Phase 2: upload ──────────────────────────────────────────
    tprint("Phase 2: uploading notebooks…")
    nb_target_paths, failed_task_paths = phase2_upload_notebooks(
        aidp=aidp, graph=graph, target_base=target_base,
        overwrite=args.overwrite,
        run_id=run_id, root_job_id=str(args.job_id), report=report,
    )
    if failed_task_paths:
        # AIDP accepts workflows with dangling notebookPath references, so
        # we only abort here under --strict. Default: log + continue; the
        # workflow gets created with the canonical paths and tasks for
        # failed notebooks will fail at runtime with a clear AIDP error.
        if args.strict:
            print(f"\nERROR (--strict): {len(failed_task_paths)} task notebook(s) "
                  f"failed to export or upload. Aborting before Phase 3.", file=sys.stderr)
            for p in failed_task_paths:
                print(f"  - {p}", file=sys.stderr)
            path = report.write(args.report_dir)
            print(f"Report: {path}", file=sys.stderr)
            return ExitCode.STRICT_TASK_UPLOAD_FAILED
        tprint(f"[WARN] {len(failed_task_paths)} task notebook(s) failed to export/upload — "
               f"workflow will be created with dangling notebookPath references "
               f"(runtime failure, not export failure).")
        for p in failed_task_paths:
            tprint(f"        - {p}")

    if args.notebook_only:
        # Notebooks (and %run utility scripts) are uploaded. Stop here: skip
        # file/jar/init/wheel uploads and Phase 3 (clusters + workflow). Nothing
        # cluster-related is created or touched.
        path = report.write(args.report_dir)
        print("")
        print("=== --notebook-only: notebooks uploaded; skipped files, clusters, and workflow (Phase 3) ===")
        s = report.summary()
        print("=== SUMMARY ===")
        for k, v in s.items():
            print(f"  {k}: {v}")
        print(f"Report: {path}")
        # (--strict + failed task notebooks already aborted with rc=8 above.)
        return ExitCode.OK

    tprint("Phase 2: uploading files (jars / init scripts / wheels)…")
    try:
        uri_to_aidp, cluster_file_upload_failed = phase2_upload_files(
            aidp=aidp, graph=graph, target_base=target_base,
            overwrite=args.overwrite, report=report,
        )
    except RuntimeError as e:
        # A mandatory (non-JAR) file upload failed — fail loud. Persist the
        # report so the operator sees exactly what got uploaded before the abort.
        print(f"\nERROR: {e}", file=sys.stderr)
        report.errors.append(f"mandatory-file-upload-failed: {e}")
        path = report.write(args.report_dir)
        print(f"Report: {path}", file=sys.stderr)
        return ExitCode.MANDATORY_FILE_UPLOAD_FAILED
    if cluster_file_upload_failed:
        tprint("[WARN] some file uploads failed — export continues. "
               "Cluster libraries/init-scripts for those files will be missing; "
               "review the report and install them manually if needed.")
        report.errors.append("WARN file-upload-failed: see report.files for details")

    # ─── Phase 3: clusters + workflows ────────────────────────────
    tprint("Phase 3: creating clusters and workflows…")
    phase3_create_clusters_and_workflows(
        aidp=aidp, dbx=dbx, graph=graph,
        nb_target_paths=nb_target_paths, uri_to_aidp=uri_to_aidp,
        target_base=target_base, prefix=args.prefix,
        overwrite_workflow=args.overwrite,
        cluster_override_key=args.cluster_key,
        report=report,
        force_pause_schedule=not args.preserve_schedule_status,
    )

    # ─── Done ─────────────────────────────────────────────────────
    path = report.write(args.report_dir)
    print("")
    s = report.summary()
    print("=== SUMMARY ===")
    for k, v in s.items():
        print(f"  {k}: {v}")
    print(f"Report: {path}")
    # Non-zero exit if any job creation failed…
    if s["jobs_failed"] != 0:
        return ExitCode.JOB_CREATE_FAILED
    # …or if a (JAR) file upload soft-failed. Distinct code so CI can catch a
    # missing JAR from $? without parsing logs. (Mandatory non-JAR upload
    # failures already hard-raise in phase2_upload_files.)
    if cluster_file_upload_failed:
        return ExitCode.OPTIONAL_FILE_UPLOAD_FAILED
    # …or if Spark tuning conf was silently dropped — operator must acknowledge
    # before running the workload (see [WARN] lines above).
    if any(e.startswith(SPARK_TUNING_DROP_MARKER) for e in report.errors):
        return ExitCode.SPARK_TUNING_DROPPED
    return ExitCode.OK


if __name__ == "__main__":
    sys.exit(main())
