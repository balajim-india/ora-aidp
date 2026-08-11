"""BFS over notebook and job dependency graph.

Starting from a single DBX job_id, walks:
  - tasks[].notebook_task.notebook_path        → enqueue notebook
  - tasks[].libraries[]                        → enqueue library files
  - tasks[].new_cluster.init_scripts[]         → enqueue init scripts
  - job_clusters[].new_cluster.init_scripts[]  → same
  - tasks[].existing_cluster_id                → enqueue cluster fetch
  - inside each notebook source:
      %run <path>                              → enqueue notebook
      dbutils.notebook.run("path", ...)        → enqueue notebook
      oidlUtils.notebook.run("path", ...)      → enqueue notebook
      dbutils.jobs.runNow(job_id=N)            → enqueue child job (recurse)

All discovery results are recorded in a `Graph` dataclass. Actual downloads
happen later — this module only enumerates and reads notebook source bytes
(once each, cached).
"""

from __future__ import annotations

import ast
import os
import posixpath
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from .dbx_client import DbxClient, DbxExportError
from .sanitizer import rewrite_embedded_workspace_ref

MAX_DEPTH_DEFAULT = 10


@dataclass
class NotebookNode:
    dbx_path: str
    role: str  # "task" | "run_dep" — task is referenced by tasks[].notebook_task
    referenced_by: List[str] = field(default_factory=list)
    content: Optional[bytes] = None        # populated on first export
    export_error: Optional[str] = None     # if export failed
    error_detail: Optional[str] = None
    nb_dict: Optional[Dict[str, Any]] = None  # parsed (for fingerprint)
    # Git context — populated when this notebook is git-backed
    # (notebook_task.source == "GIT" in the DBX job spec, or inherited from
    # the parent notebook when discovered via %run). When set, fetch goes via
    # the GitHub proxy instead of workspace/export.
    git_owner: Optional[str] = None
    git_repo: Optional[str] = None
    git_branch: Optional[str] = None
    # After export: True if it's a real Databricks notebook (.ipynb on AIDP),
    # False if it's a plain Python/Scala utility module (preserve extension).
    is_notebook: bool = True
    final_extension: str = ".ipynb"
    # False only for candidates found by the loose all-string-literals scan.
    # Those candidates are useful for indirect notebook.run patterns, but a
    # failed export is not proof of a broken dependency because the scan is
    # deliberately heuristic (and may encounter ordinary workspace paths).
    strict_required: bool = True


@dataclass
class FileNode:
    dbx_source: str            # e.g. "dbfs:/FileStore/jars/foo.jar"
    kind: str                  # "jar" | "whl" | "init_script" | "requirements"
    referenced_by: List[str] = field(default_factory=list)
    content: Optional[bytes] = None
    fetch_error: Optional[str] = None
    error_detail: Optional[str] = None
    # Set True for init scripts whose only purpose was copying JARs to
    # /databricks/jars/. The JARs are installed via the AIDP libraries
    # API instead, and the script becomes a no-op — neither uploaded
    # nor attached to the cluster.
    skip_attach: bool = False


@dataclass
class JobNode:
    dbx_job_id: str
    depth: int                 # 0 for root job
    job_def: Optional[Dict[str, Any]] = None
    fetch_error: Optional[str] = None
    referenced_by: List[str] = field(default_factory=list)


@dataclass
class Graph:
    jobs: Dict[str, JobNode] = field(default_factory=dict)
    notebooks: Dict[str, NotebookNode] = field(default_factory=dict)
    files: Dict[str, FileNode] = field(default_factory=dict)
    external_refs: List[str] = field(default_factory=list)  # s3:// / http urls we don't fetch


# ─── Source-level extraction ────────────────────────────────────────


_RUN_RE = re.compile(r'(?m)^[ \t]*%run[ \t]+([^\n#]+)')

# Language-agnostic match for dbutils/oidlUtils.notebook.run("path", ...).
# Works on Scala/R/SQL notebooks where ast.parse would raise SyntaxError and
# skip the cell entirely. \s* spans newlines so multi-line calls are caught.
_NOTEBOOK_RUN_RE = re.compile(
    r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*(["\'])(.*?)\1'
)
# Detects a notebook.run( call to inspect its first argument — used to warn
# when the path is a runtime variable rather than a string literal.
_NOTEBOOK_RUN_CALL_RE = re.compile(
    r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*(.)'
)

# Loose path-literal discovery is valid only when the notebook actually uses
# a dynamic notebook.run target.  Without this gate, ordinary workspace data
# paths (for example a model-artifact directory) are exported as phantom
# notebook dependencies.
_DYNAMIC_NOTEBOOK_RUN_RE = re.compile(
    r'(?:dbutils|oidlUtils)\.notebook\.run\s*\(\s*(?!["\'])'
)

# Line-comment prefixes across the notebook languages we export:
# Python/R use '#', Scala/Java use '//', SQL uses '--'.
_COMMENT_PREFIXES = ("#", "//", "--")


def _active_source(src: str) -> str:
    """Drop blank lines and whole-line comments (Python/R '#', Scala '//',
    SQL '--') so commented-out %run / notebook.run calls aren't treated as
    real dependencies. Only strips lines that START with a comment marker —
    inline markers (e.g. 's3://...') are left untouched."""
    out = []
    for line in src.splitlines():
        stripped = line.lstrip()
        if not stripped:
            continue
        if stripped.startswith(_COMMENT_PREFIXES):
            continue
        out.append(line)
    return "\n".join(out)


def _strip_quotes(s: str) -> str:
    s = s.strip()
    if len(s) >= 2 and s[0] in ('"', "'") and s[-1] == s[0]:
        return s[1:-1]
    return s


def _resolve_run_target(raw: str, parent_dir: str) -> str:
    """Normalize a %run target to the canonical DBX REST path.

    Canonical form matches what DBX returns in task.notebook_task.notebook_path:
      /Users/foo@bar/notebook
      /Optimiser_Utils/Randomizer trigger
      /Repos/foo@bar/my_repo/notebook
    Strips any /Workspace/ prefix (DBX UI/FUSE convention) and any .ipynb
    extension. Resolves relative paths against parent_dir.

    parent_dir is the canonical DBX-form directory of the notebook being scanned.

    Divergence note (PR-34 review, 2026-07-27): a bare `Workspace/foo` input is
    canonicalized here to `/foo` (leading Workspace/ segment is stripped, then
    treated as absolute). This DISAGREES with job_migrate.py's `_fix_run`
    post-PR-34 (caller-relative) and with build_dag._normalize_ws_path
    (which prepends /Workspace/). The disagreement is intentional: this
    function produces the canonical export target that DBX REST would return;
    the other two functions are for different phases. If you change how bare
    `Workspace/` is interpreted anywhere, review all three sites together.
    """
    target = raw.strip()
    target = _strip_quotes(target)
    # Strip $vars (e.g. "$path/foo")
    target = re.sub(r"\$\w+", "", target).strip()
    if not target:
        return ""
    # Strip /Workspace/ prefix if the caller wrote it.
    if target.startswith("/Workspace/"):
        target = target[len("/Workspace"):]   # keep leading '/'
    elif target.startswith("Workspace/"):
        target = "/" + target[len("Workspace/"):]
    # Resolve relative paths against parent.
    if target.startswith("./"):
        target = posixpath.join(parent_dir, target[2:])
    elif not target.startswith("/"):
        target = posixpath.join(parent_dir, target)
    # Strip .ipynb extension if present — DBX REST canonical paths have none.
    if target.endswith(".ipynb"):
        target = target[: -len(".ipynb")]
    return posixpath.normpath(target)


def extract_run_targets(
    nb_dict: Dict[str, Any],
    notebook_dbx_path: str,
    log=None,
    inferred_out: Optional[Set[str]] = None,
) -> List[str]:
    """Find %run, dbutils.notebook.run, oidlUtils.notebook.run targets.

    Works across notebook languages: %run and notebook.run literals are pulled
    with regexes (language-agnostic), and an extra AST pass adds precision for
    Python cells. When `log` is provided, a notebook.run() whose path argument
    is a runtime variable (not a string literal) is warned about — such refs
    cannot be resolved statically and would otherwise be silently dropped.

    When ``inferred_out`` is supplied, it is populated with targets found only
    by the loose path-literal fallback. Direct ``%run`` and notebook.run
    references always take precedence if the same target is seen both ways.
    """
    parent_dir = posixpath.dirname(notebook_dbx_path)
    explicit_out: List[str] = []
    heuristic_out: List[str] = []

    # Pre-pass: constant propagation. Collect variable -> string-literal
    # assignments across ALL code cells so a path stored in a variable and then
    # passed to notebook.run() can be resolved statically. Handles the common
    # pattern where the path is chosen in an if/else and each branch assigns a
    # string literal, e.g.:
    #     if x: path = '/Workspace/.../A.ipynb'
    #     else: path = '/Workspace/.../B.ipynb'
    #     oidlUtils.notebook.run(path, 10000, {...})
    # We collect ALL literal values assigned to a name (both branches) and
    # enqueue every path-like candidate. Only path-like literals (containing
    # '/') are propagated so ordinary string vars aren't mistaken for paths.
    var_literals: Dict[str, List[str]] = {}

    # Notebook-level rather than cell-level: real dispatch tables and the
    # notebook.run(path_var, ...) call are frequently defined in separate
    # cells.  Commented calls do not enable the heuristic.
    has_dynamic_notebook_run = any(
        _DYNAMIC_NOTEBOOK_RUN_RE.search(
            _active_source("".join(cell.get("source", [])))
        )
        for cell in nb_dict.get("cells", [])
        if cell.get("cell_type") == "code"
    )
    for cell in nb_dict.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
        active = _active_source(src)
        try:
            tree = ast.parse(active)
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) \
                    and isinstance(node.value.value, str) and "/" in node.value.value:
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        var_literals.setdefault(tgt.id, []).append(node.value.value)

    for cell in nb_dict.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
        if not src.strip():
            continue
        active = _active_source(src)

        for m in _RUN_RE.finditer(active):
            t = _resolve_run_target(m.group(1), parent_dir)
            if t:
                explicit_out.append(t)

        # dbutils/oidlUtils.notebook.run("literal", ...) — language-agnostic
        # regex. Catches Scala/R/SQL cells where the AST pass below bails.
        for m in _NOTEBOOK_RUN_RE.finditer(active):
            t = _resolve_run_target(m.group(2), parent_dir)
            if t:
                explicit_out.append(t)

        # dbutils.notebook.run + oidlUtils.notebook.run — AST pass (Python).
        # Resolves: (a) hard-coded string-literal first args, and (b) a first
        # arg that is a variable name assigned string literal(s) elsewhere
        # (constant propagation). Warns only when the arg is genuinely
        # unresolvable (f-string, function call, computed path, etc.).
        try:
            tree = ast.parse(active)
        except SyntaxError:
            # Non-Python cell: can't AST. Warn on a non-literal first arg via
            # regex so a possibly-missed dep is still surfaced.
            if log is not None:
                for m in _NOTEBOOK_RUN_CALL_RE.finditer(active):
                    if m.group(1) not in ('"', "'"):
                        log(f"  [warn] {notebook_dbx_path}: notebook.run() with a "
                            f"non-literal path argument — cannot resolve statically; "
                            f"this dependency may be missed.")
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            f = node.func
            if not (isinstance(f, ast.Attribute) and f.attr == "run"):
                continue
            v = f.value
            if not (isinstance(v, ast.Attribute) and v.attr == "notebook"):
                continue
            base = v.value
            if not (isinstance(base, ast.Name) and base.id in ("dbutils", "oidlUtils")):
                continue
            if not node.args:
                continue
            arg0 = node.args[0]
            if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
                explicit_out.append(_resolve_run_target(arg0.value, parent_dir))
            elif isinstance(arg0, ast.Name) and arg0.id in var_literals:
                lits = var_literals[arg0.id]
                for lit in lits:
                    t = _resolve_run_target(lit, parent_dir)
                    if t:
                        explicit_out.append(t)
                if log is not None:
                    log(f"  [info] {notebook_dbx_path}: notebook.run({arg0.id}) — "
                        f"path is a variable; resolved via constant propagation to "
                        f"{len(lits)} literal path(s): {', '.join(lits)}")
            else:
                if log is not None:
                    log(f"  [warn] {notebook_dbx_path}: notebook.run() with a "
                        f"non-literal path argument — cannot resolve statically; "
                        f"this dependency may be missed.")

        # ─── BEGIN: loose path-literal scan (Sigmoid pattern) ─────────────
        # Introduced 2026-07-20 for Navi migration.
        #
        # The strict passes above resolve string literals ONLY when they appear
        # DIRECTLY as notebook.run(...) arg or as `var = "path"` (with var later
        # passed to notebook.run). But real jobs build work-lists like:
        #     _work_items = [(nm, "./NB1", "./NB2") for nm in models] + ...
        #     def _run_child(a, rand, norm):
        #         path = rand if condition else norm
        #         dbutils.notebook.run(path, 0, {...})
        # The path is 3+ levels of indirection from the literal — full trace
        # requires control-flow analysis we don't have.
        #
        # Fallback: walk ALL string Constants in this cell's AST and pick
        # up those with a notebook-path shape (starts with ./, ../,
        # /Workspace/, /Users/, /Repos/, /GIT/). Downstream (dbx_export)
        # already SKIPs 404s gracefully (see __main__.py "[SKIP] export failed"),
        # so over-matched candidates are non-fatal.
        #
        # Filter tightly to reduce noise:
        #   - starts with a path prefix
        #   - not a URL (contains "://")
        #   - not a known non-notebook file extension
        #   - not trailing "/" (directory)
        #   - length > 3 (skip incidental short strings)
        #
        # To disable: comment out this block (search matching END marker).
        for _node in ast.walk(tree) if has_dynamic_notebook_run else ():
            if not (isinstance(_node, ast.Constant) and isinstance(_node.value, str)):
                continue
            _v = _node.value.strip()
            if len(_v) <= 3:
                continue
            if not _v.startswith(("./", "../", "/Workspace/", "/Users/",
                                  "/Repos/", "/GIT/")):
                continue
            if "://" in _v or _v.endswith("/"):
                continue
            _vlower = _v.lower()
            if any(_vlower.endswith(ext) for ext in (
                    ".py", ".jar", ".whl", ".csv", ".json", ".pkl",
                    ".parquet", ".txt", ".yaml", ".yml", ".sh", ".sql",
                    ".zip", ".tar.gz", ".html", ".md", ".xml",
                    ".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp",
                    ".bmp", ".tif", ".tiff", ".pdf")):
                continue
            # A user's workspace root is a directory, not a notebook. These
            # commonly appear as configuration constants (for example in a
            # shared BasicImports notebook) and must not become dependencies.
            _canonical = _v[len("/Workspace"):] if _v.startswith("/Workspace/") else _v
            if re.fullmatch(r"/Users/[^/]+", _canonical):
                continue
            _t = _resolve_run_target(_v, parent_dir)
            if _t:
                heuristic_out.append(_t)
                if log is not None:
                    log(f"  [info] {notebook_dbx_path}: loose-scan discovered "
                        f"path-like literal '{_v}' → {_t} "
                        f"(inferred notebook.run target; will be verified at export time)")
        # ─── END: loose path-literal scan ─────────────────────────────────

    # Dedup, preserve order.
    seen = set()
    uniq = []
    for t in explicit_out + heuristic_out:
        if t and t not in seen:
            seen.add(t)
            uniq.append(t)
    if inferred_out is not None:
        inferred_out.update(set(heuristic_out) - set(explicit_out))
    return uniq


_JOB_ID_KW_RE = re.compile(r"\bjob_id\s*=\s*(['\"]?)(\d+)\1")


def extract_child_jobs(nb_dict: Dict[str, Any]) -> List[str]:
    """Find dbutils.jobs.runNow(job_id=...) and similar referenced job IDs.

    AST first for `dbutils.jobs.runNow(job_id=N)`. Regex fallback over `job_id=`
    patterns and run-now URLs catches less-structured cases.
    """
    out: List[str] = []
    for cell in nb_dict.get("cells", []):
        if cell.get("cell_type") != "code":
            continue
        src = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
        if not src.strip():
            continue
        active = _active_source(src)

        # AST: dbutils.jobs.runNow(job_id=N) or runNow(N)
        try:
            tree = ast.parse(active)
        except SyntaxError:
            tree = None
        if tree is not None:
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                f = node.func
                if not (isinstance(f, ast.Attribute) and f.attr in ("runNow", "run_now")):
                    continue
                # Look for job_id kwarg or first positional int
                for kw in node.keywords:
                    if kw.arg in ("job_id", "jobId") and isinstance(kw.value, ast.Constant):
                        out.append(str(kw.value.value))
                if node.args and isinstance(node.args[0], ast.Constant):
                    v = node.args[0].value
                    if isinstance(v, (int, str)) and str(v).isdigit():
                        out.append(str(v))

        # Regex: bare job_id=NNNN anywhere in code
        for m in _JOB_ID_KW_RE.finditer(active):
            out.append(m.group(2))

    seen = set()
    uniq = []
    for j in out:
        if j not in seen:
            seen.add(j)
            uniq.append(j)
    return uniq


def extract_job_task_refs(job_def: Dict[str, Any]) -> List[str]:
    """Find child job_ids referenced as JOB_TASK in the workflow itself."""
    settings = job_def.get("settings") or job_def
    out = []
    for t in settings.get("tasks", []):
        rj = t.get("run_job_task") or t.get("runJobTask")
        if rj and rj.get("job_id"):
            out.append(str(rj["job_id"]))
    seen = set()
    return [x for x in out if not (x in seen or seen.add(x))]


# ─── Library/init-script extraction ──────────────────────────────────


def _classify_library_entry(lib: Dict[str, Any]):
    """Return (kind, source_uri) or (None, None) for ignored entry (pypi/maven).

    kind ∈ {"jar","whl","egg","requirements","cran"}.
    """
    if "jar" in lib:
        return "jar", lib["jar"]
    if "whl" in lib:
        return "whl", lib["whl"]
    if "egg" in lib:
        return "whl", lib["egg"]  # treat egg like whl bucket
    if "requirements" in lib:
        return "requirements", lib["requirements"]
    if "pypi" in lib or "maven" in lib or "cran" in lib:
        return None, None  # remote — record only, no download
    return None, None


def extract_cluster_artifacts(cluster_spec: Dict[str, Any]) -> List[Dict[str, str]]:
    """Pull init-script URIs out of a new_cluster spec."""
    out = []
    for item in cluster_spec.get("init_scripts", []) or []:
        for k in ("workspace", "dbfs", "s3", "abfss", "gcs", "file"):
            ref = item.get(k)
            if ref and isinstance(ref, dict) and ref.get("destination"):
                out.append({"kind": "init_script", "uri": ref["destination"]})
    return out


# ─── BFS driver ──────────────────────────────────────────────────────


class DependencyResolver:
    def __init__(self, dbx: DbxClient, max_depth: int = MAX_DEPTH_DEFAULT, log=print):
        self.dbx = dbx
        self.max_depth = max_depth
        self.log = log

    def resolve(self, root_job_id: str) -> Graph:
        g = Graph()
        # Job BFS
        queue: List[tuple] = [(root_job_id, 0, "<root>")]
        while queue:
            job_id, depth, ref = queue.pop(0)
            if job_id in g.jobs:
                g.jobs[job_id].referenced_by.append(ref)
                continue
            if depth > self.max_depth:
                self.log(f"  [max-depth] skipping job {job_id} (depth {depth})")
                continue
            node = JobNode(dbx_job_id=job_id, depth=depth, referenced_by=[ref])
            g.jobs[job_id] = node
            try:
                node.job_def = self.dbx.get_job(job_id)
            except DbxExportError as e:
                node.fetch_error = f"{e.reason}: {e.detail}"
                self.log(f"  [job-fetch-fail] {job_id}: {node.fetch_error}")
                continue

            # Enqueue notebook tasks + JOB_TASK refs + libraries + init scripts
            settings = node.job_def.get("settings") or node.job_def
            # Job-level git_source — applies to every task whose source == "GIT"
            git_source = settings.get("git_source") or {}
            git_owner, git_repo = self.dbx.parse_github_owner_repo(git_source.get("git_url", ""))
            git_branch = (git_source.get("git_branch") or "main").strip()
            for t in settings.get("tasks", []):
                task_key = t.get("task_key", "<?>")
                ref_tag = f"job:{job_id}/task:{task_key}"
                nb_task = t.get("notebook_task")
                if nb_task and nb_task.get("notebook_path"):
                    p = nb_task["notebook_path"].strip()
                    # If the task declares source=GIT and the job has a valid
                    # github git_source, fetch this notebook via the GitHub
                    # proxy. Otherwise it's a workspace export (the default).
                    is_git = nb_task.get("source") == "GIT" and git_owner and git_repo
                    self._enqueue_notebook(
                        g, p, role="task", ref=ref_tag,
                        git_owner=git_owner if is_git else None,
                        git_repo=git_repo if is_git else None,
                        git_branch=git_branch if is_git else None,
                    )

                # Libraries
                for lib in t.get("libraries", []) or []:
                    kind, uri = _classify_library_entry(lib)
                    if kind and uri:
                        self._enqueue_file(g, uri, kind, ref_tag)

                # task-level new_cluster
                nc = t.get("new_cluster")
                if nc:
                    for item in extract_cluster_artifacts(nc):
                        self._enqueue_file(g, item["uri"], item["kind"], ref_tag)

            # job_clusters[].new_cluster
            for jc in settings.get("job_clusters", []) or []:
                nc = jc.get("new_cluster")
                if nc:
                    ref_tag = f"job:{job_id}/job_cluster:{jc.get('job_cluster_key','?')}"
                    for item in extract_cluster_artifacts(nc):
                        self._enqueue_file(g, item["uri"], item["kind"], ref_tag)

            # Child jobs via JOB_TASK
            for child_id in extract_job_task_refs(node.job_def):
                queue.append((child_id, depth + 1, f"job:{job_id}"))

        # Notebook BFS — process queued notebooks, scanning each for sub-refs
        nb_queue = list(g.notebooks.keys())
        while nb_queue:
            p = nb_queue.pop(0)
            node = g.notebooks[p]
            if node.export_error is not None or node.nb_dict is not None:
                continue  # already processed (or already failed)
            try:
                if node.git_owner and node.git_repo:
                    repo_path = p.lstrip("/")
                    exp = self.dbx.export_notebook_from_git(
                        repo_path, node.git_owner, node.git_repo, node.git_branch,
                    )
                else:
                    exp = self.dbx.export_notebook(p)
                node.content = exp.content
                node.is_notebook = exp.is_notebook
                node.final_extension = exp.extension
                # Parse only if it's actually a notebook — utility files
                # (plain .py / .scala) aren't JSON and don't have cells.
                if exp.is_notebook:
                    from .validator import parse_notebook_bytes
                    node.nb_dict = parse_notebook_bytes(exp.content)
                else:
                    self.log(f"  [utility] {p}: plain {exp.extension} module — will export as-is")
            except DbxExportError as e:
                node.export_error = e.reason
                node.error_detail = e.detail
                self.log(f"  [nb-export-fail] {p}: {e.reason}")
                continue
            except ValueError as e:
                node.export_error = "malformed_notebook"
                node.error_detail = str(e)
                self.log(f"  [nb-malformed] {p}: {e}")
                continue

            # Plain utility — skip %run / child-job extraction (Python imports
            # don't carry those, and parsing a non-ipynb as JSON would fail).
            if not node.is_notebook:
                continue

            # ── Fix 7i (2026-07-25): discover sibling .py modules ────────
            # A notebook can reference a Python module that lives NEXT TO IT
            # on disk (star-import: `from HelperFunctions.constants import *`
            # or a fully-qualified `import` where the top segment is a
            # workspace-folder name). Those .py files are NOT reachable via
            # %run scanning — %run is for other NOTEBOOKS, not Python modules.
            # Without this discovery step, dbx_export silently drops them,
            # and at migration time the star-import fails on the AIDP cluster
            # (module not on sys.path) — producing NameErrors on any symbol
            # the module was supposed to provide. Root cause of the Navi
            # AutoFL APP_SOURCE_NAME cascade 2026-07-25.
            #
            # Strategy: for each notebook, list its parent DBX folder and
            # enqueue any FILE-type .py sibling as a new "py_sibling" node.
            # It gets exported through the same utility path as
            # workspace-referenced .py files (is_notebook=False), uploaded
            # to AIDP as-is by phase2_upload_notebooks, and lands next to
            # the notebook on AIDP so Python's implicit-import (workspace
            # folder on sys.path) finds it.
            new_siblings = self._discover_sibling_py_modules(g, node, p)
            for _sp in new_siblings:
                nb_queue.append(_sp)

            inferred_targets: Set[str] = set()
            run_targets = extract_run_targets(
                node.nb_dict, p, log=self.log, inferred_out=inferred_targets,
            )
            for target in run_targets:
                # %run children of a git-backed notebook are typically also
                # in the same repo — inherit the parent's git context. BUT
                # if the target is an absolute Databricks workspace path
                # (/Users/, /Repos/, /Shared/, /dbfs/, /mnt/), it's a
                # workspace reference — fetch it via workspace/export, NOT
                # via the GitHub proxy. Otherwise it'd be looked up in the
                # repo and 404, then surface as `git_path_unresolved`.
                # A relative %run in a git-backed notebook can get joined onto
                # the parent's repo dir, producing an EMBEDDED workspace path
                # like "Repo Dir/HelperFunctions/Users/x@y.com/nb". That isn't
                # in the repo (404 on GitHub) — it's a workspace reference. If
                # we find such a segment, rewrite the target to the absolute
                # workspace path and fetch via workspace/export.
                #
                # Normalize before classifying the target as absolute. A
                # malformed path can already start with /Users/ and contain a
                # second /Users/ root, for example:
                #   /Users/parent/Users/actual/notebook
                # Classifying first caused the embedded-root correction to be
                # skipped and the exporter to request the invalid combined
                # path.
                rewritten = rewrite_embedded_workspace_ref(target)
                if rewritten != target:
                    self.log(
                        f"  [rewrite] %run target had embedded "
                        f"workspace path: {target} → {rewritten}"
                    )
                    target = rewritten
                is_workspace_ref = target.startswith(
                    ("/Users/", "/Repos/", "/Shared/", "/dbfs/", "/mnt/")
                )
                if is_workspace_ref:
                    child_git_owner = None
                    child_git_repo = None
                    child_git_branch = None
                else:
                    child_git_owner = node.git_owner
                    child_git_repo = node.git_repo
                    child_git_branch = node.git_branch
                if target not in g.notebooks:
                    self._enqueue_notebook(
                        g, target, role="run_dep", ref=p,
                        git_owner=child_git_owner,
                        git_repo=child_git_repo,
                        git_branch=child_git_branch,
                        strict_required=target not in inferred_targets,
                    )
                    nb_queue.append(target)
                else:
                    g.notebooks[target].referenced_by.append(p)

            for child_job in extract_child_jobs(node.nb_dict):
                if child_job not in g.jobs:
                    # Found from notebook source — depth based on the nearest job-ancestor.
                    self.log(f"  [discover] notebook {p} references job_id={child_job}")
                    before = set(g.notebooks.keys())
                    self._enqueue_child_job(g, child_job, ref_notebook=p)
                    # Make sure any newly-discovered notebooks get exported by
                    # the BFS — _enqueue_child_job adds them to g.notebooks
                    # but doesn't touch this loop's nb_queue.
                    for new_path in g.notebooks.keys() - before:
                        nb_queue.append(new_path)

        return g

    # ─── Enqueue helpers ─────────────────────────────────────────────

    def _discover_sibling_py_modules(
        self, g: Graph, notebook_node: NotebookNode, dbx_path: str,
    ) -> List[str]:
        """List the notebook's parent folder and enqueue any .py sibling files.

        Returns the list of newly-enqueued sibling paths so the caller can
        push them onto the BFS queue. Existing entries (already in
        g.notebooks) get a `referenced_by` update but aren't re-queued.

        Sibling files are enqueued as NotebookNode with role="py_sibling"
        so the BFS export step handles them via the existing utility path
        (export_notebook returns is_notebook=False for a plain .py; the
        upload step in phase2_upload_notebooks routes to aidp.upload_file
        preserving the .py extension).

        Failures listing the folder are non-fatal: a missing folder or a
        network hiccup just yields an empty list, and the notebook itself
        exports normally. Log so the operator can spot a pattern.

        Path resolution:
          - Git-backed nodes: parent folder in the GitHub repo. Use
            `list_github_dir` (already cached). Sibling DBX paths are
            constructed by replacing the notebook's basename with the .py
            filename — inheriting the notebook's parent path and git owner/
            repo/branch context.
          - Workspace-only nodes: parent folder in the workspace API. Use
            the new `list_workspace_folder` on DbxClient. Sibling DBX paths
            come directly from the API response.
        """
        if "/" not in dbx_path:
            return []
        parent_path = dbx_path.rsplit("/", 1)[0]
        # Root-level notebooks would list the whole workspace root — skip.
        # `""` from workspace-root split; `"/"` from a single-slash prefix.
        if not parent_path or parent_path == "/":
            return []

        # Cache scan-per-parent — some notebook folders host many notebooks,
        # and each would re-list the same folder without this guard.
        if not hasattr(self, "_sibling_parent_scanned"):
            self._sibling_parent_scanned = set()
        # Cache key includes git context so a git-backed and workspace-backed
        # notebook that happen to share a parent path (edge case) both scan.
        cache_key = (
            parent_path,
            notebook_node.git_owner,
            notebook_node.git_repo,
            notebook_node.git_branch,
        )
        if cache_key in self._sibling_parent_scanned:
            return []
        self._sibling_parent_scanned.add(cache_key)

        py_sibling_paths: List[str] = []

        if notebook_node.git_owner and notebook_node.git_repo:
            # Git listing — `list_github_dir` returns {stem: filename}. Take
            # every filename whose full form ends in .py.
            try:
                entries = self.dbx.list_github_dir(
                    notebook_node.git_owner, notebook_node.git_repo,
                    parent_path, notebook_node.git_branch or "main",
                )
            except DbxExportError as e:
                self.log(f"  [sibling-scan] git list failed for {parent_path}: {e}")
                return []
            for stem, filename in entries.items():
                if filename.endswith(".py"):
                    # Sibling DBX path = parent + / + stem (no extension —
                    # matches how DBX addresses notebooks; export step will
                    # add the .py bytes verbatim).
                    py_sibling_paths.append(f"{parent_path}/{stem}")
        else:
            # Workspace listing — API returns {path, object_type} pairs.
            try:
                entries = self.dbx.list_workspace_folder(parent_path)
            except DbxExportError as e:
                self.log(f"  [sibling-scan] workspace list failed for {parent_path}: {e}")
                return []
            except Exception as e:
                # Defensive: any other client-side error (network, etc.) shouldn't
                # abort the whole export. Log and skip discovery for this folder.
                self.log(f"  [sibling-scan] workspace list error for {parent_path}: {e}")
                return []
            for entry in entries:
                obj_type = entry.get("object_type", "")
                sibling_path = entry.get("path", "")
                # DBX FILE type with a .py extension is a Python source
                # module. NOTEBOOK type on a .py path (rare) is a converted
                # SOURCE-format notebook and gets handled via the %run graph
                # already, so skip it here to avoid duplicates.
                if obj_type == "FILE" and sibling_path.endswith(".py"):
                    py_sibling_paths.append(sibling_path)

        newly_enqueued: List[str] = []
        for sp in py_sibling_paths:
            if sp in g.notebooks:
                # Already known (referenced elsewhere). Just annotate the
                # ref so audit trails show the sibling relationship.
                g.notebooks[sp].referenced_by.append(f"sibling-of:{dbx_path}")
                continue
            node = NotebookNode(
                dbx_path=sp,
                role="py_sibling",
                referenced_by=[f"sibling-of:{dbx_path}"],
                git_owner=notebook_node.git_owner,
                git_repo=notebook_node.git_repo,
                git_branch=notebook_node.git_branch,
                # is_notebook defaults to True but will be overwritten by
                # export step to False for plain .py — that's fine.
            )
            g.notebooks[sp] = node
            newly_enqueued.append(sp)
            self.log(f"  [sibling] {sp} (sibling of {dbx_path.rsplit('/', 1)[-1]})")

        return newly_enqueued

    def _enqueue_notebook(
        self,
        g: Graph,
        dbx_path: str,
        role: str,
        ref: str,
        git_owner: Optional[str] = None,
        git_repo: Optional[str] = None,
        git_branch: Optional[str] = None,
        strict_required: bool = True,
    ):
        if dbx_path in g.notebooks:
            existing = g.notebooks[dbx_path]
            existing.referenced_by.append(ref)
            if role == "task" and existing.role != "task":
                existing.role = "task"
            # A direct reference discovered after a heuristic reference
            # upgrades the node to a required dependency.
            if strict_required:
                existing.strict_required = True
            # Inherit git info if we now have it and didn't before.
            if git_owner and not existing.git_owner:
                existing.git_owner = git_owner
                existing.git_repo = git_repo
                existing.git_branch = git_branch
            return
        g.notebooks[dbx_path] = NotebookNode(
            dbx_path=dbx_path, role=role, referenced_by=[ref],
            git_owner=git_owner, git_repo=git_repo, git_branch=git_branch,
            strict_required=strict_required,
        )

    def _enqueue_file(self, g: Graph, uri: str, kind: str, ref: str):
        if uri.startswith(("s3://", "http://", "https://")):
            g.external_refs.append(f"{kind}:{uri} (ref {ref})")
            return
        if uri in g.files:
            g.files[uri].referenced_by.append(ref)
            return
        g.files[uri] = FileNode(dbx_source=uri, kind=kind, referenced_by=[ref])

    def _enqueue_child_job(self, g: Graph, child_id: str, ref_notebook: str):
        if child_id in g.jobs:
            g.jobs[child_id].referenced_by.append(ref_notebook)
            return
        # Recurse into child by adding to outer queue would be nicer, but resolve()
        # already finished its job BFS. Fetch + analyze inline.
        depth = 1
        node = JobNode(dbx_job_id=child_id, depth=depth, referenced_by=[ref_notebook])
        g.jobs[child_id] = node
        try:
            node.job_def = self.dbx.get_job(child_id)
        except DbxExportError as e:
            node.fetch_error = f"{e.reason}: {e.detail}"
            return
        # Walk this job's notebooks/libs/init too — but DO NOT recurse further into
        # jobs-from-notebook for this child (would invert BFS into DFS).
        settings = node.job_def.get("settings") or node.job_def
        git_source = settings.get("git_source") or {}
        git_owner, git_repo = self.dbx.parse_github_owner_repo(git_source.get("git_url", ""))
        git_branch = (git_source.get("git_branch") or "main").strip()
        for t in settings.get("tasks", []):
            task_key = t.get("task_key", "<?>")
            ref_tag = f"job:{child_id}/task:{task_key}"
            nb_task = t.get("notebook_task")
            if nb_task and nb_task.get("notebook_path"):
                p = nb_task["notebook_path"].strip()
                is_git = nb_task.get("source") == "GIT" and git_owner and git_repo
                self._enqueue_notebook(
                    g, p, role="task", ref=ref_tag,
                    git_owner=git_owner if is_git else None,
                    git_repo=git_repo if is_git else None,
                    git_branch=git_branch if is_git else None,
                )
            for lib in t.get("libraries", []) or []:
                kind, uri = _classify_library_entry(lib)
                if kind and uri:
                    self._enqueue_file(g, uri, kind, ref_tag)
