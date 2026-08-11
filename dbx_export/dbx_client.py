"""Databricks REST client — GET-only.

By design, only fetch endpoints are wired in. This client cannot trigger a
run, modify a notebook, change a job, or delete anything on the Databricks
side. The exporter reads from DBX and writes to AIDP — never the
reverse.

Endpoints used:
  GET /api/2.2/jobs/get?job_id=...        — job definition
  GET /api/2.0/workspace/export           — notebook export (JUPYTER format)
  GET /api/2.0/workspace-files/<path>     — large workspace file streaming
  GET /api/2.0/workspace/list             — directory listing (rarely)
  GET /api/2.0/dbfs/read                  — chunked file read
  GET /api/2.0/dbfs/get-status            — DBFS file metadata (size)
  GET /api/2.1/clusters/get?cluster_id=…  — existing cluster definition
  GET /api/2.0/libraries/cluster-status   — libraries installed on cluster
"""

from __future__ import annotations

import base64
import os
import re
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import requests
from requests.auth import HTTPBasicAuth


DBX_EXPORT_FORMAT = "JUPYTER"
DBFS_CHUNK = 1024 * 1024  # 1 MB — DBFS read API hard limit per call
MAX_EXPORT_RETRIES = 8
EXPORT_BACKOFF_SEC = 6


def _export_api_path(p: str) -> str:
    """Convert a DBX path to the form workspace/export expects.

    Modern DBX (>=13.x) returns notebook paths from /api/2.x/jobs/get like:
        /Workspace/Users/foo@bar/notebook.ipynb

    But /api/2.0/workspace/export rejects that form with 404. It requires the
    canonical REST form:
        /Users/foo@bar/notebook

    This translator is applied ONLY at the export-API boundary. Everywhere
    else in the package, paths are kept verbatim as DBX returned them.
    Idempotent on already-canonical paths.
    """
    if p.startswith("/Workspace/"):
        p = p[len("/Workspace"):]   # keep leading '/'
    elif p.startswith("Workspace/"):
        p = "/" + p[len("Workspace/"):]
    if p.endswith(".ipynb"):
        p = p[: -len(".ipynb")]
    return p


class DbxExportError(RuntimeError):
    """Raised when a notebook/file cannot be fetched from DBX. Carries reason."""

    def __init__(self, reason: str, detail: str = "", status: int = 0):
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail
        self.status = status


@dataclass
class ExportedFile:
    """Result of exporting a notebook-or-utility from DBX or GitHub.

    is_notebook=True  → content is .ipynb bytes (extension=".ipynb"), should be
                        uploaded via Jupyter contents API as a notebook.
    is_notebook=False → content is the original utility file bytes (.py, .scala),
                        should be uploaded as a plain file preserving extension.
    """
    content: bytes
    is_notebook: bool
    extension: str  # ".ipynb" | ".py" | ".scala" | ...


@dataclass
class DbxConfig:
    """Where + how to talk to Databricks.

    Either (host + token) OR (proxy + basic_auth) must be set. The proxy form
    matches the reference notebook's pilot-job-migration proxy used from the
    AIDP cluster; the host+token form is for direct local access.
    """

    host: Optional[str] = None  # e.g. https://dbc-12345.cloud.databricks.com
    token: Optional[str] = None
    proxy: Optional[str] = None  # e.g. host:port (uses HTTPBasicAuth pilotjobs/pilotjobs)
    proxy_basic_user: str = "pilotjobs"
    proxy_basic_pass: str = "pilotjobs"

    def base_url(self, api_version: str = "2.1") -> str:
        if self.host:
            return f"{self.host.rstrip('/')}/api/{api_version}"
        if self.proxy:
            return f"http://{self.proxy}/databricks/api/{api_version}"
        raise ValueError("DbxConfig requires either host+token or proxy")

    def github_proxy_base(self) -> Optional[str]:
        """Base URL for the GitHub proxy (only available in proxy mode).

        Used to fetch git-backed Databricks job notebooks via the pilot-job
        migration proxy's GitHub passthrough."""
        if self.proxy:
            return f"http://{self.proxy}/github"
        return None

    def http_kwargs(self) -> Dict[str, Any]:
        if self.host:
            return {"headers": {"Authorization": f"Bearer {self.token}"}}
        return {"auth": HTTPBasicAuth(self.proxy_basic_user, self.proxy_basic_pass)}


class DbxClient:
    """Minimal Databricks REST client (GET only)."""

    def __init__(self, config: DbxConfig):
        self.config = config

    # ─── Probe ────────────────────────────────────────────────────────

    def probe(self) -> Tuple[bool, int, str]:
        """Read-only connectivity check.

        Hits /api/2.2/jobs/list?limit=1 — a small, side-effect-free request
        that exercises the full auth path. Returns (ok, http_status, detail).
        """
        url = f"{self.config.base_url('2.2')}/jobs/list"
        try:
            r = requests.get(
                url, params={"limit": 1}, timeout=15, **self.config.http_kwargs()
            )
        except requests.exceptions.RequestException as e:
            return False, 0, f"network error: {e.__class__.__name__}: {e}"
        if r.status_code == 200:
            try:
                count = len(r.json().get("jobs", []))
                return True, 200, f"OK — jobs/list returned {count} item(s)"
            except ValueError:
                return True, 200, "OK — got 200 but non-JSON body (unexpected; still passes)"
        return False, r.status_code, (r.text or "")[:400]

    # ─── Jobs ─────────────────────────────────────────────────────────

    def get_job(self, job_id: str) -> Dict[str, Any]:
        url = f"{self.config.base_url('2.2')}/jobs/get"
        r = requests.get(url, params={"job_id": job_id}, **self.config.http_kwargs())
        if r.status_code != 200:
            raise DbxExportError("get_job_failed", f"HTTP {r.status_code}: {r.text[:300]}", r.status_code)
        return r.json()

    # ─── Clusters ─────────────────────────────────────────────────────

    def get_cluster(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        url = f"{self.config.base_url('2.1')}/clusters/get"
        r = requests.get(url, params={"cluster_id": cluster_id}, **self.config.http_kwargs())
        if r.status_code == 404:
            return None
        if r.status_code != 200:
            raise DbxExportError("get_cluster_failed", f"HTTP {r.status_code}: {r.text[:300]}", r.status_code)
        return r.json()

    def get_cluster_libraries(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        url = f"{self.config.base_url('2.0')}/libraries/cluster-status"
        r = requests.get(url, params={"cluster_id": cluster_id}, **self.config.http_kwargs())
        if r.status_code == 404:
            return None
        if r.status_code != 200:
            # Non-fatal — libraries are an enrichment — but don't go silent:
            # a 401/403/429/500 here makes "libraries omitted" a debugging mystery.
            print(f"[dbx_export] WARN: get_cluster_libraries({cluster_id}) "
                  f"HTTP {r.status_code}: {r.text[:200]} — libraries will be omitted")
            return None
        return r.json()

    # ─── Workspace notebook export ────────────────────────────────────

    def _workspace_export_raw(self, api_path: str, fmt: str) -> bytes:
        """Single workspace/export round-trip. Returns raw bytes (after base64
        decode). Raises DbxExportError on non-2xx (same retry/back-off rules
        as export_notebook)."""
        url = f"{self.config.base_url('2.0')}/workspace/export"
        params = {"path": api_path, "format": fmt}
        last_status, last_text = 0, ""
        for attempt in range(1, MAX_EXPORT_RETRIES + 1):
            r = requests.get(url, params=params, **self.config.http_kwargs())
            last_status, last_text = r.status_code, (r.text[:300] if r.text else "")
            if r.status_code == 200:
                content = r.json().get("content", "")
                if not content:
                    raise DbxExportError("empty_export", f"empty content for {api_path}", 200)
                return base64.b64decode(content)
            if r.status_code == 400:
                if "TOO_LARGE" in last_text.upper() or "PAYLOAD" in last_text.upper():
                    raise DbxExportError("payload_too_large", last_text, 400)
                if "UNSUPPORTED" in last_text.upper() or "FORMAT" in last_text.upper():
                    raise DbxExportError("unsupported_export_format", last_text, 400)
                raise DbxExportError("bad_request", last_text, 400)
            if r.status_code == 404:
                raise DbxExportError("not_found", last_text, 404)
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(EXPORT_BACKOFF_SEC * attempt)
                continue
            raise DbxExportError("export_failed", f"HTTP {r.status_code}: {last_text}", r.status_code)
        raise DbxExportError("max_retries_exceeded",
                             f"workspace/export retried {MAX_EXPORT_RETRIES} times, "
                             f"last HTTP {last_status}: {last_text}", last_status)

    def export_notebook(self, dbx_path: str) -> ExportedFile:
        """Export a workspace path. Returns ExportedFile.

        Detection rules:
          1. Try `format=JUPYTER` — DBX server-side converts SOURCE-stored
             notebooks for us and gives us the .ipynb directly. We trust
             that output (we're an exporter, not an executor; DBX owns its
             own SOURCE→JUPYTER conversion). If JUPYTER fails with bad-
             format/unsupported, the target isn't a notebook → step 2.
          2. Try `format=SOURCE`. If the bytes carry a Databricks notebook
             header, it's a notebook stored as .py (convert ourselves —
             validation still applies HERE because we did the conversion).
             Otherwise it's a plain utility — return the bytes as-is,
             preserving the .py / .scala extension.

        Post-upload fingerprint validation in Phase 2 still catches upload
        corruption regardless of source.
        """
        api_path = _export_api_path(dbx_path)

        # Step 1: try JUPYTER. Trust DBX's server-side conversion.
        try:
            ipynb_bytes = self._workspace_export_raw(api_path, DBX_EXPORT_FORMAT)
            if self._is_unsplit_notebook(ipynb_bytes):
                raise DbxExportError(
                    "unsplit_source_export",
                    f"{api_path}: exported notebook is a single cell still containing "
                    f"'COMMAND ----------' separators — SOURCE was not split into cells",
                    0,
                )
            return ExportedFile(content=ipynb_bytes, is_notebook=True, extension=".ipynb")
        except DbxExportError as e:
            # Empty Python package initializers are valid utility files.
            # Databricks returns an empty payload for both export formats, so
            # preserve the object directly instead of treating it as failure.
            if e.reason == "empty_export" and api_path.lower().endswith("/__init__.py"):
                return ExportedFile(content=b"", is_notebook=False, extension=".py")
            # Bad format / unsupported → not a notebook, fall through to SOURCE.
            # Also fall through on an unsplit JUPYTER result: the SOURCE path
            # below (with content-based language detection) can split it
            # correctly; if it still comes out unsplit there, that raise
            # propagates as a real failure.
            if e.reason not in ("bad_request", "unsupported_export_format", "unsplit_source_export"):
                raise

        # Step 2: try SOURCE; treat as utility unless Databricks header is present.
        try:
            source_bytes = self._workspace_export_raw(api_path, "SOURCE")
        except DbxExportError as e:
            # Plain empty package initializers first reject JUPYTER as an
            # unsupported format and then return an empty SOURCE payload.
            if e.reason == "empty_export" and api_path.lower().endswith("/__init__.py"):
                return ExportedFile(content=b"", is_notebook=False, extension=".py")
            raise
        if self._is_dbx_notebook_source(source_bytes):
            # Notebook stored as .py/.scala — we do the conversion, so validate it.
            # Determine language from the SOURCE header, NOT the path: a workspace
            # notebook path has no extension, so api_path.endswith(".scala") was
            # always False and Scala notebooks were parsed with the Python cell
            # separator ('# COMMAND' vs the actual '// COMMAND') → everything
            # collapsed into ONE cell. The header tells us the language:
            #   "// Databricks notebook source"  -> scala (// COMMAND / // MAGIC)
            #   "-- Databricks notebook source"  -> sql
            #   "#  Databricks notebook source"  -> python / R
            _head = source_bytes[:256].decode("utf-8", errors="replace").lstrip()
            if _head.startswith("//"):
                lang = "scala"
            elif _head.startswith("--"):
                lang = "sql"
            elif api_path.lower().endswith(".scala"):
                lang = "scala"
            else:
                lang = "python"
            converted = self._dbx_source_to_ipynb(source_bytes, language=lang)
            ok, msg = self._validate_conversion(source_bytes, converted, language=lang)
            if not ok:
                raise DbxExportError("conversion_validation_failed", msg, 0)
            if self._is_unsplit_notebook(converted):
                raise DbxExportError(
                    "unsplit_source_export",
                    f"{api_path}: SOURCE→ipynb conversion (lang={lang}) produced a single "
                    f"cell still containing 'COMMAND ----------' separators",
                    0,
                )
            return ExportedFile(content=converted, is_notebook=True, extension=".ipynb")
        # Plain utility — preserve as-is.
        ext = ".scala" if api_path.lower().endswith(".scala") else ".py"
        return ExportedFile(content=source_bytes, is_notebook=False, extension=ext)

    # ─── Git-backed notebooks (via GitHub proxy) ──────────────────────
    #
    # Databricks notebooks stored in GitHub live as `.py` files in the
    # Databricks SOURCE format (cells separated by `# COMMAND ----------`,
    # markdown cells start with `# MAGIC %md`). AIDP only supports `.ipynb`,
    # so we convert SOURCE -> Jupyter after fetching.

    @staticmethod
    def _is_dbx_notebook_source(content: bytes) -> bool:
        """Detect whether `.py` / `.scala` bytes are a Databricks notebook
        SOURCE (cells separated by `# COMMAND ----------`, MAGIC lines) vs a
        plain utility module.

        Databricks always prepends one of these as the very first non-blank
        line of a notebook stored in SOURCE format:
            # Databricks notebook source   (python / R)
            // Databricks notebook source  (scala)
            -- Databricks notebook source  (sql)

        Plain Python / Scala / SQL utility files never have that header.
        """
        head = content[:1024].decode("utf-8", errors="replace")
        for line in head.split("\n"):
            if line.strip():
                s = line.strip()
                return s.startswith("# Databricks notebook source") or \
                       s.startswith("// Databricks notebook source") or \
                       s.startswith("-- Databricks notebook source")
        return False

    @staticmethod
    def _is_unsplit_notebook(ipynb_bytes: bytes) -> bool:
        """Fidelity safety net: True if the .ipynb is a SINGLE code cell that
        still contains Databricks `COMMAND ----------` cell separators as text.

        A correctly-formed notebook never carries those markers inside a cell —
        they only survive when a SOURCE-format export was wrapped whole into one
        cell instead of being split (e.g. when the cell language was misdetected
        so the wrong separator was used). Language-independent; guards both the
        JUPYTER and SOURCE export paths.
        """
        import json as _json
        try:
            nb = _json.loads(ipynb_bytes.decode("utf-8", errors="replace"))
        except Exception:
            return False
        cells = nb.get("cells", [])
        if len(cells) != 1 or cells[0].get("cell_type") != "code":
            return False
        s = cells[0].get("source", "")
        src = "".join(s) if isinstance(s, list) else (s or "")
        return "COMMAND ----------" in src

    @staticmethod
    def _parse_dbx_source_cells(content: bytes, language: str = "python") -> List[Tuple[str, str]]:
        """Parse Databricks SOURCE format into (cell_type, normalized_text) tuples.

        Cell type rule: a cell is MARKDOWN only if it's a `%md` magic — i.e.
        every non-blank line starts with the magic prefix AND the first such
        line begins with `%md`. Other `# MAGIC` magics (%run, %sh, %fs, etc.)
        produce CODE cells with the magic preserved in the source (matching
        what DBX's JUPYTER server-side export does).
        """
        text = content.decode("utf-8", errors="replace")
        text = text.replace("# Databricks notebook source", "")
        text = text.replace("// Databricks notebook source", "")
        text = text.replace("-- Databricks notebook source", "")
        text = text.strip()
        if language == "scala":
            sep, magic_prefix = "// COMMAND ----------", "// MAGIC"
        elif language == "sql":
            sep, magic_prefix = "-- COMMAND ----------", "-- MAGIC"
        else:
            sep, magic_prefix = "# COMMAND ----------", "# MAGIC"
        # Databricks UI cell-title marker. The SOURCE format includes it as
        # the first line of a cell (e.g. `# DBTITLE 1,My Title`). The JUPYTER
        # server-side export strips it (the title lives in cell metadata, not
        # source). For cross-validation we must do the same so the two sides
        # agree. Pattern: "# DBTITLE <number>,<title-text>" — works for both
        # python (# DBTITLE) and scala (// DBTITLE).
        dbtitle_re = re.compile(
            r"^(?:#|//)\s*DBTITLE\s+\d+\s*,.*$"
        )
        cells: List[Tuple[str, str]] = []
        for block in (b.strip() for b in text.split(sep)):
            if not block:
                continue
            lines = block.splitlines()
            # Strip any leading DBTITLE marker line(s).
            while lines and dbtitle_re.match(lines[0]):
                lines = lines[1:]
            # The block may have been ONLY a DBTITLE — skip it.
            if not lines:
                continue
            all_magic_or_blank = all(l.startswith(magic_prefix) or not l.strip() for l in lines)
            is_md = False
            if all_magic_or_blank:
                # Look at the first MAGIC line to decide: %md → markdown, else → code.
                for l in lines:
                    if l.startswith(magic_prefix):
                        after = l[len(magic_prefix):].lstrip()
                        is_md = after.startswith("%md")
                        break
            if is_md:
                md_lines = []
                for line in lines:
                    if line.startswith(f"{magic_prefix} %md"):
                        rest = line[len(f"{magic_prefix} %md"):].strip()
                        if rest:
                            md_lines.append(rest)
                    elif line.startswith(magic_prefix):
                        md_lines.append(line[len(magic_prefix):].lstrip())
                    else:
                        md_lines.append(line)
                cells.append(("markdown", "\n".join(md_lines).rstrip()))
            else:
                cleaned = []
                for line in lines:
                    if line.startswith(magic_prefix):
                        cleaned.append(line[len(magic_prefix):].lstrip())
                    else:
                        cleaned.append(line)
                cells.append(("code", "\n".join(cleaned).rstrip()))
        return cells

    @staticmethod
    def _count_source_cells(content: bytes, language: str = "python") -> int:
        return len(DbxClient._parse_dbx_source_cells(content, language))

    @staticmethod
    def _validate_conversion(
        source_bytes: bytes,
        ipynb_bytes: bytes,
        language: str = "python",
    ) -> Tuple[bool, str]:
        """Compare parsed source cells against converted .ipynb cells.

        Checks (in order):
          1. Same cell count (after trimming trailing empty cells, which DBX's
             JUPYTER export sometimes adds as a cosmetic artifact but SOURCE
             doesn't — same notebook content either way).
          2. Same cell_type at each index (code vs markdown)
          3. Same normalized cell text at each index

        Returns (ok, detail). detail is "OK" on success, or a one-line summary
        of the first mismatch on failure.
        """
        import json as _json
        src_cells = DbxClient._parse_dbx_source_cells(source_bytes, language)
        try:
            nb = _json.loads(ipynb_bytes.decode("utf-8"))
        except Exception as e:
            return False, f"converted .ipynb is not valid JSON: {e}"
        ipynb_cells = nb.get("cells", [])

        # Drop trailing empty cells from both sides — purely cosmetic.
        def _ipynb_text(c):
            s = c.get("source", "")
            return ("".join(s) if isinstance(s, list) else (s or "")).strip()
        while src_cells and not src_cells[-1][1].strip():
            src_cells = src_cells[:-1]
        while ipynb_cells and not _ipynb_text(ipynb_cells[-1]):
            ipynb_cells = ipynb_cells[:-1]

        # Normalize whitespace for content comparison:
        #   - per-line trailing whitespace stripped (DBX's JUPYTER vs SOURCE
        #     exports sometimes disagree by a single trailing space — cosmetic)
        #   - leading/trailing blank lines removed
        #   - internal indentation preserved (semantically significant)
        def _norm_blank_lines(s: str) -> str:
            lines = [l.rstrip() for l in s.split("\n")]
            i, j = 0, len(lines)
            while i < j and not lines[i]:
                i += 1
            while j > i and not lines[j - 1]:
                j -= 1
            return "\n".join(lines[i:j])

        if len(src_cells) != len(ipynb_cells):
            return False, (
                f"cell count differs: source={len(src_cells)}, ipynb={len(ipynb_cells)}"
            )
        for i, ((src_type, src_text), cell) in enumerate(zip(src_cells, ipynb_cells)):
            ipynb_type = cell.get("cell_type")
            ipynb_text = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else (cell.get("source") or "")
            if src_type != ipynb_type:
                return False, (
                    f"cell {i}: type mismatch source={src_type} vs ipynb={ipynb_type} "
                    f"(src preview: {src_text[:80]!r})"
                )
            src_n   = _norm_blank_lines(src_text)
            ipynb_n = _norm_blank_lines(ipynb_text)
            if src_n != ipynb_n:
                return False, (
                    f"cell {i}: source text mismatch — "
                    f"src({len(src_n)}b)={src_n[:80]!r} vs "
                    f"ipynb({len(ipynb_n)}b)={ipynb_n[:80]!r}"
                )
        return True, "OK"

    @staticmethod
    def _dbx_source_to_ipynb(content: bytes, language: str = "python") -> bytes:
        """Convert Databricks SOURCE-format .py/.scala bytes into .ipynb bytes.

        Delegates parsing to `_parse_dbx_source_cells` so the converter and
        the cross-validator share the same classification logic — fixing a
        parser bug in one place automatically fixes it in both.
        """
        import json as _json
        parsed = DbxClient._parse_dbx_source_cells(content, language=language)
        cells = []
        for i, (cell_type, src) in enumerate(parsed):
            cell = {
                "id": f"cell-{i}",
                "metadata": {},
                "source": list((src + "\n").splitlines(keepends=True)),
            }
            if cell_type == "markdown":
                cell["cell_type"] = "markdown"
            else:
                cell["cell_type"] = "code"
                cell["execution_count"] = None
                cell["outputs"] = []
            cells.append(cell)
        nb = {
            "cells": cells,
            "metadata": {
                "kernelspec": {"name": "python3", "display_name": "Python 3"},
                "language_info": {"name": language},
            },
            "nbformat": 4,
            "nbformat_minor": 5,
        }
        return _json.dumps(nb).encode("utf-8")

    @staticmethod
    def parse_github_owner_repo(git_url: str) -> Tuple[Optional[str], Optional[str]]:
        """Extract (owner, repo) from a GitHub clone URL like
        https://github.com/owner/repo.git . Returns (None, None) on no match."""
        import re
        u = (git_url or "").strip().rstrip("/")
        if u.endswith(".git"):
            u = u[:-4]
        m = re.match(r"https?://github\.com/([^/]+)/([^/]+)", u)
        if m:
            return m.group(1), m.group(2)
        return None, None

    def _github_dir_cache(self):
        # Per-client cache so repeated lookups don't re-hit the proxy.
        if not hasattr(self, "_gh_dir_cache"):
            self._gh_dir_cache = {}
        return self._gh_dir_cache

    def list_github_dir(self, owner: str, repo: str, dir_path: str, branch: str) -> Dict[str, str]:
        """List a GitHub directory via the proxy. Returns {basename-no-ext: actual-filename}.

        Used to resolve notebook paths that don't carry a file extension —
        the DBX job spec stores them that way for git-backed tasks, but
        github needs the full filename to fetch."""
        base = self.config.github_proxy_base()
        if not base:
            raise DbxExportError("no_github_proxy", "github proxy required for git-source notebooks", 0)
        cache = self._github_dir_cache()
        key = f"{owner}/{repo}@{branch}:{dir_path}"
        if key in cache:
            return cache[key]
        encoded = urllib.parse.quote(dir_path, safe="/")
        url = f"{base}/repos/{owner}/{repo}/contents/{encoded}?ref={urllib.parse.quote(branch)}"
        try:
            r = requests.get(url, **self.config.http_kwargs(),
                             headers={**self.config.http_kwargs().get("headers", {}),
                                      "Accept": "application/vnd.github.v3+json"},
                             timeout=60)
        except requests.exceptions.RequestException as e:
            raise DbxExportError("github_list_failed", f"{e}", 0)
        if r.status_code != 200:
            # Don't go silent: a 401/403/429/500 here turns "path not in repo"
            # into a debugging mystery downstream.
            print(f"[dbx_export] WARN: list_github_dir({key}) HTTP {r.status_code}: "
                  f"{r.text[:200]} — treating dir as empty (path lookups may miss)")
            cache[key] = {}
            return {}
        entries = r.json()
        if not isinstance(entries, list):
            print(f"[dbx_export] WARN: list_github_dir({key}) returned non-list body "
                  f"— treating dir as empty")
            cache[key] = {}
            return {}
        lookup: Dict[str, str] = {}
        for e in entries:
            name = e.get("name", "")
            stem = name.rsplit(".", 1)[0] if "." in name else name
            lookup[stem] = name
        cache[key] = lookup
        return lookup

    def export_notebook_from_git(self, repo_path: str, owner: str, repo: str, branch: str) -> bytes:
        """Fetch a notebook's raw bytes from a GitHub repo via the proxy.

        repo_path is a path relative to the repo root, with or without a file
        extension. If the extension is missing, we list the parent directory
        on GitHub and pick the file whose stem matches.
        """
        base = self.config.github_proxy_base()
        if not base:
            raise DbxExportError("no_github_proxy", "github proxy required for git-source notebooks", 0)

        # Resolve extension if needed.
        path = repo_path.lstrip("/")
        has_ext = path.lower().endswith((".ipynb", ".py", ".scala", ".sql", ".r"))
        if not has_ext:
            if "/" in path:
                parent, base_name = path.rsplit("/", 1)
            else:
                parent, base_name = "", path
            lookup = self.list_github_dir(owner, repo, parent, branch)
            actual = lookup.get(base_name)
            if not actual:
                # Try common fallback: .ipynb then .py.
                for ext in (".ipynb", ".py"):
                    if base_name + ext in lookup.values():
                        actual = base_name + ext
                        break
            if not actual:
                raise DbxExportError(
                    "git_path_unresolved",
                    f"could not resolve {repo_path!r} in {owner}/{repo}@{branch} "
                    f"(parent dir contained: {sorted(lookup.values())[:10]})",
                    404,
                )
            path = f"{parent}/{actual}" if parent else actual

        encoded = urllib.parse.quote(path, safe="/")
        url = f"{base}/repos/{owner}/{repo}/contents/{encoded}?ref={urllib.parse.quote(branch)}"
        try:
            r = requests.get(url, **self.config.http_kwargs(),
                             headers={**self.config.http_kwargs().get("headers", {}),
                                      "Accept": "application/vnd.github.v3.raw"},
                             timeout=120)
        except requests.exceptions.RequestException as e:
            raise DbxExportError("github_fetch_failed", f"{e}", 0)
        if r.status_code == 404:
            raise DbxExportError("git_not_found", f"{path} not in {owner}/{repo}@{branch}", 404)
        if r.status_code != 200:
            raise DbxExportError("github_fetch_failed",
                                 f"HTTP {r.status_code}: {r.text[:300]}", r.status_code)

        # Decide notebook vs utility based on the actual file content:
        #   - .ipynb: always a notebook (JSON)
        #   - .py / .scala with "# Databricks notebook source" header: notebook
        #     stored as source → convert + validate → upload as .ipynb
        #   - .py / .scala without that header: plain utility module → upload
        #     as-is preserving the extension
        low = path.lower()
        if low.endswith(".ipynb"):
            return ExportedFile(content=r.content, is_notebook=True, extension=".ipynb")
        if low.endswith((".py", ".scala")):
            lang = "scala" if low.endswith(".scala") else "python"
            ext = ".scala" if low.endswith(".scala") else ".py"
            if not self._is_dbx_notebook_source(r.content):
                return ExportedFile(content=r.content, is_notebook=False, extension=ext)
            converted = self._dbx_source_to_ipynb(r.content, language=lang)
            ok, msg = self._validate_conversion(r.content, converted, language=lang)
            if not ok:
                raise DbxExportError("conversion_validation_failed", msg, 0)
            return ExportedFile(content=converted, is_notebook=True, extension=".ipynb")
        # .sql / .r / other extensions: upload as-is preserving extension.
        # Caller's fingerprint check is skipped for non-notebooks.
        last_ext = "." + path.rsplit(".", 1)[-1] if "." in path.rsplit("/", 1)[-1] else ""
        return ExportedFile(content=r.content, is_notebook=False, extension=last_ext)

    # ─── Workspace file (binary) — for JARs in /Workspace/ ────────────

    # ─── Fix 7i (2026-07-25): workspace folder listing ────────────────
    def list_workspace_folder(self, dbx_path: str) -> List[Dict[str, Any]]:
        """List items in a Databricks workspace folder.

        Returns a list of dicts with `path` and `object_type` (NOTEBOOK, FILE,
        DIRECTORY, REPO, LIBRARY, ...). Empty list if the folder doesn't exist
        or is inaccessible — the caller can no-op cleanly.

        Used by the dependency resolver to discover SIBLING .py module files
        that live next to a notebook (e.g. HelperFunctions/constants.py which
        HelperFunctions.ipynb star-imports). Those files aren't reachable via
        %run scanning, so we list the notebook's parent folder and export any
        .py we find. Cheap: one HTTP call per unique folder.
        """
        api_path = _export_api_path(dbx_path)
        url = f"{self.config.base_url('2.0')}/workspace/list"
        try:
            r = requests.get(url, params={"path": api_path}, **self.config.http_kwargs(),
                             timeout=60)
        except requests.exceptions.RequestException as e:
            # A network hiccup here shouldn't abort the whole export — the
            # notebook itself already exported successfully. Log and return
            # empty so processing continues.
            print(f"[dbx_export] WARN: list_workspace_folder({dbx_path}) network "
                  f"error: {e} — treating folder as empty")
            return []
        if r.status_code == 404:
            # Folder doesn't exist (perhaps the notebook's parent path doesn't
            # exist as a listable folder — happens for /Repos entries under
            # certain workspace layouts). Not an error for our purposes.
            return []
        if r.status_code != 200:
            print(f"[dbx_export] WARN: list_workspace_folder({dbx_path}) HTTP "
                  f"{r.status_code}: {r.text[:200]} — treating as empty")
            return []
        try:
            body = r.json()
        except ValueError:
            print(f"[dbx_export] WARN: list_workspace_folder({dbx_path}) non-JSON "
                  f"body — treating as empty")
            return []
        objects = body.get("objects", []) or []
        # Normalise: each entry MUST have `path` and `object_type`; drop others
        # so callers can't accidentally read stale fields.
        return [
            {"path": o.get("path", ""), "object_type": o.get("object_type", "")}
            for o in objects
            if o.get("path")
        ]


    def export_workspace_file(self, dbx_path: str) -> bytes:
        """Export a non-notebook file from the DBX workspace (jar, sh, etc.).

        Same path-normalization as export_notebook. Tries workspace/export
        ?format=SOURCE first (base64 in JSON body, capped at ~10 MB). On 400
        PAYLOAD_TOO_LARGE, falls back to the newer workspace-files API which
        streams raw bytes.
        """
        api_path = _export_api_path(dbx_path)
        # Path 1: workspace/export (works for small files)
        url1 = f"{self.config.base_url('2.0')}/workspace/export"
        r = requests.get(
            url1, params={"path": api_path, "format": "SOURCE"}, **self.config.http_kwargs()
        )
        if r.status_code == 200:
            content = r.json().get("content", "")
            return base64.b64decode(content)
        if r.status_code == 400 and ("TOO_LARGE" in r.text.upper() or "PAYLOAD" in r.text.upper()):
            # Fall through to streaming endpoint.
            pass
        elif r.status_code == 404:
            raise DbxExportError("not_found", r.text[:300], 404)
        elif r.status_code != 400:
            raise DbxExportError(
                "workspace_export_failed", f"HTTP {r.status_code}: {r.text[:300]}", r.status_code
            )

        # Path 2: workspace-files streaming (newer API)
        url2 = f"{self.config.base_url('2.0')}/workspace-files{api_path}"
        r2 = requests.get(url2, stream=True, **self.config.http_kwargs())
        if r2.status_code != 200:
            raise DbxExportError(
                "workspace_files_failed",
                f"HTTP {r2.status_code}: {r2.text[:300] if r2.content else ''}",
                r2.status_code,
            )
        chunks = []
        for chunk in r2.iter_content(chunk_size=64 * 1024):
            if chunk:
                chunks.append(chunk)
        return b"".join(chunks)

    # ─── DBFS read (chunked) ──────────────────────────────────────────

    def get_dbfs_status(self, dbfs_path: str) -> Optional[Dict[str, Any]]:
        url = f"{self.config.base_url('2.0')}/dbfs/get-status"
        r = requests.get(url, params={"path": dbfs_path}, **self.config.http_kwargs())
        if r.status_code != 200:
            return None
        return r.json()

    def read_dbfs_file(self, dbfs_path: str) -> bytes:
        """Read a file from DBFS, chunking at 1 MB (the API hard limit)."""
        status = self.get_dbfs_status(dbfs_path)
        if status is None:
            raise DbxExportError("not_found", f"DBFS not found: {dbfs_path}", 404)
        total = status.get("file_size", 0)
        url = f"{self.config.base_url('2.0')}/dbfs/read"
        out = bytearray()
        offset = 0
        while offset < total:
            length = min(DBFS_CHUNK, total - offset)
            r = requests.get(
                url,
                params={"path": dbfs_path, "offset": offset, "length": length},
                **self.config.http_kwargs(),
            )
            if r.status_code != 200:
                raise DbxExportError(
                    "dbfs_read_failed",
                    f"HTTP {r.status_code} at offset {offset}: {r.text[:200]}",
                    r.status_code,
                )
            content = r.json().get("data", "")
            chunk_bytes = base64.b64decode(content) if content else b""
            if not chunk_bytes:
                break
            out.extend(chunk_bytes)
            offset += len(chunk_bytes)
            if len(chunk_bytes) < length:
                break
        return bytes(out)

    # ─── Unified file fetch by URL scheme ─────────────────────────────

    def fetch_file_uri(self, uri: str) -> Tuple[bytes, str]:
        """Fetch a library/init-script file by its DBX URI.

        Recognized schemes:
          dbfs:/...        → DBFS chunked read
          /Workspace/...   → workspace/export or workspace-files
          file:/...        → cluster-local file, NOT fetchable remotely
          s3://...         → S3, NOT fetched (return record-only marker)
          http(s)://...    → not fetched
        Returns (content_bytes, source_type) where source_type ∈
          {"dbfs", "workspace", "external"}. For "external" returns (b"", "external").
        """
        if uri.startswith("dbfs:"):
            path = uri[len("dbfs:"):]
            return self.read_dbfs_file(path), "dbfs"
        # Workspace URIs may arrive with or without the /Workspace/ prefix
        # (DBX UI-style vs REST-style). Normalize to canonical REST form
        # before handing to export_workspace_file.
        if uri.startswith("/Workspace/"):
            return self.export_workspace_file(uri[len("/Workspace"):]), "workspace"
        if uri.startswith("Workspace/"):
            return self.export_workspace_file("/" + uri[len("Workspace/"):]), "workspace"
        if uri.startswith(("s3://", "http://", "https://", "file:")):
            return b"", "external"
        if uri.startswith("/"):
            return self.export_workspace_file(uri), "workspace"
        raise DbxExportError("unknown_scheme", f"Cannot fetch {uri!r}", 0)
