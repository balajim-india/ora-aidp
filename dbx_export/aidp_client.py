"""AIDP REST client with hard isolation guardrails.

Every write method asserts the target is inside <target_base> (notebooks/files)
or carries the <prefix>_ namespace (workflows/clusters). Bypassing the
guardrails requires editing this file — they are not flags.

Endpoints used:
  Notebook CRUD:
    GET    /workspaces/{ws}/notebook/api/contents/{path}?type=notebook&content=1
    PUT    /workspaces/{ws}/notebook/api/contents/{path}
  Files (3-step upload via PAR URL):
    POST   /workspaces/{ws}/actions/uploadFileMeta
    PUT    {parUrl}             (external object store, not signed)
    POST   /workspaces/{ws}/actions/uploadFileMeta   (finalize)
  Files (download via PAR URL):
    POST   /workspaces/{ws}/actions/downloadFileMeta
    GET    {parUrl}
  Workflows:
    GET    /workspaces/{ws}/jobs
    POST   /workspaces/{ws}/jobs
    PUT    /workspaces/{ws}/jobs/{key}
  Clusters:
    GET    /workspaces/{ws}/clusters
    POST   /workspaces/{ws}/clusters
    PATCH  /workspaces/{ws}/clusters/{key}/libraries
  Objects listing (used only to probe existence; never to modify):
    GET    /workspaces/{ws}/objects?path=...
"""

from __future__ import annotations

import json
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import requests

from . import sanitizer
from .auth import aidp_base_url, aidp_workspace_url


class AidpApiError(RuntimeError):
    def __init__(self, op: str, status: int, body: str):
        super().__init__(f"{op}: HTTP {status} — {body[:300]}")
        self.op = op
        self.status = status
        self.body = body


@dataclass
class AidpConfig:
    lake_ocid: str
    workspace_id: str
    target_base: str       # required — used for write guardrails
    prefix: str = "ai_tool"  # required — used for workflow/cluster name guardrails

    @property
    def base(self) -> str:
        return aidp_base_url(self.lake_ocid)

    @property
    def ws(self) -> str:
        return aidp_workspace_url(self.lake_ocid, self.workspace_id)


def _strip_workspace(p: str) -> str:
    """For notebook CRUD endpoint: the {path} segment is workspace-relative."""
    if p.startswith("/Workspace/"):
        return p[len("/Workspace/"):]
    if p.startswith("Workspace/"):
        return p[len("Workspace/"):]
    return p.lstrip("/")


class AidpClient:
    """REST client with built-in guardrails. Use it for ALL AIDP writes."""

    def __init__(self, signer, config: AidpConfig):
        self.signer = signer
        self.config = config

    # ─── Notebooks ────────────────────────────────────────────────────

    def get_notebook(self, aidp_path: str) -> Optional[Dict[str, Any]]:
        """Return the notebook dict if it exists, else None.

        Read-only — does not enforce target-base (we sometimes probe outside
        only as a no-op safety check, never to modify).
        """
        rel = _strip_workspace(aidp_path)
        encoded = urllib.parse.quote(rel, safe="")
        url = (
            f"{self.config.ws}/notebook/api/contents/{encoded}"
            f"?type=notebook&content=1"
        )
        r = requests.get(url, auth=self.signer)
        if r.status_code == 404:
            return None
        if r.status_code != 200:
            raise AidpApiError("get_notebook", r.status_code, r.text)
        return r.json().get("content")

    def put_notebook(self, aidp_path: str, notebook_content: Dict[str, Any]) -> None:
        """Create or update a notebook. ASSERTS target-base before sending."""
        sanitizer.assert_under_target_base(
            aidp_path, self.config.target_base, label="notebook_path"
        )
        rel = _strip_workspace(aidp_path)
        encoded = urllib.parse.quote(rel, safe="")
        url = f"{self.config.ws}/notebook/api/contents/{encoded}"
        body = {"type": "notebook", "content": notebook_content}
        r = requests.put(url, json=body, auth=self.signer)
        if r.status_code not in (200, 201):
            raise AidpApiError("put_notebook", r.status_code, r.text)

    # ─── Files (3-step upload) ────────────────────────────────────────

    def create_directory(self, aidp_path: str) -> None:
        """Ensure a workspace folder exists. Idempotent — 200 if exists or created.

        Uses POST /objects with `path` + `type=FOLDER` headers. Asserts
        target-base before sending. Required before upload_file() into a
        previously non-existent folder; the Jupyter contents API can't
        create directories on AIDP (returns 500 _save_directory missing).
        """
        sanitizer.assert_under_target_base(
            aidp_path, self.config.target_base, label="folder_path"
        )
        url = f"{self.config.ws}/objects"
        headers = {"Content-Type": "application/json", "path": aidp_path, "type": "FOLDER"}
        r = requests.post(url, headers=headers, auth=self.signer, data="")
        if r.status_code in (200, 201, 409):
            return
        raise AidpApiError("create_directory", r.status_code, r.text)

    def upload_file(self, aidp_path: str, content: bytes, overwrite: bool = False) -> None:
        """Upload a file (text source like .py / .sh / .yaml or binary like .jar / .whl).

        Uses the Jupyter contents API: PUT /notebook/api/contents/{path} with
        body {"type":"file","format":"text|base64","content":...}. Auto-detects
        text vs binary by attempting UTF-8 decode. Auto-creates the parent
        folder via POST /objects with type=FOLDER. ASSERTS target-base before
        any HTTP call.

        `overwrite` is informational — contents PUT overwrites by default.
        """
        sanitizer.assert_under_target_base(
            aidp_path, self.config.target_base, label="file_path"
        )
        # Ensure parent folder exists. Walk up creating any missing ancestors
        # within target_base. Best-effort; uploads surface the real error.
        import posixpath as _pp
        parent = _pp.dirname(aidp_path)
        norm_base = self.config.target_base.rstrip("/")
        ancestors = []
        cur = parent
        while cur and cur != norm_base and cur.startswith(norm_base):
            ancestors.append(cur)
            cur = _pp.dirname(cur)
        for folder in reversed(ancestors):
            try:
                self.create_directory(folder)
            except AidpApiError:
                pass

        rel = _strip_workspace(aidp_path)
        encoded = urllib.parse.quote(rel, safe="")
        url = f"{self.config.ws}/notebook/api/contents/{encoded}"

        try:
            text = content.decode("utf-8")
            body = {"type": "file", "format": "text", "content": text}
        except UnicodeDecodeError:
            import base64 as _b64
            body = {"type": "file", "format": "base64",
                    "content": _b64.b64encode(content).decode("ascii")}

        last_exc = None
        for attempt in range(3):
            try:
                r = requests.put(url, json=body, auth=self.signer, timeout=600)
                break
            except requests.exceptions.RequestException as e:
                last_exc = e
                if attempt < 2:
                    time.sleep(2 ** attempt)
        else:
            raise AidpApiError(
                "upload_file", 0,
                f"network error after 3 attempts: {type(last_exc).__name__}: {last_exc}")
        if r.status_code not in (200, 201):
            raise AidpApiError("upload_file", r.status_code, r.text)

    def download_file(self, aidp_path: str, file_type: str = "FILE") -> bytes:
        """Read a file from AIDP via downloadFileMeta → PAR URL.

        Read-only — no guardrail enforcement (we only ever download what we
        just uploaded, to validate round-trip integrity).
        """
        url = f"{self.config.ws}/actions/downloadFileMeta"
        headers = {"Content-Type": "application/json", "path": aidp_path, "type": file_type}
        try:
            r = requests.post(url, headers=headers, auth=self.signer, data="", timeout=600)
        except requests.exceptions.RequestException as e:
            raise AidpApiError("downloadFileMeta", 0, f"network error: {type(e).__name__}: {e}")
        if r.status_code != 200:
            raise AidpApiError("downloadFileMeta", r.status_code, r.text)
        par = r.json().get("parUrl")
        if not par:
            raise AidpApiError("downloadFileMeta", 200, "no parUrl in response")
        try:
            r2 = requests.get(par, timeout=600)
        except requests.exceptions.RequestException as e:
            raise AidpApiError("par_get", 0, f"network error: {type(e).__name__}: {e}")
        if r2.status_code != 200:
            raise AidpApiError("par_get", r2.status_code, r2.text[:300])
        return r2.content

    # ─── Objects (existence probe) ────────────────────────────────────

    def object_exists(self, aidp_path: str) -> bool:
        """Read-only probe — used for skip-if-exists logic for jars/init scripts."""
        url = f"{self.config.ws}/objects?path={urllib.parse.quote(aidp_path, safe='')}"
        r = requests.get(url, auth=self.signer)
        if r.status_code == 404:
            return False
        if r.status_code != 200:
            return False
        # API returns the parent listing; check that our path appears.
        items = r.json().get("items", [])
        for it in items:
            if it.get("path") == aidp_path:
                return True
        # Some implementations return just the object itself with no listing.
        return False

    # ─── Workflows ────────────────────────────────────────────────────

    def _paginated_get(self, url_base: str) -> List[Dict[str, Any]]:
        """GET all pages of a list endpoint. AIDP returns 100 per page and
        passes the next-page token via the `opc-next-page` response header."""
        items: List[Dict[str, Any]] = []
        next_page: Optional[str] = None
        while True:
            url = url_base
            if next_page:
                sep = "&" if "?" in url_base else "?"
                url = f"{url_base}{sep}page={urllib.parse.quote(next_page)}"
            r = requests.get(url, auth=self.signer)
            if r.status_code != 200:
                raise AidpApiError("list", r.status_code, r.text)
            items.extend(r.json().get("items", []) or [])
            next_page = r.headers.get("opc-next-page")
            if not next_page:
                break
        return items

    def list_workflows(self) -> List[Dict[str, Any]]:
        return self._paginated_get(f"{self.config.ws}/jobs")

    def find_workflow_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        # Stream pages and early-return on match instead of loading every page.
        url_base = f"{self.config.ws}/jobs"
        next_page: Optional[str] = None
        while True:
            url = url_base
            if next_page:
                url = f"{url_base}?page={urllib.parse.quote(next_page)}"
            r = requests.get(url, auth=self.signer)
            if r.status_code != 200:
                raise AidpApiError("find_workflow", r.status_code, r.text)
            for j in r.json().get("items", []) or []:
                if j.get("name") == name:
                    return j
            next_page = r.headers.get("opc-next-page")
            if not next_page:
                return None

    def create_workflow_shell(self, name: str, description: str = "") -> Dict[str, Any]:
        sanitizer.assert_has_prefix(name, self.config.prefix, label="workflow_name")
        url = f"{self.config.ws}/jobs"
        body = {
            "name": name,
            "path": "jobs",
            "description": description,
            "maxConcurrentRuns": 1,
        }
        r = requests.post(url, json=body, auth=self.signer)
        if r.status_code not in (200, 201, 202):
            raise AidpApiError("create_workflow", r.status_code, r.text)
        return r.json()

    def update_workflow(self, job_key: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        # Re-assert prefix on the payload's name (paranoia: a bug could rewrite name).
        name = payload.get("name", "")
        if name:
            sanitizer.assert_has_prefix(name, self.config.prefix, label="workflow_name")
        url = f"{self.config.ws}/jobs/{job_key}"
        r = requests.put(url, json=payload, auth=self.signer)
        if r.status_code not in (200, 201, 202):
            raise AidpApiError("update_workflow", r.status_code, r.text)
        return r.json()

    # ─── Clusters ─────────────────────────────────────────────────────

    def list_clusters(self) -> List[Dict[str, Any]]:
        return self._paginated_get(f"{self.config.ws}/clusters")

    def find_cluster_by_name(self, name: str) -> Optional[Dict[str, Any]]:
        # Stream + early-return; clusters list can be paginated too.
        url_base = f"{self.config.ws}/clusters"
        next_page: Optional[str] = None
        while True:
            url = url_base
            if next_page:
                url = f"{url_base}?page={urllib.parse.quote(next_page)}"
            r = requests.get(url, auth=self.signer)
            if r.status_code != 200:
                raise AidpApiError("find_cluster", r.status_code, r.text)
            for c in r.json().get("items", []) or []:
                if c.get("displayName") == name:
                    return c
            next_page = r.headers.get("opc-next-page")
            if not next_page:
                return None
        return None

    def create_cluster(self, cluster_payload: Dict[str, Any]) -> Dict[str, Any]:
        name = cluster_payload.get("displayName", "")
        sanitizer.assert_has_prefix(name, self.config.prefix, label="cluster_displayName")
        url = f"{self.config.ws}/clusters"
        r = requests.post(url, json=cluster_payload, auth=self.signer)
        if r.status_code not in (200, 201, 202):
            raise AidpApiError("create_cluster", r.status_code, r.text)
        return r.json()

    def get_cluster_libraries(self, cluster_key: str) -> List[Dict[str, Any]]:
        """Return the current AIDP library attachments for one cluster."""
        url = f"{self.config.ws}/clusters/{cluster_key}/libraries"
        r = requests.get(url, auth=self.signer)
        if r.status_code != 200:
            raise AidpApiError("get_cluster_libraries", r.status_code, r.text)
        return r.json().get("items", []) or []

    def install_cluster_libraries(self, cluster_key: str, items: List[Dict[str, Any]]) -> None:
        """PATCH /clusters/{key}/libraries with INSTALL items.

        Caller is responsible for ensuring the cluster's displayName matches
        the prefix (we verify by looking it up).
        """
        # Look up the cluster to confirm its name matches the prefix — never
        # modify a cluster we did not create.
        for c in self.list_clusters():
            if c.get("key") == cluster_key:
                sanitizer.assert_has_prefix(
                    c.get("displayName", ""), self.config.prefix, label="cluster_displayName"
                )
                break
        else:
            raise AidpApiError("install_cluster_libraries", 404, f"cluster {cluster_key} not found")
        url = f"{self.config.ws}/clusters/{cluster_key}/libraries"
        body = {"items": items}
        r = requests.patch(url, json=body, auth=self.signer)
        if r.status_code not in (200, 201, 202):
            raise AidpApiError("install_cluster_libraries", r.status_code, r.text)
