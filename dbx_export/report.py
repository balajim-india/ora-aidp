"""Run report + pre-flight write plan."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


@dataclass
class NotebookResult:
    dbx_path: str
    aidp_path: str
    role: str               # "task" | "run_dep"
    status: str             # "VALIDATED" | "PLACEHOLDER" | "SKIPPED_EXISTS" | "FAILED"
    placeholder_reason: Optional[str] = None
    placeholder_detail: Optional[str] = None
    dbx_fingerprint: Optional[str] = None
    aidp_fingerprint: Optional[str] = None
    cells: Optional[int] = None
    size_bytes: Optional[int] = None


@dataclass
class FileResult:
    dbx_source: str
    aidp_path: str
    kind: str               # "jar" | "whl" | "init_script" | "requirements"
    status: str             # "VALIDATED" | "SKIPPED_EXISTS" | "FAILED" | "EXTERNAL_RECORD_ONLY"
    sha256: Optional[str] = None
    size_bytes: Optional[int] = None
    failure_reason: Optional[str] = None


@dataclass
class JobResult:
    dbx_job_id: str
    dbx_job_name: str
    aidp_workflow_name: str
    aidp_workflow_key: Optional[str] = None
    status: str = "PENDING"  # "CREATED" | "SKIPPED_EXISTS" | "FAILED" | "PENDING"
    failure_reason: Optional[str] = None
    cluster_name: Optional[str] = None
    cluster_key: Optional[str] = None
    cluster_status: Optional[str] = None  # "CREATED" | "REUSED" | "FAILED"


@dataclass
class Report:
    run_id: str
    dbx_root_job_id: str
    target_base: str
    prefix: str
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat() + "Z")
    notebooks: List[NotebookResult] = field(default_factory=list)
    files: List[FileResult] = field(default_factory=list)
    jobs: List[JobResult] = field(default_factory=list)
    external_refs: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dbx_root_job_id": self.dbx_root_job_id,
            "target_base": self.target_base,
            "prefix": self.prefix,
            "timestamp": self.timestamp,
            "notebooks": [n.__dict__ for n in self.notebooks],
            "files": [f.__dict__ for f in self.files],
            "jobs": [j.__dict__ for j in self.jobs],
            "external_refs": self.external_refs,
            "errors": self.errors,
            "summary": self.summary(),
        }

    def summary(self) -> Dict[str, int]:
        nb_status = {}
        for n in self.notebooks:
            nb_status[n.status] = nb_status.get(n.status, 0) + 1
        file_status = {}
        for f in self.files:
            file_status[f.status] = file_status.get(f.status, 0) + 1
        # Split report.errors by severity prefix — informational entries (shape
        # mapping decisions, etc.) use "INFO "/"WARN " prefixes and should NOT
        # inflate the errors count. Bare (no prefix) entries are real errors.
        _info  = sum(1 for e in self.errors if e.startswith("INFO "))
        _warn  = sum(1 for e in self.errors if e.startswith("WARN "))
        _errs  = len(self.errors) - _info - _warn
        return {
            "notebooks_total": len(self.notebooks),
            "notebooks_validated": nb_status.get("VALIDATED", 0),
            "notebooks_export_failed": nb_status.get("EXPORT_FAILED", 0),
            "notebooks_fingerprint_mismatch": nb_status.get("FINGERPRINT_MISMATCH", 0),
            # Retained from main: counts notebooks recorded with the legacy
            # FAILED status (superseded by EXPORT_FAILED but kept so nothing is lost).
            "notebooks_failed": nb_status.get("FAILED", 0),
            "notebooks_skipped_exists": nb_status.get("SKIPPED_EXISTS", 0),
            "task_notebooks_export_failed": sum(
                1 for n in self.notebooks if n.status == "EXPORT_FAILED" and n.role == "task"
            ),
            "run_dep_notebooks_export_failed": sum(
                1 for n in self.notebooks if n.status == "EXPORT_FAILED" and n.role == "run_dep"
            ),
            "files_total": len(self.files),
            "files_validated": file_status.get("VALIDATED", 0),
            "files_failed": file_status.get("FAILED", 0),
            # Upload returned 200 but the read-back verification could not run.
            "files_unverified": file_status.get("UNVERIFIED", 0),
            "jobs_created": sum(1 for j in self.jobs if j.status == "CREATED"),
            "jobs_updated": sum(1 for j in self.jobs if j.status == "UPDATED"),
            "jobs_skipped": sum(1 for j in self.jobs if j.status == "SKIPPED_EXISTS"),
            "jobs_failed": sum(1 for j in self.jobs if j.status == "FAILED"),
            "external_refs": len(self.external_refs),
            "errors":   _errs,
            "warnings": _warn,
            "info":     _info,
        }

    def write(self, dir_path: str) -> str:
        os.makedirs(dir_path, exist_ok=True)
        path = os.path.join(dir_path, f"export_dbx_job_{self.dbx_root_job_id}_{self.run_id}.json")
        with open(path, "w") as f:
            json.dump(self.to_dict(), f, indent=2)
        return path


def render_pre_flight(
    *,
    target_base: str,
    workflow_name: str,
    cluster_summary: List[str],
    notebooks_real: int,
    notebooks_failed: List[Dict[str, str]],
    run_dep_real: int,
    run_dep_failed: List[Dict[str, str]],
    files_ok: int,
    files_failed: List[Dict[str, str]],
    child_jobs: List[str],
    external_refs: List[str],
    cluster_shape_mappings: Optional[List[str]] = None,
) -> str:
    """Render the human-readable pre-flight summary.

    Failed notebooks do NOT get a placeholder upload — the workflow task
    is still created with the canonical path, runtime task will fail with
    'notebook not found' if anyone tries to run it. We surface the count
    + reasons here so the user knows what's missing.

    ``cluster_shape_mappings`` (optional) lists per-cluster driver/worker
    DBX→AIDP mapping decisions computed up-front so a --dry-run operator can
    verify them BEFORE any AIDP cluster is created. Each entry is already
    formatted (comes from cluster_converter.format_mapping_log_line).
    """
    lines = []
    lines.append("=== PRE-FLIGHT SUMMARY ===")
    lines.append(f"Target base:        {target_base}")
    lines.append(f"Workflow:           {workflow_name}      [WILL CREATE]")
    for c in cluster_summary:
        lines.append(f"Cluster:            {c}")
    # Shape mapping decisions (driver/worker per cluster). Empty on legacy
    # code paths that don't compute them; kept out of the summary if so.
    if cluster_shape_mappings:
        lines.append("")
        lines.append("Cluster shape mapping (DBX → AIDP):")
        for _line in cluster_shape_mappings:
            lines.append(f"  {_line}")
    lines.append("")
    lines.append(f"Task notebooks:     {notebooks_real} OK, {len(notebooks_failed)} export-failed (no upload, task path still set)")
    for ph in notebooks_failed:
        lines.append(f"                      - {ph['dbx_path']}  ({ph['reason']})")
    lines.append(f"%run dep notebooks: {run_dep_real} OK, {len(run_dep_failed)} export-failed")
    for ph in run_dep_failed[:10]:
        lines.append(f"                      - {ph['dbx_path']}  ({ph['reason']})")
    if len(run_dep_failed) > 10:
        lines.append(f"                      … and {len(run_dep_failed) - 10} more")
    lines.append(f"Files (jar/whl/init): {files_ok} OK, {len(files_failed)} FAILED")
    for ff in files_failed:
        lines.append(f"                      - {ff['dbx_source']}  ({ff['reason']})")
    if child_jobs:
        lines.append(f"Recursed child jobs: {len(child_jobs)}  ({', '.join(child_jobs[:5])}{'…' if len(child_jobs) > 5 else ''})")
    if external_refs:
        lines.append(f"External refs (record-only): {len(external_refs)}")
        for r in external_refs[:5]:
            lines.append(f"                      - {r}")
    lines.append("==========================")
    return "\n".join(lines)
