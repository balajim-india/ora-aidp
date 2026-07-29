#!/usr/bin/env python3
"""
AIDP cluster shape mapping & normalization.

Problem
-------
Databricks/AWS lets a cluster use any OCPU/memory combination. AIDP does not:
each shape allows only a DISCRETE set of OCPU counts, and for each OCPU count
only a DISCRETE list of memory values (e.g. amd.generic 4 OCPU -> exactly
32, 64 or 128 GB — so 4/16 fails AND 4/48 would fail too). A Databricks spec
copied verbatim therefore often fails cluster creation with a 400.

The rules below were LIVE-VERIFIED on 2026-07-29 against a real AIDP instance
(us-ashburn-1) by probing the create-cluster API with invalid bodies and
recording the exact validation errors, e.g.:

    Invalid driverShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].
    Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2, 4, 8, 16, 32, 64].
    driverConfig.driverShapeConfig.memoryInGBs must be greater than or equal to 16
    minWorkerCount should be greater than or equal to 1 for spark cluster
    workerConfig.maxWorkerCount must be less than or equal to 2000
    autoTerminationMinutes must be greater than or equal to 5
    autoTerminationMinutes must be less than or equal to 59940
    Unsupported Spark version: ... Supported versions are: 2.4.4, 3.0.2,
    3.0.2_runtime_v2, 3.2.1, 3.5.0

To re-derive the table for another region/instance (or after an AIDP platform
update), run scripts/discover_shape_limits.py — it repeats the same probes and
rewrites that region's aidp_shape_limits.<region>.json.

This module owns the mapping and the fix:

1. ``config/aidp_shape_limits.<region>.json`` — the SINGLE source of truth
   for the per-shape valid OCPU counts and, per OCPU count, the valid memory
   list — one file per region (the committed table is
   aidp_shape_limits.us-ashburn-1.json). Loaded by ``load_shape_limits()``;
   selection precedence: explicit path arg > set_limits_path_override()
   (CLI --shape-limits-path) > $AIDP_SHAPE_LIMITS_PATH > regional default.
   Regenerate a region's table with scripts/discover_shape_limits.py.
2. ``normalize_shape_config()`` — snaps any requested (ocpus, memory) onto
   the nearest valid combo (never downsizing below the request when a bigger
   valid value exists) and returns an audit trail of every adjustment.
3. ``normalize_cluster_settings()`` — clamps the cluster-level knobs
   (worker counts, autoTerminationMinutes, sparkVersion).
4. ``parse_limits_from_error()`` — extracts valid values from an AIDP 400
   message so callers can self-heal the limits file and retry.

Scope note: this module is only about VALIDITY (what AIDP accepts). The
Databricks node_type_id -> shape/OCPU/memory TRANSLATION lives exclusively in
dbx_export/node_type_catalog.py (resolve_shape) — do not add a second
node-type table here; two catalogs drift and the exporter only reads that one.
"""
from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

PROJECT_DIR = Path(__file__).resolve().parent.parent
# Region-less fallback limits file — used ONLY when no region is known
# (library callers/tests). Region-aware entry points always resolve a
# REGION-KEYED file. Path resolution at call time (see _limits_path):
#   1. explicit config_path arg (internal API)
#   2. set_limits_path_override() — the CLI --shape-limits-path flag
#   3. $AIDP_SHAPE_LIMITS_PATH
#   4. region known (set_active_region() or the region= kwarg):
#      aidp_shape_limits.<region>.json next to this default. There is NO
#      automatic fallback to the unscoped file — regions never share a table.
#   5. no region known: this unscoped default.
LIMITS_CONFIG_PATH = PROJECT_DIR / "config" / "aidp_shape_limits.json"

# Process-wide region context, set once at startup by region-aware entry
# points (the dbx exporter, the discovery CLI) so that every limits read and
# write in the process resolves to that region's file.
_ACTIVE_REGION: Optional[str] = None

# Explicit CLI override (--shape-limits-path); outranks env and region.
_PATH_OVERRIDE: Optional[Path] = None


def set_active_region(region: Optional[str]) -> None:
    """Declare the region this process operates against. All limits-file
    reads/writes without an explicit path then use the region-keyed store
    (aidp_shape_limits.<region>.json). Pass None to clear."""
    global _ACTIVE_REGION
    _ACTIVE_REGION = region


def set_limits_path_override(path) -> None:
    """Explicit limits-file override (the --shape-limits-path CLI flag).
    Outranks $AIDP_SHAPE_LIMITS_PATH and region-keyed resolution."""
    global _PATH_OVERRIDE
    _PATH_OVERRIDE = Path(path) if path else None

# Interprocess lock for the limits file (parallel exporters/migrations all
# self-heal into the same store). Reuses the throttle coordinator's
# portalocker/msvcrt/fcntl lock; degraded no-op fallback only if that module
# is unavailable.
try:
    from throttle_coordinator import _FileLock as _InterprocessFileLock
except ImportError:  # pragma: no cover - degraded environments only
    class _InterprocessFileLock:  # type: ignore
        def __init__(self, path):
            self.path = path

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

# Cluster-level constraints (all LIVE-VERIFIED 2026-07-29)
MIN_WORKER_COUNT = 1          # "minWorkerCount should be >= 1 for spark cluster"
MAX_WORKER_COUNT = 2000       # "maxWorkerCount must be <= 2000"
# Two validation layers exist for autoTerminationMinutes: a schema bound of
# [5, 59940] AND a stricter business rule "Please set an idle timeout between
# 15 minutes and 44640 minutes only" (hit live on an otherwise-valid create).
# The stricter rule is the effective one.
AUTO_TERMINATION_MIN = 15     # minutes
AUTO_TERMINATION_MAX = 44640  # minutes (31 days)
SUPPORTED_SPARK_VERSIONS = ["2.4.4", "3.0.2", "3.0.2_runtime_v2", "3.2.1", "3.5.0"]
GLOBAL_MEMORY_GB_MIN = 16     # schema-level floor, overrides per-OCPU lists
GLOBAL_MEMORY_GB_MAX = 2000   # schema-level cap (per-OCPU lists cap lower anyway)


def _limits_path(config_path: Optional[Path] = None,
                 region: Optional[str] = None) -> Path:
    """Resolve the limits file: arg > set_limits_path_override() >
    $AIDP_SHAPE_LIMITS_PATH > region-keyed default (region= kwarg or
    set_active_region()) > unscoped default. When a region is known there is
    deliberately NO fallback to the unscoped file — regions never share a
    table. See the LIMITS_CONFIG_PATH comment."""
    if config_path:
        return Path(config_path)
    if _PATH_OVERRIDE:
        return Path(_PATH_OVERRIDE)
    env = os.environ.get("AIDP_SHAPE_LIMITS_PATH")
    if env:
        return Path(env)
    r = region or _ACTIVE_REGION
    if r:
        return Path(LIMITS_CONFIG_PATH).with_name(f"aidp_shape_limits.{r}.json")
    return Path(LIMITS_CONFIG_PATH)


def _read_limits_file(path: Path, required: bool) -> dict:
    """Read the raw JSON object. Missing file: {} when not required, else
    ShapeMappingError. A CORRUPT file always raises — it must never silently
    become an empty table (a later save would clobber recoverable data)."""
    try:
        text = path.read_text()
    except FileNotFoundError as exc:
        if not required:
            return {}
        raise ShapeMappingError(
            f"Shape limits file unavailable ({path}): {exc}. "
            f"Regenerate it with scripts/discover_shape_limits.py "
            f"--lake-ocid <OCID> --workspace-id <WS>"
        ) from exc
    try:
        raw = json.loads(text)
        if not isinstance(raw, dict):
            raise ValueError(f"expected a JSON object, got {type(raw).__name__}")
    except ValueError as exc:
        raise ShapeMappingError(
            f"Shape limits file is CORRUPT ({path}): {exc}. Refusing to treat "
            f"it as empty — inspect/fix it, or delete it and regenerate with "
            f"scripts/discover_shape_limits.py"
        ) from exc
    return raw


def _atomic_write_json(path: Path, obj: dict) -> None:
    """Write via temp file + os.replace so readers never see partial JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, path)


def check_limits_table(region: str, config_path: Optional[Path] = None) -> dict:
    """Validate the resolved limits table for ``region`` BEFORE any
    conversion/normalization work. Returns {"path", "status", "table_region"}
    with status one of:
      "ok"        — table present, labeled for this region
      "missing"   — file absent (lazy self-heal or explicit discovery needed)
      "empty"     — file present but no shape entries
      "unlabeled" — table has entries but no _meta.region (needs explicit
                    adoption: re-run discovery into it, or label it manually)
      "mismatch"  — labeled for a DIFFERENT region (table_region says which)
      "corrupt"   — unreadable JSON (never overwritten)
    """
    path = _limits_path(config_path, region=region)
    try:
        raw = _read_limits_file(path, required=False)
    except ShapeMappingError:
        return {"path": path, "status": "corrupt", "table_region": None}
    if not raw and not path.exists():
        return {"path": path, "status": "missing", "table_region": None}
    meta = raw.get("_meta") if isinstance(raw.get("_meta"), dict) else {}
    table_region = meta.get("region")
    shapes = {k for k, v in raw.items()
              if not k.startswith("_") and isinstance(v, dict)}
    if table_region and table_region != region:
        return {"path": path, "status": "mismatch", "table_region": table_region}
    if not shapes:
        return {"path": path, "status": "empty", "table_region": table_region}
    if not table_region:
        return {"path": path, "status": "unlabeled", "table_region": None}
    return {"path": path, "status": "ok", "table_region": table_region}


def unverified_shapes(shapes, region: Optional[str] = None,
                      config_path: Optional[Path] = None) -> dict:
    """Per-shape verification check against the resolved limits table.

    Returns ``{shape: status}`` for every requested shape whose
    ``_meta.verification[shape].status`` is not ``"verified"`` — status is
    ``"partial"``, ``"unverified"`` (no record), or ``"corrupt-table"``.
    Empty dict means every requested shape is fully verified. This is what
    strict mode (--require-verified-limits) must consult: a table being
    present/labeled says nothing about whether THESE shapes were probed.
    """
    path = _limits_path(config_path, region=region)
    try:
        raw = _read_limits_file(path, required=False)
    except ShapeMappingError:
        return {s: "corrupt-table" for s in set(shapes)}
    meta = raw.get("_meta") if isinstance(raw.get("_meta"), dict) else {}
    verification = meta.get("verification") or {}
    out: dict = {}
    for s in set(shapes):
        record = verification.get(s) or {}
        if record.get("status") != "verified":
            out[s] = record.get("status") or "unverified"
    return out


def read_limits_meta(config_path: Optional[Path] = None) -> dict:
    """Advisory read of the limits file's ``_meta`` block; {} when the file
    is missing or unreadable. For validation/warning paths only — data
    decisions must go through load_shape_limits/update_shape_limits."""
    try:
        raw = _read_limits_file(_limits_path(config_path), required=False)
    except ShapeMappingError:
        return {}
    meta = raw.get("_meta")
    return meta if isinstance(meta, dict) else {}


def load_shape_limits(config_path: Optional[Path] = None,
                      required: bool = True) -> dict:
    """Load the shape-limits table — the single source of truth (there is no
    in-code copy). Path resolution: see _limits_path().

    Returns ``{shape_name: limits_dict}``; metadata keys (``_meta`` etc.) are
    filtered out. ``required=True`` (default): a missing file raises
    ShapeMappingError telling the operator how to regenerate it;
    ``required=False``: a missing file returns ``{}`` (used by the discovery
    script when building the file from scratch). A corrupt file ALWAYS raises.
    """
    raw = _read_limits_file(_limits_path(config_path), required)
    return {shape: vals for shape, vals in raw.items()
            if not shape.startswith("_") and isinstance(vals, dict)}


def save_shape_limits(limits: dict, config_path: Optional[Path] = None) -> Path:
    """Persist a limits table, preserving existing metadata keys (``_meta``).

    Interprocess-safe: takes the file lock for the read-merge-write and
    replaces the file atomically. NOTE: this writes the caller's table over
    the shapes it contains — when the intent is "apply a change on top of
    whatever is CURRENTLY in the file", use update_shape_limits() instead,
    which re-reads inside the lock so concurrent writers can't lose each
    other's learned values.
    """
    path = _limits_path(config_path)
    with _InterprocessFileLock(str(path)):
        try:
            existing = _read_limits_file(path, required=False)
        except ShapeMappingError:
            existing = {}  # corrupt: caller explicitly chose to overwrite
        out = {k: v for k, v in existing.items() if k.startswith("_")}
        out.update({k: v for k, v in limits.items() if not k.startswith("_")})
        _atomic_write_json(path, out)
    return path


REGION_MISMATCH_MARKER = "REGION-MISMATCH"


def update_shape_limits(updater: Callable[[dict], None],
                        config_path: Optional[Path] = None,
                        meta_updates: Optional[dict] = None,
                        meta_guard: Optional[Callable[[dict], None]] = None,
                        replace: bool = False,
                        region: Optional[str] = None) -> dict:
    """Interprocess-safe read-modify-write TRANSACTION on the limits file.

    Takes the file lock, re-reads the CURRENT table (so values learned by a
    concurrent process are preserved), applies ``updater(limits)`` in place,
    and writes the result atomically (metadata keys preserved). Returns the
    updated table. A corrupt file raises — it is never clobbered.

    ``meta_guard`` (if given) receives the file's CURRENT ``_meta`` dict
    inside the lock, BEFORE anything is modified, and may raise
    ShapeMappingError to abort the transaction — used to refuse merging
    values into a table labeled for a different region.

    ``replace=True`` discards the existing table AND metadata and starts
    from empty (the updater sees {}). Used with an explicit operator
    override to repurpose a file for a new region.

    ``meta_updates`` merges keys into the ``_meta`` block within the same
    transaction — used by the discovery CLI to keep _meta.region /
    _meta.verified truthful for the file it actually wrote. It may be a
    plain dict, or a callable ``(current_meta, limits_after_update) -> dict``
    for updates that must be computed against the file's CURRENT state under
    the lock (e.g. merging per-shape verification dates race-free).

    ``region`` (when known) enforces the region invariant UNDER THE LOCK on
    every update: the target file resolves region-keyed (see _limits_path),
    a mismatched ``_meta.region`` raises (message carries
    REGION_MISMATCH_MARKER), and the written file is stamped with the region
    so lazily-created regional tables are labeled from their first write.
    """
    path = _limits_path(config_path, region=region)
    with _InterprocessFileLock(str(path)):
        raw = _read_limits_file(path, required=False)
        current_meta = raw.get("_meta") if isinstance(raw.get("_meta"), dict) else {}
        if region and not replace:
            existing_region = current_meta.get("region")
            if existing_region and existing_region != region:
                raise ShapeMappingError(
                    f"{REGION_MISMATCH_MARKER}: limits file {path} is labeled "
                    f"region '{existing_region}' but this update targets "
                    f"'{region}' — refusing to mix regions")
        if meta_guard is not None:
            meta_guard(current_meta)
        if replace:
            meta = {}
            limits: dict = {}
        else:
            meta = {k: v for k, v in raw.items() if k.startswith("_")}
            limits = {k: v for k, v in raw.items()
                      if not k.startswith("_") and isinstance(v, dict)}
        updater(limits)
        if meta_updates:
            updates = (meta_updates(dict(current_meta), limits)
                       if callable(meta_updates) else meta_updates)
            if updates:
                meta.setdefault("_meta", {})
                if isinstance(meta["_meta"], dict):
                    meta["_meta"].update(updates)
        if region:
            meta.setdefault("_meta", {})
            if isinstance(meta["_meta"], dict):
                meta["_meta"].setdefault("region", region)
        out = dict(meta)
        out.update({k: v for k, v in limits.items() if not k.startswith("_")})
        _atomic_write_json(path, out)
    return limits


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ShapeAdjustment:
    """One field the normalizer changed, with the reason — for reports/logs."""
    field_name: str
    requested: float
    applied: float
    reason: str


@dataclass(frozen=True)
class NormalizedShape:
    shape: str
    ocpus: int
    memory_gb: int
    gpus: int = 0
    adjustments: list = field(default_factory=list)

    @property
    def was_adjusted(self) -> bool:
        return bool(self.adjustments)

    def to_shape_config(self) -> dict:
        """The exact ``driverShapeConfig``/``workerShapeConfig`` REST payload."""
        return {"ocpus": self.ocpus, "memoryInGBs": self.memory_gb, "gpus": self.gpus}

    def describe(self) -> str:
        if not self.adjustments:
            return f"{self.shape}: {self.ocpus} OCPU / {self.memory_gb} GB (unchanged)"
        parts = "; ".join(
            f"{a.field_name} {a.requested:g}->{a.applied:g} ({a.reason})"
            for a in self.adjustments
        )
        return f"{self.shape}: {self.ocpus} OCPU / {self.memory_gb} GB [adjusted: {parts}]"


class ShapeMappingError(ValueError):
    """Raised when a request cannot be normalized into any valid combo."""


def _snap_up(value: float, valid: list) -> int:
    """Smallest valid entry >= value, else the largest valid entry."""
    candidates = [v for v in sorted(valid) if v >= value]
    return int(candidates[0]) if candidates else int(max(valid))


def normalize_shape_config(
    ocpus: float,
    memory_gb: float,
    shape: str = "amd.generic",
    gpus: int = 0,
    limits: Optional[dict] = None,
) -> NormalizedShape:
    """Snap (ocpus, memory_gb) onto a valid AIDP combo for ``shape``.

    AIDP only accepts discrete values (both OCPU count and memory), so this
    snaps UP to the next valid step — the workload never gets less than it
    asked for — unless the request exceeds the maximum, in which case the
    largest valid value is used. Every change is recorded in ``adjustments``.

    Raises ShapeMappingError for unknown shapes or inconsistent limit tables.
    """
    all_limits = limits or load_shape_limits()
    if shape not in all_limits:
        raise ShapeMappingError(
            f"Unknown shape '{shape}'. Known shapes: {sorted(all_limits)}"
        )
    rules = all_limits[shape]
    adjustments: list = []

    # --- GPU shapes: snap to the nearest fixed bundle -----------------------
    if "fixed_combos" in rules:
        combos = rules["fixed_combos"]
        want_gpus = max(1, int(gpus) or 1)
        combo = min(combos, key=lambda c: (abs(c["gpus"] - want_gpus), c["gpus"]))
        if combo["gpus"] != gpus:
            adjustments.append(ShapeAdjustment(
                "gpus", gpus, combo["gpus"], "GPU shapes only support fixed bundles"))
        if combo["ocpus"] != ocpus:
            adjustments.append(ShapeAdjustment(
                "ocpus", ocpus, combo["ocpus"],
                f"{combo['gpus']} GPU bundle is fixed at {combo['ocpus']} OCPU"))
        mem = int(combo.get("memoryInGBs", memory_gb) or memory_gb)
        if mem != memory_gb:
            adjustments.append(ShapeAdjustment(
                "memory_gb", memory_gb, mem, "fixed GPU bundle memory"))
        return NormalizedShape(shape, combo["ocpus"], mem, combo["gpus"], adjustments)

    ocpus_valid = sorted(int(v) for v in rules.get("ocpus_valid", []))
    memory_by_ocpu = rules.get("memory_by_ocpu", {})

    # --- OCPU: snap up to the next valid count ------------------------------
    # A table entry may be PARTIAL (e.g. built incrementally by the self-heal
    # path from one 400 message): without an ocpus_valid list we keep the
    # requested count (rounded up to a whole number) and only validate memory.
    if ocpus_valid:
        oc = _snap_up(ocpus, ocpus_valid)
        if oc != ocpus:
            if ocpus > max(ocpus_valid):
                reason = f"above shape maximum of {max(ocpus_valid)} OCPU"
            else:
                reason = f"OCPU count must be one of {ocpus_valid} (snapped up)"
            adjustments.append(ShapeAdjustment("ocpus", ocpus, oc, reason))
    else:
        oc = int(math.ceil(ocpus))
        if oc != ocpus:
            adjustments.append(ShapeAdjustment(
                "ocpus", ocpus, oc, "OCPUs must be a whole number (rounded up)"))

    # --- Memory: snap up within the valid list for that OCPU count ----------
    valid_mem = memory_by_ocpu.get(str(oc)) or memory_by_ocpu.get(oc)
    if not valid_mem:
        raise ShapeMappingError(
            f"Limits table for '{shape}' has no memory list for {oc} OCPU — "
            f"regenerate the region's aidp_shape_limits.<region>.json with "
            f"discover_shape_limits.py"
        )
    # Enforce the schema-level global floor on top of the per-OCPU list
    # (live-verified: the API lists 8 GB for 1 OCPU but rejects < 16 GB).
    effective_mem = [v for v in valid_mem if v >= GLOBAL_MEMORY_GB_MIN] or valid_mem
    mem = _snap_up(memory_gb, effective_mem)
    if mem != memory_gb:
        if memory_gb > max(effective_mem):
            reason = (f"above maximum of {max(effective_mem)} GB "
                      f"for {oc} OCPU on {shape}")
        else:
            reason = (f"memory for {oc} OCPU on {shape} must be one of "
                      f"{effective_mem} (snapped up)")
        adjustments.append(ShapeAdjustment("memory_gb", memory_gb, mem, reason))

    return NormalizedShape(shape, oc, mem, 0, adjustments)


def normalize_cluster_settings(
    min_workers: int = 1,
    max_workers: int = 1,
    auto_termination_minutes: Optional[int] = 120,
    spark_version: str = "3.5.0",
) -> tuple:
    """Clamp cluster-level settings into AIDP's live-verified bounds.

    Returns (min_workers, max_workers, auto_termination_minutes,
    spark_version, adjustments).
    """
    adjustments: list = []
    mw = max(MIN_WORKER_COUNT, int(min_workers))
    if mw != min_workers:
        adjustments.append(ShapeAdjustment(
            "min_workers", min_workers, mw,
            f"AIDP requires minWorkerCount >= {MIN_WORKER_COUNT}"))
    xw = min(MAX_WORKER_COUNT, max(int(max_workers), mw))
    if xw != max_workers:
        reason = (f"maxWorkerCount must be <= {MAX_WORKER_COUNT}"
                  if max_workers > MAX_WORKER_COUNT
                  else "maxWorkerCount must be >= minWorkerCount")
        adjustments.append(ShapeAdjustment("max_workers", max_workers, xw, reason))

    att = auto_termination_minutes
    if att is not None:
        att_clamped = min(AUTO_TERMINATION_MAX, max(AUTO_TERMINATION_MIN, int(att)))
        if att_clamped != att:
            adjustments.append(ShapeAdjustment(
                "auto_termination_minutes", att, att_clamped,
                f"autoTerminationMinutes must be within "
                f"[{AUTO_TERMINATION_MIN}, {AUTO_TERMINATION_MAX}]"))
        att = att_clamped

    sv = spark_version
    if sv not in SUPPORTED_SPARK_VERSIONS:
        sv = SUPPORTED_SPARK_VERSIONS[-1]  # newest (3.5.0)
        adjustments.append(ShapeAdjustment(
            "spark_version", 0, 0,
            f"'{spark_version}' unsupported; supported: "
            f"{SUPPORTED_SPARK_VERSIONS} — using {sv}"))
    return mw, xw, att, sv, adjustments


# ---------------------------------------------------------------------------
# Self-healing: learn real limits from AIDP 400 validation messages
# ---------------------------------------------------------------------------

# Real message shapes (live-captured 2026-07-29):
#   Invalid driverShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].
#   Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2, 4, 8, 16, 32, 64].
#   Invalid executorShapeConfig.memoryInGBs.  Valid values are: [16, 32, 64].
#   ...memoryInGBs must be greater than or equal to 16
#   ...memoryInGBs must be less than or equal to 2000
_VALID_VALUES_RE = re.compile(
    r"Invalid\s+\w*ShapeConfig\.(memoryInGBs|ocpus)\.\s*Valid values are:\s*"
    r"\[([0-9,\s]+)\]", re.I)
_GE_RE = re.compile(r"memoryInGBs\s+must\s+be\s+greater\s+than\s+or\s+equal\s+to\s+(\d+)", re.I)
_LE_RE = re.compile(r"memoryInGBs\s+must\s+be\s+less\s+than\s+or\s+equal\s+to\s+(\d+)", re.I)


def parse_limits_from_error(error_text: str, ocpus: Optional[int] = None) -> dict:
    """Best-effort extraction of limits from an AIDP 400 message.

    Returns a partial dict with any of:
      - ``memory_valid_values`` / ``ocpus_valid`` (from "Valid values are: [...]")
      - ``memory_gb_min`` / ``memory_gb_max`` (from the >=16 / <=2000 bounds)
    Empty dict when nothing matched — callers should then surface the raw
    error instead of retrying blindly.
    """
    out: dict = {}
    for m in _VALID_VALUES_RE.finditer(error_text):
        vals = [int(x) for x in m.group(2).replace(" ", "").split(",") if x]
        if m.group(1).lower() == "memoryingbs":
            out["memory_valid_values"] = vals
        else:
            out["ocpus_valid"] = vals
    m = _GE_RE.search(error_text)
    if m:
        out["memory_gb_min"] = int(m.group(1))
    m = _LE_RE.search(error_text)
    if m:
        out["memory_gb_max"] = int(m.group(1))
    return out


def apply_learned_limits(limits: dict, shape: str, ocpus: int, learned: dict) -> bool:
    """Merge a parse_limits_from_error() result into a limits table in place.

    Returns True if anything changed (so the caller knows a retry makes sense).
    """
    changed = False
    entry = limits.setdefault(shape, {})
    if "ocpus_valid" in learned:
        if entry.get("ocpus_valid") != learned["ocpus_valid"]:
            entry["ocpus_valid"] = learned["ocpus_valid"]
            changed = True
    if "memory_valid_values" in learned and ocpus:
        by_ocpu = entry.setdefault("memory_by_ocpu", {})
        if by_ocpu.get(str(ocpus)) != learned["memory_valid_values"]:
            by_ocpu[str(ocpus)] = learned["memory_valid_values"]
            changed = True
    return changed
