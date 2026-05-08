#!/usr/bin/env python3
"""
Cluster Lifecycle Management
=============================
Start/stop/poll AIDP compute clusters and ensure migration dependencies
are installed before connecting.

Uses the private AIDP data plane APIs:
  GET  /workspaces/{ws}/clusters/{key}              — cluster details + lifecycleState
  POST /workspaces/{ws}/clusters/{key}/actions/start — start cluster
  POST /workspaces/{ws}/clusters/{key}/actions/stop  — stop cluster
  GET  /workspaces/{ws}/clusters/{key}/libraries     — list installed libraries
  PATCH /workspaces/{ws}/clusters/{key}/libraries    — install libraries
"""

import asyncio
import os
import sys
import time

import oci
import requests as http_requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ─── AIDP Environment (same as other scripts) ──────────────────────────

AIDP_BASE = "https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831"
DATALAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
OCI_PROFILE = "NAVI"

# aidp_compat wheel: install path (used when nothing is installed yet) and a
# match prefix (used to recognize any already-installed aidp_compat version
# so we don't trigger a reinstall when the user has manually upgraded).
AIDP_COMPAT_WHL = "/Workspace/migration-dependencies/aidp_compat-0.5.0-py3-none-any.whl"
AIDP_COMPAT_PREFIX = "/Workspace/migration-dependencies/aidp_compat-"


def _is_aidp_compat_lib(path: str) -> bool:
    """Recognize any aidp_compat-*.whl version as 'installed'."""
    return path.startswith(AIDP_COMPAT_PREFIX) and path.endswith(".whl")

# ─── OCI Signer ────────────────────────────────────────────────────────

_SIGNER = None


def _get_signer():
    global _SIGNER
    if _SIGNER is None:
        config = oci.config.from_file(profile_name=OCI_PROFILE)
        _SIGNER = oci.signer.Signer(
            tenancy=config["tenancy"], user=config["user"],
            fingerprint=config["fingerprint"],
            private_key_file_location=config["key_file"],
        )
    return _SIGNER


def _cluster_url(cluster_id: str) -> str:
    return (f"{AIDP_BASE}/dataLakes/{DATALAKE_OCID}"
            f"/workspaces/{WORKSPACE_ID}/clusters/{cluster_id}")


def _libraries_url(cluster_id: str) -> str:
    return f"{_cluster_url(cluster_id)}/libraries"


# ─── Cluster State ─────────────────────────────────────────────────────


def get_cluster_state(cluster_id: str) -> str:
    """Get cluster lifecycleState. Returns e.g. 'ACTIVE', 'INACTIVE', 'CREATING', etc."""
    signer = _get_signer()
    resp = http_requests.get(
        _cluster_url(cluster_id), auth=signer,
        headers={"Accept": "application/json"})
    resp.raise_for_status()
    data = resp.json()
    return data.get("lifecycleState") or data.get("state") or "UNKNOWN"


def get_cluster_display_name(cluster_id: str) -> str:
    """Get cluster display name for logging."""
    signer = _get_signer()
    try:
        resp = http_requests.get(
            _cluster_url(cluster_id), auth=signer,
            headers={"Accept": "application/json"})
        resp.raise_for_status()
        return resp.json().get("displayName", cluster_id[:12])
    except Exception:
        return cluster_id[:12]


def start_cluster(cluster_id: str):
    """Start a stopped cluster. POST /actions/start."""
    signer = _get_signer()
    url = f"{_cluster_url(cluster_id)}/actions/start"
    resp = http_requests.post(
        url, auth=signer, json={},
        headers={"Content-Type": "application/json"})
    if resp.status_code >= 400:
        raise RuntimeError(
            f"Failed to start cluster {cluster_id}: "
            f"HTTP {resp.status_code} — {resp.text[:300]}")
    print(f"[cluster-lifecycle] Start request sent for {cluster_id[:12]}...", flush=True)


async def ensure_cluster_running(cluster_id: str, timeout: int = 1800):
    """Ensure cluster is ACTIVE. Start if needed, poll until ready.

    Args:
        cluster_id: AIDP cluster UUID
        timeout: max seconds to wait (default 30 min)

    Raises:
        RuntimeError if cluster doesn't become ACTIVE within timeout.
    """
    state = get_cluster_state(cluster_id)
    name = get_cluster_display_name(cluster_id)
    print(f"[cluster-lifecycle] Cluster {name} ({cluster_id[:12]}...): {state}", flush=True)

    if state == "ACTIVE":
        return

    if state in ("INACTIVE", "STOPPED"):
        start_cluster(cluster_id)
    elif state in ("CREATING", "STARTING", "UPDATING"):
        print(f"[cluster-lifecycle] Cluster is {state}, waiting...", flush=True)
    else:
        raise RuntimeError(
            f"Cluster {cluster_id} is in unexpected state '{state}' — "
            f"cannot auto-start. Please check the AIDP console.")

    # Poll until ACTIVE
    poll_interval = 30  # seconds
    elapsed = 0
    while elapsed < timeout:
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval
        state = get_cluster_state(cluster_id)
        mins = elapsed // 60
        secs = elapsed % 60
        print(f"[cluster-lifecycle] {name}: {state} ({mins}m{secs:02d}s / {timeout // 60}m)", flush=True)

        if state == "ACTIVE":
            print(f"[cluster-lifecycle] Cluster {name} is ACTIVE.", flush=True)
            return
        if state in ("FAILED", "DELETED", "DELETING"):
            raise RuntimeError(
                f"Cluster {cluster_id} entered state '{state}' — cannot proceed.")

    raise RuntimeError(
        f"Cluster {cluster_id} did not become ACTIVE within {timeout // 60} minutes "
        f"(last state: {state}).")


# ─── Library Management ────────────────────────────────────────────────


def get_installed_libraries(cluster_id: str) -> list:
    """List libraries installed on the cluster."""
    signer = _get_signer()
    resp = http_requests.get(
        _libraries_url(cluster_id), auth=signer,
        headers={"Accept": "application/json"})
    resp.raise_for_status()
    return resp.json().get("items", [])


def install_library(cluster_id: str, workspace_path: str):
    """Install a workspace file (whl, jar, requirements.txt) as a cluster library."""
    signer = _get_signer()
    body = {
        "items": [{
            "operation": "INSTALL",
            "type": "WORKSPACE_FILE",
            "path": workspace_path,
        }]
    }
    resp = http_requests.patch(
        _libraries_url(cluster_id), auth=signer,
        json=body, headers={"Content-Type": "application/json"})
    if resp.status_code >= 400:
        raise RuntimeError(
            f"Failed to install {workspace_path} on cluster {cluster_id}: "
            f"HTTP {resp.status_code} — {resp.text[:300]}")
    return resp.json()


async def ensure_aidp_compat_installed(cluster_id: str, timeout: int = 600):
    """Check if aidp_compat is installed on the cluster. Install if missing.

    Args:
        cluster_id: AIDP cluster UUID
        timeout: max seconds to wait for install (default 5 min)
    """
    libs = get_installed_libraries(cluster_id)
    matched_libs = [lib for lib in libs if _is_aidp_compat_lib(lib.get("path", ""))]
    # When multiple aidp_compat versions are listed (e.g. an old FAILED entry
    # alongside a new INSTALLED one after a manual upgrade), prefer the
    # INSTALLED/RESOLVED one so we don't clobber a working install.
    healthy = next((l for l in matched_libs if l.get("status", "") in ("INSTALLED", "RESOLVED")), None)
    pending = next((l for l in matched_libs if l.get("status", "") not in ("INSTALLED", "RESOLVED", "FAILED", "SKIPPED")), None)
    failed = next((l for l in matched_libs if l.get("status", "") in ("FAILED", "SKIPPED")), None)

    if healthy is not None:
        print(f"[cluster-lifecycle] aidp_compat already installed ({healthy.get('path','')}) on {cluster_id[:12]}...", flush=True)
        return
    elif pending is not None:
        # PENDING / INSTALLING — let the poll loop wait for it
        print(f"[cluster-lifecycle] aidp_compat ({pending.get('path','')}) status is {pending.get('status','')}, waiting...", flush=True)
    elif failed is not None:
        print(f"[cluster-lifecycle] aidp_compat ({failed.get('path','')}) status is {failed.get('status','')}, re-installing from {AIDP_COMPAT_WHL}...", flush=True)
        install_library(cluster_id, AIDP_COMPAT_WHL)
    else:
        print(f"[cluster-lifecycle] aidp_compat not found on {cluster_id[:12]}..., installing from {AIDP_COMPAT_WHL}...", flush=True)
        install_library(cluster_id, AIDP_COMPAT_WHL)

    # Poll until installed
    poll_interval = 15
    elapsed = 0
    while elapsed < timeout:
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval

        libs = get_installed_libraries(cluster_id)
        matched_libs = [lib for lib in libs if _is_aidp_compat_lib(lib.get("path", ""))]
        healthy = next((l for l in matched_libs if l.get("status", "") in ("INSTALLED", "RESOLVED")), None)
        pending = next((l for l in matched_libs if l.get("status", "") not in ("INSTALLED", "RESOLVED", "FAILED", "SKIPPED")), None)
        failed = next((l for l in matched_libs if l.get("status", "") in ("FAILED", "SKIPPED")), None)
        if healthy is not None:
            print(f"[cluster-lifecycle] aidp_compat installed successfully ({healthy.get('path','')}).", flush=True)
            return
        elif pending is not None:
            print(f"[cluster-lifecycle] aidp_compat ({pending.get('path','')}): {pending.get('status','')} ({elapsed}s / {timeout}s)", flush=True)
        elif failed is not None:
            msg = failed.get("stateMessage", "")
            raise RuntimeError(
                f"aidp_compat install FAILED on cluster {cluster_id} ({failed.get('path','')}): {msg}")
        else:
            # Library disappeared from list — re-install
            print(f"[cluster-lifecycle] aidp_compat disappeared, re-installing from {AIDP_COMPAT_WHL}...", flush=True)
            install_library(cluster_id, AIDP_COMPAT_WHL)

    print(f"[cluster-lifecycle] WARNING: aidp_compat install did not confirm "
          f"within {timeout}s. Proceeding anyway — bootstrap import will verify.", flush=True)


# ─── Requirements.txt Management ──────────────────────────────────────

# Fallback map: import name (lowercased) → pip package name.
# Used only when PyPI lookup fails or is unavailable.
_IMPORT_TO_PIP = {
    "sklearn": "scikit-learn",
    "cv2": "opencv-python",
    "pil": "Pillow",
    "yaml": "PyYAML",
    "bs4": "beautifulsoup4",
    "attr": "attrs",
    "dateutil": "python-dateutil",
    "google": "google-cloud-storage",
}

# Cache for PyPI lookups within a single run (avoids repeated HTTP calls)
_pypi_cache: dict = {}
_pypi_available: bool | None = None  # None = not tested yet


def _pypi_reachable() -> bool:
    """Quick one-time check if PyPI is reachable (cached for the process)."""
    global _pypi_available
    if _pypi_available is not None:
        return _pypi_available
    import urllib.request
    import urllib.error
    try:
        req = urllib.request.Request("https://pypi.org/pypi/pip/json", method="HEAD")
        urllib.request.urlopen(req, timeout=5)
        _pypi_available = True
    except (urllib.error.HTTPError, urllib.error.URLError, OSError):
        _pypi_available = False
        print("[cluster-lifecycle] WARNING: PyPI unreachable — using fallback mapping only", flush=True)
    return _pypi_available


def _pypi_exists(name: str) -> bool:
    """Check if a package name exists on PyPI. Returns False on any error."""
    import urllib.request
    import urllib.error
    try:
        req = urllib.request.Request(
            f"https://pypi.org/pypi/{name}/json",
            method="HEAD",
        )
        urllib.request.urlopen(req, timeout=5)
        return True
    except (urllib.error.HTTPError, urllib.error.URLError, OSError):
        return False


def _resolve_pip_name(import_name: str) -> str:
    """Resolve an import name to a pip package name.

    Strategy:
      1. Check known mapping first (pil→Pillow, cv2→opencv-python, etc.)
         These override PyPI because some stale/wrong packages exist under
         the import name (e.g. 'pil' on PyPI is the ancient PIL 1.1.6).
      2. If PyPI is reachable, validate the mapped/direct name exists
      3. If PyPI is unreachable, use the mapping or pass through as-is
         (same as old behavior — never blocks installs due to network)
    """
    lowered = import_name.strip().lower()

    if lowered in _pypi_cache:
        return _pypi_cache[lowered]

    # 1. Known mapping takes priority (authoritative overrides)
    mapped = _IMPORT_TO_PIP.get(lowered)

    if not _pypi_reachable():
        # Network down — use mapping if available, else pass through as-is
        result = mapped or lowered
        _pypi_cache[lowered] = result
        return result

    # 2. If mapped, validate mapped name on PyPI
    if mapped:
        if _pypi_exists(mapped):
            _pypi_cache[lowered] = mapped
            return mapped
        # Mapped name invalid on PyPI — warn but still use it (mapping is curated)
        print(f"[cluster-lifecycle] WARNING: mapped package '{mapped}' for import "
              f"'{import_name}' not found on PyPI — using anyway", flush=True)
        _pypi_cache[lowered] = mapped
        return mapped

    # 3. No mapping — validate import name directly on PyPI
    if _pypi_exists(lowered):
        _pypi_cache[lowered] = lowered
        return lowered

    # 4. Not on PyPI either — pass through with warning (let pip fail explicitly
    #    rather than silently skipping, which could mask a mapping we need to add)
    print(f"[cluster-lifecycle] WARNING: no PyPI package found for import "
          f"'{import_name}' — passing through as-is", flush=True)
    _pypi_cache[lowered] = lowered
    return lowered

# Standard library modules — never install these
_STDLIB = {
    "os", "sys", "json", "re", "io", "math", "time", "datetime", "collections",
    "functools", "itertools", "typing", "pathlib", "hashlib", "base64", "copy",
    "csv", "logging", "traceback", "subprocess", "tempfile", "shutil", "glob",
    "urllib", "http", "concurrent", "threading", "multiprocessing", "abc",
    "dataclasses", "enum", "struct", "pickle", "gzip", "zipfile", "contextlib",
    "operator", "decimal", "fractions", "warnings", "inspect", "ast", "textwrap",
    "string", "random", "secrets", "uuid", "socket", "ssl", "email", "html",
    "xml", "ctypes", "pprint", "builtins", "importlib", "types", "weakref",
    "array", "bisect", "heapq", "statistics", "cmath", "dis", "code", "codeop",
    "pdb", "profile", "timeit", "unittest", "doctest", "argparse", "getopt",
    "configparser", "tomllib", "shelve", "sqlite3", "platform", "signal",
    "select", "selectors", "mmap", "syslog", "queue", "asyncio",
}

# Packages that are part of the Spark runtime — already on cluster
_SPARK_BUILTIN = {
    "pyspark", "spark", "py4j", "dbutils",
}

# JVM package roots from Scala/Java imports — NOT Python packages.
# These leak in when %scala cells aren't filtered by the cell analyzer.
_JVM_ROOTS = {
    "java", "javax", "org", "scala", "com", "net", "io",
}

# Packages provided by aidp_compat — already installed
_AIDP_PROVIDED = {
    "aidp_compat", "aidp_dbutils", "oidlUtils",
}


async def ensure_requirements_installed(
    cluster_id: str,
    session,
    import_names: list,
    job_output_path: str,
    timeout: int = 600,
) -> list:
    """Check which imports are missing on the cluster and install via requirements.txt.

    Args:
        cluster_id: AIDP cluster UUID
        session: ClusterSession for running checks on cluster
        import_names: list of top-level import names from notebook analysis
        job_output_path: workspace path for this job (e.g. {OUTPUT_BASE}/{job_name})
        timeout: max seconds to wait for library install

    Returns:
        list of pip packages that were installed
    """
    # Filter to third-party packages only
    candidates = set()
    for name in import_names:
        stripped = name.strip()
        lowered = stripped.lower()
        if lowered in _STDLIB or lowered in _SPARK_BUILTIN or lowered in _AIDP_PROVIDED or lowered in _JVM_ROOTS:
            continue
        if not stripped or stripped.startswith("_"):
            continue
        candidates.add(stripped)  # preserve original case for importlib

    if not candidates:
        return []

    # Check which are actually missing on the cluster
    check_code = "import importlib\n"
    check_code += "missing = []\n"
    for mod in sorted(candidates):
        check_code += f"try:\n    importlib.import_module('{mod}')\nexcept ImportError:\n    missing.append('{mod}')\n"
    check_code += "print(','.join(missing) if missing else 'NONE')\n"

    from aidp_executor import format_outputs
    result = await session.execute(check_code, timeout=60)
    output = format_outputs(result.get("outputs", []))
    # Unwrap AIDP JSON wrapper
    try:
        import json as _json
        parsed = _json.loads(output)
        if isinstance(parsed, list) and parsed and "value" in parsed[0]:
            output = parsed[0]["value"]
    except Exception:
        pass
    output = output.strip()

    # Split on both commas and newlines — AIDP output can duplicate lines
    _parts = [p.strip() for p in output.replace('\n', ',').split(',') if p.strip()]
    # Filter out "NONE" sentinel
    _parts = [p for p in _parts if p != "NONE"]

    if not _parts:
        print(f"[cluster-lifecycle] All {len(candidates)} packages available on cluster.", flush=True)
        return []

    missing_imports = _parts
    if not missing_imports:
        return []

    # Resolve import names to validated PyPI package names
    pip_packages = []
    _seen_pkgs = set()
    for imp in missing_imports:
        pip_name = _resolve_pip_name(imp)
        if pip_name not in _seen_pkgs:
            _seen_pkgs.add(pip_name)
            pip_packages.append(pip_name)

    if not pip_packages:
        return []

    print(f"[cluster-lifecycle] Missing packages: {', '.join(pip_packages)}", flush=True)

    req_workspace_path = f"{job_output_path}/requirements.txt"

    # Read existing requirements.txt to build cumulative set
    read_code = (
        f"try:\n"
        f"    with open('{req_workspace_path}') as f:\n"
        f"        print(f.read())\n"
        f"except FileNotFoundError:\n"
        f"    print('EMPTY')\n"
    )
    from aidp_executor import format_outputs
    read_result = await session.execute(read_code, timeout=30)
    existing_content = format_outputs(read_result.get("outputs", []))
    try:
        import json as _json
        parsed = _json.loads(existing_content)
        if isinstance(parsed, list) and parsed and "value" in parsed[0]:
            existing_content = parsed[0]["value"]
    except Exception:
        pass
    existing_packages = set()
    if existing_content.strip() and existing_content.strip() != "EMPTY":
        for line in existing_content.strip().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and line != "EMPTY":
                existing_packages.add(line)

    # Check if all missing packages are already in requirements.txt —
    # they were installed previously, no need to re-install
    new_packages = [p for p in pip_packages if p not in existing_packages]
    if not new_packages:
        print(f"[cluster-lifecycle] All missing packages already in requirements.txt — skipping install", flush=True)
        return []

    # Merge: existing + new (cumulative)
    all_packages = sorted(existing_packages | set(pip_packages))
    req_content = "\n".join(all_packages) + "\n"

    # Upload via session (workspace is writable from cluster)
    upload_code = (
        f"import os\n"
        f"os.makedirs(os.path.dirname('{req_workspace_path}'), exist_ok=True)\n"
        f"with open('{req_workspace_path}', 'w') as f:\n"
        f"    f.write({repr(req_content)})\n"
        f"print('OK')\n"
    )
    await session.execute(upload_code, timeout=30)
    print(f"[cluster-lifecycle] Wrote {req_workspace_path} ({len(all_packages)} total, {len(new_packages)} new: {', '.join(new_packages)})", flush=True)

    # Install via cluster libraries API
    install_library(cluster_id, req_workspace_path)
    print(f"[cluster-lifecycle] Install request sent for requirements.txt", flush=True)

    # Poll until installed
    await _poll_library_install(cluster_id, req_workspace_path, timeout)

    return pip_packages


async def install_missing_package(
    cluster_id: str,
    session,
    module_name: str,
    job_output_path: str,
    timeout: int = 600,
) -> bool:
    """Install a single missing package discovered at runtime.

    Reads existing requirements.txt, appends the new package, re-uploads,
    and re-installs via the cluster libraries API.

    Returns True if install succeeded.
    """
    pip_name = _resolve_pip_name(module_name)
    req_workspace_path = f"{job_output_path}/requirements.txt"

    # Read existing requirements from cluster
    read_code = (
        f"try:\n"
        f"    with open('{req_workspace_path}') as f:\n"
        f"        print(f.read())\n"
        f"except FileNotFoundError:\n"
        f"    print('EMPTY')\n"
    )
    from aidp_executor import format_outputs
    result = await session.execute(read_code, timeout=30)
    output = format_outputs(result.get("outputs", []))
    try:
        import json as _json
        parsed = _json.loads(output)
        if isinstance(parsed, list) and parsed and "value" in parsed[0]:
            output = parsed[0]["value"]
    except Exception:
        pass

    existing = set()
    if output.strip() and output.strip() != "EMPTY":
        existing = {line.strip() for line in output.strip().splitlines() if line.strip()}

    if pip_name in existing:
        print(f"[cluster-lifecycle] {pip_name} already in requirements.txt — re-installing", flush=True)
    else:
        existing.add(pip_name)
        print(f"[cluster-lifecycle] Adding {pip_name} to requirements.txt", flush=True)

    # Re-write and re-install
    req_content = "\n".join(sorted(existing)) + "\n"
    upload_code = (
        f"import os\n"
        f"os.makedirs(os.path.dirname('{req_workspace_path}'), exist_ok=True)\n"
        f"with open('{req_workspace_path}', 'w') as f:\n"
        f"    f.write({repr(req_content)})\n"
        f"print('OK')\n"
    )
    await session.execute(upload_code, timeout=30)

    install_library(cluster_id, req_workspace_path)
    print(f"[cluster-lifecycle] Re-install request sent for requirements.txt", flush=True)

    return await _poll_library_install(cluster_id, req_workspace_path, timeout)


async def _poll_library_install(cluster_id: str, library_path: str, timeout: int = 600) -> bool:
    """Poll until a library install completes. Returns True if successful."""
    poll_interval = 10
    elapsed = 0
    while elapsed < timeout:
        await asyncio.sleep(poll_interval)
        elapsed += poll_interval

        libs = get_installed_libraries(cluster_id)
        for lib in libs:
            if lib.get("path") == library_path:
                status = lib.get("status", "")
                if status in ("INSTALLED", "RESOLVED"):
                    print(f"[cluster-lifecycle] {library_path} installed successfully.", flush=True)
                    return True
                elif status == "FAILED":
                    msg = lib.get("stateMessage", "")
                    print(f"[cluster-lifecycle] WARNING: {library_path} install FAILED: {msg}", flush=True)
                    return False
                else:
                    print(f"[cluster-lifecycle] {library_path}: {status} ({elapsed}s / {timeout}s)", flush=True)
                break

    print(f"[cluster-lifecycle] WARNING: {library_path} install did not confirm "
          f"within {timeout}s.", flush=True)
    return False
