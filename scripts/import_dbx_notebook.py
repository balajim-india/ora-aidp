#!/usr/bin/env python3
"""
Import (export) Databricks notebook(s) by path — INCLUDING notebook.run(<variable>)
children that dbx_export's static resolver skips (it only follows quoted-literal
paths) — and optionally upload them into AIDP under --target-base.

Reuses dbx_export's own tested components: DbxClient (proxy/host export),
AidpClient (target-base upload with guardrails), dbx_to_aidp_path (path mapping),
and extract_run_targets (%run + literal notebook.run). Adds only the missing bit:
resolving notebook.run(<variable>) via `<var> = "....ipynb"` assignments.

Read-only on Databricks.

From inside AIDP (proxy) -> uploads into AIDP TARGET_BASE:
  %run $CODE_BASE/scripts/import_dbx_notebook.py \
    --dbx-proxy $DBX_PROXY --target-base $TARGET_BASE --recursive \
    /Workspace/GIT/Hourly_Monitoring/master.ipynb

Local (direct host+token) -> saves .ipynb under --out:
  export DATABRICKS_HOST=... DATABRICKS_TOKEN=...
  python3 scripts/import_dbx_notebook.py <path> --recursive --out ./dbx_missing
"""
from __future__ import annotations
import argparse, json, os, posixpath, re, sys

DEFAULT_LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_OCI_PROFILE = "NAVI"


def _load_dbx_export(code_base):
    """Put CODE_BASE on sys.path and import dbx_export's reusable pieces."""
    cb = code_base or os.environ.get("CODE_BASE") or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if cb not in sys.path:
        sys.path.insert(0, cb)
    from dbx_export.dbx_client import DbxClient, DbxConfig, DbxExportError
    from dbx_export.aidp_client import AidpClient, AidpConfig
    from dbx_export.sanitizer import dbx_to_aidp_path, KIND_NOTEBOOK
    from dbx_export.dependency_resolver import extract_run_targets, _resolve_run_target
    from dbx_export.auth import get_oci_signer
    return dict(DbxClient=DbxClient, DbxConfig=DbxConfig, DbxExportError=DbxExportError,
                AidpClient=AidpClient, AidpConfig=AidpConfig, dbx_to_aidp_path=dbx_to_aidp_path,
                KIND_NOTEBOOK=KIND_NOTEBOOK, extract_run_targets=extract_run_targets,
                _resolve_run_target=_resolve_run_target, get_oci_signer=get_oci_signer)


def resolve_variable_runs(nb_dict, canonical_path, resolve_target):
    """Resolve notebook.run(<variable>, ...) targets dbx_export can't.
    Builds var->literal-path map from `<var> = "....ipynb"` assignments across the
    whole notebook (covers if/else branches), then maps bare-identifier
    notebook.run(<var>) calls to those literals. Returns (canonical_paths, warnings)."""
    parent_dir = posixpath.dirname(canonical_path)
    full = "\n".join(
        ("".join(c.get("source", [])) if isinstance(c.get("source"), list) else (c.get("source") or ""))
        for c in nb_dict.get("cells", []) if c.get("cell_type") == "code"
    )
    varmap: dict[str, set] = {}
    for m in re.finditer(r'(\w+)\s*=\s*[\'"]([^\'"]+)[\'"]', full):
        v = m.group(2)
        if v.endswith(".ipynb") or v.startswith("/Workspace") or v.startswith("/Users") or v.startswith("/Repos"):
            varmap.setdefault(m.group(1), set()).add(v)
    deps, warn = set(), []
    for m in re.finditer(r'notebook\.run\s*\(\s*([A-Za-z_]\w*)\s*[,\)]', full):
        var = m.group(1)
        if var in varmap:
            for lit in varmap[var]:
                t = resolve_target(lit, parent_dir)
                if t:
                    deps.add(t)
        else:
            warn.append(f"{canonical_path}: notebook.run({var}) — no literal assignment found; unresolved")
    return deps, warn


def _aidp_target_exists(aidp, dest, is_notebook):
    """True if a notebook/file already exists at dest. On ANY uncertainty (probe
    error) returns True — fail-safe: we never overwrite when we can't confirm absence."""
    import urllib.parse
    import requests as _rq
    try:
        if is_notebook:
            return aidp.get_notebook(dest) is not None
        r = _rq.get(f"{aidp.config.ws}/objects?path={urllib.parse.quote(dest, safe='')}",
                    auth=aidp.signer, timeout=60)
        return r.status_code != 404          # 200/other -> treat as exists (safe)
    except Exception:
        return True                          # can't verify -> assume exists -> do NOT write


def main():
    ap = argparse.ArgumentParser(description="Export DBX notebook(s) + %%run/notebook.run deps; upload to AIDP target-base or save local.")
    ap.add_argument("paths", nargs="+", help="notebook path(s) (AIDP /Workspace/... or DBX /Users/...)")
    ap.add_argument("--dbx-proxy", default=os.environ.get("DBX_PROXY"), help="DBX proxy host:port (env DBX_PROXY) - from inside AIDP")
    ap.add_argument("--dbx-host", default=os.environ.get("DATABRICKS_HOST"), help="DBX host (env DATABRICKS_HOST) - direct")
    ap.add_argument("--dbx-token", default=os.environ.get("DATABRICKS_TOKEN"), help="DBX PAT (env DATABRICKS_TOKEN)")
    ap.add_argument("--target-base", default=os.environ.get("TARGET_BASE"), help="AIDP dest base; if set, uploads into AIDP")
    ap.add_argument("--prefix", default="ai_tool")
    ap.add_argument("--lake-ocid", default=DEFAULT_LAKE_OCID)
    ap.add_argument("--workspace-id", default=DEFAULT_WORKSPACE_ID)
    ap.add_argument("--oci-profile", default=DEFAULT_OCI_PROFILE)
    ap.add_argument("--oci-config-path", default=os.environ.get("OCI_CONFIG"), help="OCI config path (inside AIDP: e.g. /Workspace/sachin-connection-keys/Config)")
    ap.add_argument("--code-base", default=os.environ.get("CODE_BASE"), help="repo root containing dbx_export/ (default: parent of this script)")
    ap.add_argument("--out", default=None, help="local dir if NOT uploading to --target-base (default ./dbx_missing)")
    ap.add_argument("--recursive", action="store_true", help="also export %%run / notebook.run deps (incl. variable paths)")
    ap.add_argument("--overwrite", action="store_true", help="overwrite existing target notebooks/files (DEFAULT: skip existing, never overwrite)")
    a = ap.parse_args()

    if not (a.dbx_proxy or (a.dbx_host and a.dbx_token)):
        print("ERROR: need --dbx-proxy (env DBX_PROXY)  OR  --dbx-host + --dbx-token")
        return 1
    if not a.target_base and not a.out:
        a.out = "./dbx_missing"

    M = _load_dbx_export(a.code_base)
    dbx = M["DbxClient"](M["DbxConfig"](host=a.dbx_host, token=a.dbx_token, proxy=a.dbx_proxy))
    aidp = None
    if a.target_base:
        _oci_cfg, signer = M["get_oci_signer"](a.oci_profile, a.oci_config_path)   # returns (config, signer)
        aidp = M["AidpClient"](signer=signer, config=M["AidpConfig"](
            lake_ocid=a.lake_ocid, workspace_id=a.workspace_id, target_base=a.target_base, prefix=a.prefix))
    canon = M["_resolve_run_target"]

    queue = [canon(p, "/") for p in a.paths]
    seen, saved, skipped, missing, warns = set(), [], [], [], []
    while queue:
        cp = queue.pop(0)
        if not cp or cp in seen:
            continue
        seen.add(cp)
        try:
            ef = dbx.export_notebook(cp)
        except M["DbxExportError"] as e:
            missing.append(f"{cp}  ({e})"); print(f"  [MISSING] {cp}"); continue
        except Exception as e:
            missing.append(f"{cp}  ({type(e).__name__}: {e})"); print(f"  [ERR] {cp}: {repr(e)[:100]}"); continue
        content = ef.content
        # Recurse FIRST (uses exported content) so deps are discovered even when the
        # notebook itself is skipped-because-exists below.
        if a.recursive and ef.is_notebook:
            try:
                nb = json.loads(content)
            except Exception:
                nb = {}
            for t in M["extract_run_targets"](nb, cp):     # %run + literal notebook.run (dbx_export)
                queue.append(t)
            dv, wv = resolve_variable_runs(nb, cp, canon)   # notebook.run(<variable>) - our addition
            queue.extend(dv); warns.extend(wv)
        # Write — but NEVER overwrite an existing target unless --overwrite.
        try:
            if aidp:
                dest = M["dbx_to_aidp_path"](cp, a.target_base, M["KIND_NOTEBOOK"])
                if not a.overwrite and _aidp_target_exists(aidp, dest, ef.is_notebook):
                    skipped.append(dest); print(f"  [SKIP exists] {dest}"); continue
                if ef.is_notebook:
                    aidp.put_notebook(dest, json.loads(content))
                else:
                    aidp.upload_file(dest, content)
                saved.append(dest); print(f"  [AIDP] {dest}")
            else:
                local = os.path.join(a.out, cp.lstrip("/") + (".ipynb" if ef.is_notebook else ef.extension))
                if not a.overwrite and os.path.exists(local):
                    skipped.append(local); print(f"  [SKIP exists] {local}"); continue
                os.makedirs(os.path.dirname(local) or ".", exist_ok=True)
                with open(local, "wb") as f:
                    f.write(content)
                saved.append(local); print(f"  [local] {local}")
        except Exception as e:
            missing.append(f"{cp}  (write failed: {type(e).__name__}: {e})"); print(f"  [WRITE-ERR] {cp}: {repr(e)[:120]}")

    mode = "OVERWRITE" if a.overwrite else "no-overwrite (existing targets skipped)"
    print(f"\n=== done [{mode}]: {len(saved)} written, {len(skipped)} skipped(exists), {len(missing)} missing, {len(warns)} unresolved ===")
    for s in skipped:
        print("  SKIPPED (already exists, NOT overwritten):", s)
    for w in warns:
        print("  UNRESOLVED:", w)
    for m in missing:
        print("  MISSING:", m)
    return 0 if not missing else 1


# %run-friendly (matches dbx_export/run.py): run at module level when this file is
# the invoked entrypoint — via `python3 script.py ...` OR AIDP `%run script.py ...`
# (where __name__ is not "__main__") — but NOT on a bare `import` (sys.argv[0] then
# won't be this script). Never sys.exit: print the code so the AIDP kernel survives.
_ENTRY = bool(sys.argv) and os.path.basename(sys.argv[0]).startswith("import_dbx_notebook")
if __name__ == "__main__" or _ENTRY:
    try:
        _rc = main()
    except SystemExit as _e:      # argparse --help / bad-arg exits
        _rc = _e.code
    print(f"\n[import_dbx_notebook] exit code: {_rc}")
