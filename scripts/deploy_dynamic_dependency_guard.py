#!/usr/bin/env python3
"""Deploy the dynamic-notebook dependency guard without changing other code."""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path.insert(0, str(CODEX_ROOT))

from create_gpu_emh_dl_cluster import BASE, CONFIG, OciSigner, api  # noqa: E402


BACKUPS = REPO / "reports" / "deployment_backups"
TARGETS = (
    "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
    "/Workspace/testing/param/AI_TOOL/dbx_export/dependency_resolver.py",
)


def sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def patch_job_migrate(source: str) -> str:
    source = source.replace("\r\n", "\n")
    anchor = '''    _default_lang = notebook_default_language(nb)

    deps = []
'''
    replacement = '''    _default_lang = notebook_default_language(nb)

    # Loose path-literal discovery is valid only for genuinely dynamic
    # notebook.run(path_var, ...) dispatch. Without this gate, ordinary
    # workspace data paths become phantom notebook dependencies.
    _dynamic_notebook_run = re.compile(
        r'(?:dbutils|oidlUtils)\\.notebook\\.run\\s*\\(\\s*(?!["\\'])'
    )
    _active_sources = []
    for _cell in nb.get("cells", []):
        if _cell.get("cell_type") != "code":
            continue
        _raw = "".join(_cell.get("source", []))
        _lang = detect_cell_language(_raw, _default_lang)
        _active_sources.append(strip_comment_lines(_raw, _lang))
    _has_dynamic_notebook_run = any(
        _dynamic_notebook_run.search(_source) for _source in _active_sources
    )

    deps = []
'''
    if anchor not in source:
        raise RuntimeError("job_migrate precompute anchor not found")
    source = source.replace(anchor, replacement, 1)
    old = "        if _tree is not None:\n            _NON_NB_EXTS = "
    new = "        if _tree is not None and _has_dynamic_notebook_run:\n            _NON_NB_EXTS = "
    if old not in source:
        raise RuntimeError("job_migrate loose-scan anchor not found")
    return source.replace(old, new, 1)


def patch_dependency_resolver(source: str) -> str:
    source = source.replace("\r\n", "\n")
    anchor = '''_NOTEBOOK_RUN_CALL_RE = re.compile(
    r'(?:dbutils|oidlUtils)\\.notebook\\.run\\s*\\(\\s*(.)'
)
'''
    replacement = anchor + '''
_DYNAMIC_NOTEBOOK_RUN_RE = re.compile(
    r'(?:dbutils|oidlUtils)\\.notebook\\.run\\s*\\(\\s*(?!["\\'])'
)
'''
    if anchor not in source:
        raise RuntimeError("dependency_resolver regex anchor not found")
    source = source.replace(anchor, replacement, 1)

    anchor = "    var_literals: Dict[str, List[str]] = {}\n"
    replacement = anchor + '''
    # Notebook-level so dispatch tables and the dynamic call may be in
    # different cells; commented calls do not enable the heuristic.
    has_dynamic_notebook_run = any(
        _DYNAMIC_NOTEBOOK_RUN_RE.search(
            _active_source("".join(cell.get("source", [])))
        )
        for cell in nb_dict.get("cells", [])
        if cell.get("cell_type") == "code"
    )
'''
    if anchor not in source:
        raise RuntimeError("dependency_resolver precompute anchor not found")
    source = source.replace(anchor, replacement, 1)

    old = "        for _node in ast.walk(tree):\n"
    new = "        for _node in ast.walk(tree) if has_dynamic_notebook_run else ():\n"
    if old not in source:
        raise RuntimeError("dependency_resolver loose-scan anchor not found")
    return source.replace(old, new, 1)


def upload(session: requests.Session, path: str, content: bytes) -> None:
    response = api(
        session,
        "POST",
        f"{BASE}/objects",
        data=content,
        headers={
            "accept": "application/x-yaml",
            "content-type": "application/x-yaml",
            "path": path,
            "type": "FILE",
            "is-overwrite": "true",
            "is-upload-file-base64-encoded": "false",
            "opc-retry-token": uuid.uuid4().hex,
        },
    )
    response.raise_for_status()


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    BACKUPS.mkdir(parents=True, exist_ok=True)
    results = []
    patchers = (patch_job_migrate, patch_dependency_resolver)

    for remote, patcher in zip(TARGETS, patchers):
        url = f"{BASE}/objects/{quote(remote, safe='')}"
        original = api(
            session, "GET", url, headers={"accept": "application/x-yaml"}
        ).content
        backup = BACKUPS / f"{Path(remote).stem}_before_dynamic_dep_guard_{stamp}.py"
        backup.write_bytes(original)
        updated = patcher(original.decode("utf-8")).encode("utf-8")
        compile(updated, remote, "exec")
        upload(session, remote, updated)
        verified = api(
            session, "GET", url, headers={"accept": "application/x-yaml"}
        ).content
        if sha(verified) != sha(updated):
            raise RuntimeError(f"SHA mismatch after deploying {remote}")
        results.append({
            "remote": remote,
            "backup": str(backup),
            "before_sha256": sha(original),
            "after_sha256": sha(updated),
            "verified": True,
        })
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
