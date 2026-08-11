"""Path / name sanitization + target-base guardrails.

Single source of truth for two concerns:
  (a) turning DBX names / paths into AIDP-safe names (spaces/plus -> underscore, etc.)
  (b) computing the final AIDP target path under <target-base> and asserting
      that every write the rest of the codebase performs stays inside the
      export namespace.

If sanitizer.assert_under_target_base() raises, the export aborts before
any AIDP API call goes out — this is the foundation of the "no impact on
existing notebooks/workflows/clusters" guarantee.
"""

from __future__ import annotations

import posixpath
import re
from typing import Literal


def rewrite_embedded_workspace_ref(target: str) -> str:
    """Normalize a %run target that embeds an absolute workspace path.

    A relative %run in a git-backed notebook (e.g. ``Users/x@y.com/nb``) gets
    joined onto the parent's repo dir, yielding an EMBEDDED workspace path like
    ``/Workspace/<repo>/HelperFunctions/Users/x@y.com/nb`` that doesn't exist in
    the repo. If the target contains a ``/Users//Repos//Shared/`` segment past
    position 0, rewrite it to that absolute workspace path. Repeat until the
    path is stable: dependency scans can prepend both the export root and the
    parent notebook owner, producing more than one embedded workspace root.
    The deepest root is the actual absolute reference. Otherwise return the
    target unchanged.

    Single source of truth — used by dependency_resolver (dbx_export) and
    build_dag_from_workflow so all %run resolvers agree.

    LIMITATION: matching is purely lexical on the ``/Users/``, ``/Repos/`` and
    ``/Shared/`` segments. A repo that contains a folder literally named
    ``Users``/``Repos``/``Shared`` past position 0 would have its %run target
    incorrectly truncated at that segment. Low likelihood (these are reserved
    workspace roots), but callers should be aware.
    """
    current = target
    while True:
        best = -1
        for root in ("/Users/", "/Repos/", "/Shared/"):
            # Start at position 1 so an already-rooted path such as
            # ``/Users/owner/Users/actual/notebook`` can still detect the
            # second, embedded workspace root.
            idx = current.find(root, 1)
            if idx > 0 and (best == -1 or idx < best):
                best = idx
        if best <= 0:
            return current
        current = current[best:]

# Buckets under <target-base>/  — every artifact lives in exactly one.
KIND_NOTEBOOK = "notebook"
KIND_JAR = "jar"
KIND_WHL = "whl"
KIND_INIT_SCRIPT = "init_script"
KIND_REQUIREMENTS = "requirements"
KIND_CONFIG = "config"

Kind = Literal["notebook", "jar", "whl", "init_script", "requirements", "config"]

_BUCKET_FOR_KIND = {
    KIND_NOTEBOOK: "notebooks",
    KIND_JAR: "jars",
    KIND_WHL: "python_dependencies",
    KIND_INIT_SCRIPT: "init_scripts",
    KIND_REQUIREMENTS: "python_dependencies",
    KIND_CONFIG: "configs",
}


def sanitize_segment(s: str) -> str:
    """Sanitize a single path segment or display name.

    Replaces spaces, plus signs, dashes, and parentheses with underscores,
    collapses repeated underscores, and strips leading/trailing punctuation.
    AIDP rejects ``+`` in workspace object names even though Databricks allows
    it. Preserves dots so '.ipynb' / '.jar' extensions survive.
    """
    if not s:
        return s
    out = s.translate(
        str.maketrans({" ": "_", "+": "_", "-": "_", "(": "_", ")": "_"})
    )
    out = re.sub(r"_+", "_", out)
    out = out.strip("_")
    # AIDP reserves the workspace-root name: a MID-PATH folder segment named
    # exactly "Workspace" (capital W) cannot hold sub-folders — notebook saves
    # under it fail with a misleading HTTP 409 "Directory already exists".
    # Deps mirror the original /Workspace/... source path, producing
    # .../deps/Workspace/Users/... which trips this. Rename the reserved
    # segment so it no longer collides. Applied uniformly via dbx_to_aidp_path,
    # so upload targets and rewritten %run/notebook.run references stay in sync.
    if out == "Workspace":
        out = "Workspace_"
    return out


def sanitize_path(p: str) -> str:
    """Sanitize each segment of a slash-separated path, preserving structure.

    Collapses '//', resolves '..' and '.' via posixpath.normpath. Does not
    add or strip a leading '/'.
    """
    if not p:
        return p
    leading_slash = p.startswith("/")
    segments = [sanitize_segment(seg) for seg in p.split("/") if seg]
    joined = "/".join(segments)
    joined = posixpath.normpath(joined) if joined else ""
    return ("/" + joined) if leading_slash else joined


def sanitize_workflow_name(name: str, prefix: str) -> str:
    """Return an AIDP-safe workflow resource name under ``prefix``.

    Workspace paths may legitimately contain characters such as ``@`` and
    ``.`` so :func:`sanitize_segment` intentionally preserves them.  AIDP
    workflow and cluster resource names are stricter: they must start with a
    letter and may contain only letters, digits, underscores, and slashes.
    Apply that resource-specific rule here instead of tightening path
    sanitization globally.
    """
    base = _sanitize_resource_name(name)
    return f"{prefix}_{base}" if not base.startswith(f"{prefix}_") else base


def sanitize_cluster_name(name: str, prefix: str) -> str:
    """ai_tool_<sanitized>. Same rules as workflow name."""
    base = _sanitize_resource_name(name)
    return f"{prefix}_{base}" if not base.startswith(f"{prefix}_") else base


def _sanitize_resource_name(name: str) -> str:
    """Sanitize the non-prefix part of an AIDP workflow/cluster name."""
    base = sanitize_segment(name)
    base = re.sub(r"[^A-Za-z0-9_/]", "_", base)
    base = re.sub(r"_+", "_", base)
    # Trim replacement punctuation at each slash boundary as well as at the
    # ends, avoiding names such as ``A_job_v2_/daily``.
    return "/".join(
        segment.strip("_") for segment in base.split("/") if segment.strip("_")
    )


def sanitize_task_key(key: str) -> str:
    """Task keys allow underscores. Reference uses translate('-()', '___')."""
    return key.translate(
        str.maketrans({"-": "_", "+": "_", "(": "_", ")": "_", " ": "_"})
    )


def normalize_workspace_path(p: str) -> str:
    """Ensure /Workspace/ prefix; normalize separators."""
    if not p:
        return p
    if not p.startswith("/Workspace/"):
        if p.startswith("Workspace/"):
            p = "/" + p
        elif p.startswith("/"):
            p = "/Workspace" + p
        else:
            p = "/Workspace/" + p
    # Collapse '//' and resolve '.' / '..' via posixpath.
    return posixpath.normpath(p)


def dbx_to_aidp_path(
    dbx_path: str,
    target_base: str,
    kind: Kind,
    is_git: bool = False,
    extension: str = ".ipynb",
) -> str:
    """Map a DBX path to its AIDP destination under <target-base>.

    DBX path is the canonical DBX REST form (no /Workspace/ prefix, no .ipynb
    suffix). Examples:
        /Users/foo@bar/MyNotebook
        /Optimiser_Utils/Randomizer trigger
        /Repos/foo@bar/my_repo/notebook

    For notebooks, the result mirrors the full DBX path under
    <target-base>/notebooks/ AND appends .ipynb (AIDP requires the extension).
    Git-backed notebooks (`is_git=True`) get an extra `GIT/` segment in their
    AIDP path so they're easy to identify (matches the reference notebook's
    fix_aidp_workspace_path pattern).

    For files (jar/whl/init/requirements/config), the result is flat under the
    appropriate bucket, keyed by sanitized basename.
    """
    target_base = normalize_workspace_path(target_base).rstrip("/")
    bucket = _BUCKET_FOR_KIND[kind]

    if kind == KIND_NOTEBOOK:
        # Strip /Workspace/ if caller passed it, and strip any existing file
        # extension (.ipynb/.py/.scala) before appending the desired one.
        rel = dbx_path
        if rel.startswith("/Workspace/"):
            rel = rel[len("/Workspace/"):]
        for known_ext in (".ipynb", ".py", ".scala", ".sql", ".r"):
            if rel.lower().endswith(known_ext):
                rel = rel[: -len(known_ext)]
                break
        rel = rel.lstrip("/")
        rel = sanitize_path(rel)
        if is_git:
            return f"{target_base}/{bucket}/GIT/{rel}{extension}"
        return f"{target_base}/{bucket}/{rel}{extension}"

    # File-kinds: flatten to basename.
    base = posixpath.basename(dbx_path) or "unnamed"
    base = sanitize_segment(base)
    return f"{target_base}/{bucket}/{base}"


# ─── Guardrails ──────────────────────────────────────────────────────


class TargetBaseViolation(RuntimeError):
    """Raised when a write would land outside <target-base>. Hard abort."""


def validate_target_base(target_base: str) -> str:
    """Reject target-base values that risk colliding with real workspaces.

    Strict on input format — does NOT silently wrap arbitrary paths. The CLI
    user must pass a `/Workspace/...` path explicitly.

    Must be at least 1 segment under /Workspace/, not in the reserved set:
        /Workspace/ai_dbx_exported            ✓
        /Workspace/team/ai_dbx_exported        ✓
        /Workspace/Users (or /Workspace/Users/*) ✗  (user-home root)
        /Workspace/Shared/*                    ✗
        /Workspace/Repos/*                     ✗
        /Workspace, /Workspace/                ✗
        /, /etc/passwd, etc.                   ✗
    Returns the normalized form.
    """
    if not isinstance(target_base, str) or not target_base.startswith("/Workspace/"):
        raise TargetBaseViolation(
            f"--target-base must start literally with /Workspace/: got {target_base!r}"
        )
    p = posixpath.normpath(target_base.rstrip("/"))
    if p == "/Workspace" or not p.startswith("/Workspace/"):
        raise TargetBaseViolation(
            f"--target-base must be a subdirectory of /Workspace/: got {target_base!r}"
        )
    after = p[len("/Workspace/"):]
    first = after.split("/", 1)[0]
    if first in {"Users", "Shared", "Repos"}:
        raise TargetBaseViolation(
            f"--target-base {p!r} starts with reserved root {first!r}; "
            f"pick something like /Workspace/ai_dbx_exported to keep "
            f"exported artifacts isolated"
        )
    return p


def assert_under_target_base(path: str, target_base: str, label: str = "path") -> None:
    """Raise TargetBaseViolation if path is not inside target_base.

    Called by aidp_client before every write. This is the load-bearing
    guardrail for isolation — bypass it and bugs can hit production paths.
    """
    norm_path = normalize_workspace_path(path).rstrip("/")
    norm_base = normalize_workspace_path(target_base).rstrip("/")
    if norm_path != norm_base and not norm_path.startswith(norm_base + "/"):
        raise TargetBaseViolation(
            f"Refusing write: {label}={norm_path!r} is not under "
            f"target_base={norm_base!r}"
        )


def assert_has_prefix(name: str, prefix: str, label: str = "name") -> None:
    """Raise if name does not start with `<prefix>_`. For workflows/clusters."""
    expected = f"{prefix}_"
    if not name.startswith(expected):
        raise TargetBaseViolation(
            f"Refusing create: {label}={name!r} does not start with "
            f"required prefix {expected!r}"
        )
