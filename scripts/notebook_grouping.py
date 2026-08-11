"""Cell-preserving grouping metadata for staged notebook migration.

Groups are a conversion-context optimisation only.  They never merge physical
notebook cells: the returned plan always refers to the original cell indexes,
so a staged notebook remains directly runnable in its original order.
"""
from __future__ import annotations

from typing import Any


_HARD_MAGICS = ("%run", "%sh", "%pip", "%fs", "%r", "%md")
_LANGUAGE_MAGICS = {
    "%scala": "scala", "%sql": "sql", "%python": "python",
    "%pyspark": "python",
}


def cell_language(cell: dict[str, Any], default_language: str = "python") -> str:
    """Return the executable language without modifying the cell."""
    if cell.get("cell_type") != "code":
        return "noncode"
    source = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else str(cell.get("source") or "")
    head = source.lstrip().lower()
    for magic, language in _LANGUAGE_MAGICS.items():
        if head.startswith(magic):
            return language
    if head.startswith(_HARD_MAGICS):
        return "barrier"
    return default_language or "python"


def _is_side_effecting(plan: dict[str, Any], source: str = "") -> bool:
    action = str(plan.get("action", "")).lower()
    if any(token in action for token in ("write", "notification", "skip", "run")):
        return True
    lowered = source.lower()
    return any(token in lowered for token in (
        ".write.", ".save(", ".saveastable(", "insert into", "merge into",
        ".writestream", "delete from", "update ", "notebook.run(", "notebook.exit(",
        "chat_postmessage", "requests.post(",
    ))


def build_groups(cells: list[dict[str, Any]], plans: list[dict[str, Any]],
                 default_language: str = "python", max_cells: int = 5,
                 max_chars: int = 24000) -> list[dict[str, Any]]:
    """Build conservative, contiguous conversion groups.

    A group contains only same-language, non-side-effecting executable cells.
    SQL and Scala are intentionally single-cell groups in the first rollout:
    their existing migration paths have language-specific execution semantics.
    """
    groups: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for index, cell in enumerate(cells):
        plan = plans[index] if index < len(plans) else {}
        language = cell_language(cell, default_language)
        source = "".join(cell.get("source", [])) if isinstance(cell.get("source"), list) else str(cell.get("source") or "")
        safe_python = language == "python" and source.strip() and not _is_side_effecting(plan, source)
        can_extend = (
            safe_python and current is not None and current["language"] == language
            and len(current["cells"]) < max_cells
            and current["source_chars"] + len(source) <= max_chars
        )
        if can_extend:
            current["cells"].append(index)
            current["source_chars"] += len(source)
            continue
        current = None
        if safe_python:
            current = {
                "id": f"py-{len(groups) + 1:03d}", "language": language,
                "cells": [index], "source_chars": len(source),
                "strategy": "grouped_context_cell_execution",
            }
            groups.append(current)
        elif language in ("sql", "scala") and source.strip():
            groups.append({
                "id": f"{language}-{len(groups) + 1:03d}", "language": language,
                "cells": [index], "source_chars": len(source),
                "strategy": "language_specific_cell_execution",
            })
    return groups


def attach_group_metadata(notebook: dict[str, Any], groups: list[dict[str, Any]],
                          source_path: str, source_sha256: str) -> None:
    """Record provenance without adding, removing, or reordering cells."""
    metadata = notebook.setdefault("metadata", {})
    metadata["aidp_migration"] = {
        "source_path": source_path,
        "source_sha256": source_sha256,
        "groups": groups,
        "cell_order": list(range(len(notebook.get("cells", [])))),
    }
