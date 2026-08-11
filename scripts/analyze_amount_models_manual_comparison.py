"""Compare manually fixed Amount Models notebooks with migrated outputs.

This is a read-only notebook analysis.  It consumes the local snapshots written
under reports/amount_models_manual_original_comparison and writes a concise
JSON + Markdown report beside them.  Notebook execution and remote writes are
intentionally out of scope.
"""

from __future__ import annotations

import difflib
import json
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REPORT_ROOT = ROOT / "reports" / "amount_models_manual_original_comparison"
PAIR_NAMES = (
    "Model_Monitoring_Base_Prep",
    "EMIOFFBOOKV1_PSI_CSI",
    "EMIOFFBOOKV1_STABLE_PSI_CSI",
    "TenureV5_PSI_CSI",
)

MANUAL_ROOT = "/Workspace/Users/ujjwal.jain@navi.com"
MIGRATED_ROOT = (
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com"
)

INTERESTING_PATTERNS = {
    "date_fallback": re.compile(
        r"available_dt|available_date|mlres_date_list|latest.*date|date_list\s*=",
        re.I,
    ),
    "empty_guard": re.compile(
        r"\.empty\b|\.rdd\.isEmpty|\bif\s+not\s+\w+|\bif\s+len\([^)]*\)\s*==\s*0",
        re.I,
    ),
    "display_api": re.compile(r"\.display\s*\(|\bdisplay\s*\(", re.I),
    "notebook_exit": re.compile(r"notebook\.exit|dbutils\.notebook\.exit", re.I),
    "path_translation": re.compile(r"translate_path|/Volumes/|dbfs:/|oci://", re.I),
    "psi_terminal": re.compile(
        r"seg1_psi_value|repeat_psi_value|topup_psi_value|unique_dates|EmptyDataError",
        re.I,
    ),
}


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def normalize(source: str) -> str:
    source = source.replace(MIGRATED_ROOT, MANUAL_ROOT)
    source = source.replace("\\r\\n", "\\n")
    source = re.sub(r"\s*#\s*Oracle tool modification:[^\n]*", "", source)
    source = re.sub(r"\s+", " ", source).strip()
    return source


def notebook_stats(notebook: dict) -> dict:
    cells = notebook.get("cells") or []
    errors = [
        index
        for index, cell in enumerate(cells)
        if any(out.get("output_type") == "error" for out in cell.get("outputs") or [])
    ]
    executed = [
        index
        for index, cell in enumerate(cells)
        if cell.get("execution_count") is not None or cell.get("outputs")
    ]
    return {
        "cells": len(cells),
        "code_cells": sum(cell.get("cell_type") == "code" for cell in cells),
        "markdown_cells": sum(cell.get("cell_type") == "markdown" for cell in cells),
        "executed_cells": len(executed),
        "error_cells": errors,
    }


def code_cells(notebook: dict) -> list[dict]:
    return [
        {"index": index, "source": source_text(cell)}
        for index, cell in enumerate(notebook.get("cells") or [])
        if cell.get("cell_type") == "code" and source_text(cell).strip()
    ]


def first_line(source: str, limit: int = 180) -> str:
    line = next((line.strip() for line in source.splitlines() if line.strip()), "")
    return line[:limit]


def greedy_pairs(manual: list[dict], migrated: list[dict]) -> list[dict]:
    candidates = []
    for mi, mcell in enumerate(manual):
        mnorm = normalize(mcell["source"])
        if not mnorm:
            continue
        for ti, tcell in enumerate(migrated):
            tnorm = normalize(tcell["source"])
            if not tnorm:
                continue
            if mnorm == tnorm:
                ratio = 1.0
            else:
                # Cheap rejection keeps the all-pairs comparison fast and avoids
                # pairing unrelated long SQL/plotting cells.
                mwords = set(re.findall(r"[A-Za-z_]\w+", mnorm))
                twords = set(re.findall(r"[A-Za-z_]\w+", tnorm))
                overlap = len(mwords & twords) / max(1, len(mwords | twords))
                if overlap < 0.18:
                    continue
                ratio = difflib.SequenceMatcher(None, mnorm, tnorm, autojunk=False).ratio()
            if ratio >= 0.42:
                candidates.append((ratio, mi, ti))

    used_manual: set[int] = set()
    used_migrated: set[int] = set()
    pairs = []
    for ratio, mi, ti in sorted(candidates, reverse=True):
        if mi in used_manual or ti in used_migrated:
            continue
        used_manual.add(mi)
        used_migrated.add(ti)
        pairs.append(
            {
                "manual_cell": manual[mi]["index"],
                "migrated_cell": migrated[ti]["index"],
                "similarity": round(ratio, 4),
                "manual_first": first_line(manual[mi]["source"]),
                "migrated_first": first_line(migrated[ti]["source"]),
                "manual_source": manual[mi]["source"],
                "migrated_source": migrated[ti]["source"],
            }
        )
    return sorted(pairs, key=lambda item: item["migrated_cell"])


def interesting_cells(cells: list[dict]) -> dict[str, list[dict]]:
    result: dict[str, list[dict]] = {}
    for label, pattern in INTERESTING_PATTERNS.items():
        hits = []
        for cell in cells:
            if pattern.search(cell["source"]):
                hits.append(
                    {
                        "cell": cell["index"],
                        "first": first_line(cell["source"]),
                    }
                )
        result[label] = hits
    return result


def concise_diff(pair: dict) -> list[str]:
    if pair["similarity"] == 1.0:
        return []
    before = pair["manual_source"].splitlines()
    after = pair["migrated_source"].splitlines()
    lines = list(
        difflib.unified_diff(
            before,
            after,
            fromfile=f"manual-cell-{pair['manual_cell']}",
            tofile=f"migrated-cell-{pair['migrated_cell']}",
            lineterm="",
            n=2,
        )
    )
    return lines[:80]


def analyze_pair(name: str) -> dict:
    pair_dir = REPORT_ROOT / name
    manual = json.loads((pair_dir / "source.ipynb").read_text(encoding="utf-8"))
    migrated = json.loads((pair_dir / "migrated.ipynb").read_text(encoding="utf-8"))
    manual_code = code_cells(manual)
    migrated_code = code_cells(migrated)
    pairs = greedy_pairs(manual_code, migrated_code)
    paired_manual = {item["manual_cell"] for item in pairs}
    paired_migrated = {item["migrated_cell"] for item in pairs}

    changed_pairs = []
    for pair in pairs:
        if pair["similarity"] >= 0.58 and pair["similarity"] < 1.0:
            changed_pairs.append(
                {
                    key: pair[key]
                    for key in (
                        "manual_cell",
                        "migrated_cell",
                        "similarity",
                        "manual_first",
                        "migrated_first",
                    )
                }
                | {"diff": concise_diff(pair)}
            )

    manual_only = [
        {"cell": cell["index"], "first": first_line(cell["source"])}
        for cell in manual_code
        if cell["index"] not in paired_manual
    ]
    migrated_only = [
        {"cell": cell["index"], "first": first_line(cell["source"])}
        for cell in migrated_code
        if cell["index"] not in paired_migrated
    ]

    return {
        "name": name,
        "comparison_kind": (
            "closest-manual-reference"
            if name == "EMIOFFBOOKV1_STABLE_PSI_CSI"
            else "exact-manual-counterpart"
        ),
        "manual": notebook_stats(manual),
        "migrated": notebook_stats(migrated),
        "matched_code_cells": len(pairs),
        "exact_normalized_matches": sum(pair["similarity"] == 1.0 for pair in pairs),
        "high_similarity_matches": sum(pair["similarity"] >= 0.85 for pair in pairs),
        "manual_only_count": len(manual_only),
        "migrated_only_count": len(migrated_only),
        "manual_only": manual_only,
        "migrated_only": migrated_only,
        "changed_pairs": changed_pairs,
        "manual_interesting": interesting_cells(manual_code),
        "migrated_interesting": interesting_cells(migrated_code),
    }


def markdown_report(results: list[dict]) -> str:
    lines = [
        "# Amount Models: manual originals vs migrated notebooks",
        "",
        "Manual source root: `/Workspace/Users/*`",
        "",
        "The Stable notebook has no exact manual counterpart under `/Workspace/Users/*`; "
        "it is compared with the manual `EMIOFFBOOKV1_PSI_CSI.ipynb` only as a closest reference.",
        "",
        "| Notebook | Comparison | Manual cells | Migrated cells | Manual executed | Manual errors | Matched code | Manual-only | Migrated-only |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for result in results:
        lines.append(
            "| {name} | {kind} | {mc} | {tc} | {me} | {err} | {matched} | {mo} | {to} |".format(
                name=result["name"],
                kind=result["comparison_kind"],
                mc=result["manual"]["cells"],
                tc=result["migrated"]["cells"],
                me=result["manual"]["executed_cells"],
                err=len(result["manual"]["error_cells"]),
                matched=result["matched_code_cells"],
                mo=result["manual_only_count"],
                to=result["migrated_only_count"],
            )
        )
    for result in results:
        lines.extend(["", f"## {result['name']}", ""])
        lines.append(
            f"- Manual execution evidence: {result['manual']['executed_cells']} executed cells; "
            f"{len(result['manual']['error_cells'])} error outputs."
        )
        lines.append(
            f"- Code pairing: {result['matched_code_cells']} matched, "
            f"{result['exact_normalized_matches']} exact-normalized, "
            f"{result['manual_only_count']} manual-only, "
            f"{result['migrated_only_count']} migrated-only."
        )
        if result["comparison_kind"] != "exact-manual-counterpart":
            lines.append("- Qualification: this is not an exact source/target notebook pair.")
        lines.extend(["", "### Changed matched cells", ""])
        for pair in result["changed_pairs"][:20]:
            lines.append(
                f"- Manual {pair['manual_cell']} -> migrated {pair['migrated_cell']} "
                f"(similarity {pair['similarity']:.2f}): `{pair['manual_first']}`"
            )
        lines.extend(["", "### Manual-only code cells (first 25)", ""])
        for item in result["manual_only"][:25]:
            lines.append(f"- Cell {item['cell']}: `{item['first']}`")
        lines.extend(["", "### Migrated-only code cells", ""])
        for item in result["migrated_only"][:25]:
            lines.append(f"- Cell {item['cell']}: `{item['first']}`")
    return "\n".join(lines) + "\n"


def main() -> None:
    results = [analyze_pair(name) for name in PAIR_NAMES]
    (REPORT_ROOT / "semantic_summary.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (REPORT_ROOT / "REVIEW.md").write_text(markdown_report(results), encoding="utf-8")
    print(
        json.dumps(
            [
                {
                    key: result[key]
                    for key in (
                        "name",
                        "comparison_kind",
                        "manual",
                        "migrated",
                        "matched_code_cells",
                        "exact_normalized_matches",
                        "manual_only_count",
                        "migrated_only_count",
                    )
                }
                for result in results
            ],
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
