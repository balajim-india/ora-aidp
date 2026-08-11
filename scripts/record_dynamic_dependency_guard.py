#!/usr/bin/env python3
"""Record the BSRISK phantom-dependency fix in the canonical tracker."""

from __future__ import annotations

import shutil
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook

from update_bsrisk_issue_tracker import (
    append_change_once,
    expand_table,
    upsert_issue,
)


ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
TRACKER = ROOT / "AI_Migration_Issue_Fix_Tracker.xlsx"
BACKUPS = ROOT / "path_replacement_backups"
TODAY = datetime(2026, 8, 6)


def main() -> None:
    BACKUPS.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUPS / f"AI_Migration_Issue_Fix_Tracker_before_MIG_ISS_0060_{stamp}.xlsx"
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]
    result = upsert_issue(issues, {
        "Issue ID": "MIG-ISS-0060",
        "Date Reported": TODAY,
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "BSRISK Scoring Job",
        "Source Job ID": "908233304254603",
        "AI-DP Workflow Name": "ai_tool_BSRISK_Scoring_Job",
        "AI-DP Workflow Key": "35d51069-51f0-4109-b140-c6584b4a7f10",
        "Migration Cluster Name": "For_ai_tool_migration",
        "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
        "Status": "Resolved - rerun required",
        "Severity": "High",
        "Component / Step": "Step 5 loose dependency discovery / BSRISK Scoring",
        "Error Summary": "The runtime scanner invented a DL_V2/artifacts.ipynb dependency from model_scaling_files_path and retried 404 downloads, although the value is a model-artifact directory rather than a notebook.run target.",
        "Root Cause": "The loose AST path-literal fallback ran in every code cell instead of only in notebooks containing dynamic notebook.run(path_var, ...) dispatch. The exporter consequently preserved the directory archive as artifacts.py, while the migrator incorrectly treated the path as a notebook.",
        "Fix Applied": "Gated loose path-literal discovery on notebook-level detection of a genuinely dynamic dbutils/oidlUtils.notebook.run call in both export and migration scanners. Direct %run and literal notebook.run discovery remain unchanged, and dispatch tables may still live in cells separate from the dynamic call.",
        "Files Changed": "scripts/job_migrate.py; dbx_export/dependency_resolver.py; tests/test_notebook_paths.py; tests/test_dependency_resolver_loose_scan.py; scripts/deploy_dynamic_dependency_guard.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; /Workspace/testing/param/AI_TOOL/dbx_export/dependency_resolver.py",
        "Validation / Result": "PASS: 7 focused regressions. Deployed SHA-256 job_migrate.py 91ffd5caa453ca4512439e40cad9802515e289dac826104f70276e336f6b5667; dependency_resolver.py f63d391e88080d26fda312ac75011dbf08119d129ac8f537773a71904bc70b9c; both read-back verified.",
        "Resolution Date": TODAY,
        "Evidence / Reference": "Run 940f3f0a-a45a-449f-ba3a-09398f84d864; exported DL_V2/artifacts.py is an 881-byte PK ZIP containing artifacts/scaling_files and is not executable Python.",
        "Rollback": "Restore reports/deployment_backups/job_migrate_before_dynamic_dep_guard_20260806T130006Z.py and dependency_resolver_before_dynamic_dep_guard_20260806T130006Z.py.",
        "Notes": "No notebook under /Workspace/ai_tool_exported was modified. The current already-running process loaded the prior engine; a fresh rerun is required to consume this fix.",
        "Owner": "Param / Codex",
        "Last Updated": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    })

    changes = workbook["Tracker_Change_Log"]
    change = append_change_once(changes, [
        "TRK-20260806-004",
        TODAY,
        "Prevented workspace data paths from becoming phantom notebook dependencies",
        "MIG-ISS-0060",
        "Param / Codex",
        "Restricted loose path discovery to notebooks with dynamic notebook.run dispatch and deployed the guard to export and migration scanners.",
    ])
    expand_table(issues, "IssuesFixesTable")
    expand_table(changes, "TrackerChangeLogTable")
    workbook.save(TRACKER)
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE={result}")
    print(f"CHANGE={change}")


if __name__ == "__main__":
    main()
