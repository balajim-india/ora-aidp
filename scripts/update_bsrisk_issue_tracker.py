"""Record the BSRISK DAG-path fixes in the canonical migration tracker."""

from __future__ import annotations

import shutil
from copy import copy
from datetime import datetime
from pathlib import Path


from openpyxl.reader.excel import load_workbook  # noqa: E402
from openpyxl.utils import get_column_letter  # noqa: E402


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
TRACKER = CODEX_ROOT / "AI_Migration_Issue_Fix_Tracker.xlsx"
BACKUP_DIR = CODEX_ROOT / "path_replacement_backups"
TODAY = datetime(2026, 8, 3)


def headers_and_columns(sheet):
    headers = [cell.value for cell in sheet[1]]
    return headers, {name: index + 1 for index, name in enumerate(headers)}


def copy_row_style(sheet, source_row: int, target_row: int) -> None:
    for column in range(1, sheet.max_column + 1):
        source = sheet.cell(source_row, column)
        target = sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        if source.number_format:
            target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)
    if source_row in sheet.row_dimensions:
        sheet.row_dimensions[target_row].height = sheet.row_dimensions[source_row].height


def append_mapping(sheet, values: dict) -> int:
    headers, _ = headers_and_columns(sheet)
    source_row = sheet.max_row
    sheet.append([values.get(header) for header in headers])
    copy_row_style(sheet, source_row, sheet.max_row)
    return sheet.max_row


def upsert_issue(sheet, issue: dict) -> str:
    headers, columns = headers_and_columns(sheet)
    issue_id = issue["Issue ID"]
    for row in range(2, sheet.max_row + 1):
        if sheet.cell(row, columns["Issue ID"]).value == issue_id:
            for header in headers:
                sheet.cell(row, columns[header], issue.get(header))
            return "updated"
    append_mapping(sheet, issue)
    return "added"


def upsert_job(sheet, job: dict) -> str:
    headers, columns = headers_and_columns(sheet)
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, columns["Source Job ID"]).value) == str(job["Source Job ID"]):
            for header in headers:
                sheet.cell(row, columns[header], job.get(header))
            return "updated"
    append_mapping(sheet, job)
    return "added"


def append_change_once(sheet, change: list) -> str:
    existing = {sheet.cell(row, 1).value for row in range(2, sheet.max_row + 1)}
    if change[0] in existing:
        return "unchanged"
    source_row = sheet.max_row
    sheet.append(change)
    copy_row_style(sheet, source_row, sheet.max_row)
    return "added"


def expand_table(sheet, table_name: str) -> None:
    table = sheet.tables.get(table_name)
    if table is not None:
        last_column = get_column_letter(sheet.max_column)
        table.ref = f"A1:{last_column}{sheet.max_row}"
    sheet.auto_filter.ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"


def main() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUP_DIR / f"AI_Migration_Issue_Fix_Tracker_before_BSRISK_{timestamp}.xlsx"
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]

    common = {
        "Date Reported": TODAY,
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "BSRISK Scoring Job",
        "Source Job ID": "908233304254603",
        "AI-DP Workflow Name": "ai_tool_BSRISK_Scoring_Job",
        "AI-DP Workflow Key": "35d51069-51f0-4109-b140-c6584b4a7f10",
        "Migration Cluster Name": "For_ai_tool_migration",
        "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
        "Owner": "Param / Codex",
        "Last Updated": TODAY,
    }

    plus_issue = {
        **common,
        "Issue ID": "MIG-ISS-0030",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 3 DAG build / dependency export",
        "Error Summary": (
            "LedgerExtraction referenced /Workspace/Users/vedant.agrawal@navi.com/"
            "Utils_BS+SMS. The dependency was absent from AI-DP, and a recovery import "
            "failed with HTTP 400 InvalidParameter because '+' is not allowed in an "
            "AI-DP workspace resource name."
        ),
        "Root Cause": (
            "Databricks permits '+' in notebook names, but the shared dbx_export "
            "sanitize_segment mapping handled spaces, dashes, and parentheses only. "
            "The uploader and DAG resolver therefore disagreed with AI-DP naming rules."
        ),
        "Fix Applied": (
            "Added '+' -> '_' conversion to the shared segment sanitizer and task-key "
            "sanitizer. Deployed the corrected sanitizer, imported the dependency as "
            "Utils_BS_SMS.ipynb, and rebuilt the workflow manifest."
        ),
        "Files Changed": "dbx_export/sanitizer.py; tests/test_path_sanitizer.py",
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/dbx_export/sanitizer.py; "
            "/Workspace/ai_tool_exported/notebooks/Users/vedant.agrawal@navi.com/"
            "Utils_BS_SMS.ipynb"
        ),
        "Validation / Result": (
            "PASS: 24 focused tests. Deployed sanitizer SHA-256 "
            "f16a23ec2f6326a55edefd74e9b51c59273a86dc6b47acc0426c495802426766. "
            "Rebuilt manifest contains 6 tasks and 40 dependencies with 0 missing; "
            "original_path retains Utils_BS+SMS and executable path uses Utils_BS_SMS."
        ),
        "Resolution Date": TODAY,
        "Evidence / Reference": (
            "Attached Step 3 log: C:/Users/Param/.codex/attachments/"
            "82bc69ec-12b8-4b71-aec8-e1bfbe54b005/pasted-text.txt; "
            "/Workspace/testing/param/AI_TOOL/reports/"
            "dbx_job_908233304254603_manifest.json"
        ),
        "Rollback": (
            "Restore reports/deployment_backups/"
            "sanitizer_before_plus_fix_20260803T110015Z.py to the deployed sanitizer path."
        ),
        "Notes": (
            "The source Databricks notebook was not modified. The manifest keeps the "
            "source '+' form for traceability while downstream execution consumes the "
            "AI-DP-safe underscore path."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    unicode_issue = {
        **common,
        "Issue ID": "MIG-ISS-0031",
        "Status": "Resolved",
        "Severity": "Low",
        "Component / Step": "Local AIDP executor / Step 3 result rendering",
        "Error Summary": (
            "After the remote DAG subprocess finished, the Windows client raised "
            "UnicodeEncodeError while printing the DAG builder's checkmark character."
        ),
        "Root Cause": (
            "The local PowerShell/Python process used the cp1252 console encoder, which "
            "cannot encode Unicode U+2713 emitted by the AI-DP DAG builder. The remote "
            "DAG execution itself was not the failing operation."
        ),
        "Fix Applied": (
            "Set PYTHONIOENCODING=utf-8 for subsequent executor calls and verified the "
            "already-generated manifest directly instead of rerunning a successful write."
        ),
        "Files Changed": "None (runtime environment workaround)",
        "Deployed Path": "Local Codex/PowerShell execution environment",
        "Validation / Result": (
            "PASS: UTF-8 executor output rendered successfully. Direct manifest parse "
            "confirmed job ai_tool_BSRISK_Scoring_Job, 6 tasks, 40 dependencies, and no "
            "missing dependency paths."
        ),
        "Resolution Date": TODAY,
        "Evidence / Reference": (
            "Local aidp_executor.py run during BSRISK Step 3 verification; generated "
            "manifest /Workspace/testing/param/AI_TOOL/reports/"
            "dbx_job_908233304254603_manifest.json"
        ),
        "Rollback": "Unset PYTHONIOENCODING to restore the prior console behavior.",
        "Notes": (
            "This was a client-side output-rendering failure, not a DAG-generation or "
            "AI-DP cluster failure."
        ),
        "Git PR Required": "No",
        "Git PR Status": "Not required - runtime encoding configuration",
    }

    export_fallback_issue = {
        **common,
        "Issue ID": "MIG-ISS-0034",
        "Date Reported": datetime(2026, 8, 4),
        "Last Updated": datetime(2026, 8, 4),
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 5 runtime %run dependency inlining",
        "Error Summary": (
            "BSRISK Scoring failed while recursively inlining init_util because the "
            "runtime fallback loaded the live /Workspace/Users copy, which referenced "
            "the unavailable /Workspace/dbc/invoke_job.ipynb notebook."
        ),
        "Root Cause": (
            "When the migrated child could not be read through the AIDP FUSE mount or "
            "in-memory cache, _source_api_fallback_path stripped MIGRATED_BASE but did "
            "not restore EXPORT_BASE. The source API therefore resolved Users/... from "
            "the live workspace instead of ai_tool_exported/notebooks/Users/...."
        ),
        "Fix Applied": (
            "Updated _source_api_fallback_path to prepend EXPORT_BASE for exported "
            "migrations, retain non-export behavior, and avoid double-prefixing paths. "
            "Deployed the corrected job_migrate.py after backing up the prior version."
        ),
        "Files Changed": "scripts/job_migrate.py; tests/test_fix_7r_7s.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: all 55 standalone path/rewrite regression tests passed; py_compile "
            "and git diff --check passed. BSRISK fallback now resolves to "
            "ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/init_util.ipynb. "
            "Deployed SHA-256: 56f7109f49c2d906da8c0f7fb9c99e0cc8995b89efafcb5d50c72df3864859de."
        ),
        "Resolution Date": datetime(2026, 8, 4),
        "Evidence / Reference": (
            "Failed run 888debe4-ef36-490e-96f6-a4c7fab1c50d; task run "
            "38cbcc16-c1a7-4bfa-ad87-c19243ac2221."
        ),
        "Rollback": (
            "Restore /Workspace/testing/param/AI_TOOL/scripts/backups/"
            "job_migrate.before_export_fallback_20260804T091435Z.py."
        ),
        "Notes": (
            "No file under /Workspace/ai_tool_exported was changed. The fix enforces "
            "the exported snapshot as the source of truth during runtime fallback."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    automatic_library_issue = {
        **common,
        "Issue ID": "MIG-ISS-0035",
        "Date Reported": datetime(2026, 8, 4),
        "Last Updated": datetime(2026, 8, 4),
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 5 dependency discovery / cluster libraries",
        "Error Summary": (
            "BSRISK Scoring hung in 00_dream_utils.ipynb cell 6 because imports "
            "inside import_libraries() were not included in cluster preflight. After "
            "runtime pip calls were stripped, the exception handler recursively called "
            "import_libraries() and repeated the same missing-package failure."
        ),
        "Root Cause": (
            "The import scanner used a line-start regex, so it missed imports nested "
            "inside functions and try blocks. Root notebook analysis also stopped at "
            "%run cells and did not aggregate imports from downloaded child notebooks."
        ),
        "Fix Applied": (
            "Replaced regex-only discovery with AST-based nested-import scanning; added "
            "literal libraries_to_install/package-list detection; aggregated direct child "
            "notebook imports before Pass-2; retained exported-snapshot paths during the "
            "preload; and rewrote recursive import_libraries retries to bare raise so the "
            "existing cluster auto-installer sees the original ModuleNotFoundError."
        ),
        "Files Changed": (
            "scripts/fuse_scanner.py; scripts/job_migrate.py; "
            "tests/test_library_discovery.py; tests/test_pip_install_hang_fix.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/fuse_scanner.py; "
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
        ),
        "Validation / Result": (
            "PASS: 115 focused tests, Python compilation, and diff checks. Exact exported "
            "00_dream_utils cell 6 detected knockknock, openpyxl, and slack_sdk. "
            "Deployed SHA-256: job_migrate.py "
            "a67e8c1cad6edfaba9e744ebca752384afb1495542c9143c72a71c424c2df2a8; "
            "fuse_scanner.py 39448b9c2f5ed67b3f5beed3bd442a315df9917d7b3fa35bde01cdd897058a1b."
        ),
        "Resolution Date": datetime(2026, 8, 4),
        "Evidence / Reference": (
            "Run 720a224e-e69c-4a20-bcd9-8281d98bf21c, child "
            "00_dream_utils.ipynb cell 6/39."
        ),
        "Rollback": (
            "Restore job_migrate.before_library_discovery_20260804T100119Z.py and "
            "fuse_scanner.before_library_discovery_20260804T100119Z.py from "
            "/Workspace/testing/param/AI_TOOL/scripts/backups/."
        ),
        "Notes": (
            "No notebook under /Workspace/ai_tool_exported was modified. Packages are "
            "installed through AIDP cluster libraries; notebook-local pip remains disabled."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    task_value_string_issue = {
        **common,
        "Issue ID": "MIG-ISS-0036",
        "Date Reported": datetime(2026, 8, 5),
        "Last Updated": datetime(2026, 8, 5),
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 5 taskValues rewrite / AIDP JVM parameter API",
        "Error Summary": (
            "CacheEmbeddings generated scoring_timestamp with time.time_ns() // 1000. "
            "The migrated setTaskValue call passed the resulting Python int through "
            "Py4J as java.lang.Long, but AIDP exposes only setTaskValue(String, String)."
        ),
        "Root Cause": (
            "The deterministic dbutils.jobs.taskValues.set rewrite preserved the source "
            "value type, and the migration-time oidlUtils wrapper also stored arbitrary "
            "Python values. Validation therefore did not enforce the native AIDP JVM "
            "String contract."
        ),
        "Fix Applied": (
            "Changed task-value setter rewriting to emit "
            "oidlUtils.parameters.setTaskValue(key, str(value)) for positional, keyword, "
            "and already-migrated oidlUtils forms. Made the migration-time wrapper "
            "persist string keys/values and added idempotency plus numeric regression tests."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; scripts/agent_migrate.py; "
            "tests/test_settaskvalue_string.py; tests/test_oidlutils_wrapper.py; "
            "tests/test_fix_7r_7s.py"
        ),
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: 79 focused task-value/API tests plus 46 parameter/manual-improvement "
            "tests (125 total); py_compile and diff checks passed. Deployment SHA-256 "
            "bbd1aaf0f1a51031d79be601d5ee36601062e1b30710acbceb558dacbd34bb99."
        ),
        "Resolution Date": datetime(2026, 8, 5),
        "Evidence / Reference": (
            "ai_tool_scoring Command ID 32974c14-61d1-463a-a75c-69375424569f; "
            "Py4JException: Method setTaskValue([String, Long]) does not exist."
        ),
        "Rollback": (
            "Restore reports/deployment_backups/"
            "job_migrate_before_bucket_bootstrap_20260805T045740Z.py to "
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py."
        ),
        "Notes": (
            "No notebook under /Workspace/ai_tool_exported was modified. The fix applies "
            "to future conversions and also hardens pre-existing oidlUtils setter calls."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    spade_jar_issue = {
        **common,
        "Issue ID": "MIG-ISS-0037",
        "Date Reported": datetime(2026, 8, 5),
        "Last Updated": datetime(2026, 8, 5),
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "BSRISK runtime cluster libraries / Utils_BS_SMS",
        "Error Summary": (
            "The migrated Utils_BS_SMS notebook first failed to compile Spade classes "
            "because no task-level Spade JAR was attached. After the available 1.5.5 "
            "assembly was attached, LedgerExtraction failed in GlobalVariables static "
            "initialization with java.nio.charset.MalformedInputException."
        ),
        "Root Cause": (
            "The proven AIDP scoring cluster uses spade-assembly-1.6.1-fixed.jar, but "
            "the migration cluster used spade_assembly_1_5_5-b5620.jar. AIDP executors "
            "default to US-ASCII. Spade 1.5.5 reads UTF-8 mapping CSV resources through "
            "Codec.fallbackSystemCodec, while the fixed 1.6.1 build explicitly uses "
            "Codec.UTF8. The source 1.6.1 workspace JAR could not be exported through "
            "the migration proxy because its token returned HTTP 403 for missing "
            "all-apis scope."
        ),
        "Fix Applied": (
            "Attached the AIDP-proven spade-assembly-1.6.1-fixed.jar from the existing "
            "scoring cluster library location, restarted ai_tool_scoring, and verified "
            "from a fresh JVM session that the fixed JAR supplies Utils, GlobalVariables, "
            "and GenerateBankStatementVars. The decryptor was also revalidated."
        ),
        "Files Changed": "None (AIDP cluster-library configuration only)",
        "Deployed Path": (
            "/Workspace/Databricks Jars/Production Jar/"
            "spade-assembly-1.6.1-fixed.jar"
        ),
        "Validation / Result": (
            "PASS: ai_tool_scoring reached ACTIVE; fixed Spade library status INSTALLED. "
            "ProtectionDomain confirmed Utils, GlobalVariables, and "
            "GenerateBankStatementVars load from /opt/spark/jars/"
            "spade-assembly-1.6.1-fixed.jar. GlobalVariables initialized successfully "
            "(versionNumber 1.4.7), and UwDsEncryptor still loaded from the decryptor JAR."
        ),
        "Resolution Date": datetime(2026, 8, 5),
        "Evidence / Reference": (
            "ai_tool_scoring cluster e76006cb-f47b-49fb-b331-1472b10b1db8; "
            "original failing Command ID 54c754c9-9822-4159-94c9-e3a232fdbd5b."
        ),
        "Rollback": (
            "Uninstall spade-assembly-1.6.1-fixed.jar and restart the cluster."
        ),
        "Notes": (
            "The old 1.5.5 attachment remains recorded on the cluster because the AIDP "
            "UNINSTALL request repeatedly targeted the decryptor instead. Runtime class "
            "origin proves the fixed 1.6.1 JAR wins the classpath, so the workload fix is "
            "effective. Remove 1.5.5 later through the AIDP console or a corrected API "
            "operation. No notebook under /Workspace/ai_tool_exported was modified."
        ),
        "Git PR Required": "No",
        "Git PR Status": "Not required - runtime configuration",
    }

    parameter_default_string_issue = {
        **common,
        "Issue ID": "MIG-ISS-0038",
        "Date Reported": datetime(2026, 8, 5),
        "Last Updated": datetime(2026, 8, 5),
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 5 taskValues.get rewrite / AIDP JVM parameter API",
        "Error Summary": (
            "An already-converted getParameter call passed numeric debug/default value "
            "1785906709621687 through Py4J as java.lang.Long, but AIDP exposes "
            "getParameter(String, String)."
        ),
        "Root Cause": (
            "The engine enforced the two-argument getParameter shape but did not harden "
            "non-string defaults in pre-existing oidlUtils calls. An older/manual "
            "conversion had also retained the Databricks debugValue."
        ),
        "Fix Applied": (
            "Stringify non-string real defaults, discard Databricks-only debugValue in "
            "source taskValues.get rewrites, add an empty String default to one-argument "
            "oidlUtils calls, and harden already-converted numeric defaults idempotently."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; scripts/agent_migrate.py; "
            "tests/test_getparameter_2arg.py; tests/test_fix_7r_7s.py"
        ),
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: 129 focused/adjacent tests; py_compile and diff checks passed. "
            "Deployment SHA-256 cb39e7430764baf02bd60a16435db8614984a92e9bc899953c674c54f78bffdf."
        ),
        "Resolution Date": datetime(2026, 8, 5),
        "Evidence / Reference": (
            "ai_tool_scoring Command ID 88e0fd82-1724-45f7-8a61-d729ec37fc25; "
            "Py4JException: Method getParameter([String, Long]) does not exist."
        ),
        "Rollback": (
            "Restore reports/deployment_backups/"
            "job_migrate_before_bucket_bootstrap_20260805T061601Z.py to the deployed path."
        ),
        "Notes": (
            "Future source conversions emit a String sentinel instead of debugValue; "
            "existing oidlUtils numeric-default calls are also corrected during processing."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    filestore_path_issue = {
        **common,
        "Issue ID": "MIG-ISS-0040",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Step 5 deterministic DBFS path translation",
        "Error Summary": (
            "Spark shorthand /FileStore paths were not handled by the deterministic "
            "translator; embedding_data_prep could retain its Databricks write path."
        ),
        "Root Cause": "The translator covered dbfs:/ and /dbfs/ but not /FileStore/.",
        "Fix Applied": (
            "Added idempotent /FileStore/ -> /Volumes/<catalog>/<schema>/dbfs/FileStore/ "
            "translation and an exact embedding_data_prep regression."
        ),
        "Files Changed": "scripts/job_migrate.py; tests/test_dbfs_path_translation.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: migrated embedding_data_prep cell 7 uses /Volumes/default/default/dbfs/"
            "FileStore/...; focused E2E suite 166 passed; deployed SHA-256 "
            "6903a045eeea5efc05ef679b957f9509f00486b1549466508593cc23f64efac3."
        ),
        "Resolution Date": TODAY,
        "Notes": "No notebook under /Workspace/ai_tool_exported was changed.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    task_jar_reconcile_issue = {
        **common,
        "Issue ID": "MIG-ISS-0041",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "dbx_export cluster creation/reuse / task libraries",
        "Error Summary": (
            "Task-scoped JARs were exported but not attached when a named AIDP cluster "
            "or explicit --cluster-key override was reused."
        ),
        "Root Cause": (
            "Databricks stores task libraries under tasks[].libraries; the exporter "
            "did not merge them into new clusters and bypassed reconciliation for overrides."
        ),
        "Fix Applied": (
            "Collect and deduplicate task file libraries, merge them into new cluster "
            "conversion, and reconcile missing attachments on reused/override clusters."
        ),
        "Files Changed": (
            "dbx_export/__main__.py; dbx_export/aidp_client.py; "
            "tests/test_cluster_shape_mapping.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py; "
            "/Workspace/testing/param/AI_TOOL/dbx_export/aidp_client.py"
        ),
        "Validation / Result": (
            "PASS: override/reuse/idempotency regressions included in 166-test suite. "
            "Deployed SHA-256 __main__=0224c03cc619fae10b9939b0935b98f31bd3f128e55920e945a4a19828412422; "
            "aidp_client=c137e06b6c8701314b8d950e3a6828a8139adc8660417d286592d07ed3d319e3."
        ),
        "Resolution Date": TODAY,
        "Notes": (
            "ai_tool_scoring already has the verified Spade 1.6.1-fixed and decryptor JARs."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    workflow_promotion_issue = {
        **common,
        "Issue ID": "MIG-ISS-0042",
        "Status": "Resolved",
        "Severity": "Critical",
        "Component / Step": "Post-migration workflow promotion",
        "Error Summary": (
            "The AIDP workflow continued to execute immutable ai_tool_exported notebooks "
            "even though corrected notebooks existed under the job-scoped migrated tree."
        ),
        "Root Cause": (
            "Pass-2 uploaded migrated notebooks but had no atomic final step to update "
            "workflow notebookPath values."
        ),
        "Fix Applied": (
            "After every root task is PASS/ALREADY_MIGRATED, atomically update and verify "
            "all workflow task paths. Refuse promotion for partial/failed migrations."
        ),
        "Files Changed": "scripts/job_migrate.py; tests/test_workflow_repoint.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: promotion, idempotency, and incomplete-task safety tests are included "
            "in the 166-test suite; engine deployment SHA verified."
        ),
        "Resolution Date": TODAY,
        "Notes": "Export remains immutable and is used only as migration input.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    runbook_scope_timestamp_issue = {
        **common,
        "Issue ID": "MIG-ISS-0043",
        "Status": "Resolved - E2E rerun required",
        "Severity": "Critical",
        "Component / Step": "BSRISK runbook configuration / task parameter propagation",
        "Error Summary": (
            "The runbook was restricted to Scoring and injected a fixed scoring_timestamp, "
            "allowing downstream tasks to read a table different from the timestamp generated "
            "by CacheEmbeddings."
        ),
        "Root Cause": "Residual single-task troubleshooting settings remained in runbook cell 3.",
        "Fix Applied": (
            "Set FRESH_MIGRATION=True, clear START_TASK and ONLY_TASKS, remove the fixed "
            "scoring_timestamp override, and retain only decision_path."
        ),
        "Files Changed": "MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb cell 3",
        "Deployed Path": "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb",
        "Validation / Result": (
            "PASS: read-back SHA-256 c2774aa02b8052507cf5a05382b8107e56dc2c0e7cf0bcb58150f168e8ca57b4; "
            "decision_path retained and fixed scoring_timestamp removed."
        ),
        "Resolution Date": TODAY,
        "Rollback": (
            "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job."
            "before_fresh_e2e_20260805T105617Z.ipynb"
        ),
        "Git PR Required": "No",
        "Git PR Status": "Not required - runbook configuration",
    }

    missing_cache_artifact_issue = {
        **common,
        "Issue ID": "MIG-ISS-0044",
        "Status": "Open - recreated by fresh E2E",
        "Severity": "Medium",
        "Component / Step": "Pre-E2E migrated artifact backup",
        "Error Summary": (
            "cache_embeddings.ipynb is absent at both the legacy and job-scoped migrated paths; "
            "the user-listed legacy path returns HTTP 404."
        ),
        "Root Cause": "The target artifact was previously removed to force reprocessing.",
        "Fix Applied": (
            "No restore performed. Fresh E2E is configured to recreate the job-scoped notebook; "
            "there is no current cache artifact to rename as backup."
        ),
        "Validation / Result": (
            "Read-only workspace audit confirmed HTTP 404 at both migrated cache paths; "
            "the exported source remains available."
        ),
        "Notes": "This does not block fresh migration, but it changes the backup plan.",
        "Git PR Required": "No",
        "Git PR Status": "Not required",
    }

    scoring_catalog_wait_issue = {
        **common,
        "Issue ID": "MIG-ISS-0045",
        "Status": "Open - runtime verification required",
        "Severity": "High",
        "Component / Step": "Scoring createTable/saveAsTable and AIDP execution contexts",
        "Error Summary": (
            "bsrisk_scoring createTable completed Spark Job 79 but the command remained busy "
            "without active Spark stages; a later independent session creation returned HTTP 500."
        ),
        "Root Cause": (
            "The wait occurs after executor work, during driver/catalog finalization or AIDP "
            "execution-context handling. No Spark error was logged."
        ),
        "Fix Applied": (
            "No notebook code change applied because the root cause is not yet proven. The "
            "kernel later returned idle; verify the committed table after a clean cluster restart."
        ),
        "Validation / Result": (
            "OPEN: Spark stage 125 succeeded 50/50; kernel was later idle, but a fresh read-only "
            "catalog probe could not start because AIDP returned HTTP 500 creating context."
        ),
        "Notes": (
            "Restart/clear stale sessions before E2E and verify table registration. Do not mark "
            "this resolved solely from Spark UI success."
        ),
        "Git PR Required": "No",
        "Git PR Status": "Pending runtime evidence",
    }

    savetable_restore_issue = {
        **common,
        "Issue ID": "MIG-ISS-0046",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "Migrated dependency artifact persistence",
        "Error Summary": "The workspace copy of migrated SaveTableUtils.ipynb became zero bytes.",
        "Root Cause": "Workspace artifact persistence failed after migration upload.",
        "Fix Applied": (
            "Restored the valid notebook from the verified OCI Object Storage backup and "
            "read-back validated its cells and SHA."
        ),
        "Deployed Path": (
            "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/"
            "suvrat.jain@navi.com/SaveTableUtils.ipynb"
        ),
        "Validation / Result": "PASS: non-empty restored notebook verified against OCI backup.",
        "Resolution Date": TODAY,
        "Notes": "No exported source was modified.",
        "Git PR Required": "No",
        "Git PR Status": "Not required - artifact recovery",
    }

    dependency_storage_issue = {
        **common,
        "Issue ID": "MIG-ISS-0047",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "read_fl_tables boto3/S3 conversion and bucket mapping",
        "Error Summary": (
            "A cached migrated read_fl_tables dependency retained unusable AWS/boto3 behavior "
            "and the feature bucket was missing from the runtime OCI mapping."
        ),
        "Root Cause": (
            "The stale dependency/registry entry prevented reconversion, and aidp_compat was "
            "not hydrated from the authoritative bucket mapping in each migration session."
        ),
        "Fix Applied": (
            "Backed up and removed only the stale migrated dependency plus registry entry, "
            "reconverted it, added the feature-bucket mapping, and bootstrap the runtime map "
            "from oci_bucket_tenancy_mapping.json."
        ),
        "Files Changed": "scripts/job_migrate.py; tests/test_job_migrate_bucket_bootstrap.py",
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; "
            "/Workspace/testing/param/AI_TOOL/config/oci_bucket_tenancy_mapping.json"
        ),
        "Validation / Result": (
            "PASS: dependency was manually exercised from the migrated tree; bucket bootstrap "
            "tests pass and current engine deployment includes the mapping bootstrap."
        ),
        "Resolution Date": TODAY,
        "Notes": "No exported source was modified during dependency reset.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    model_artifact_issue = {
        **common,
        "Issue ID": "MIG-ISS-0048",
        "Status": "Resolved - source prerequisite",
        "Severity": "High",
        "Component / Step": "BSRISK pretrained model acquisition",
        "Error Summary": (
            "Direct access to the original Databricks MLflow run/model was unavailable on AIDP."
        ),
        "Root Cause": "The source MLflow run identity and artifact access were not portable.",
        "Fix Applied": (
            "The customer-provided/manual source update resolves the OCI MLflow experiment/run "
            "that contains model_files/model_folder_path.csv and downloads the pretrained model "
            "artifact to the AIDP workspace path. The migrator preserves this source logic."
        ),
        "Deployed Path": (
            "/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/"
            "BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
        ),
        "Validation / Result": (
            "PASS: source and migrated scoring notebooks preserve 47 cells; manual migrated run "
            "reached the scoring table write."
        ),
        "Resolution Date": TODAY,
        "Notes": (
            "This is an intentional user/manual source prerequisite, not an engine mutation of "
            "the immutable export during this audit."
        ),
        "Git PR Required": "No",
        "Git PR Status": "Not required - customer source adaptation",
    }

    dynamic_validation_cluster_issue = {
        **common,
        "Issue ID": "MIG-ISS-0049",
        "Status": "Resolved - fresh run verification required",
        "Severity": "Critical",
        "Component / Step": "Fresh runbook cluster lifecycle and Step 5 validation",
        "Error Summary": (
            "A fresh migration cannot schedule its runbook on ai_tool_scoring because that "
            "cluster is created only during export; the prior runbook also used one hardcoded "
            "cluster ID for both control and validation."
        ),
        "Root Cause": (
            "The runbook did not distinguish its permanent control cluster from the target "
            "task cluster created/reused by dbx_export."
        ),
        "Fix Applied": (
            "Keep the runbook job on For_ai_tool_migration, restore export/DAG/data-check "
            "cells, resolve ai_tool_scoring from the Step 3 manifest and cluster API, attach "
            "required libraries, restart for queued JARs, wait for ACTIVE/INSTALLED, and pass "
            "the resolved cluster key to Step 5."
        ),
        "Files Changed": (
            "MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb cells 3,6,8,10,12,14,18; "
            "scripts/prepare_validation_cluster.py; "
            "scripts/configure_bsrisk_dynamic_validation.py; "
            "tests/test_prepare_validation_cluster.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb; "
            "/Workspace/testing/param/AI_TOOL/scripts/prepare_validation_cluster.py"
        ),
        "Validation / Result": (
            "PASS: live runbook semantic SHA-256 "
            "a7cab0d4f0b7846de4830634cda47389f68ea8a82c6442849279c4628a801148; "
            "required steps enabled; job 3203cb4b-11e6-4fb0-a510-81bf9a2f1b00 remains on "
            "the control cluster and target resolution is dynamic. Focused suite: 145 passed."
        ),
        "Resolution Date": TODAY,
        "Notes": "No notebook under /Workspace/ai_tool_exported was modified.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    quoted_requirement_issue = {
        **common,
        "Issue ID": "MIG-ISS-0050",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "dbx_export notebook pip dependency synthesis",
        "Error Summary": (
            "The generated pip_deps_908233304254603.txt retained shell quotes around "
            "'urllib3<2', causing the AIDP cluster library installation to fail."
        ),
        "Root Cause": (
            "The %pip token parser split on whitespace but did not remove surrounding "
            "single/double shell quotes before writing requirements.txt."
        ),
        "Fix Applied": (
            "Strip surrounding quotes from parsed package specs while preserving version "
            "constraints; added single- and double-quoted regression cases."
        ),
        "Files Changed": "dbx_export/__main__.py; tests/test_pip_install_hang_fix.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py",
        "Validation / Result": (
            "PASS: 145 focused tests; deployed SHA-256 "
            "6a10bb259f0b8cb3796196aabddc94170433b071d8ed090b63dfc074cff3f8aa."
        ),
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    empty_init_issue = {
        **common,
        "Issue ID": "MIG-ISS-0051",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "dbx_export workspace notebook/utility detection",
        "Error Summary": "A valid zero-byte dream_pipeline/src/scripts/__init__.py was reported as empty_export.",
        "Root Cause": "The workspace exporter treated every empty payload as a failed notebook and did not recognize an empty Python package initializer as a valid utility file.",
        "Fix Applied": "Recognize an empty __init__.py in both the direct JUPYTER attempt and the SOURCE fallback, and preserve it as a zero-byte plain .py utility.",
        "Files Changed": "dbx_export/dbx_client.py; tests/test_bsrisk_latest_export_fixes.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/dbx_export/dbx_client.py",
        "Validation / Result": "PASS in run dfc41773-62fa-4a84-a48c-c34a068c5a40: init.py uploaded and SHA-validated at 0 bytes; exporter validated 20/20 notebook graph nodes.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    utility_probe_issue = {
        **common,
        "Issue ID": "MIG-ISS-0052",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "dbx_export AIDP upload/read-back validation",
        "Error Summary": "Plain and binary .py artifacts were probed through the notebook JSON API, producing UTF-8 decode and not-a-notebook errors.",
        "Root Cause": "Phase 2 probed every graph notebook node with get_notebook before branching on node.is_notebook.",
        "Fix Applied": "Use the AIDP object/file path for utility existence, upload and SHA read-back; reserve get_notebook for actual notebook objects.",
        "Files Changed": "dbx_export/__main__.py; tests/test_bsrisk_latest_export_fixes.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py",
        "Validation / Result": "PASS in run dfc41773-62fa-4a84-a48c-c34a068c5a40: all four plain/binary utility files uploaded and SHA-validated; exporter errors=0.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    unavailable_spade_export_issue = {
        **common,
        "Issue ID": "MIG-ISS-0053",
        "Status": "Resolved",
        "Severity": "Critical",
        "Component / Step": "dbx_export workspace library transfer",
        "Error Summary": "The source workspace Spade 1.6.1 JAR could not be fetched, causing optional-file exit code 12 and preventing DAG generation.",
        "Root Cause": "The DBX artifact is unavailable, while the already repaired and validated JAR exists only in AIDP.",
        "Fix Applied": "For a missing Spade 1.6.1 source JAR, verify the fixed AIDP object by downloading it, map the DBX URI to that path, and attach it through the normal library conversion flow.",
        "Files Changed": "dbx_export/__main__.py; tests/test_bsrisk_latest_export_fixes.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py",
        "Validation / Result": "PASS in run dfc41773-62fa-4a84-a48c-c34a068c5a40: fixed Spade JAR downloaded/verified, mapped, and reconciled; files_failed=0.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    dag_control_cluster_issue = {
        **common,
        "Issue ID": "MIG-ISS-0054",
        "Status": "Resolved",
        "Severity": "Critical",
        "Component / Step": "MIGRATION_RUNBOOK_BSRISK_Scoring_Job Step 3 DAG generation",
        "Error Summary": "DAG generation raised NameError because the cell still passed CLUSTER_ID after the runbook split that variable into control and validation cluster IDs.",
        "Root Cause": "The dynamic-cluster configurator updated preflight/data/conversion cells but did not rewrite the DAG command's legacy cluster variable.",
        "Fix Applied": "Run DAG construction on CONTROL_CLUSTER_ID and retain target-cluster resolution only after the manifest has been written.",
        "Files Changed": "scripts/configure_bsrisk_dynamic_validation.py; scripts/configure_bsrisk_runbook_export_dag_only.py; live BSRISK runbook cell 5",
        "Deployed Path": "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb",
        "Validation / Result": "PASS in run dfc41773-62fa-4a84-a48c-c34a068c5a40: manifest written with 6 tasks/6 layers and validation cluster cd1242aa-744f-4b1d-b999-bf755e3e4760 resolved; task status SUCCESS.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    gpu_memory_overhead_issue = {
        **common,
        "Issue ID": "MIG-ISS-0055",
        "Status": "Resolved",
        "Severity": "Critical",
        "Component / Step": "dbx_export GPU cluster creation defaults",
        "Error Summary": "ai_tool_EmbeddingGeneration_cluster failed while installing software because the exporter injected driver/executor memoryOverheadFactor=0.2 (20%).",
        "Root Cause": "The tool applied an aggressive 20% overhead default to every AIDP cluster; on the fixed 240 GB gpu.a10 bundle this reserved about 48 GB per process container.",
        "Fix Applied": "Changed the generated default to 0.1 (10%) while preserving explicit source overrides; recreated the failed GPU cluster with AIDP's required gpus-only CREATE shape payload.",
        "Files Changed": "dbx_export/cluster_converter.py; tests/test_memory_overhead_defaults.py; scripts/recreate_bsrisk_embedding_cluster.py; scripts/resume_bsrisk_embedding_cluster_recreate.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/dbx_export/cluster_converter.py",
        "Validation / Result": "PASS: replacement cluster 35a7715b-2768-4459-b4bb-65d5a33ddaea reached ACTIVE with driver/executor overhead=0.1; workflow and manifest repointed from cbc07fbe-e9e0-4a19-abee-342f530b9890.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    fresh_cluster_restart_gate_issue = {
        **common,
        "Issue ID": "MIG-ISS-0056",
        "Status": "Resolved",
        "Severity": "High",
        "Component / Step": "prepare_validation_cluster fresh-cluster library gate",
        "Error Summary": "A JAR that reached INSTALL_ON_RESTART while the fresh cluster was still CREATING was never restarted into the runtime.",
        "Root Cause": "The gate restarted queued JARs only when its initial state check already returned ACTIVE.",
        "Fix Applied": "When queued JARs exist, wait for initial activation first and then perform the required stop/start cycle.",
        "Files Changed": "scripts/prepare_validation_cluster.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/prepare_validation_cluster.py",
        "Validation / Result": "PASS: replacement GPU cluster restarted and all five workload libraries plus aidp_compat-0.5.6 reached INSTALLED; deployed SHA-256 8b227f62b535c29ca2efaf73e700d15f613f77992f75aaa69392454640a57b8f.",
        "Resolution Date": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    mlflow_pkg_resources_issue = {
        **common,
        "Issue ID": "MIG-ISS-0057",
        "Status": "Resolved - Scoring retry running",
        "Severity": "High",
        "Component / Step": "AIDP cluster library preflight / BSRISK Scoring",
        "Error Summary": "AIDP's bundled MLflow 2.14.2 failed to import because Setuptools 83 no longer provides pkg_resources.",
        "Root Cause": "The preflight treated MLflow as installed without validating its transitive imports, and the whole-cell pip handler removed version constraints. The combined requirements attachment also could not override the platform Setuptools distribution.",
        "Fix Applied": "Preserved pip version constraints, added the MLflow-to-Setuptools compatibility dependency and pkg_resources package mapping, removed stale pkg_resources requirement entries, directly attached setuptools-80.10.2-py3-none-any.whl to ai_tool_scoring, and made that wheel a default fresh-cluster preflight library.",
        "Files Changed": "scripts/cluster_lifecycle.py; scripts/job_migrate.py; scripts/prepare_validation_cluster.py; tests/test_mlflow_pkg_resources_compat.py; tests/test_pip_install_hang_fix.py; tests/test_prepare_validation_cluster.py; scripts/deploy_mlflow_pkg_resources_fix.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/cluster_lifecycle.py; /Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; /Workspace/testing/param/AI_TOOL/scripts/prepare_validation_cluster.py; /Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl",
        "Validation / Result": "PASS: 64 focused tests; clean AIDP kernel imported pkg_resources and MLflow successfully with Setuptools 80.10.2 and MLflow 2.14.2. Isolated Scoring retry 249cfddd-3475-415e-aa34-1232673fcb95 passed the former import failure and reached cell 22/47.",
        "Resolution Date": datetime(2026, 8, 6),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    spark_read_display_issue = {
        **common,
        "Issue ID": "MIG-ISS-0058",
        "Status": "Resolved - rerun required",
        "Severity": "Medium",
        "Component / Step": "Pass-1 deterministic rewrite / BSRISK Scoring cell 22 of 47",
        "Error Summary": "spark.read.table(...).limit(10).display() remained unchanged and failed on AIDP because PySpark DataFrame has no display method.",
        "Root Cause": "The AST detector recognized direct spark.table(...) and generic proven DataFrame chains, but not spark.read.table(...), whose table-call owner is the spark.read attribute.",
        "Fix Applied": "Extended the deterministic Spark display detector to recognize spark.read.table/sql owners and rewrite the expression to display(spark.read.table(...).limit(10)). Deployed the generic rule and patched the already-migrated Scoring notebook so the current retry artifact also contains the fix.",
        "Files Changed": "scripts/job_migrate.py; tests/test_navi_manual_improvements.py; scripts/deploy_spark_read_display_fix.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; /Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/bsrisk_scoring.ipynb",
        "Validation / Result": "PASS: 8 focused Spark display tests. Remote engine SHA-256 02a6325a8765cf66ee1885b6ac976ea97b91333fe9f8d4757ee90ed0d92bf10c verified; migrated notebook JSON index 22 (UI cell 23) re-downloaded and verified. No ai_tool_exported notebook was modified.",
        "Resolution Date": datetime(2026, 8, 6),
        "Evidence / Reference": "Failed isolated run 249cfddd-3475-415e-aa34-1232673fcb95; engine backup /Workspace/testing/param/AI_TOOL/scripts/job_migrate.before_spark_read_display_20260806T104318Z.py; notebook backup bsrisk_scoring.before_spark_read_display_20260806T104318Z.ipynb",
        "Rollback": "Restore the timestamped engine and migrated-notebook backups listed in Evidence / Reference.",
        "Notes": "The source/export snapshot was deliberately left unchanged. Future conversions receive the fix from the shared engine.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    strict_preflight_issue = {
        **common,
        "Issue ID": "MIG-ISS-0059",
        "Status": "Resolved - rerun required",
        "Severity": "Critical",
        "Component / Step": "Active ClusterSession bootstrap / strict migration preflight",
        "Error Summary": "A fresh Scoring kernel loaded aidp_compat with an empty runtime S3-to-OCI mapping and reached cell 14 before failing, even though the authoritative 560-entry workspace mapping existed.",
        "Root Cause": "The wheel intentionally did not package tenancy-specific config, while s3_compat fell back to /aidp/libraries/python/arm/config. The prior hydration helper was wired to an unused SessionPool; live workflow migrations use ClusterSession. Missing mappings returned an empty dict instead of failing before notebook execution.",
        "Fix Applied": "Added a hard strict-preflight contract to direct and workflow migration paths: validate task filters, normalize all job/task parameter values to String, reject missing/empty mappings, embed and hydrate the authoritative mapping in the active kernel, require Spark/aidp_compat plus a PASS marker, and register/revalidate the same bootstrap on cluster switches and reconnects.",
        "Files Changed": "scripts/job_migrate.py; scripts/job_migrate_from_workflow.py; scripts/cluster_session.py; tests/test_strict_preflight_contract.py; tests/test_job_migrate_bucket_bootstrap.py; scripts/deploy_strict_preflight_contract.py; scripts/smoke_strict_preflight_contract.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; /Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py; /Workspace/testing/param/AI_TOOL/scripts/cluster_session.py",
        "Validation / Result": "PASS: 19 focused tests. Clean ai_tool_scoring kernel emitted strict_preflight=PASS with Spark 3.5.0, aidp_compat 0.5.6, 560 authoritative entries expanded to 703 aliases, and nfs-datascience-feature-bucket translated to oci-nfs-datascience-feature-bucket@bmhoofc0wv5e. All three deployed files were SHA-verified.",
        "Resolution Date": datetime(2026, 8, 6),
        "Evidence / Reference": "Canceled unsafe pre-fix run 17f5d6f9-5cc8-4be0-b3fd-27e4f9b6c9a4; deployment backups timestamp 20260806T115230Z; clean smoke session 909ce092-b57b-42ec-8fa8-9193e6835802 was deleted after PASS.",
        "Rollback": "Restore the three .before_strict_preflight_20260806T115230Z.py workspace backups.",
        "Notes": "No ai_tool_exported notebook was modified. The canceled run loaded the old engine and was stopped to prevent an infrastructure workaround from being persisted.",
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    task_value_propagation_issue = {
        **common,
        "Issue ID": "MIG-ISS-0060",
        "Status": "Resolved - rerun required",
        "Severity": "Critical",
        "Component / Step": "Workflow task-value propagation / scoped task reruns",
        "Error Summary": (
            "A downstream-only BSRISK migration used a stale scoring_timestamp from "
            "task_values.json instead of the explicit --param scoring_timestamp value."
        ),
        "Root Cause": (
            "The validation bridge correctly gave task values precedence over manifest "
            "parameters, but persisted task_values.json across launcher runs. Explicit "
            "run parameters were written only to manifest parameters and therefore could "
            "not replace a stale task output when the CacheEmbeddings producer was skipped."
        ),
        "Fix Applied": (
            "At the start of each job migration, clear the migrator-owned task_values.json "
            "once. Explicit values remain available through manifest_params.json; then "
            "CacheEmbeddings setTaskValue writes the generated String timestamp and it "
            "remains authoritative for all downstream tasks and reconnects. No run token "
            "or UUID state is used."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; scripts/job_migrate_from_workflow.py; "
            "tests/test_task_value_run_seed.py; tests/test_param_analysis.py; "
            "scripts/deploy_task_value_parameter_propagation.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; "
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate_from_workflow.py"
        ),
        "Validation / Result": (
            "PASS: 51 focused tests. Regression covers stale-value removal, manifest "
            "fallback for scoped reruns, producer overwrite, reconnect preservation, and "
            "the complete six-task BSRISK DAG reference chain. Clean AIDP kernel emitted "
            "TASK_VALUE_RESET_SMOKE=PASS. Workspace SHA-256 verified: job_migrate.py "
            "2cc7b9ab0f3b677b9c6a90f6dce72abc85b5fee04a718530201482f83759c323; "
            "job_migrate_from_workflow.py "
            "a24ca1564d0a08f02c0e91bd58695e42fc538a912bea2af8f33149337be0ef74."
        ),
        "Resolution Date": datetime(2026, 8, 6),
        "Evidence / Reference": (
            "Workspace backups: job_migrate.before_task_value_propagation_"
            "20260806T163649Z.py and job_migrate_from_workflow."
            "before_task_value_propagation_20260806T163649Z.py."
        ),
        "Rollback": (
            "Restore the two timestamped workspace backups listed in Evidence / Reference."
        ),
        "Notes": (
            "Full E2E behavior remains dynamic: CacheEmbeddings creates the timestamp and "
            "every subsequent task consumes that same value. For a scoped rerun that skips "
            "CacheEmbeddings, the explicit manifest parameter is used. No UUID/token "
            "mechanism exists and no ai_tool_exported notebook was modified."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    task_value_uuid_import_issue = {
        **common,
        "Issue ID": "MIG-ISS-0061",
        "Status": "Resolved - superseded",
        "Severity": "High",
        "Component / Step": "Workflow launcher / parameter propagation initialization",
        "Error Summary": (
            "The clean conversion-only run failed before CacheEmbeddings because "
            "configure_run_parameter_overrides called uuid.uuid4() without importing uuid."
        ),
        "Root Cause": (
            "The run-scoped parameter propagation implementation introduced a production "
            "UUID generation path. Initial tests injected deterministic run_token values, "
            "so they did not execute the default token-generation branch."
        ),
        "Fix Applied": (
            "The immediate missing import was diagnosed, then the UUID/run-token approach "
            "was removed entirely. The final minimal design resets the migrator-owned "
            "task-value file once at job start and leaves reconnect bootstrap read-only."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; tests/test_task_value_run_seed.py; "
            "scripts/smoke_task_value_uuid_fix.py"
        ),
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "PASS: final no-token implementation passed 51 focused tests and a clean "
            "control-cluster TASK_VALUE_RESET_SMOKE=PASS check. Deployed hashes are "
            "recorded in MIG-ISS-0060."
        ),
        "Resolution Date": datetime(2026, 8, 6),
        "Evidence / Reference": (
            "Failed clean conversion run c155f372-faf3-4c0e-bf50-5754ed00e392; "
            "workspace backup job_migrate.before_task_value_propagation_"
            "20260806T165840Z.py."
        ),
        "Rollback": (
            "Restore job_migrate.before_task_value_propagation_20260806T165840Z.py "
            "from the workspace scripts directory."
        ),
        "Notes": (
            "The failed run stopped before any workflow notebook conversion and before "
            "scoring_timestamp generation. UUID was removed from the final propagation "
            "implementation; no ai_tool_exported notebook was modified."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }

    issue_results = {
        plus_issue["Issue ID"]: upsert_issue(issues, plus_issue),
        unicode_issue["Issue ID"]: upsert_issue(issues, unicode_issue),
        export_fallback_issue["Issue ID"]: upsert_issue(issues, export_fallback_issue),
        automatic_library_issue["Issue ID"]: upsert_issue(issues, automatic_library_issue),
        task_value_string_issue["Issue ID"]: upsert_issue(issues, task_value_string_issue),
        spade_jar_issue["Issue ID"]: upsert_issue(issues, spade_jar_issue),
        parameter_default_string_issue["Issue ID"]: upsert_issue(
            issues, parameter_default_string_issue
        ),
        filestore_path_issue["Issue ID"]: upsert_issue(issues, filestore_path_issue),
        task_jar_reconcile_issue["Issue ID"]: upsert_issue(issues, task_jar_reconcile_issue),
        workflow_promotion_issue["Issue ID"]: upsert_issue(issues, workflow_promotion_issue),
        runbook_scope_timestamp_issue["Issue ID"]: upsert_issue(
            issues, runbook_scope_timestamp_issue
        ),
        missing_cache_artifact_issue["Issue ID"]: upsert_issue(
            issues, missing_cache_artifact_issue
        ),
        scoring_catalog_wait_issue["Issue ID"]: upsert_issue(
            issues, scoring_catalog_wait_issue
        ),
        savetable_restore_issue["Issue ID"]: upsert_issue(issues, savetable_restore_issue),
        dependency_storage_issue["Issue ID"]: upsert_issue(issues, dependency_storage_issue),
        model_artifact_issue["Issue ID"]: upsert_issue(issues, model_artifact_issue),
        dynamic_validation_cluster_issue["Issue ID"]: upsert_issue(
            issues, dynamic_validation_cluster_issue
        ),
        quoted_requirement_issue["Issue ID"]: upsert_issue(
            issues, quoted_requirement_issue
        ),
        empty_init_issue["Issue ID"]: upsert_issue(issues, empty_init_issue),
        utility_probe_issue["Issue ID"]: upsert_issue(issues, utility_probe_issue),
        unavailable_spade_export_issue["Issue ID"]: upsert_issue(
            issues, unavailable_spade_export_issue
        ),
        dag_control_cluster_issue["Issue ID"]: upsert_issue(
            issues, dag_control_cluster_issue
        ),
        gpu_memory_overhead_issue["Issue ID"]: upsert_issue(
            issues, gpu_memory_overhead_issue
        ),
        fresh_cluster_restart_gate_issue["Issue ID"]: upsert_issue(
            issues, fresh_cluster_restart_gate_issue
        ),
        mlflow_pkg_resources_issue["Issue ID"]: upsert_issue(
            issues, mlflow_pkg_resources_issue
        ),
        spark_read_display_issue["Issue ID"]: upsert_issue(
            issues, spark_read_display_issue
        ),
        strict_preflight_issue["Issue ID"]: upsert_issue(
            issues, strict_preflight_issue
        ),
        task_value_propagation_issue["Issue ID"]: upsert_issue(
            issues, task_value_propagation_issue
        ),
        task_value_uuid_import_issue["Issue ID"]: upsert_issue(
            issues, task_value_uuid_import_issue
        ),
    }

    jobs = workbook["Job_Reference"]
    job_result = upsert_job(
        jobs,
        {
            "Source Platform": "Databricks",
            "Source Job Name": "BSRISK Scoring Job",
            "Source Job ID": "908233304254603",
            "AI-DP Workflow Name": "ai_tool_BSRISK_Scoring_Job",
            "AI-DP Workflow Key": "35d51069-51f0-4109-b140-c6584b4a7f10",
            "Migration Cluster Name": "For_ai_tool_migration",
            "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
            "Migrated Job Cluster Name": "ai_tool_scoring",
            "Migrated Job Cluster Key": "Dynamically resolved after export",
            "Runbook": "/Workspace/testing/param/MIGRATION_RUNBOOK_BSRISK_Scoring_Job.ipynb",
            "Manifest / Report Location": (
                "/Workspace/testing/param/AI_TOOL/reports/"
                "dbx_job_908233304254603_manifest.json"
            ),
            "Notes": (
                "Pre-E2E audit completed. Manifest: 6 tasks, 40 dependencies, 0 missing. "
                "Runbook is configured for fresh all-task migration with decision_path only; "
                "dynamic scoring_timestamp propagation restored. Engine/JAR/workflow/path fixes "
                "are deployed. Runbook now resolves and prepares ai_tool_scoring after export; "
                "runtime catalog finalization remains to be reverified."
            ),
            "Last Updated": TODAY,
        },
    )

    changes = workbook["Tracker_Change_Log"]
    change_results = {
        "TRK-20260803-014": append_change_once(
            changes,
            [
                "TRK-20260803-014",
                TODAY,
                "Resolved AI-DP plus-sign path incompatibility",
                "MIG-ISS-0030",
                "Param / Codex",
                (
                    "Added and deployed generic '+' -> '_' sanitization, imported the "
                    "missing BSRISK dependency, and rebuilt a complete manifest."
                ),
            ],
        ),
        "TRK-20260803-015": append_change_once(
            changes,
            [
                "TRK-20260803-015",
                TODAY,
                "Recorded UTF-8 executor workaround",
                "MIG-ISS-0031",
                "Param / Codex",
                (
                    "Recorded the cp1252 Unicode rendering failure, applied UTF-8 output "
                    "configuration, and verified the completed BSRISK manifest directly."
                ),
            ],
        ),
        "TRK-20260804-001": append_change_once(
            changes,
            [
                "TRK-20260804-001",
                datetime(2026, 8, 4),
                "Prevented live-workspace fallback during exported migration",
                "MIG-ISS-0034",
                "Param / Codex",
                (
                    "Changed runtime child fallback resolution to remain under the "
                    "export snapshot and deployed the tested migrator update."
                ),
            ],
        ),
        "TRK-20260804-002": append_change_once(
            changes,
            [
                "TRK-20260804-002",
                datetime(2026, 8, 4),
                "Added automatic nested library discovery and recursion protection",
                "MIG-ISS-0035",
                "Param / Codex",
                (
                    "The migrator now installs packages found inside child helper "
                    "functions/literal package lists and cannot loop recursively when "
                    "a runtime dependency remains unavailable."
                ),
            ],
        ),
        "TRK-20260805-001": append_change_once(
            changes,
            [
                "TRK-20260805-001",
                datetime(2026, 8, 5),
                "Enforced String values for AIDP task-value writes",
                "MIG-ISS-0036",
                "Param / Codex",
                (
                    "The migrator now wraps every task-value payload with str(...) and "
                    "mirrors the native String contract during validation."
                ),
            ],
        ),
        "TRK-20260805-002": append_change_once(
            changes,
            [
                "TRK-20260805-002",
                datetime(2026, 8, 5),
                "Installed and verified the UTF-8-fixed BSRISK Spade JAR",
                "MIG-ISS-0037",
                "Param / Codex",
                (
                    "Replaced the runtime class source with the AIDP-proven Spade "
                    "1.6.1 fixed assembly, restarted ai_tool_scoring, and verified "
                    "UTF-8-safe GlobalVariables initialization plus decryptor loading."
                ),
            ],
        ),
        "TRK-20260805-003": append_change_once(
            changes,
            [
                "TRK-20260805-003",
                datetime(2026, 8, 5),
                "Enforced String defaults for AIDP parameter reads",
                "MIG-ISS-0038",
                "Param / Codex",
                (
                    "Hardened source and already-migrated getParameter calls so the "
                    "native AIDP JVM API never receives a numeric default."
                ),
            ],
        ),
        "TRK-20260805-004": append_change_once(
            changes,
            [
                "TRK-20260805-004",
                TODAY,
                "Consolidated BSRISK manual-run findings and E2E readiness fixes",
                "MIG-ISS-0040..MIG-ISS-0048",
                "Param / Codex",
                (
                    "Recorded /FileStore, task-JAR, workflow-promotion, runbook timestamp, "
                    "missing-cache, catalog-wait, SaveTableUtils, read_fl_tables/bucket, and "
                    "pretrained-model findings; deployed and SHA-verified generic fixes."
                ),
            ],
        ),
        "TRK-20260805-005": append_change_once(
            changes,
            [
                "TRK-20260805-005",
                TODAY,
                "Made fresh BSRISK target-cluster preparation automatic",
                "MIG-ISS-0049..MIG-ISS-0050",
                "Param / Codex",
                (
                    "Separated control and validation clusters, restored full runbook steps, "
                    "added dynamic ai_tool_scoring resolution/library readiness/restart gating, "
                    "and fixed quoted pip requirement generation."
                ),
            ],
        ),
        "TRK-20260805-006": append_change_once(
            changes,
            [
                "TRK-20260805-006",
                TODAY,
                "Fixed the latest BSRISK export blockers",
                "MIG-ISS-0051..MIG-ISS-0054",
                "Param / Codex",
                (
                    "Accepted empty Python initializers, separated file and notebook "
                    "probes, and added verified substitution of the unavailable source "
                    "Spade JAR with the fixed AIDP artifact, and corrected the DAG "
                    "cell to use the control cluster."
                ),
            ],
        ),
        "TRK-20260805-007": append_change_once(
            changes,
            [
                "TRK-20260805-007",
                TODAY,
                "Recreated BSRISK GPU cluster with safe memory overhead",
                "MIG-ISS-0055..MIG-ISS-0056",
                "Param / Codex",
                (
                    "Reduced the generated overhead default from 20% to 10%, recreated "
                    "and repointed the failed GPU cluster, and fixed fresh-cluster queued "
                    "JAR restart handling."
                ),
            ],
        ),
        "TRK-20260806-001": append_change_once(
            changes,
            [
                "TRK-20260806-001",
                datetime(2026, 8, 6),
                "Fixed MLflow import compatibility with Setuptools 82+",
                "MIG-ISS-0057",
                "Param / Codex",
                (
                    "Preserved package pins, added transitive import checks, directly "
                    "attached Setuptools 80.10.2, and verified MLflow 2.14.2 in a clean "
                    "ai_tool_scoring kernel before rerunning Scoring."
                ),
            ],
        ),
        "TRK-20260806-002": append_change_once(
            changes,
            [
                "TRK-20260806-002",
                datetime(2026, 8, 6),
                "Fixed spark.read.table DataFrame display conversion",
                "MIG-ISS-0058",
                "Param / Codex",
                (
                    "Extended the AST detector for spark.read.table(...).display(), "
                    "deployed the generic rule, and patched the migrated BSRISK "
                    "Scoring cell with verified backups."
                ),
            ],
        ),
        "TRK-20260806-003": append_change_once(
            changes,
            [
                "TRK-20260806-003",
                datetime(2026, 8, 6),
                "Added hard clean-kernel migration preflight contract",
                "MIG-ISS-0059",
                "Param / Codex",
                (
                    "Made task scope, String parameters, runtime bucket mapping, "
                    "Spark/aidp_compat, and reconnect bootstrap mandatory before "
                    "notebook execution."
                ),
            ],
        ),
        "TRK-20260806-004": append_change_once(
            changes,
            [
                "TRK-20260806-004",
                datetime(2026, 8, 6),
                "Fixed dynamic scoring_timestamp propagation across workflow tasks",
                "MIG-ISS-0060",
                "Param / Codex",
                (
                    "Added run-scoped explicit-parameter seeding for downstream-only "
                    "reruns while preserving producer-generated String task values as "
                    "the authoritative input to all subsequent tasks."
                ),
            ],
        ),
        "TRK-20260806-005": append_change_once(
            changes,
            [
                "TRK-20260806-005",
                datetime(2026, 8, 6),
                "Fixed production UUID generation in parameter propagation",
                "MIG-ISS-0061",
                "Param / Codex",
                (
                    "Imported uuid, added a production-branch regression, deployed the "
                    "engine, and verified token generation in a clean AIDP kernel."
                ),
            ],
        ),
        "TRK-20260806-006": append_change_once(
            changes,
            [
                "TRK-20260806-006",
                datetime(2026, 8, 6),
                "Replaced UUID propagation state with a minimal launch reset",
                "MIG-ISS-0060; MIG-ISS-0061",
                "Param / Codex",
                (
                    "Removed the run-token mechanism. The migrator now clears only its "
                    "task-value file once per job launch; manifest parameters, producer "
                    "writes, and reconnect behavior remain unchanged."
                ),
            ],
        ),
    }

    expand_table(issues, "IssuesFixesTable")
    expand_table(jobs, "JobReferenceTable")
    expand_table(changes, "TrackerChangeLogTable")

    workbook.save(TRACKER)
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUES={issue_results}")
    print(f"JOB_REFERENCE={job_result}")
    print(f"CHANGES={change_results}")


if __name__ == "__main__":
    main()
