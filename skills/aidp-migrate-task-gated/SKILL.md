---
name: aidp-migrate-task-gated
description: Migrate a Databricks-to-AIDP workflow strictly one workflow task at a time, repeatedly fixing and retesting the selected task until it passes execution and correctness review, recording issues and evidence, and requiring explicit user approval before advancing. Use when the user asks for sequential, task-by-task, gated, or controlled AIDP migration instead of migrating the whole job at once.
---

# AIDP gated task migration

Migrate exactly one workflow task, prove it works, and stop. Never advance merely because conversion completed or because the notebook was uploaded.

## Compose these skills

Read and apply the relevant installed skills in this order:

1. `aidp-migrator-overview`
2. `aidp-migrate-job`
3. `migration-status`
4. `aidp-fixup-cell` when any cell fails
5. `migration-reviewer` after execution passes

Use an existing manifest and export. Do not reconnect to Databricks or rebuild the DAG unless the user explicitly requests it or the existing manifest is unusable.

## Scope contract

Before launching, report:

- Job name and manifest path.
- Exact manifest `task_key` selected; do not guess prefixes from display order.
- Main notebook source and migrated target paths.
- Whether required `%run`/`notebook.run` dependencies will be processed.
- That other workflow tasks and global dependency backfill are excluded.
- Whether the selected notebook will be force-remigrated. Obtain explicit consent before using `--no-skip-migrated` if consent is not already present in the request.

Select the task with an exact task key where supported. If the migrator only supports substring matching, first prove the substring matches exactly one manifest task. Abort before launch if it matches zero or multiple tasks.

Required notebook dependencies are not workflow tasks. Process only dependencies reachable from the selected main notebook. Disable any post-run scan that can inspect notebooks belonging to other workflow tasks.

## Run one task

Invoke the workflow migrator with the equivalent of:

```text
--only-tasks <exact-task-key> --no-dependency-backfill
```

Use `--skip-migrated` for normal retries so known-good dependencies are reused. Use `--no-skip-migrated` only for an explicitly authorized fresh conversion or when the selected notebook itself must be rebuilt.

Immediately inspect startup logs. Confirm they show the selected task starting. If the task is shown as skipped, or another workflow task starts, cancel the run and correct the selector before continuing.

## Fix-and-test loop

Repeat until the task satisfies every PASS gate:

1. Monitor the selected task at cell level.
2. Parse the final `JOB_REPORT.md` with `migration-status`.
3. For each failed cell, identify the earliest causal cell, including inlined dependency cells.
4. Apply deterministic fixes to the migration tool when the issue is a reusable Databricks-to-AIDP pattern. Add a regression test before deploying that tool fix.
5. Use `aidp-fixup-cell` for notebook-specific recovery from the earliest affected history index.
6. Re-execute the selected task from a clean AIDP session. Do not count code-only migration as testing.
7. Run `migration-reviewer` against the migrated main notebook.
8. Re-run after review changes and collect final evidence.

Do not hide a failing prerequisite by skipping it. Do not accept a long replay as progress unless timestamps, Spark output, or WebSocket activity continue to change.

## PASS gate

Mark the task `READY_FOR_APPROVAL` only when all conditions hold:

- Task result is `PASS`, not `PARTIAL`, `FAIL`, `ALREADY_MIGRATED`, or workflow-level success with hidden cell failures.
- Every executable main-notebook cell passed in a clean-session run.
- Every required dependency cell used by the task passed or was independently proven equivalent.
- Zero cells are `MIGRATED_NOT_VALIDATED`.
- Zero exhausted retries and zero unresolved exceptions remain.
- No `DATA_UNAVAILABLE_AT_MIGRATION` classification remains unless the user explicitly accepts a documented test substitute with equivalent schema and behavior.
- `migration-reviewer` reports zero Blockers and zero Important findings.
- Writes use the approved redirect/sandbox target unless the user explicitly authorized production writes.
- The issue tracker contains the issue, root cause, reusable tool fix, tests, run ID, notebook path, cell, and final outcome.

If any condition fails, keep the gate closed and state the exact blocker. Never proceed to the next task automatically.

## Approval gate

After PASS, provide a compact evidence summary:

- Task and notebook.
- Final run ID.
- Cells passed, fixed, failed, and unvalidated.
- Dependency results.
- Reviewer result.
- Tracker update location.

Then ask the user whether to proceed to the next manifest task. Start the next task only after explicit approval.

## State and recovery

Maintain `reports/<job>/GATED_TASK_STATE.json` with:

```json
{
  "job": "<job>",
  "task": "<exact-task-key>",
  "status": "IN_PROGRESS|BLOCKED|READY_FOR_APPROVAL|APPROVED",
  "run_id": "<run-id>",
  "failed_cells": [],
  "review_blockers": [],
  "next_task": "<task-key-or-null>"
}
```

Update it after every terminal run and after user approval. On resume, read this file first and continue the same task unless its status is `APPROVED`.

Default issue tracker for the NAVI workspace:

```text
C:\Users\Param\MyData\NAVI\CODEX\AI_Migration_Issue_Fix_Tracker.xlsx
```

Back up the workbook before modifying it and preserve existing sheets, tables, formatting, and unrelated rows.
