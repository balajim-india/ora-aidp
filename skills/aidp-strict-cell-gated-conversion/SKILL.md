---
name: aidp-strict-cell-gated-conversion
description: Run Databricks-to-AIDP notebook conversion with strict per-cell execution gates. Use for future conversion, migration, clean conversion-only, retry, or E2E runs when every executable root and dependency cell must execute successfully and be verified before the next cell or task starts; unresolved, skipped, data-unavailable, or code-only continuation is not acceptable.
---

# Strict cell-gated AIDP conversion

Compose this skill with `aidp-migrate-job` or the relevant migration flow. Do not alter, cancel, or restart an already-running job merely because this skill becomes available; apply it to a live run only when the user explicitly requests that action.

## Contract

For every executable cell, including recursively inlined `%run` and notebook dependencies:

1. Execute the cell in dependency and notebook order.
2. Inspect execution status, stderr/error patterns, Spark logs, and the normal migration verifier.
3. Accept only `OK` or `OK (fixed attempt N)` as a passed gate.
4. Treat `AS_IS_CANDIDATE` as pre-execution status, never as confirmation.
5. If verification fails, apply the normal scoped cell fix and re-execute the same cell. Do not advance while its retry loop is active.
6. If retries are exhausted, stop the task and overall conversion run with a clear failing notebook path, child/root designation, cell number, attempts, and final error.

Never treat these outcomes as a passed gate:

- `FAILED` followed by keeping code unchanged and continuing
- `DATA_UNAVAILABLE_AT_MIGRATION`
- code-only migration of remaining cells
- skipped execution or unverified preservation
- a failed unused helper/dependency cell
- upload success without execution success

Markdown cells require no runtime execution. Preserve them and record them as non-executable. A raw `%run` cell is executable and must pass through successful dependency inlining/execution.

## Pre-run enforcement

Before launching a new run:

1. Inspect the selected runner and runbook for all continuation paths, including root-cell retry exhaustion, child-cell retry exhaustion, missing parameters, unavailable data, circuit breakers, and task-level continuation.
2. Confirm strict gating applies to both root and dependency cells. A root-only fail-fast policy is insufficient.
3. Prefer a run-scoped strict option or runbook setting. If none exists, stop before launch and obtain approval for the smallest required engine change; do not silently change global engine behavior.
4. Confirm the source/exported notebooks remain unchanged unless the user specifically authorizes changes there.
5. Record that strict gating is enabled in the run configuration or launch evidence.

## Progress reporting

Report separately:

- tasks completed, running, and pending;
- current notebook and full path;
- whether the cell is root or dependency;
- current cell and total executable cells;
- gate state: executing, verifying, retrying, fixed-and-confirmed, or failed;
- last confirmed cell.

Do not report a cell as completed from an `AS_IS_CANDIDATE`, send acknowledgment, first output, Spark job submission, or saved artifact alone.

## Completion

Declare the conversion successful only when every executable cell in every selected root and dependency notebook has a confirmed passing gate and all migrated artifacts were persisted. Otherwise report the run as failed or incomplete; never call it successful with unexecuted/code-only cells.
