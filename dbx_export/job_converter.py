"""DBX job → AIDP workflow payload.

Slim port of convert_to_dbcJob + convert_dbcjob_to_aidpjob from the reference
notebook (cells 90, 92). Rewrites:
  - workflow name → <prefix>_<sanitized DBX name>
  - task notebookPath → <target_base>/notebooks/<DBX-relative path>
  - cluster_key → AIDP cluster key (via registry built earlier)
  - task_key → sanitized (translate "-() " to "____")
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from . import sanitizer
from .param_analysis import ParamPlan
from .sanitizer import dbx_to_aidp_path, sanitize_task_key, sanitize_workflow_name


def _convert_parameters(items) -> List[Dict[str, str]]:
    if not items:
        return []
    out = []
    for it in items:
        if isinstance(it, dict):
            name = it.get("name")
            value = it.get("default", it.get("value"))
            if name is not None:
                out.append({"name": str(name), "value": str(value) if value is not None else ""})
    return out


def _merge_params(base: List[Dict[str, str]],
                  extra: Optional[List[Dict[str, str]]]) -> List[Dict[str, str]]:
    """Merge param-analysis extras (Q2 taskValues declarations) into a task's
    base parameters, deduped by name. A non-empty extra value (the reader's
    {{tasks...}} reference) overrides an empty base entry; base values are
    otherwise preserved."""
    if not extra:
        return base
    by_name = {p["name"]: p for p in base}
    for p in extra:
        cur = by_name.get(p["name"])
        if cur is None:
            base.append(p)
            by_name[p["name"]] = p
        elif p.get("value") and not cur.get("value"):
            cur["value"] = p["value"]
    return base


def _drop_shadowing_job_params(params: List[Dict[str, str]],
                               job_level_names: Optional[set]) -> List[Dict[str, str]]:
    """Drop task-level params that are EMPTY placeholders for a name hoisted to
    job level — they would shadow the job-level value (task overrides job). A
    non-empty task value is a genuine override and is preserved. Job params
    propagate to a task's getParameter without a task-level declaration
    (confirmed AIDP behaviour), so the empty duplicate adds nothing but risk."""
    if not job_level_names:
        return params
    return [p for p in params
            if not (p["name"] in job_level_names and not p.get("value"))]


def _convert_schedule(
    sched: Optional[Dict[str, Any]],
    force_pause: bool = True,
) -> Optional[Dict[str, Any]]:
    """Convert a DBX schedule to the AIDP shape.

    By default the schedule is forced to PAUSED: a freshly-exported workflow is
    not yet known to run cleanly on AIDP, and an active cron would keep firing
    failing runs and wasting compute. Pass force_pause=False to carry over the
    original DBX pause_status instead.
    """
    if not sched:
        return None
    if force_pause:
        pause_status = "PAUSED"
    else:
        pause_status = sched.get("pause_status", "PAUSED")
    return {
        "timezoneId": sched.get("timezone_id"),
        "quartzCronExpression": sched.get("quartz_cron_expression"),
        "pauseStatus": pause_status,
    }


def _convert_depends_on(deps) -> List[Dict[str, Any]]:
    out = []
    for d in deps or []:
        out.append({
            "taskKey": sanitize_task_key(d.get("task_key", "")),
            "outcome": d.get("outcome"),
        })
    return out


def convert_dbx_task(
    dbx_task: Dict[str, Any],
    target_base: str,
    dbx_cluster_key_to_aidp_key: Dict[str, str],
    dbx_existing_cluster_id_to_aidp_key: Optional[Dict[str, str]] = None,
    force_no_retries: bool = True,
    extra_params: Optional[List[Dict[str, str]]] = None,
    job_level_names: Optional[set] = None,
) -> Optional[Dict[str, Any]]:
    """Convert a single DBX task. Returns None if unsupported task type.

    extra_params: task-value ({{tasks...}}) parameter declarations discovered by
    param_analysis (setter valueless / reader reference), merged into the
    notebook task's parameters. See dbx_export/param_analysis.py.

    job_level_names: names hoisted to JOB level (Q1). An empty task-level entry
    for such a name is a redundant placeholder that would SHADOW the job-level
    value at runtime (task params override job params) — so it is dropped. A
    non-empty task value is a real per-task override and is kept.

    Cluster resolution checks BOTH registries in this order:
      1. task.job_cluster_key → dbx_cluster_key_to_aidp_key (inline job_clusters[])
      2. task.existing_cluster_id → dbx_existing_cluster_id_to_aidp_key
         (standalone DBX clusters referenced by ID — phase 3 fetches their
         spec and creates AIDP equivalents)
    """
    task_key = sanitize_task_key(dbx_task.get("task_key", ""))
    depends = _convert_depends_on(dbx_task.get("depends_on", []))

    # Map cluster.
    cluster = None
    job_cluster_key = dbx_task.get("job_cluster_key")
    existing_cluster_id = dbx_task.get("existing_cluster_id")
    if job_cluster_key and job_cluster_key in dbx_cluster_key_to_aidp_key:
        cluster = {"clusterKey": dbx_cluster_key_to_aidp_key[job_cluster_key]}
    elif existing_cluster_id and dbx_existing_cluster_id_to_aidp_key \
            and existing_cluster_id in dbx_existing_cluster_id_to_aidp_key:
        cluster = {"clusterKey": dbx_existing_cluster_id_to_aidp_key[existing_cluster_id]}

    run_if = dbx_task.get("run_if") or "ALL_SUCCESS"
    # Reference cell 88: ALL_DONE with no deps → ALL_SUCCESS
    if run_if == "ALL_DONE" and not depends:
        run_if = "ALL_SUCCESS"

    # Respect DBX's task-level timing/retry settings, but clamp the timeout
    # to a 10-hour floor: a freshly-exported workflow on AIDP often needs
    # more time than the DBX original, and a short DBX timeout would just
    # cause spurious task failures. Larger DBX timeouts pass through unchanged.
    # AIDP rejects 0 here too, so any falsy value becomes the floor.
    timeout = max(dbx_task.get("timeout_seconds") or 0, 36000)
    if force_no_retries:
        # A freshly-exported workflow is not yet known to run cleanly on AIDP;
        # retries would just re-run failing tasks and waste compute (same
        # rationale as forcing the schedule PAUSED). Force 0 at the task level
        # (AIDP has no separate job-level retry). --preserve-retries opts out.
        max_retries = 0
        retry_on_timeout = False
    else:
        max_retries = dbx_task.get("max_retries") or 0
        retry_on_timeout = bool(dbx_task.get("retry_on_timeout") or False)
    # AIDP caps minRetryIntervalMillis at 600000 (10 min) and validates the
    # range regardless of maxRetries. When maxRetries is 0 the value is
    # functionally unused; set a safe default. Otherwise clamp DBX's value.
    if max_retries <= 0:
        min_retry_interval_ms = 20
    else:
        min_retry_interval_ms = min(dbx_task.get("min_retry_interval_millis") or 20, 600000)

    nb = dbx_task.get("notebook_task")
    if nb:
        # DBX notebook_path is canonical REST form (/Users/foo@bar/notebook).
        # Use it as-is; dbx_to_aidp_path adds the .ipynb suffix and target
        # prefix (plus a GIT/ segment for git-source tasks, matching the
        # destination path the orchestrator used when uploading the notebook).
        nb_path = nb.get("notebook_path", "").strip()
        is_git = nb.get("source") == "GIT"
        aidp_nb_path = dbx_to_aidp_path(
            nb_path, target_base, sanitizer.KIND_NOTEBOOK, is_git=is_git,
        )
        return {
            "type": "NOTEBOOK_TASK",
            "taskKey": task_key,
            "notebookPath": aidp_nb_path,
            "dependsOn": depends,
            "runIf": run_if,
            "maxRetries": max_retries,
            "minRetryIntervalMillis": min_retry_interval_ms,
            "isRetryOnTimeout": retry_on_timeout,
            "cluster": cluster,
            # Order matters: shadow-strip the BASE (widget) params FIRST, then
            # merge the Q2 extras. Stripping after the merge could delete a Q2
            # setter's valueless output declaration ({name, value: ""}) if that
            # key were also job-level-hoisted — breaking {{tasks...}} resolution.
            "parameters": _merge_params(
                _drop_shadowing_job_params(
                    _convert_parameters(
                        [{"name": k, "value": v}
                         for k, v in (nb.get("base_parameters") or {}).items()]
                    ),
                    job_level_names,
                ),
                extra_params,
            ),
            "timeoutSeconds": timeout,
        }

    py = dbx_task.get("spark_python_task")
    if py:
        # DBX python_file is canonical REST form too. Pass through unchanged.
        py_path = py.get("python_file", "").strip()
        aidp_py_path = dbx_to_aidp_path(py_path, target_base, sanitizer.KIND_CONFIG) if py_path else ""
        return {
            "type": "PYTHON_TASK",
            "taskKey": task_key,
            "dependsOn": depends,
            "runIf": run_if,
            "maxRetries": max_retries,
            "minRetryIntervalMillis": min_retry_interval_ms,
            "isRetryOnTimeout": retry_on_timeout,
            "filePath": aidp_py_path,
            "commandLineArguments": "",
            "cluster": cluster,
            "parameters": [],
            "timeoutSeconds": timeout,
        }

    cond = dbx_task.get("condition_task")
    if cond:
        return {
            "type": "IF_ELSE_TASK",
            "taskKey": task_key,
            "dependsOn": depends,
            "runIf": run_if,
            "expressions": [{"key": "A", "value": f"{cond.get('left')} {cond.get('op')} {cond.get('right')}"}],
            "condition": "A",
            "timeoutSeconds": timeout,
            "cluster": cluster,
        }

    rj = dbx_task.get("run_job_task")
    if rj:
        # AIDP doesn't have a perfect equivalent for sub-job invocation in the
        # supported task types; we drop these tasks and leave a note. The child
        # job itself is still exported as its own AIDP workflow.
        return None

    return None


def convert_dbx_job(
    job_data: Dict[str, Any],
    target_base: str,
    prefix: str,
    dbx_cluster_key_to_aidp_key: Dict[str, str],
    dbx_existing_cluster_id_to_aidp_key: Optional[Dict[str, str]] = None,
    aidp_default_cluster_key: Optional[str] = None,
    force_pause_schedule: bool = True,
    param_plan: Optional[ParamPlan] = None,
) -> Dict[str, Any]:
    """Build the AIDP job payload (without the shell — caller POSTs shell first).

    Returns a dict ready for PUT /jobs/{key} with name, tasks, jobClusters, etc.

    param_plan: optional result of param_analysis.analyze_task_params — hoists
    shared widget params to job level (Q1) and injects taskValues {{tasks...}}
    references onto reader/setter tasks (Q2).
    """
    settings = job_data.get("settings") or job_data
    dbx_name = settings.get("name") or f"dbx_job_{job_data.get('job_id','unknown')}"
    aidp_name = sanitize_workflow_name(dbx_name, prefix)

    # Build jobClusters[] from the AIDP cluster registry (one entry per
    # distinct AIDP cluster used by any task).
    aidp_cluster_keys = sorted({k for k in dbx_cluster_key_to_aidp_key.values() if k})
    if aidp_default_cluster_key and aidp_default_cluster_key not in aidp_cluster_keys:
        aidp_cluster_keys.append(aidp_default_cluster_key)
    job_clusters = [{"clusterKey": k} for k in aidp_cluster_keys]

    tasks = []
    for t in settings.get("tasks", []):
        extra_params = None
        if param_plan and param_plan.task_extra_params:
            extra_params = param_plan.task_extra_params.get(
                sanitize_task_key(t.get("task_key", "")))
        converted = convert_dbx_task(
            t, target_base,
            dbx_cluster_key_to_aidp_key,
            dbx_existing_cluster_id_to_aidp_key=dbx_existing_cluster_id_to_aidp_key,
            extra_params=extra_params,
            job_level_names=set(param_plan.job_level_params) if param_plan else None,
        )
        if converted:
            # Default cluster fallback if task had no job_cluster_key
            # AND no existing_cluster_id we could map.
            if not converted.get("cluster") and aidp_default_cluster_key:
                converted["cluster"] = {"clusterKey": aidp_default_cluster_key}
            tasks.append(converted)

    job_params = _convert_parameters(settings.get("parameters", []))
    # Q1: hoist shared widget params (read by a task but declared nowhere on it)
    # to job level so every task's getParameter can resolve them — mirrors DBX
    # run-level notebook_params being broadcast to all tasks.
    if param_plan and param_plan.job_level_params:
        existing = {p["name"] for p in job_params}
        for name, val in sorted(param_plan.job_level_params.items()):
            if name not in existing:
                job_params.append({"name": name, "value": val})

    payload = {
        "name": aidp_name,
        "path": "jobs",
        "description": f"JobID:{job_data.get('job_id','?')} {dbx_name}",
        "maxConcurrentRuns": settings.get("max_concurrent_runs", 1),
        "jobClusters": job_clusters,
        "tasks": tasks,
        "parameters": job_params,
        # Clamp job-level timeout to a 10-hour floor (same rationale as task
        # timeouts above — freshly-exported workflows on AIDP often need more
        # headroom). Larger DBX values pass through.
        "timeoutSeconds": max(settings.get("timeout_seconds") or 0, 36000),
    }
    sched = _convert_schedule(settings.get("schedule"), force_pause=force_pause_schedule)
    if sched:
        payload["schedule"] = sched
    return payload
