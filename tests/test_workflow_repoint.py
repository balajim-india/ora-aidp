"""Regression tests for post-migration workflow path promotion."""

from __future__ import annotations

import copy
import os
import sys

import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate  # noqa: E402


class Response:
    def __init__(self, body, status=200):
        self._body = body
        self.status_code = status

    def json(self):
        return copy.deepcopy(self._body)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


@pytest.fixture(autouse=True)
def workflow_globals(monkeypatch):
    monkeypatch.setattr(job_migrate, "AIDP_BASE", "https://aidp.example/20240831")
    monkeypatch.setattr(job_migrate, "DATALAKE_OCID", "lake")
    monkeypatch.setattr(job_migrate, "WORKSPACE_ID", "workspace")
    monkeypatch.setattr(job_migrate, "EXPORT_BASE", "ai_tool_exported/notebooks")
    monkeypatch.setattr(job_migrate, "ONLY_TASKS", None)
    monkeypatch.setattr(job_migrate, "CODE_ONLY", False)
    monkeypatch.setattr(
        job_migrate,
        "MIGRATED_BASE",
        "/Workspace/ai_tool_migrated/ai_tool_BSRISK/notebooks",
    )
    monkeypatch.setattr(job_migrate, "signer", lambda: object())


def manifest_job():
    return {
        "job_name": "ai_tool_BSRISK",
        "job_id": "workflow-key",
        "workflow_job_key": "workflow-key",
        "source": "aidp_workflow",
        "tasks": [{
            "task_key": "CacheEmbeddings",
            "notebook_path": (
                "/Workspace/ai_tool_exported/notebooks/Users/u/"
                "cache_embeddings.ipynb"
            ),
        }],
    }


def test_incomplete_task_never_mutates_workflow(monkeypatch):
    monkeypatch.setattr(
        job_migrate.http_requests,
        "get",
        lambda *a, **k: pytest.fail("HTTP must not run for incomplete tasks"),
    )
    result = job_migrate._repoint_workflow_to_migrated(
        manifest_job(), {"CacheEmbeddings": {"status": "PARTIAL"}}
    )
    assert result == {
        "status": "BLOCKED_INCOMPLETE",
        "incomplete_tasks": {"CacheEmbeddings": "PARTIAL"},
    }


def test_scoped_run_defers_whole_workflow_promotion(monkeypatch):
    monkeypatch.setattr(job_migrate, "ONLY_TASKS", {"CacheEmbeddings"})
    monkeypatch.setattr(
        job_migrate.http_requests,
        "get",
        lambda *a, **k: pytest.fail("scoped runs must not mutate the workflow"),
    )

    result = job_migrate._repoint_workflow_to_migrated(
        manifest_job(), {"CacheEmbeddings": {"status": "PASS"}}
    )

    assert result == {
        "status": "DEFERRED_SCOPED",
        "selected_tasks": ["CacheEmbeddings"],
    }


def test_code_only_run_defers_whole_workflow_promotion(monkeypatch):
    monkeypatch.setattr(job_migrate, "CODE_ONLY", True)
    monkeypatch.setattr(
        job_migrate.http_requests,
        "get",
        lambda *a, **k: pytest.fail("code-only runs must not mutate the workflow"),
    )

    result = job_migrate._repoint_workflow_to_migrated(
        manifest_job(), {"CacheEmbeddings": {"status": "CONVERTED_NOT_VALIDATED"}}
    )

    assert result == {"status": "DEFERRED_CODE_ONLY"}


def test_pass_repoints_and_verifies_task_path(monkeypatch):
    state = {
        "name": "ai_tool_BSRISK",
        "tasks": [{
            "taskKey": "CacheEmbeddings",
            "notebookPath": (
                "/Workspace/ai_tool_exported/notebooks/Users/u/"
                "cache_embeddings.ipynb"
            ),
        }],
        "parameters": [],
    }
    puts = []

    def get(*args, **kwargs):
        return Response(state)

    def put(url, auth, json, timeout):
        puts.append(copy.deepcopy(json))
        state.update(copy.deepcopy(json))
        return Response(state)

    monkeypatch.setattr(job_migrate.http_requests, "get", get)
    monkeypatch.setattr(job_migrate.http_requests, "put", put)
    result = job_migrate._repoint_workflow_to_migrated(
        manifest_job(), {"CacheEmbeddings": {"status": "PASS"}}
    )

    expected = (
        "/Workspace/ai_tool_migrated/ai_tool_BSRISK/notebooks/"
        "Users/u/cache_embeddings.ipynb"
    )
    assert result["status"] == "UPDATED"
    assert result["changes"][0]["to"] == expected
    assert puts[0]["tasks"][0]["notebookPath"] == expected


def test_already_migrated_verifies_without_put(monkeypatch):
    target = (
        "/Workspace/ai_tool_migrated/ai_tool_BSRISK/notebooks/"
        "Users/u/cache_embeddings.ipynb"
    )
    state = {
        "name": "ai_tool_BSRISK",
        "tasks": [{"taskKey": "CacheEmbeddings", "notebookPath": target}],
    }
    monkeypatch.setattr(
        job_migrate.http_requests, "get", lambda *a, **k: Response(state)
    )
    monkeypatch.setattr(
        job_migrate.http_requests,
        "put",
        lambda *a, **k: pytest.fail("already-migrated workflow must not be PUT"),
    )
    result = job_migrate._repoint_workflow_to_migrated(
        manifest_job(), {"CacheEmbeddings": {"status": "ALREADY_MIGRATED"}}
    )
    assert result["status"] == "ALREADY_MIGRATED"
