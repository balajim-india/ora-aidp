"""Regression coverage for runtime pins across migration cluster changes."""

import asyncio
import os
import sys
from unittest.mock import AsyncMock, patch


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_DIR, "scripts"))

import cluster_lifecycle
from cluster_session import ClusterSession


def _isolated_session():
    instance = object.__new__(ClusterSession)
    instance._initialized = False
    ClusterSession.__init__(instance)
    instance._cluster_id = "old-cluster"
    instance._bootstrap_snippets = []
    instance.close = AsyncMock()
    instance.connect = AsyncMock()
    return instance


def test_switch_cluster_stages_runtime_pins_before_starting_target():
    """A task cluster must receive the pinned triad before it is started."""
    session = _isolated_session()
    calls = []

    async def baseline(cluster_id):
        calls.append(("baseline", cluster_id))

    async def pins(cluster_id):
        calls.append(("pins", cluster_id))

    async def start(cluster_id, timeout=0):
        calls.append(("start", cluster_id, timeout))

    async def compat(cluster_id):
        calls.append(("compat", cluster_id))

    with (
        patch.object(cluster_lifecycle, "ensure_baseline_jars_installed", baseline),
        patch.object(cluster_lifecycle, "ensure_pinned_requirements_installed", pins),
        patch.object(cluster_lifecycle, "ensure_cluster_running", start),
        patch.object(cluster_lifecycle, "ensure_aidp_compat_installed", compat),
    ):
        asyncio.run(session.switch_cluster("task-cluster", session_name="task"))

    assert calls == [
        ("baseline", "task-cluster"),
        ("pins", "task-cluster"),
        ("start", "task-cluster", 1800),
        ("compat", "task-cluster"),
    ]
    session.close.assert_awaited_once()
    session.connect.assert_awaited_once_with(
        cluster_id="task-cluster", session_name="task"
    )


def test_switch_cluster_same_target_remains_a_no_op():
    """The additive pin fix must preserve the existing same-cluster fast path."""
    session = _isolated_session()
    session._cluster_id = "same-cluster"

    with patch.object(
        cluster_lifecycle,
        "ensure_pinned_requirements_installed",
        new_callable=AsyncMock,
    ) as pins:
        asyncio.run(session.switch_cluster("same-cluster"))

    pins.assert_not_awaited()
    session.close.assert_not_awaited()
    session.connect.assert_not_awaited()
