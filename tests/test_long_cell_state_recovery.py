"""Regression tests for automatic long-cell WebSocket state recovery."""

import asyncio
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_DIR, "scripts"))

from cluster_session import ClusterSession


def _cluster_session():
    """Build an isolated ClusterSession without touching its singleton."""
    instance = object.__new__(ClusterSession)
    instance._initialized = False
    ClusterSession.__init__(instance)
    instance._session = SimpleNamespace(_ws_alive=True)
    return instance


def _ok(text=""):
    outputs = [] if not text else [{"type": "stream", "text": text}]
    return {"status": "ok", "outputs": outputs}


def test_tracked_execution_records_exact_full_code_only_after_success():
    session = _cluster_session()
    session._task_replay_active = True
    session.execute = AsyncMock(side_effect=[_ok(), {"status": "error", "outputs": []}])
    long_code = "value = '" + ("x" * 5000) + "'"

    async def run():
        await session.execute_tracked(long_code, timeout=14400, replay_tag="cell-1")
        await session.execute_tracked("broken()", timeout=14400, replay_tag="cell-2")

    asyncio.run(run())

    assert session._task_replay_journal == [
        {"tag": "cell-1", "code": long_code, "timeout": 14400}
    ]


def test_reconnect_with_preserved_marker_does_not_replay_cells():
    session = _cluster_session()
    session._task_replay_active = True
    session._task_replay_journal = [
        {"tag": "cell-1", "code": "x = 1", "timeout": 14400}
    ]
    session.execute = AsyncMock(return_value=_ok("True\n"))

    result = asyncio.run(session.recover_task_state())

    assert result == {"status": "preserved", "replayed": 0}
    assert session._state_loss_count == 0
    assert session._state_recovery_count == 0
    assert session.execute.await_count == 1  # marker probe only


def test_missing_marker_replays_all_successful_cells_in_order():
    session = _cluster_session()
    session._task_replay_active = True
    session._task_replay_journal = [
        {"tag": "child:init:0", "code": "import torch", "timeout": 14400},
        {"tag": "cell-5", "code": "device = 'cpu'", "timeout": 14400},
    ]
    # marker probe False, marker restore OK, then two ordered replays OK
    session.execute = AsyncMock(side_effect=[
        _ok("False\n"), _ok(), _ok(), _ok()
    ])

    result = asyncio.run(session.recover_task_state())

    assert result == {"status": "replayed", "replayed": 2}
    assert session._state_loss_count == 1
    assert session._state_recovery_count == 1
    executed = [call.args[0] for call in session.execute.await_args_list]
    assert executed[-2:] == ["import torch", "device = 'cpu'"]


def test_replay_failure_is_counted_and_stops_before_later_cells():
    session = _cluster_session()
    session._task_replay_active = True
    session._task_replay_journal = [
        {"tag": "cell-1", "code": "x = 1", "timeout": 14400},
        {"tag": "cell-2", "code": "y = x + 1", "timeout": 14400},
    ]
    session.execute = AsyncMock(side_effect=[
        _ok("False\n"), _ok(), {"status": "error", "outputs": []}
    ])

    result = asyncio.run(session.recover_task_state())

    assert result["status"] == "failed"
    assert result["reason"] == "replay failed at cell-1"
    assert result["replayed"] == 0
    assert session._state_recovery_failures == 1
    assert session.execute.await_count == 3


def test_dead_transport_is_recovered_before_marker_probe():
    session = _cluster_session()
    session._session._ws_alive = False
    session._task_replay_active = True
    session.execute = AsyncMock(return_value=_ok("True\n"))

    async def fake_recycle(if_dead_only=False):
        assert if_dead_only is True
        session._session._ws_alive = True

    session._do_recycle_async = fake_recycle

    result = asyncio.run(session.recover_task_state())

    assert result["status"] == "preserved"
    assert session._session._ws_alive is True
