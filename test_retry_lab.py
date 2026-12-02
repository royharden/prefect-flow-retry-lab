"""Behavior checks against the pinned Prefect engines. No imitation doubles."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import retry_lab


@pytest.fixture(autouse=True)
def _clear_counters():
    retry_lab.COUNTS.clear()
    retry_lab.CANCEL.clear()
    yield
    retry_lab.COUNTS.clear()
    retry_lab.CANCEL.clear()


def test_pinned_library_matches_clone():
    upstream = Path(os.environ["UPSTREAM"])
    hashes = retry_lab.pinned_file_hashes(upstream)
    for name in (
        "flow_engine.py",
        "task_engine.py",
        "server/orchestration/core_policy.py",
    ):
        assert hashes[f"installed:{name}"] == hashes[f"clone:{name}"]


def test_task_retries_until_deterministic_success(tmp_path: Path):
    async def _body(_client):
        state = await retry_lab.retry_until_recovered(return_state=True)
        return state.is_completed(), await state.result()

    completed, value = retry_lab.run_ephemeral(tmp_path / "retry.db", _body)
    assert completed
    assert value == "ok-recovers-3"
    assert retry_lab.COUNTS["recovers"] == 3


def test_zero_retries_fail_on_the_first_attempt(tmp_path: Path):
    async def _body(_client):
        state = await retry_lab.fail_without_retry(return_state=True)
        return state.is_failed()

    assert retry_lab.run_ephemeral(tmp_path / "once.db", _body)
    assert retry_lab.COUNTS["no-retry"] == 1


def test_running_flow_accepts_cancellation(tmp_path: Path):
    async def _body(_client):
        state = await retry_lab.cancel_during_run(return_state=True)
        return state.is_cancelled() or state.is_cancelling()

    assert retry_lab.run_ephemeral(tmp_path / "cancel.db", _body)
    assert retry_lab.CANCEL["status"] == retry_lab.accepted_status()
    assert retry_lab.CANCEL["state_type"] == "CANCELLING"


def test_finished_flow_rejects_another_cancellation(tmp_path: Path):
    async def _body(client):
        state = await retry_lab.retry_until_recovered(return_state=True)
        assert state.is_completed()
        assert await state.result() == "ok-recovers-3"
        return await retry_lab.reject_cancel_after_completion(
            client, str(state.state_details.flow_run_id)
        )

    status, stored = retry_lab.run_ephemeral(tmp_path / "done.db", _body)
    # HandleFlowTerminalStateTransitions.abort_transition forbids CANCELLING
    # once the run is already terminal.
    assert status == "ABORT"
    assert stored == "COMPLETED"
