"""Deterministic Prefect task retries and cancellation on an in-process API.

The flow and task engines are the pinned library. This module only supplies
synthetic failures and an ASGI app so nothing listens on a TCP port.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Awaitable, Callable, TypeVar
from uuid import UUID

from prefect import flow, task
from prefect.client.orchestration import PrefectClient
from prefect.client.schemas import SetStateStatus
from prefect.context import AsyncClientContext
from prefect.events.clients import NullEventsClient
from prefect.events.worker import EventsWorker
from prefect.runtime import flow_run
from prefect.server.api.server import create_app
from prefect.server.database.dependencies import temporary_database_interface
from prefect.settings import (
    PREFECT_SERVER_ANALYTICS_ENABLED,
    PREFECT_SERVER_DATABASE_CONNECTION_URL,
    PREFECT_SERVER_EPHEMERAL_ENABLED,
    temporary_settings,
)
from prefect.states import Cancelling
from prefect.utilities.asyncutils import run_coro_as_sync

# The events worker would start a subprocess server and bind a port.
EventsWorker.set_client_override(NullEventsClient)

COUNTS: dict[str, int] = {}
CANCEL: dict[str, str] = {}


def pinned_file_hashes(upstream: Path) -> dict[str, str]:
    """SHA-256 of engine files from the clone and from the imported package."""
    import prefect

    installed = Path(prefect.__file__).resolve().parent
    cloned = upstream / "src" / "prefect"
    relative = (
        "flow_engine.py",
        "task_engine.py",
        "server/orchestration/core_policy.py",
    )
    found: dict[str, str] = {}
    for name in relative:
        left = installed / name
        right = cloned / name
        found[f"installed:{name}"] = hashlib.sha256(left.read_bytes()).hexdigest()
        found[f"clone:{name}"] = hashlib.sha256(right.read_bytes()).hexdigest()
    return found


T = TypeVar("T")


def run_ephemeral(database: Path, work: Callable[[PrefectClient], Awaitable[T]]) -> T:
    """Run `work` against Prefect's ASGI app. The app does not bind a port."""
    database.parent.mkdir(parents=True, exist_ok=True)
    connection = "sqlite+aiosqlite:///" + database.resolve().as_posix()

    async def _go() -> T:
        with temporary_database_interface():
            with temporary_settings(
                updates={
                    PREFECT_SERVER_DATABASE_CONNECTION_URL: connection,
                    PREFECT_SERVER_ANALYTICS_ENABLED: False,
                    PREFECT_SERVER_EPHEMERAL_ENABLED: False,
                }
            ):
                app = create_app(ephemeral=True, ignore_cache=True)
                client = PrefectClient(api=app)
                context = AsyncClientContext.model_construct(client=client)
                context._httpx_settings = None
                context._context_stack = 0
                context._token = None
                async with context:
                    return await work(client)

    return run_coro_as_sync(_go())


def _attempt(name: str, succeed_on: int) -> str:
    COUNTS[name] = COUNTS.get(name, 0) + 1
    seen = COUNTS[name]
    if seen < succeed_on:
        raise RuntimeError(f"synthetic failure {name} attempt {seen}")
    return f"ok-{name}-{seen}"


@task(name="recovers", retries=2, retry_delay_seconds=0)
async def recovers() -> str:
    return _attempt("recovers", succeed_on=3)


@task(name="no-retry", retries=0, retry_delay_seconds=0)
async def no_retry() -> str:
    return _attempt("no-retry", succeed_on=3)


@flow(name="retry-until-recovered")
async def retry_until_recovered() -> str:
    return await recovers()


@flow(name="fail-without-retry")
async def fail_without_retry() -> str:
    return await no_retry()


@task(name="request-cancel")
async def request_cancel() -> str:
    context = AsyncClientContext.get()
    result = await context.client.set_flow_run_state(
        flow_run.id, Cancelling(), force=False
    )
    CANCEL["status"] = result.status.name
    CANCEL["state_type"] = result.state.type.value
    CANCEL["flow_run_id"] = str(flow_run.id)
    return "requested"


@task(name="after-cancel")
async def after_cancel() -> str:
    COUNTS["after-cancel"] = COUNTS.get("after-cancel", 0) + 1
    return "after"


@flow(name="cancel-during-run")
async def cancel_during_run() -> str:
    await request_cancel()
    return await after_cancel()


async def reject_cancel_after_completion(
    client: PrefectClient, flow_run_id: str
) -> tuple[str, str]:
    """Propose Cancelling. A finished run must stay completed."""
    flow_id = UUID(flow_run_id)
    result = await client.set_flow_run_state(flow_id, Cancelling(), force=False)
    stored = await client.read_flow_run(flow_id)
    stored_type = stored.state.type.value if stored.state is not None else "MISSING"
    return result.status.name, stored_type


def accepted_status() -> str:
    return SetStateStatus.ACCEPT.name
