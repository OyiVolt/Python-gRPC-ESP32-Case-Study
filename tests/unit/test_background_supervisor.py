"""Unit tests for protocol-agnostic background service supervision and lifecycle."""

from __future__ import annotations

import asyncio

from tenacity import RetryCallState

from oyivolt_mbem.core.common.background import (
    BackgroundService,
    BackgroundServiceManager,
    run_supervised,
)


class _DummyService:
    def __init__(self, name: str, events: list[str]) -> None:
        self.name = name
        self._events = events

    async def start(self) -> None:
        self._events.append(f"start:{self.name}")

    async def stop(self) -> None:
        self._events.append(f"stop:{self.name}")


async def test_background_service_manager_starts_in_order_and_stops_in_reverse() -> (
    None
):
    events: list[str] = []
    svc_a = _DummyService("forwarder", events)
    svc_b = _DummyService("mqtt", events)
    assert isinstance(svc_a, BackgroundService)

    manager = BackgroundServiceManager()
    manager.register(svc_a)
    manager.register(svc_b)

    await manager.start_all()
    await manager.stop_all()

    assert events == [
        "start:forwarder",
        "start:mqtt",
        "stop:mqtt",
        "stop:forwarder",
    ]


async def test_run_supervised_retries_and_invokes_callback() -> None:
    stop_event = asyncio.Event()
    attempts = 0
    retry_attempts: list[int] = []

    async def _run_once() -> None:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectionError(f"boom-{attempts}")
        stop_event.set()

    def _on_retry(state: RetryCallState) -> None:
        retry_attempts.append(state.attempt_number)

    await run_supervised(
        "test-worker",
        _run_once,
        stop_event=stop_event,
        retry_exceptions=(ConnectionError,),
        retry_base_s=0.01,
        retry_max_s=0.02,
        on_before_retry=_on_retry,
    )

    assert attempts == 3
    assert retry_attempts == [1, 2]


async def test_run_supervised_handles_cancellation_cleanly() -> None:
    stop_event = asyncio.Event()
    started = asyncio.Event()

    async def _block_forever() -> None:
        started.set()
        await asyncio.Future()

    task = asyncio.create_task(
        run_supervised(
            "blocking-worker",
            _block_forever,
            stop_event=stop_event,
            retry_exceptions=(OSError,),
            retry_base_s=0.01,
            retry_max_s=0.02,
        )
    )
    await started.wait()
    task.cancel()
    await task  # Should exit cleanly without propagating CancelledError
