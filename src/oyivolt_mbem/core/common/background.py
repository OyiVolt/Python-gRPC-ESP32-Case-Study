"""Protocol-agnostic background service lifecycle and tenacity supervision helpers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol, runtime_checkable

from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    wait_random_exponential,
)

logger = logging.getLogger("oyivolt_mbem.background")


@runtime_checkable
class BackgroundService(Protocol):
    """Uniform lifecycle contract for long-lived async background services."""

    async def start(self) -> None:
        """Start the background service."""
        ...

    async def stop(self) -> None:
        """Gracefully stop the background service."""
        ...


class BackgroundServiceManager:
    """Starts registered background services in order and stops them in reverse order."""

    def __init__(self) -> None:
        self._services: list[BackgroundService] = []

    def register(self, service: BackgroundService) -> None:
        """Register a background service to be managed during app lifespan."""
        self._services.append(service)

    @property
    def services(self) -> tuple[BackgroundService, ...]:
        """Return registered services in startup order."""
        return tuple(self._services)

    async def start_all(self) -> None:
        """Start all registered services in registration order."""
        for service in self._services:
            await service.start()

    async def stop_all(self) -> None:
        """Stop all registered services in reverse registration order."""
        for service in reversed(self._services):
            await service.stop()


async def run_supervised(
    name: str,
    run_once: Callable[[], Awaitable[None]],
    *,
    stop_event: asyncio.Event,
    retry_exceptions: tuple[type[BaseException], ...],
    retry_base_s: float = 1.0,
    retry_max_s: float = 30.0,
    on_before_retry: Callable[[RetryCallState], None] | None = None,
    log: logging.Logger | None = None,
) -> None:
    """Run an async connection/stream loop under tenacity exponential-backoff supervision.

    Retries ``run_once`` whenever an exception in ``retry_exceptions`` occurs,
    logging each backoff attempt and exiting cleanly on ``stop_event`` or
    ``asyncio.CancelledError``.
    """
    active_logger = log or logger

    def _before_sleep(retry_state: RetryCallState) -> None:
        if on_before_retry is not None:
            on_before_retry(retry_state)
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        sleep_s = (
            retry_state.next_action.sleep if retry_state.next_action else retry_base_s
        )
        active_logger.warning(
            "%s failed (attempt %d, err=%s). Retrying in %.2fs...",
            name,
            retry_state.attempt_number,
            exc,
            sleep_s,
        )

    try:
        while not stop_event.is_set():
            retrying = AsyncRetrying(
                retry=retry_if_exception_type(retry_exceptions),
                wait=wait_random_exponential(multiplier=retry_base_s, max=retry_max_s),
                before_sleep=_before_sleep,
                reraise=True,
            )
            async for attempt in retrying:
                with attempt:
                    if stop_event.is_set():
                        return
                    await run_once()
    except asyncio.CancelledError:
        active_logger.info("%s loop cancelled.", name)
