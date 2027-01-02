"""MicroserviceRegistry connecting pluggable transports to FastAPI app state."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable

from oyivolt_mbem.core.common.background import (
    BackgroundService,
    BackgroundServiceManager,
)


@runtime_checkable
class StateBindable(Protocol):
    """Optional protocol for transports that resolve DI from application state."""

    def bind_state(self, state_provider: Callable[[], Any] | Any) -> None: ...


class MicroserviceRegistry(BackgroundServiceManager):
    """NestJS-inspired registry connecting transports to a FastAPI lifespan & state."""

    def __init__(self, state_provider: Callable[[], Any] | Any | None = None) -> None:
        super().__init__()
        self._state_provider = state_provider

    def bind_state(self, state_provider: Callable[[], Any] | Any) -> None:
        """Bind application state to the registry and all connected transports."""
        self._state_provider = state_provider
        for service in self._services:
            if isinstance(service, StateBindable):
                service.bind_state(state_provider)

    def connect(self, service: BackgroundService) -> BackgroundService:
        """Connect a transport/background service and bind state if supported."""
        if self._state_provider is not None and isinstance(service, StateBindable):
            service.bind_state(self._state_provider)
        self.register(service)
        return service
