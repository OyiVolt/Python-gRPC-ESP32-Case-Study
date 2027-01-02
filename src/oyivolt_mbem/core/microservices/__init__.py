"""Declarative microservice primitives (DI, EventRouter, MQTT, gRPC, Registry)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from oyivolt_mbem.core.microservices.di import DependencyResolver, Depends, State
from oyivolt_mbem.core.microservices.events import (
    EventContext,
    EventHandler,
    EventMiddleware,
    EventRouter,
    match_event_pattern,
)
from oyivolt_mbem.core.microservices.registry import MicroserviceRegistry, StateBindable

if TYPE_CHECKING:
    from oyivolt_mbem.core.microservices.grpc import (
        GrpcContext,
        GrpcRouter,
        GrpcServerTransport,
    )
    from oyivolt_mbem.core.microservices.mqtt import MQTTTransport

_LAZY_IMPORTS: dict[str, tuple[str, str]] = {
    "GrpcContext": ("oyivolt_mbem.core.microservices.grpc", "GrpcContext"),
    "GrpcRouter": ("oyivolt_mbem.core.microservices.grpc", "GrpcRouter"),
    "GrpcServerTransport": (
        "oyivolt_mbem.core.microservices.grpc",
        "GrpcServerTransport",
    ),
    "MQTTTransport": ("oyivolt_mbem.core.microservices.mqtt", "MQTTTransport"),
}


def __getattr__(name: str) -> Any:
    target = _LAZY_IMPORTS.get(name)
    if target is not None:
        module_name, attr_name = target
        module = __import__(module_name, fromlist=[attr_name])
        return getattr(module, attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "Depends",
    "DependencyResolver",
    "EventContext",
    "EventHandler",
    "EventMiddleware",
    "EventRouter",
    "GrpcContext",
    "GrpcRouter",
    "GrpcServerTransport",
    "MQTTTransport",
    "MicroserviceRegistry",
    "State",
    "StateBindable",
    "match_event_pattern",
]
