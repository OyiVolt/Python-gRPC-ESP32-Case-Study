"""Declarative microservice primitives (DI, EventRouter, MQTT, gRPC, Registry)."""

from oyivolt_mbem.core.microservices.di import DependencyResolver, Depends, State
from oyivolt_mbem.core.microservices.events import (
    EventContext,
    EventHandler,
    EventMiddleware,
    EventRouter,
    match_event_pattern,
)
from oyivolt_mbem.core.microservices.grpc import (
    GrpcContext,
    GrpcRouter,
    GrpcServerTransport,
)
from oyivolt_mbem.core.microservices.mqtt import MQTTTransport
from oyivolt_mbem.core.microservices.registry import MicroserviceRegistry, StateBindable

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
