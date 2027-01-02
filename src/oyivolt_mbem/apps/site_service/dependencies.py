"""FastAPI dependency injection helpers for Site Service."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from oyivolt_mbem.apps.site_service.sync.grpc_forwarder import GrpcOutboundForwarder
from oyivolt_mbem.core.common.pubsub import TelemetryPubSubHub
from oyivolt_mbem.core.microservices import Depends as MsDepends
from oyivolt_mbem.core.microservices import MQTTTransport, State
from oyivolt_mbem.core.storage import TelemetryRepository


def get_repository(request: Request) -> TelemetryRepository:
    return request.app.state.repo  # type: ignore[no-any-return]


def get_hub(request: Request) -> TelemetryPubSubHub:
    return request.app.state.hub  # type: ignore[no-any-return]


def get_forwarder(request: Request) -> GrpcOutboundForwarder | None:
    return request.app.state.forwarder  # type: ignore[no-any-return]


def get_mqtt_consumer(request: Request) -> MQTTTransport | None:
    return request.app.state.mqtt_consumer  # type: ignore[no-any-return]


def ms_get_repository(state: State) -> TelemetryRepository:
    return state.repo  # type: ignore[no-any-return]


def ms_get_hub(state: State) -> TelemetryPubSubHub:
    return state.hub  # type: ignore[no-any-return]


def ms_get_forwarder(state: State) -> GrpcOutboundForwarder | None:
    return getattr(state, "forwarder", None)


def ms_get_building_id(state: State) -> str | None:
    return getattr(state, "building_id", None)


RepoDep = Annotated[TelemetryRepository, Depends(get_repository)]
HubDep = Annotated[TelemetryPubSubHub, Depends(get_hub)]
ForwarderDep = Annotated[GrpcOutboundForwarder | None, Depends(get_forwarder)]
MqttDep = Annotated[MQTTTransport | None, Depends(get_mqtt_consumer)]

MsRepoDep = Annotated[TelemetryRepository, MsDepends(ms_get_repository)]
MsHubDep = Annotated[TelemetryPubSubHub, MsDepends(ms_get_hub)]
MsForwarderDep = Annotated[GrpcOutboundForwarder | None, MsDepends(ms_get_forwarder)]
MsBuildingIdDep = Annotated[str | None, MsDepends(ms_get_building_id)]
