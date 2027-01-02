"""FastAPI dependency injection helpers for Central Service."""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request

from oyivolt_mbem.apps.central_service.telemetry.hub import CentralTelemetryHub
from oyivolt_mbem.core.microservices import Depends as MsDepends
from oyivolt_mbem.core.microservices import State
from oyivolt_mbem.core.storage import TelemetryRepository


def get_repository(request: Request) -> TelemetryRepository:
    return request.app.state.repo  # type: ignore[no-any-return]


def get_servicer(request: Request) -> CentralTelemetryHub:
    return request.app.state.telemetry_hub  # type: ignore[no-any-return]


def get_grpc_port(request: Request) -> int:
    return int(request.app.state.grpc_port)


def ms_get_repository(state: State) -> TelemetryRepository:
    return state.repo  # type: ignore[no-any-return]


def ms_get_telemetry_hub(state: State) -> CentralTelemetryHub:
    return state.telemetry_hub  # type: ignore[no-any-return]


RepoDep = Annotated[TelemetryRepository, Depends(get_repository)]
ServicerDep = Annotated[CentralTelemetryHub, Depends(get_servicer)]
GrpcPortDep = Annotated[int, Depends(get_grpc_port)]

MsRepoDep = Annotated[TelemetryRepository, MsDepends(ms_get_repository)]
MsTelemetryHubDep = Annotated[CentralTelemetryHub, MsDepends(ms_get_telemetry_hub)]
