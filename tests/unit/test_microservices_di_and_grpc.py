"""Unit tests for declarative DI, EventRouter middlewares, GrpcRouter, and MicroserviceRegistry."""

from __future__ import annotations

from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Annotated

import grpc
from grpc_health.v1 import health_pb2, health_pb2_grpc
from pydantic import BaseModel

from oyivolt_mbem.apps.site_service.telemetry.events import (
    router as site_telemetry_events,
)
from oyivolt_mbem.core.common.pubsub import TelemetryPubSubHub
from oyivolt_mbem.core.microservices import (
    Depends,
    EventContext,
    EventRouter,
    GrpcContext,
    GrpcRouter,
    GrpcServerTransport,
    MicroserviceRegistry,
    MQTTTransport,
    State,
)
from oyivolt_mbem.core.storage import InMemoryTelemetryRepository
from oyivolt_mbem.proto import pzem_004t_pb2, pzem_004t_pb2_grpc


class _ReadingDTO(BaseModel):
    device_id: str
    voltage: float


def _get_prefix(state: State) -> str:
    return str(state.prefix)


async def _get_tag(prefix: Annotated[str, Depends(_get_prefix)]) -> str:
    return f"{prefix}:tag"


_TagDep = Annotated[str, Depends(_get_tag)]


def _get_in_memory_repo(state: State) -> InMemoryTelemetryRepository:
    return state.repo  # type: ignore[no-any-return]


_InMemoryRepoDep = Annotated[InMemoryTelemetryRepository, Depends(_get_in_memory_repo)]


async def test_event_router_di_sync_async_yield_and_middlewares() -> None:
    events_log: list[str] = []

    async def scoped_resource() -> AsyncIterator[str]:
        events_log.append("enter")
        try:
            yield "res"
        finally:
            events_log.append("exit")

    router = EventRouter()

    @router.middleware
    async def log_mw(ctx: EventContext, call_next: object) -> object:
        events_log.append(f"mw-before:{ctx.pattern}")
        res = await call_next(ctx)  # type: ignore[operator]
        events_log.append(f"mw-after:{ctx.pattern}")
        return res

    @router.event("devices/+/telemetry")
    async def handle(
        payload: _ReadingDTO,
        ctx: EventContext,
        tag: _TagDep,
        res: str = Depends(scoped_resource),
    ) -> str:
        events_log.append(f"handler:{payload.device_id}:{tag}:{res}")
        return f"{tag}:{payload.voltage}"

    out = await router.dispatch(
        EventContext(
            pattern="devices/D1/telemetry",
            payload=b'{"device_id": "D1", "voltage": 230.5}',
            state=SimpleNamespace(prefix="site"),
        )
    )
    assert out == ["site:tag:230.5"]
    assert events_log == [
        "mw-before:devices/D1/telemetry",
        "enter",
        "handler:D1:site:tag:res",
        "exit",
        "mw-after:devices/D1/telemetry",
    ]


def test_mqtt_transport_derives_topics_from_router() -> None:
    router = EventRouter(prefix="buildings")

    @router.event("+/telemetry")
    def _on_t() -> None:
        pass

    @router.event("+/status")
    def _on_s() -> None:
        pass

    transport = MQTTTransport(router=router, broker_host="localhost")
    assert transport.topics == ("buildings/+/telemetry", "buildings/+/status")


async def test_grpc_router_and_server_transport_with_di_and_health() -> None:
    router = GrpcRouter(
        service=pzem_004t_pb2_grpc.DeviceTelemetryServicer,
        add_to_server=pzem_004t_pb2_grpc.add_DeviceTelemetryServicer_to_server,
    )

    @router.stream_unary("ReportReadings")
    async def report_readings(
        requests: AsyncIterator[pzem_004t_pb2.ReadingReport],
        ctx: GrpcContext,
        repo: _InMemoryRepoDep,
    ) -> pzem_004t_pb2.BatchSummary:
        assert ctx.method == "ReportReadings"
        items = [r async for r in requests]
        await repo.save_readings(items)
        return pzem_004t_pb2.BatchSummary(received=len(items), rejected=0)

    repo = InMemoryTelemetryRepository()
    state = SimpleNamespace(repo=repo)
    transport = GrpcServerTransport(
        routers=[router],
        bind_addr="127.0.0.1:0",
        grace_s=0.1,
    )
    registry = MicroserviceRegistry(state_provider=state)
    registry.connect(transport)

    await registry.start_all()
    try:
        assert transport.is_serving
        assert transport.bound_port > 0

        channel = grpc.aio.insecure_channel(f"127.0.0.1:{transport.bound_port}")
        stub = pzem_004t_pb2_grpc.DeviceTelemetryStub(channel)
        health_stub = health_pb2_grpc.HealthStub(channel)

        h = await health_stub.Check(
            health_pb2.HealthCheckRequest(service="DeviceTelemetryServicer")
        )
        assert h.status == health_pb2.HealthCheckResponse.SERVING

        async def _batch() -> AsyncIterator[pzem_004t_pb2.ReadingReport]:
            yield pzem_004t_pb2.ReadingReport(
                device_id="GRPC-DI-1",
                voltage=230.0,
                frequency=50.0,
                power_factor=1.0,
            )

        summary = await stub.ReportReadings(_batch())
        assert summary.received == 1
        assert len(repo.readings) == 1
        await channel.close()
    finally:
        await registry.stop_all()
        assert not transport.is_serving


async def test_site_telemetry_events_router_with_di() -> None:
    repo = InMemoryTelemetryRepository()
    hub = TelemetryPubSubHub()
    state = SimpleNamespace(
        repo=repo,
        hub=hub,
        forwarder=None,
        building_id="BLDG-42",
    )
    await site_telemetry_events.dispatch(
        EventContext(
            pattern="devices/ESP-01/telemetry",
            payload=b'{"device_id": "ESP-01", "voltage": 229.0}',
            state=state,
        )
    )
    assert len(repo.readings) == 1
    assert repo.readings[0].building_id == "BLDG-42"
