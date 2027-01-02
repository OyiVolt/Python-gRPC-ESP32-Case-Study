"""Unit tests for protocol-agnostic EventRouter and AsyncMQTTConsumer router dispatch."""

from __future__ import annotations

import asyncio

import aiomqtt
from pydantic import BaseModel

from oyivolt_mbem.apps.site_service.sync.grpc_forwarder import GrpcOutboundForwarder
from oyivolt_mbem.core.common.events import (
    EventContext,
    EventRouter,
    match_event_pattern,
)
from oyivolt_mbem.core.common.mqtt import AsyncMQTTConsumer
from oyivolt_mbem.core.common.schemas import MQTTReadingPayload
from oyivolt_mbem.proto import pzem_004t_pb2


class _StatusPayload(BaseModel):
    device_id: str
    online: bool


def test_match_event_pattern_wildcards() -> None:
    assert match_event_pattern("devices/+/telemetry", "devices/pzem-01/telemetry")
    assert not match_event_pattern("devices/+/telemetry", "devices/pzem-01/status")
    assert match_event_pattern("devices/#", "devices/pzem-01/a/b")
    assert match_event_pattern("devices/*/status", "devices/pzem-01/status")
    assert not match_event_pattern("devices/+/telemetry", "devices")


async def test_event_router_dispatches_validated_and_raw_routes() -> None:
    parent = EventRouter(prefix="devices")
    child = EventRouter()
    seen_telemetry: list[str] = []
    seen_status: list[tuple[str, bool]] = []

    @child.event("+/telemetry")
    async def _handle_telemetry(payload: MQTTReadingPayload, ctx: EventContext) -> str:
        seen_telemetry.append(f"{payload.device_id}@{ctx.metadata.get('qos')}")
        return "ok"

    @child.event("+/status")
    def _handle_status(payload: _StatusPayload) -> None:
        seen_status.append((payload.device_id, payload.online))

    parent.include_router(child)

    res = await parent.dispatch(
        EventContext(
            pattern="devices/ESP32-01/telemetry",
            payload=b'{"device_id": "ESP32-01", "voltage": 230.0}',
            metadata={"qos": 1},
        )
    )
    assert res == ["ok"]
    assert seen_telemetry == ["ESP32-01@1"]

    # Invalid payload is logged and skipped without raising
    res_bad = await parent.dispatch(
        EventContext(
            pattern="devices/ESP32-01/telemetry",
            payload=b"{bad-json",
        )
    )
    assert res_bad == []

    await parent.dispatch(
        EventContext(
            pattern="devices/ESP32-01/status",
            payload={"device_id": "ESP32-01", "online": True},
        )
    )
    assert seen_status == [("ESP32-01", True)]


async def test_mqtt_consumer_dispatches_through_event_router() -> None:
    router = EventRouter()
    received: list[tuple[str, int]] = []

    @router.event("devices/+/telemetry")
    async def _on_reading(payload: MQTTReadingPayload, ctx: EventContext) -> None:
        received.append((payload.device_id, int(ctx.metadata["qos"])))

    consumer = AsyncMQTTConsumer(router=router, broker_host="localhost")
    sem = asyncio.Semaphore(1)
    await sem.acquire()
    await consumer._handle_message(
        aiomqtt.Message(
            topic="devices/PZEM-99/telemetry",
            payload=b'{"device_id": "PZEM-99", "voltage": 225.5}',
            qos=1,
            retain=False,
            mid=7,
            properties=None,
        ),
        sem,
    )

    assert received == [("PZEM-99", 1)]
    assert not sem.locked()


async def test_grpc_forwarder_dispatches_through_command_router() -> None:
    class _RelayToggle(BaseModel):
        relay: str
        state: bool

    cmd_router = EventRouter()

    @cmd_router.message("RELAY_TOGGLE", schema=_RelayToggle)
    async def _on_relay(payload: _RelayToggle) -> tuple[bool, str]:
        return True, f"{payload.relay}={'ON' if payload.state else 'OFF'}"

    forwarder = GrpcOutboundForwarder(
        "127.0.0.1:50051",
        building_id="BLDG-01",
        command_router=cmd_router,
    )

    ok_custom, msg_custom = await forwarder._handle_command(
        pzem_004t_pb2.BuildingCommand(
            command_id="c1",
            command_type="RELAY_TOGGLE",
            payload_json='{"relay": "HVAC-1", "state": true}',
        )
    )
    assert (ok_custom, msg_custom) == (True, "HVAC-1=ON")

    ok_ping, msg_ping = await forwarder._handle_command(
        pzem_004t_pb2.BuildingCommand(command_id="c2", command_type="PING")
    )
    assert (ok_ping, msg_ping) == (True, "PONG")


async def test_event_router_decodes_protobuf_from_type_hint() -> None:
    router = EventRouter()
    seen: list[tuple[str, float]] = []

    @router.event("telemetry.proto")
    def _on_proto(report: pzem_004t_pb2.ReadingReport) -> None:
        seen.append((report.device_id, report.voltage))

    raw = pzem_004t_pb2.ReadingReport(
        device_id="PB-01", voltage=231.5
    ).SerializeToString()
    await router.dispatch(EventContext(pattern="telemetry.proto", payload=raw))
    assert seen == [("PB-01", 231.5)]
