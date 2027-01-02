"""Declarative gRPC Router for Central DeviceTelemetry RPCs."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import grpc

from oyivolt_mbem.apps.central_service.dependencies import (
    MsRepoDep,
    MsTelemetryHubDep,
)
from oyivolt_mbem.apps.central_service.telemetry.hub import (
    CentralTelemetryHub,
    is_valid_reading,
)
from oyivolt_mbem.core.common.schemas import DEFAULT_BUILDING_ID
from oyivolt_mbem.core.microservices import GrpcRouter
from oyivolt_mbem.core.storage import TelemetryRepository
from oyivolt_mbem.proto import pzem_004t_pb2, pzem_004t_pb2_grpc

logger = logging.getLogger(__name__)

grpc_router = GrpcRouter(
    service=pzem_004t_pb2_grpc.DeviceTelemetryServicer,
    add_to_server=pzem_004t_pb2_grpc.add_DeviceTelemetryServicer_to_server,
)


@grpc_router.stream_unary("ReportReadings")
async def report_readings(
    request_iterator: grpc.aio.AsyncIterable[pzem_004t_pb2.ReadingReport],
    repo: MsRepoDep,
    hub: MsTelemetryHubDep,
) -> pzem_004t_pb2.BatchSummary:
    """Client-streaming outbox batch upload -> BatchSummary."""
    valid_reports: list[pzem_004t_pb2.ReadingReport] = []
    rejected = 0
    total_power = 0.0
    async for report in request_iterator:
        if is_valid_reading(report):
            valid_reports.append(report)
            total_power += report.active_power
        else:
            rejected += 1

    if valid_reports:
        await repo.save_readings(valid_reports)
        for report in valid_reports:
            hub.broadcast(report)

    received = len(valid_reports)
    summary = pzem_004t_pb2.BatchSummary(
        received=received,
        rejected=rejected,
        avg_active_power=round(total_power / received, 3) if received else 0.0,
    )
    logger.info(
        "ReportReadings received=%d rejected=%d avg_power=%.1fW",
        received,
        rejected,
        summary.avg_active_power,
    )
    return summary


@grpc_router.stream_stream("StreamTelemetry")
async def stream_telemetry(
    request_iterator: grpc.aio.AsyncIterable[pzem_004t_pb2.ReadingReport],
    repo: MsRepoDep,
    hub: MsTelemetryHubDep,
) -> AsyncIterator[pzem_004t_pb2.Ack]:
    """Bidirectional live telemetry stream with per-reading Ack."""
    seen_buildings: set[str] = set()
    try:
        async for report in request_iterator:
            b_id = report.building_id or DEFAULT_BUILDING_ID
            if b_id not in seen_buildings:
                seen_buildings.add(b_id)
                hub.mark_building_stream_active(b_id)
            yield await hub.ingest_reading_async(report, repository=repo)
    finally:
        for b_id in seen_buildings:
            hub.mark_building_stream_inactive(b_id)


@grpc_router.stream_stream("BuildingControl")
async def building_control(
    request_iterator: grpc.aio.AsyncIterable[pzem_004t_pb2.CommandAck],
    hub: MsTelemetryHubDep,
) -> AsyncIterator[pzem_004t_pb2.BuildingCommand]:
    """Bidirectional downlink control stream: building registers and acks commands."""
    iterator = aiter(request_iterator)
    try:
        first_msg = await anext(iterator)
    except StopAsyncIteration:
        return

    building_id = first_msg.building_id or DEFAULT_BUILDING_ID
    cmd_queue = hub.register_command_queue(building_id)
    logger.info("BuildingControl registered building=%s", building_id)

    async def _consume_acks() -> None:
        async for ack in iterator:
            hub.record_command_ack(ack)

    ack_task = asyncio.create_task(_consume_acks())
    try:
        while not ack_task.done():
            get_task = asyncio.create_task(cmd_queue.get())
            done, _ = await asyncio.wait(
                {ack_task, get_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if get_task in done:
                yield get_task.result()
            else:
                get_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await get_task
                break
    finally:
        ack_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await ack_task
        hub.unregister_command_queue(building_id, cmd_queue)
        logger.info("BuildingControl disconnected building=%s", building_id)


def create_telemetry_servicer(
    repository: TelemetryRepository | None = None,
) -> tuple[Any, CentralTelemetryHub]:
    """Helper for standalone gRPC servers/tests to instantiate servicer + hub."""
    hub = CentralTelemetryHub(repository=repository)
    state = SimpleNamespace(repo=hub.repository, telemetry_hub=hub)
    return grpc_router.build_servicer(state), hub
