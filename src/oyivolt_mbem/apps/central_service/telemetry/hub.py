"""In-process telemetry Pub/Sub and downlink BuildingControl coordinator for Central."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator

from oyivolt_mbem.core.common.pubsub import TelemetryPubSubHub
from oyivolt_mbem.core.common.schemas import (
    DEFAULT_BUILDING_ID,
    BuildingCommandResponse,
)
from oyivolt_mbem.core.storage import (
    InMemoryTelemetryRepository,
    TelemetryRepository,
)
from oyivolt_mbem.proto import pzem_004t_pb2

logger = logging.getLogger(__name__)


def is_valid_reading(report: pzem_004t_pb2.ReadingReport) -> bool:
    """Validate electrical bounds of an inbound ReadingReport."""
    if not report.device_id:
        return False
    if not 0.0 < report.voltage < 1000.0:
        return False
    if not 0.0 <= report.current <= 1000.0:
        return False
    if report.active_power < 0.0:
        return False
    if not 45.0 <= report.frequency <= 65.0:
        return False
    if not 0.0 <= report.power_factor <= 1.0:
        return False
    return True


def make_ack(success: bool, message: str) -> pzem_004t_pb2.Ack:
    """Build a protobuf Ack with current UTC unix-ms timestamp."""
    return pzem_004t_pb2.Ack(
        success=success,
        message=message,
        received_at_unix_ms=int(time.time() * 1000),
    )


class CentralTelemetryHub:
    """Coordinates live Pub/Sub streams, building presence, and downlink commands."""

    def __init__(self, repository: TelemetryRepository | None = None) -> None:
        self.repository: TelemetryRepository = (
            repository if repository is not None else InMemoryTelemetryRepository()
        )
        self._hub = TelemetryPubSubHub()
        self._active_building_streams: dict[str, int] = defaultdict(int)
        self._command_queues: dict[
            str, asyncio.Queue[pzem_004t_pb2.BuildingCommand]
        ] = {}
        self._command_history: dict[str, BuildingCommandResponse] = {}

    @property
    def _subscribers(
        self,
    ) -> dict[str, set[asyncio.Queue[pzem_004t_pb2.ReadingReport]]]:
        return self._hub.subscribers

    @property
    def readings(self) -> list[pzem_004t_pb2.ReadingReport]:
        if isinstance(self.repository, InMemoryTelemetryRepository):
            return self.repository.readings
        return []

    def mark_building_stream_active(self, building_id: str) -> None:
        self._active_building_streams[building_id] += 1

    def mark_building_stream_inactive(self, building_id: str) -> None:
        self._active_building_streams[building_id] = max(
            0, self._active_building_streams[building_id] - 1
        )
        if self._active_building_streams[building_id] == 0:
            self._active_building_streams.pop(building_id, None)

    def register_command_queue(
        self, building_id: str, maxsize: int = 100
    ) -> asyncio.Queue[pzem_004t_pb2.BuildingCommand]:
        cmd_queue: asyncio.Queue[pzem_004t_pb2.BuildingCommand] = asyncio.Queue(
            maxsize=maxsize
        )
        self._command_queues[building_id] = cmd_queue
        return cmd_queue

    def unregister_command_queue(
        self,
        building_id: str,
        cmd_queue: asyncio.Queue[pzem_004t_pb2.BuildingCommand],
    ) -> None:
        if self._command_queues.get(building_id) is cmd_queue:
            self._command_queues.pop(building_id, None)

    def record_command_ack(self, ack: pzem_004t_pb2.CommandAck) -> None:
        if ack.command_id and ack.command_id in self._command_history:
            existing = self._command_history[ack.command_id]
            self._command_history[ack.command_id] = existing.model_copy(
                update={
                    "status": "acked" if ack.accepted else "rejected",
                    "ack_message": ack.message,
                    "acked_at_unix_ms": ack.acked_at_unix_ms,
                }
            )

    def is_building_streaming(self, building_id: str) -> bool:
        """Return True if the building currently has an active gRPC stream."""
        return (
            self._active_building_streams.get(building_id, 0) > 0
            or building_id in self._command_queues
        )

    def active_building_ids(self) -> set[str]:
        """Return the set of building IDs with active gRPC streams."""
        active = {b for b, cnt in self._active_building_streams.items() if cnt > 0}
        active.update(self._command_queues.keys())
        return active

    async def dispatch_command(
        self,
        building_id: str,
        command_type: str,
        payload: dict[str, object] | None = None,
    ) -> BuildingCommandResponse:
        """Dispatch a downlink command to a connected building over BuildingControl."""
        cmd_id = str(uuid.uuid4())
        issued_ms = int(time.time() * 1000)
        payload_dict = payload or {}
        queue = self._command_queues.get(building_id)
        if queue is None:
            resp = BuildingCommandResponse(
                command_id=cmd_id,
                building_id=building_id,
                command_type=command_type,
                payload=payload_dict,
                issued_at_unix_ms=issued_ms,
                status="building_offline",
            )
            self._command_history[cmd_id] = resp
            return resp

        cmd = pzem_004t_pb2.BuildingCommand(
            command_id=cmd_id,
            building_id=building_id,
            command_type=command_type,
            payload_json=json.dumps(payload_dict),
            issued_at_unix_ms=issued_ms,
        )
        await queue.put(cmd)
        resp = BuildingCommandResponse(
            command_id=cmd_id,
            building_id=building_id,
            command_type=command_type,
            payload=payload_dict,
            issued_at_unix_ms=issued_ms,
            status="dispatched",
        )
        self._command_history[cmd_id] = resp
        return resp

    def get_command_status(self, command_id: str) -> BuildingCommandResponse | None:
        return self._command_history.get(command_id)

    def broadcast(self, report: pzem_004t_pb2.ReadingReport) -> None:
        """Distribute a live reading to all active subscribers."""
        self._hub.publish(report)

    def ingest_reading(self, report: pzem_004t_pb2.ReadingReport) -> pzem_004t_pb2.Ack:
        """Ingest a reading synchronously (for in-memory/unit test callers) and broadcast."""
        if not is_valid_reading(report):
            logger.warning(
                "Rejected invalid internal reading from %s", report.device_id
            )
            return make_ack(False, f"rejected invalid reading from {report.device_id}")
        if isinstance(self.repository, InMemoryTelemetryRepository):
            self.repository.readings.append(report)
            count = len(self.repository.readings)
        else:
            count = 0
        self.broadcast(report)
        return make_ack(True, f"stored reading #{count} from {report.device_id}")

    async def ingest_reading_async(
        self,
        report: pzem_004t_pb2.ReadingReport,
        *,
        repository: TelemetryRepository | None = None,
    ) -> pzem_004t_pb2.Ack:
        """Ingest a reading asynchronously (persisting to repository) and broadcast."""
        if not is_valid_reading(report):
            logger.warning(
                "Rejected invalid internal reading from %s", report.device_id
            )
            return make_ack(False, f"rejected invalid reading from {report.device_id}")
        active_repo = repository or self.repository
        stored_id = await active_repo.save_reading(report)
        self.broadcast(report)
        logger.info(
            "Ingested reading device=%s v=%.1fV i=%.2fA p=%.1fW",
            report.device_id,
            report.voltage,
            report.current,
            report.active_power,
        )
        return make_ack(True, f"stored reading #{stored_id} from {report.device_id}")

    async def subscribe(
        self, device_id: str = "*", *, building_id: str | None = None
    ) -> AsyncIterator[pzem_004t_pb2.ReadingReport]:
        """Yield live readings for a device_id (or '*' for all) from the Pub/Sub hub."""
        async for report in self._hub.subscribe(device_id):
            if (
                building_id
                and (report.building_id or DEFAULT_BUILDING_ID) != building_id
            ):
                continue
            yield report
