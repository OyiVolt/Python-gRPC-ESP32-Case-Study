"""Declarative MQTT event handlers for Site Service telemetry ingestion."""

from __future__ import annotations

from oyivolt_mbem.apps.site_service.dependencies import (
    MsBuildingIdDep,
    MsForwarderDep,
    MsHubDep,
    MsRepoDep,
)
from oyivolt_mbem.apps.site_service.telemetry import service
from oyivolt_mbem.core.common.schemas import MQTTReadingPayload
from oyivolt_mbem.core.microservices import EventRouter

DEFAULT_TELEMETRY_TOPIC = "devices/+/telemetry"

router = EventRouter()


@router.event(DEFAULT_TELEMETRY_TOPIC)
async def on_mqtt_telemetry(
    payload: MQTTReadingPayload,
    repo: MsRepoDep,
    hub: MsHubDep,
    forwarder: MsForwarderDep,
    building_id: MsBuildingIdDep,
) -> None:
    await service.ingest_reading(
        repo,
        forwarder,
        hub,
        payload.to_proto(),
        building_id=building_id,
    )
