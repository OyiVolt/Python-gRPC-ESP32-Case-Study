"""Declarative downlink gRPC BuildingControl command handlers for Site Service."""

from __future__ import annotations

import logging
from typing import Annotated

from pydantic import BaseModel, Field

from oyivolt_mbem.apps.site_service.dependencies import MsBuildingIdDep, MsForwarderDep
from oyivolt_mbem.core.microservices import Depends, EventContext, EventRouter

logger = logging.getLogger("site_grpc_forwarder")


class SampleIntervalPayload(BaseModel):
    interval_s: float = Field(gt=0)


def _get_building_id(
    building_id: MsBuildingIdDep,
    ctx: EventContext,
) -> str:
    return str(ctx.metadata.get("building_id") or building_id or "BLDG-01")


ResolvedBuildingIdDep = Annotated[str, Depends(_get_building_id)]

router = EventRouter()


@router.message("PING")
def on_ping() -> tuple[bool, str]:
    return True, "PONG"


@router.message("SET_SAMPLE_INTERVAL")
def on_set_interval(
    ctx: EventContext,
    forwarder: MsForwarderDep,
    building_id: ResolvedBuildingIdDep,
) -> tuple[bool, str]:
    payload = ctx.payload if isinstance(ctx.payload, dict) else {}
    raw_val = payload.get("interval_s")
    if isinstance(raw_val, (int, float)) and raw_val > 0:
        interval = float(raw_val)
        if forwarder is not None:
            forwarder.sample_interval_s = interval
        logger.info(
            "Building %s updated sample_interval_s=%.2f",
            building_id,
            interval,
        )
        return True, f"sample_interval_s set to {interval}"
    return False, "invalid interval_s in payload"


@router.message("THRESHOLD_ALERT")
def on_threshold_alert(ctx: EventContext) -> tuple[bool, str]:
    logger.warning("Received THRESHOLD_ALERT from central platform: %s", ctx.payload)
    return True, "alert acknowledged"
