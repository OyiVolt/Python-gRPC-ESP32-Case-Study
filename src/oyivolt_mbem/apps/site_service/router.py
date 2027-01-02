"""Master APIRouter aggregating all Site Service feature module routers."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from oyivolt_mbem.apps.site_service.devices import router as devices_router
from oyivolt_mbem.apps.site_service.health import router as health_router
from oyivolt_mbem.apps.site_service.telemetry import router as telemetry_router
from oyivolt_mbem.core.common.auth import get_authenticated_user

_auth_deps = [Depends(get_authenticated_user)]

router = APIRouter()
router.include_router(health_router)
router.include_router(devices_router, dependencies=_auth_deps)
router.include_router(telemetry_router, dependencies=_auth_deps)
