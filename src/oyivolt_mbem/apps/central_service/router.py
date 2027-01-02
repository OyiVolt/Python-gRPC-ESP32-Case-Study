"""Master APIRouter aggregating all Central Service feature module routers."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from oyivolt_mbem.apps.central_service.admin import router as admin_router
from oyivolt_mbem.apps.central_service.buildings import router as buildings_router
from oyivolt_mbem.apps.central_service.devices import router as devices_router
from oyivolt_mbem.apps.central_service.health import router as health_router
from oyivolt_mbem.apps.central_service.telemetry import router as telemetry_router
from oyivolt_mbem.apps.central_service.user_sync import router as user_sync_router
from oyivolt_mbem.core.common.auth import get_authenticated_user

_auth_deps = [Depends(get_authenticated_user)]

router = APIRouter()
router.include_router(health_router)
router.include_router(admin_router)
router.include_router(user_sync_router)
router.include_router(buildings_router, dependencies=_auth_deps)
router.include_router(devices_router, dependencies=_auth_deps)
router.include_router(telemetry_router, dependencies=_auth_deps)
