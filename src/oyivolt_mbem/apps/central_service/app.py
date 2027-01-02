"""Central Service: Embedded gRPC Server + FastAPI Client API for Web/Mobile."""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import uvicorn
from asgi_correlation_id import CorrelationIdMiddleware  # type: ignore[import-untyped]
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from oyivolt_mbem.apps.central_service.auth import make_central_auth_router
from oyivolt_mbem.apps.central_service.config import CentralSettings, settings
from oyivolt_mbem.apps.central_service.models import CentralUserModel
from oyivolt_mbem.apps.central_service.repository import CentralPostgresRepository
from oyivolt_mbem.apps.central_service.router import router as central_router
from oyivolt_mbem.apps.central_service.telemetry.grpc_router import (
    grpc_router as telemetry_grpc_router,
)
from oyivolt_mbem.apps.central_service.telemetry.hub import CentralTelemetryHub
from oyivolt_mbem.core.common.auth import get_authenticated_user
from oyivolt_mbem.core.common.config import DEFAULT_GRPC_CHANNEL_OPTIONS
from oyivolt_mbem.core.common.errors import register_exception_handlers
from oyivolt_mbem.core.common.interceptors import (
    ServerAuthInterceptor,
    ServerLoggingAndRecoveryInterceptor,
)
from oyivolt_mbem.core.common.rate_limit import create_limiter, register_rate_limiting
from oyivolt_mbem.core.common.user_store import (
    InMemoryUserStore,
    SqlAlchemyUserStore,
    UserStore,
    bootstrap_admin_user,
)
from oyivolt_mbem.core.microservices import (
    GrpcServerTransport,
    MicroserviceRegistry,
)
from oyivolt_mbem.core.storage import (
    InMemoryTelemetryRepository,
    TelemetryRepository,
)

logger = logging.getLogger("central_service")


def create_app(app_settings: CentralSettings | None = None) -> FastAPI:
    """Build the Central Service FastAPI application with embedded gRPC server."""
    cfg = app_settings or settings

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncGenerator[None]:
        repo: TelemetryRepository = (
            CentralPostgresRepository(cfg.database_url)
            if cfg.database_url
            else InMemoryTelemetryRepository()
        )
        user_store: UserStore = (
            SqlAlchemyUserStore(cfg.database_url, CentralUserModel)
            if cfg.database_url
            else InMemoryUserStore()
        )
        await bootstrap_admin_user(
            user_store,
            username=cfg.auth_admin_username,
            password=cfg.auth_admin_password,
        )
        telemetry_hub = CentralTelemetryHub(repository=repo)
        bind_addr = f"{cfg.grpc_bind_host}:{cfg.grpc_port}"
        grpc_transport = GrpcServerTransport(
            routers=[telemetry_grpc_router],
            bind_addr=bind_addr,
            interceptors=[
                ServerAuthInterceptor(
                    cfg.grpc_auth_token,
                    building_tokens=cfg.grpc_building_tokens,
                ),
                ServerLoggingAndRecoveryInterceptor(),
            ],
            options=DEFAULT_GRPC_CHANNEL_OPTIONS,
        )
        registry = MicroserviceRegistry(state_provider=lambda: fastapi_app.state)
        registry.connect(grpc_transport)

        fastapi_app.state.repo = repo
        fastapi_app.state.user_store = user_store
        fastapi_app.state.jwt_secret = cfg.auth_jwt_secret
        fastapi_app.state.api_auth_token = cfg.api_auth_token
        fastapi_app.state.auth_token_ttl_s = cfg.auth_token_ttl_s
        fastapi_app.state.internal_sync_token = cfg.grpc_auth_token
        fastapi_app.state.building_sync_tokens = cfg.grpc_building_tokens
        fastapi_app.state.telemetry_hub = telemetry_hub
        fastapi_app.state.servicer = telemetry_hub
        fastapi_app.state.shutting_down = False
        fastapi_app.state.grpc_serving = False

        await registry.start_all()
        fastapi_app.state.grpc_server = grpc_transport.server
        fastapi_app.state.grpc_port = grpc_transport.bound_port
        fastapi_app.state.grpc_serving = grpc_transport.is_serving

        try:
            yield
        finally:
            fastapi_app.state.shutting_down = True
            fastapi_app.state.grpc_serving = False
            await registry.stop_all()
            await user_store.close()
            await repo.close()

    fastapi_app = FastAPI(
        title="PZEM-004T Central Multi-Building Platform",
        description=(
            "Central HQ platform: receives streamed telemetry from multiple buildings via gRPC, "
            "dispatches downlink control commands, and serves fleet APIs to Web/Mobile clients."
        ),
        version="2.0.0",
        lifespan=lifespan,
    )
    fastapi_app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    fastapi_app.add_middleware(CorrelationIdMiddleware)
    fastapi_app.state.jwt_secret = cfg.auth_jwt_secret
    fastapi_app.state.api_auth_token = cfg.api_auth_token
    fastapi_app.state.auth_token_ttl_s = cfg.auth_token_ttl_s
    fastapi_app.state.auth_site = "central"
    limiter = create_limiter()
    register_exception_handlers(fastapi_app)
    register_rate_limiting(fastapi_app, limiter)
    fastapi_app.include_router(central_router)
    fastapi_app.include_router(
        make_central_auth_router(auth_dep=get_authenticated_user, limiter=limiter)
    )

    return fastapi_app


app = create_app()


def main() -> None:
    parser = argparse.ArgumentParser(description="Central FastAPI + gRPC Server")
    parser.add_argument("--grpc-host", default=settings.grpc_bind_host)
    parser.add_argument("--grpc-port", type=int, default=settings.grpc_port)
    parser.add_argument("--http-host", default=settings.http_host)
    parser.add_argument("--http-port", type=int, default=settings.http_port)
    parser.add_argument(
        "--log-level",
        default=settings.log_level,
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    os.environ["GRPC_BIND_HOST"] = args.grpc_host
    os.environ["GRPC_PORT"] = str(args.grpc_port)

    uvicorn.run(
        "oyivolt_mbem.apps.central_service.app:app",
        host=args.http_host,
        port=args.http_port,
        log_level=args.log_level.lower(),
        reload=False,
    )
