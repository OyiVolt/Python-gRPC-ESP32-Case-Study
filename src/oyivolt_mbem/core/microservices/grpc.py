"""Declarative gRPC Router and Server Transport with DI and Health checks."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import grpc
from grpc.aio import ServerInterceptor
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

from oyivolt_mbem.core.microservices.di import (
    DependencyResolver,
    is_di_parameter,
    safe_type_hints,
    unwrap_annotated,
)

logger = logging.getLogger("oyivolt_mbem.microservices.grpc")

RpcKind = Literal["unary_unary", "unary_stream", "stream_unary", "stream_stream"]
GrpcHandler = Callable[..., Any]


@dataclass(frozen=True, slots=True)
class GrpcContext:
    """Normalized gRPC call context carrying raw ServicerContext and app state."""

    raw: grpc.aio.ServicerContext[Any, Any]
    method: str
    state: Any = None

    def peer(self) -> str:
        return self.raw.peer()

    def invocation_metadata(self) -> Any:
        return self.raw.invocation_metadata()

    async def abort(self, code: grpc.StatusCode, details: str) -> Any:
        return await self.raw.abort(code, details)


@dataclass(frozen=True, slots=True)
class _GrpcRoute:
    method_name: str
    kind: RpcKind
    handler: GrpcHandler
    input_param: str | None
    ctx_params: tuple[str, ...]


def _analyze_grpc_handler(
    handler: GrpcHandler,
) -> tuple[str | None, tuple[str, ...]]:
    sig = inspect.signature(handler)
    hints = safe_type_hints(handler)

    input_param: str | None = None
    ctx_params: list[str] = []

    for name, param in sig.parameters.items():
        ann = hints.get(name, param.annotation)
        if is_di_parameter(param, ann):
            continue
        raw_ann = unwrap_annotated(ann)
        if raw_ann is GrpcContext:
            ctx_params.append(name)
            continue
        if input_param is None:
            input_param = name

    return input_param, tuple(ctx_params)


class GrpcRouter:
    """NestJS ``@GrpcMethod`` / ``@GrpcStreamMethod``-style declarative gRPC router."""

    def __init__(
        self,
        *,
        service: type[Any],
        add_to_server: Callable[[Any, grpc.aio.Server], Any],
    ) -> None:
        self.service = service
        self.add_to_server = add_to_server
        self._routes: dict[str, _GrpcRoute] = {}

    @property
    def service_name(self) -> str:
        return self.service.__name__

    def _register(
        self, method_name: str, kind: RpcKind, handler: GrpcHandler
    ) -> GrpcHandler:
        input_param, ctx_params = _analyze_grpc_handler(handler)
        self._routes[method_name] = _GrpcRoute(
            method_name=method_name,
            kind=kind,
            handler=handler,
            input_param=input_param,
            ctx_params=ctx_params,
        )
        return handler

    def unary_unary(self, method_name: str) -> Callable[[GrpcHandler], GrpcHandler]:
        """Register a unary-unary RPC handler."""
        return lambda fn: self._register(method_name, "unary_unary", fn)

    def unary_stream(self, method_name: str) -> Callable[[GrpcHandler], GrpcHandler]:
        """Register a server-streaming RPC handler."""
        return lambda fn: self._register(method_name, "unary_stream", fn)

    def stream_unary(self, method_name: str) -> Callable[[GrpcHandler], GrpcHandler]:
        """Register a client-streaming RPC handler."""
        return lambda fn: self._register(method_name, "stream_unary", fn)

    def stream_stream(self, method_name: str) -> Callable[[GrpcHandler], GrpcHandler]:
        """Register a bidirectional-streaming RPC handler."""
        return lambda fn: self._register(method_name, "stream_stream", fn)

    def build_servicer(
        self, state_provider: Callable[[], Any] | Any | None = None
    ) -> Any:
        """Build a ``grpc.aio`` servicer instance backed by registered handlers and DI."""

        def _get_state() -> Any:
            return state_provider() if callable(state_provider) else state_provider

        def _make_unary_method(route: _GrpcRoute) -> Callable[..., Any]:
            async def _method(
                _self: Any,
                request_or_iter: Any,
                context: grpc.aio.ServicerContext[Any, Any],
            ) -> Any:
                ctx = GrpcContext(
                    raw=context,
                    method=route.method_name,
                    state=_get_state(),
                )
                kwargs: dict[str, Any] = {}
                if route.input_param is not None:
                    kwargs[route.input_param] = request_or_iter
                for cp in route.ctx_params:
                    kwargs[cp] = ctx

                resolver = DependencyResolver(
                    state=ctx.state,
                    extra_values={GrpcContext: ctx},
                )
                async with contextlib.AsyncExitStack() as stack:
                    di_kwargs = await resolver.resolve_callable_kwargs(
                        route.handler, stack, skip_params=set(kwargs.keys())
                    )
                    kwargs.update(di_kwargs)
                    res = route.handler(**kwargs)
                    if asyncio.iscoroutine(res) or inspect.isawaitable(res):
                        return await res
                    return res

            return _method

        def _make_stream_method(route: _GrpcRoute) -> Callable[..., AsyncIterator[Any]]:
            async def _method(
                _self: Any,
                request_or_iter: Any,
                context: grpc.aio.ServicerContext[Any, Any],
            ) -> AsyncIterator[Any]:
                ctx = GrpcContext(
                    raw=context,
                    method=route.method_name,
                    state=_get_state(),
                )
                kwargs: dict[str, Any] = {}
                if route.input_param is not None:
                    kwargs[route.input_param] = request_or_iter
                for cp in route.ctx_params:
                    kwargs[cp] = ctx

                resolver = DependencyResolver(
                    state=ctx.state,
                    extra_values={GrpcContext: ctx},
                )
                async with contextlib.AsyncExitStack() as stack:
                    di_kwargs = await resolver.resolve_callable_kwargs(
                        route.handler, stack, skip_params=set(kwargs.keys())
                    )
                    kwargs.update(di_kwargs)
                    async for item in route.handler(**kwargs):
                        yield item

            return _method

        attrs: dict[str, Any] = {}
        for name, route in self._routes.items():
            if route.kind in ("unary_unary", "stream_unary"):
                attrs[name] = _make_unary_method(route)
            else:
                attrs[name] = _make_stream_method(route)

        adapter_cls = type(f"_{self.service.__name__}Adapter", (self.service,), attrs)
        return adapter_cls()


class GrpcServerTransport:
    """Lifecycle-managed ``grpc.aio.server`` hosting one or more ``GrpcRouter``s."""

    def __init__(
        self,
        routers: Sequence[GrpcRouter],
        *,
        bind_addr: str = "0.0.0.0:50051",
        interceptors: Sequence[ServerInterceptor] = (),
        options: Sequence[tuple[str, Any]] = (),
        enable_health: bool = True,
        grace_s: float = 5.0,
        state_provider: Callable[[], Any] | Any | None = None,
    ) -> None:
        self.routers = list(routers)
        self.bind_addr = bind_addr
        self.interceptors = list(interceptors)
        self.options = list(options)
        self.enable_health = enable_health
        self.grace_s = grace_s
        self._state_provider = state_provider

        self.server: grpc.aio.Server | None = None
        self.health_servicer: health.HealthServicer | None = None
        self.bound_port: int = 0
        self.is_serving: bool = False

    def bind_state(self, state_provider: Callable[[], Any] | Any) -> None:
        """Bind an application state object or provider for DI resolution."""
        self._state_provider = state_provider

    async def start(self) -> None:
        """Build servicers, bind port, and start the embedded gRPC server."""
        if self.server is not None:
            return
        self.server = grpc.aio.server(
            interceptors=self.interceptors,
            options=self.options,
        )
        for router in self.routers:
            servicer = router.build_servicer(self._state_provider)
            router.add_to_server(servicer, self.server)

        if self.enable_health:
            self.health_servicer = health.HealthServicer()
            health_pb2_grpc.add_HealthServicer_to_server(
                self.health_servicer, self.server
            )
            self.health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
            for router in self.routers:
                self.health_servicer.set(
                    router.service_name, health_pb2.HealthCheckResponse.SERVING
                )

        self.bound_port = self.server.add_insecure_port(self.bind_addr)
        await self.server.start()
        self.is_serving = True
        logger.info(
            "GrpcServerTransport listening on %s (port=%d)",
            self.bind_addr,
            self.bound_port,
        )

    async def stop(self) -> None:
        """Mark health NOT_SERVING and gracefully stop the gRPC server."""
        self.is_serving = False
        if self.health_servicer is not None:
            self.health_servicer.set("", health_pb2.HealthCheckResponse.NOT_SERVING)
            for router in self.routers:
                self.health_servicer.set(
                    router.service_name, health_pb2.HealthCheckResponse.NOT_SERVING
                )
        if self.server is not None:
            await self.server.stop(grace=self.grace_s)
            self.server = None
        logger.info("GrpcServerTransport stopped.")
