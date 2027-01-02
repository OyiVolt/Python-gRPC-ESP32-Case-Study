"""Declarative EventRouter with DI, middlewares, and Pydantic/Protobuf decoding."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from google.protobuf.json_format import ParseDict
from google.protobuf.message import Message as ProtoMessage
from pydantic import BaseModel, ValidationError

from oyivolt_mbem.core.microservices.di import (
    DependencyResolver,
    is_di_parameter,
    safe_type_hints,
    unwrap_annotated,
)

logger = logging.getLogger("oyivolt_mbem.microservices.events")

EventHandler = Callable[..., Any]
EventMiddleware = Callable[
    ["EventContext", Callable[["EventContext"], Awaitable[Any]]], Awaitable[Any]
]


@dataclass(frozen=True, slots=True)
class EventContext:
    """Normalized inbound event envelope independent of transport protocol."""

    pattern: str
    payload: object
    metadata: Mapping[str, Any] = field(default_factory=dict)
    state: Any = None


def match_event_pattern(subscription: str, topic: str) -> bool:
    """Match a subscription pattern against an event name/topic.

    Supports MQTT wildcards (``+`` single-level, ``#`` multi-level) as well as
    ``*`` as a single-segment wildcard for slash-delimited event names.
    """
    if subscription == topic or subscription == "#":
        return True

    sub_parts = subscription.split("/")
    topic_parts = topic.split("/")

    for idx, sub in enumerate(sub_parts):
        if sub == "#":
            return True
        if idx >= len(topic_parts):
            return False
        if sub in ("+", "*"):
            continue
        if sub != topic_parts[idx]:
            return False

    return len(sub_parts) == len(topic_parts)


@dataclass(frozen=True, slots=True)
class _EventRoute:
    pattern: str
    handler: EventHandler
    payload_param: str | None
    ctx_params: tuple[str, ...]
    schema: type[BaseModel] | type[ProtoMessage] | None
    middlewares: tuple[EventMiddleware, ...] = ()


def _analyze_handler(
    handler: EventHandler,
    explicit_schema: type[BaseModel] | type[ProtoMessage] | None,
) -> tuple[str | None, tuple[str, ...], type[BaseModel] | type[ProtoMessage] | None]:
    sig = inspect.signature(handler)
    hints = safe_type_hints(handler)

    payload_param: str | None = None
    ctx_params: list[str] = []
    resolved_schema = explicit_schema

    for name, param in sig.parameters.items():
        ann = hints.get(name, param.annotation)
        if is_di_parameter(param, ann):
            continue
        raw_ann = unwrap_annotated(ann)
        if raw_ann is EventContext:
            ctx_params.append(name)
            continue
        if payload_param is None:
            payload_param = name
            if resolved_schema is None and isinstance(raw_ann, type):
                if issubclass(raw_ann, (BaseModel, ProtoMessage)):
                    resolved_schema = raw_ann

    return payload_param, tuple(ctx_params), resolved_schema


class EventRouter:
    """FastStream/NestJS-style declarative router with DI and middlewares."""

    def __init__(
        self,
        *,
        prefix: str = "",
        middlewares: list[EventMiddleware] | None = None,
    ) -> None:
        self.prefix = prefix.strip("/")
        self._routes: list[_EventRoute] = []
        self._middlewares: list[EventMiddleware] = list(middlewares or [])

    @property
    def routes(self) -> tuple[_EventRoute, ...]:
        """Return registered event routes."""
        return tuple(self._routes)

    def middleware(self, fn: EventMiddleware) -> EventMiddleware:
        """Register a router-level middleware (onion-style)."""
        self._middlewares.append(fn)
        return fn

    def _full_pattern(self, pattern: str) -> str:
        clean = pattern.lstrip("/")
        if not self.prefix:
            return clean
        return f"{self.prefix}/{clean}" if clean else self.prefix

    def add_route(
        self,
        pattern: str,
        handler: EventHandler,
        *,
        schema: type[BaseModel] | type[ProtoMessage] | None = None,
        replace: bool = False,
        extra_middlewares: tuple[EventMiddleware, ...] = (),
    ) -> None:
        """Register an event/message handler for ``pattern``."""
        full = self._full_pattern(pattern)
        if replace:
            self._routes = [r for r in self._routes if r.pattern != full]
        payload_param, ctx_params, resolved_schema = _analyze_handler(handler, schema)
        self._routes.append(
            _EventRoute(
                pattern=full,
                handler=handler,
                payload_param=payload_param,
                ctx_params=ctx_params,
                schema=resolved_schema,
                middlewares=extra_middlewares,
            )
        )

    def event(
        self,
        pattern: str,
        *,
        schema: type[BaseModel] | type[ProtoMessage] | None = None,
        replace: bool = False,
    ) -> Callable[[EventHandler], EventHandler]:
        """Decorator for fire-and-forget event handlers (NestJS ``@EventPattern``)."""

        def _decorator(func: EventHandler) -> EventHandler:
            self.add_route(pattern, func, schema=schema, replace=replace)
            return func

        return _decorator

    def message(
        self,
        pattern: str,
        *,
        schema: type[BaseModel] | type[ProtoMessage] | None = None,
        replace: bool = False,
    ) -> Callable[[EventHandler], EventHandler]:
        """Decorator for request-reply handlers (NestJS ``@MessagePattern``)."""
        return self.event(pattern, schema=schema, replace=replace)

    def include_router(self, router: EventRouter, *, replace: bool = False) -> None:
        """Mount all routes and middlewares from a child ``EventRouter``."""
        child_mws = tuple(router._middlewares)
        for route in router.routes:
            self.add_route(
                route.pattern,
                route.handler,
                schema=route.schema,
                replace=replace,
                extra_middlewares=child_mws + route.middlewares,
            )

    def clone(self, *, remap: Mapping[str, str] | None = None) -> EventRouter:
        """Return an independent copy of this router, optionally remapping patterns."""
        copied = EventRouter(prefix="", middlewares=list(self._middlewares))
        for route in self._routes:
            pattern = (
                remap.get(route.pattern, route.pattern) if remap else route.pattern
            )
            copied._routes.append(
                _EventRoute(
                    pattern=pattern,
                    handler=route.handler,
                    payload_param=route.payload_param,
                    ctx_params=route.ctx_params,
                    schema=route.schema,
                    middlewares=route.middlewares,
                )
            )
        return copied

    @staticmethod
    def _decode_payload(
        schema: type[BaseModel] | type[ProtoMessage], payload: object
    ) -> BaseModel | ProtoMessage:
        if isinstance(payload, schema):
            return payload
        if issubclass(schema, BaseModel):
            if isinstance(payload, (bytes, bytearray, str)):
                return schema.model_validate_json(payload)
            return schema.model_validate(payload)
        msg = schema()
        if isinstance(payload, (bytes, bytearray)):
            msg.ParseFromString(bytes(payload))
            return msg
        if isinstance(payload, Mapping):
            return ParseDict(dict(payload), msg)
        raise ValueError(
            f"Unsupported payload type {type(payload).__name__} for {schema.__name__}"
        )

    @staticmethod
    async def _invoke(handler: EventHandler, **kwargs: object) -> object:
        result: object = handler(**kwargs)
        if asyncio.iscoroutine(result) or isinstance(result, Awaitable):
            return await result
        return result

    async def _execute_route(
        self, route: _EventRoute, ctx: EventContext
    ) -> tuple[bool, object]:
        kwargs: dict[str, Any] = {}
        for ctx_name in route.ctx_params:
            kwargs[ctx_name] = ctx

        if route.payload_param is not None:
            arg: object = ctx.payload
            if route.schema is not None:
                try:
                    arg = self._decode_payload(route.schema, ctx.payload)
                except (ValidationError, ValueError, Exception) as err:
                    logger.warning(
                        "Invalid payload for %r (schema=%s): %s",
                        ctx.pattern,
                        route.schema.__name__,
                        err,
                    )
                    return False, None
            kwargs[route.payload_param] = arg

        resolver = DependencyResolver(
            state=ctx.state,
            extra_values={EventContext: ctx},
        )
        skip = set(kwargs.keys())
        async with contextlib.AsyncExitStack() as stack:
            di_kwargs = await resolver.resolve_callable_kwargs(
                route.handler, stack, skip_params=skip
            )
            kwargs.update(di_kwargs)
            return True, await self._invoke(route.handler, **kwargs)

    async def _run_route(
        self, route: _EventRoute, ctx: EventContext
    ) -> tuple[bool, object]:
        middlewares = (*self._middlewares, *route.middlewares)
        if not middlewares:
            return await self._execute_route(route, ctx)

        ok_flag = True

        async def _terminal(final_ctx: EventContext) -> object:
            nonlocal ok_flag
            ok_flag, val = await self._execute_route(route, final_ctx)
            return val

        def _make_step(
            mw: EventMiddleware,
            nxt: Callable[[EventContext], Awaitable[Any]],
        ) -> Callable[[EventContext], Awaitable[Any]]:
            async def _step(current_ctx: EventContext) -> Any:
                return await mw(current_ctx, nxt)

            return _step

        call_next: Callable[[EventContext], Awaitable[Any]] = _terminal
        for mw in reversed(middlewares):
            call_next = _make_step(mw, call_next)

        result = await call_next(ctx)
        return ok_flag, result

    async def dispatch(self, ctx: EventContext) -> list[object]:
        """Dispatch ``ctx`` to all matching routes."""
        results: list[object] = []
        matched = False
        for route in self._routes:
            if not match_event_pattern(route.pattern, ctx.pattern):
                continue
            matched = True
            ok, value = await self._run_route(route, ctx)
            if ok:
                results.append(value)

        if not matched:
            logger.debug("No event route matched pattern %r", ctx.pattern)
        return results

    async def dispatch_one(self, ctx: EventContext) -> tuple[bool, object]:
        """Dispatch ``ctx`` to the first matching route and return ``(matched, result)``."""
        for route in self._routes:
            if match_event_pattern(route.pattern, ctx.pattern):
                return await self._run_route(route, ctx)
        return False, None
