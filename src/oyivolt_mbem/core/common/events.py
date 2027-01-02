"""FastStream & NestJS-inspired EventRouter for protocol-agnostic handlers."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, get_type_hints

from google.protobuf.json_format import ParseDict
from google.protobuf.message import Message as ProtoMessage
from pydantic import BaseModel, ValidationError

logger = logging.getLogger("oyivolt_mbem.events")

EventHandler = Callable[..., Any]


@dataclass(frozen=True, slots=True)
class EventContext:
    """Normalized inbound event envelope independent of transport protocol."""

    pattern: str
    payload: object
    metadata: Mapping[str, Any] = field(default_factory=dict)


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
    param_count: int
    expects_ctx_only: bool
    schema: type[BaseModel] | type[ProtoMessage] | None


def _resolve_handler_signature(
    handler: EventHandler,
    explicit_schema: type[BaseModel] | type[ProtoMessage] | None,
) -> tuple[int, bool, type[BaseModel] | type[ProtoMessage] | None]:
    params = list(inspect.signature(handler).parameters.values())
    param_count = len(params)
    if param_count == 0:
        return 0, False, None

    hints: dict[str, Any] = {}
    with contextlib.suppress(Exception):
        hints = get_type_hints(handler)

    first_name = params[0].name
    ann = hints.get(first_name, params[0].annotation)

    if ann is EventContext:
        return param_count, True, None

    schema = explicit_schema
    if schema is None and isinstance(ann, type):
        if issubclass(ann, (BaseModel, ProtoMessage)):
            schema = ann

    return param_count, False, schema


class EventRouter:
    """FastAPI/FastStream-style router with NestJS ``@event`` and ``@message`` decorators."""

    def __init__(self, *, prefix: str = "") -> None:
        self.prefix = prefix.strip("/")
        self._routes: list[_EventRoute] = []

    @property
    def routes(self) -> tuple[_EventRoute, ...]:
        """Return registered event routes."""
        return tuple(self._routes)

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
    ) -> None:
        """Register an event/message handler for ``pattern``."""
        full = self._full_pattern(pattern)
        if replace:
            self._routes = [r for r in self._routes if r.pattern != full]
        param_count, expects_ctx_only, resolved_schema = _resolve_handler_signature(
            handler, schema
        )
        self._routes.append(
            _EventRoute(
                pattern=full,
                handler=handler,
                param_count=param_count,
                expects_ctx_only=expects_ctx_only,
                schema=resolved_schema,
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
        """Mount all routes from a child ``EventRouter``."""
        for route in router.routes:
            self.add_route(
                route.pattern,
                route.handler,
                schema=route.schema,
                replace=replace,
            )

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
        # Protobuf Message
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
    async def _invoke(handler: EventHandler, *args: object) -> object:
        result: object = handler(*args)
        if asyncio.iscoroutine(result) or isinstance(result, Awaitable):
            return await result
        return result

    async def _run_route(
        self, route: _EventRoute, ctx: EventContext
    ) -> tuple[bool, object]:
        if route.param_count == 0:
            return True, await self._invoke(route.handler)
        if route.expects_ctx_only:
            return True, await self._invoke(route.handler, ctx)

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

        if route.param_count == 1:
            return True, await self._invoke(route.handler, arg)
        return True, await self._invoke(route.handler, arg, ctx)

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
