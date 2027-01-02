"""Framework-agnostic Dependency Injection primitives for non-HTTP transports."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
from collections.abc import AsyncGenerator, Callable, Generator
from dataclasses import dataclass
from typing import Annotated, Any, get_args, get_origin, get_type_hints


@dataclass(frozen=True, slots=True)
class _DependsMarker:
    dependency: Callable[..., Any]
    use_cache: bool = True


@dataclass(frozen=True, slots=True)
class _StateMarker:
    pass


def Depends(
    dependency: Callable[..., Any],
    *,
    use_cache: bool = True,
) -> Any:
    """Declare a dependency for an EventRouter or GrpcRouter handler."""
    return _DependsMarker(dependency=dependency, use_cache=use_cache)


State = Annotated[Any, _StateMarker()]


def _extract_marker(
    param: inspect.Parameter,
    annotation: Any,
) -> _DependsMarker | _StateMarker | None:
    if isinstance(param.default, (_DependsMarker, _StateMarker)):
        return param.default
    if get_origin(annotation) is Annotated:
        for meta in get_args(annotation)[1:]:
            if isinstance(meta, (_DependsMarker, _StateMarker)):
                return meta
    return None


def _strip_annotated(annotation: Any) -> Any:
    if get_origin(annotation) is Annotated:
        return get_args(annotation)[0]
    return annotation


def safe_type_hints(fn: Callable[..., Any]) -> dict[str, Any]:
    """Resolve type hints per-parameter, surviving unresolvable stub-only or local hints."""
    try:
        return get_type_hints(fn, include_extras=True)
    except Exception:
        pass

    localns: dict[str, Any] = {}
    code = getattr(fn, "__code__", None)
    closure = getattr(fn, "__closure__", None)
    if code is not None and closure is not None:
        for var, cell in zip(code.co_freevars, closure, strict=False):
            with contextlib.suppress(ValueError):
                localns[var] = cell.cell_contents

    globalns = getattr(fn, "__globals__", {})
    hints: dict[str, Any] = {}
    raw_annotations = getattr(fn, "__annotations__", {})
    for name, ann in raw_annotations.items():
        if not isinstance(ann, str):
            hints[name] = ann
            continue
        with contextlib.suppress(Exception):
            hints[name] = eval(ann, globalns, localns)  # noqa: S307
    return hints


class DependencyResolver:
    """Resolve ``Depends(...)`` and ``State`` parameters with ``AsyncExitStack`` cleanup."""

    def __init__(
        self,
        *,
        state: Any = None,
        extra_values: dict[type[Any], Any] | None = None,
    ) -> None:
        self.state = state
        self.extra_values = extra_values or {}
        self._cache: dict[Callable[..., Any], Any] = {}

    async def resolve_callable_kwargs(
        self,
        fn: Callable[..., Any],
        stack: contextlib.AsyncExitStack,
        *,
        skip_params: set[str] | None = None,
    ) -> dict[str, Any]:
        """Resolve all DI-managed parameters of ``fn`` into keyword arguments."""
        sig = inspect.signature(fn)
        hints = safe_type_hints(fn)
        kwargs: dict[str, Any] = {}

        for name, param in sig.parameters.items():
            if skip_params and name in skip_params:
                continue
            ann = hints.get(name, param.annotation)
            marker = _extract_marker(param, ann)

            if isinstance(marker, _StateMarker):
                kwargs[name] = self.state
                continue

            if isinstance(marker, _DependsMarker):
                kwargs[name] = await self._resolve_dep(marker, stack)
                continue

            raw_ann = _strip_annotated(ann)
            if isinstance(raw_ann, type) and raw_ann in self.extra_values:
                kwargs[name] = self.extra_values[raw_ann]

        return kwargs

    async def _resolve_dep(
        self,
        marker: _DependsMarker,
        stack: contextlib.AsyncExitStack,
    ) -> Any:
        dep_fn = marker.dependency
        if marker.use_cache and dep_fn in self._cache:
            return self._cache[dep_fn]

        sub_kwargs = await self.resolve_callable_kwargs(dep_fn, stack)
        value = await self._invoke_provider(dep_fn, sub_kwargs, stack)

        if marker.use_cache:
            self._cache[dep_fn] = value
        return value

    @staticmethod
    async def _invoke_provider(
        dep_fn: Callable[..., Any],
        kwargs: dict[str, Any],
        stack: contextlib.AsyncExitStack,
    ) -> Any:
        if inspect.isasyncgenfunction(dep_fn):
            agen: AsyncGenerator[Any] = dep_fn(**kwargs)
            return await stack.enter_async_context(
                contextlib.asynccontextmanager(lambda: agen)()
            )
        if inspect.isgeneratorfunction(dep_fn):
            gen: Generator[Any] = dep_fn(**kwargs)
            return stack.enter_context(contextlib.contextmanager(lambda: gen)())

        result = dep_fn(**kwargs)
        if asyncio.iscoroutine(result) or inspect.isawaitable(result):
            return await result
        return result


def is_di_parameter(param: inspect.Parameter, annotation: Any) -> bool:
    """Return True if ``param`` is annotated with ``Depends`` or ``State``."""
    return _extract_marker(param, annotation) is not None


def unwrap_annotated(annotation: Any) -> Any:
    """Return the underlying type if ``annotation`` is ``Annotated[T, ...]``."""
    return _strip_annotated(annotation)
