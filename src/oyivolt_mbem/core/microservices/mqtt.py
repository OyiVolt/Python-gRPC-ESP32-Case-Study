"""Declarative async MQTT transport using aiomqtt, tenacity supervision, and EventRouter."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import ssl
from collections.abc import Callable, Sequence
from typing import Any

import aiomqtt
from google.protobuf.message import Message as ProtoMessage
from pydantic import BaseModel

from oyivolt_mbem.core.common.background import run_supervised
from oyivolt_mbem.core.microservices.events import EventContext, EventRouter

logger = logging.getLogger("oyivolt_mbem.microservices.mqtt")


class MQTTTransport:
    """Declarative MQTT subscriber & publisher routing messages into an ``EventRouter``."""

    def __init__(
        self,
        router: EventRouter,
        broker_host: str = "localhost",
        broker_port: int = 1883,
        topic: str | Sequence[str] | None = None,
        on_status_change: Callable[[bool], None] | None = None,
        *,
        qos: int = 1,
        queue_size: int = 1000,
        worker_concurrency: int = 4,
        retry_base_s: float = 1.0,
        retry_max_s: float = 30.0,
        username: str | None = None,
        password: str | None = None,
        tls_enabled: bool = False,
        ca_cert_path: str | None = None,
        tls_insecure: bool = False,
        state_provider: Callable[[], Any] | Any | None = None,
    ) -> None:
        self.router = router
        self.broker_host = broker_host
        self.broker_port = broker_port
        self._explicit_topic = topic
        self.on_status_change = on_status_change
        self.qos = qos
        self.queue_size = queue_size
        self.worker_concurrency = worker_concurrency
        self.retry_base_s = retry_base_s
        self.retry_max_s = retry_max_s
        self.username = username
        self.password = password
        self.tls_enabled = tls_enabled
        self.ca_cert_path = ca_cert_path
        self.tls_insecure = tls_insecure
        self._state_provider = state_provider

        self.is_connected: bool = False
        self._stop_event = asyncio.Event()
        self._reader_task: asyncio.Task[None] | None = None
        self._active_client: aiomqtt.Client | None = None

    def bind_state(self, state_provider: Callable[[], Any] | Any) -> None:
        """Bind an application state object or provider for DI resolution."""
        self._state_provider = state_provider

    def _resolve_state(self) -> Any:
        if callable(self._state_provider):
            return self._state_provider()
        return self._state_provider

    @property
    def topics(self) -> tuple[str, ...]:
        """Return explicit topics or derive unique subscription patterns from ``router.routes``."""
        if self._explicit_topic is not None:
            if isinstance(self._explicit_topic, str):
                return (self._explicit_topic,)
            return tuple(self._explicit_topic)
        seen: dict[str, None] = {}
        for route in self.router.routes:
            seen[route.pattern] = None
        return tuple(seen.keys())

    def _set_connected(self, connected: bool) -> None:
        if self.is_connected == connected:
            return
        self.is_connected = connected
        if self.on_status_change is not None:
            self.on_status_change(connected)

    def _create_client(self) -> aiomqtt.Client:
        tls_params: aiomqtt.TLSParameters | None = None
        if self.tls_enabled:
            tls_params = aiomqtt.TLSParameters(
                ca_certs=self.ca_cert_path,
                tls_version=ssl.PROTOCOL_TLS_CLIENT,
            )

        return aiomqtt.Client(
            hostname=self.broker_host,
            port=self.broker_port,
            username=self.username or None,
            password=self.password or None,
            keepalive=60,
            max_queued_incoming_messages=self.queue_size,
            tls_params=tls_params,
            tls_insecure=self.tls_insecure if self.tls_enabled else None,
        )

    async def publish(
        self,
        topic: str,
        payload: str | bytes | BaseModel | ProtoMessage,
        *,
        qos: int = 1,
        retain: bool = False,
    ) -> None:
        """Publish a message using the active MQTT client or a short-lived client."""
        raw: str | bytes
        if isinstance(payload, BaseModel):
            raw = payload.model_dump_json()
        elif isinstance(payload, ProtoMessage):
            raw = payload.SerializeToString()
        else:
            raw = payload

        if self._active_client is not None and self.is_connected:
            await self._active_client.publish(
                topic, payload=raw, qos=qos, retain=retain
            )
            return

        async with self._create_client() as client:
            await client.publish(topic, payload=raw, qos=qos, retain=retain)

    async def _handle_message(
        self, message: aiomqtt.Message, sem: asyncio.Semaphore
    ) -> None:
        try:
            ctx = EventContext(
                pattern=str(message.topic),
                payload=message.payload,
                metadata={
                    "qos": message.qos,
                    "retain": message.retain,
                    "mid": message.mid,
                },
                state=self._resolve_state(),
            )
            await self.router.dispatch(ctx)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Failed to handle MQTT message on %s", message.topic)
        finally:
            sem.release()

    async def _connect_and_consume(self) -> None:
        topics = self.topics
        if not topics:
            logger.warning("MQTTTransport started with no subscribed topics.")
            await self._stop_event.wait()
            return
        try:
            async with self._create_client() as client:
                self._active_client = client
                for sub_topic in topics:
                    logger.info(
                        "Connected to MQTT broker %s:%d. Subscribing to %s (qos=%d)...",
                        self.broker_host,
                        self.broker_port,
                        sub_topic,
                        self.qos,
                    )
                    await client.subscribe(sub_topic, qos=self.qos)
                self._set_connected(True)
                sem = asyncio.Semaphore(self.worker_concurrency)
                async with asyncio.TaskGroup() as tg:
                    async for message in client.messages:
                        if self._stop_event.is_set():
                            break
                        await sem.acquire()
                        tg.create_task(self._handle_message(message, sem))
        finally:
            self._active_client = None
            self._set_connected(False)

    async def _consume_loop(self) -> None:
        try:
            await run_supervised(
                f"MQTT consumer ({self.broker_host}:{self.broker_port})",
                self._connect_and_consume,
                stop_event=self._stop_event,
                retry_exceptions=(aiomqtt.MqttError, OSError),
                retry_base_s=self.retry_base_s,
                retry_max_s=self.retry_max_s,
                log=logger,
            )
        finally:
            self._set_connected(False)

    async def start(self) -> None:
        """Start the async MQTT reader task."""
        if self._reader_task is not None and not self._reader_task.done():
            return
        logger.info(
            "Starting MQTTTransport: %s:%d (topics=%r, qos=%d, concurrency=%d)",
            self.broker_host,
            self.broker_port,
            self.topics,
            self.qos,
            self.worker_concurrency,
        )
        self._stop_event.clear()
        self._reader_task = asyncio.create_task(
            self._consume_loop(), name="mqtt-reader"
        )

    async def stop(self) -> None:
        """Stop the MQTT reader and wait for in-flight message tasks to finish."""
        logger.info("Stopping MQTTTransport...")
        self._stop_event.set()
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader_task
            self._reader_task = None
        self._active_client = None
        self._set_connected(False)
        logger.info("MQTTTransport stopped.")
