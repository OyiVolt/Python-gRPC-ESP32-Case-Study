"""Resilient async MQTT consumer using aiomqtt, tenacity supervision, and EventRouter."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import ssl
from collections.abc import Callable

import aiomqtt

from oyivolt_mbem.core.common.background import run_supervised
from oyivolt_mbem.core.common.events import EventContext, EventRouter

logger = logging.getLogger("mqtt_consumer")


class AsyncMQTTConsumer:
    """Native-asyncio MQTT subscriber routing messages into an ``EventRouter``."""

    def __init__(
        self,
        router: EventRouter,
        broker_host: str = "localhost",
        broker_port: int = 1883,
        topic: str = "devices/+/telemetry",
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
    ) -> None:
        self.router = router
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.topic = topic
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

        self.is_connected: bool = False
        self._stop_event = asyncio.Event()
        self._reader_task: asyncio.Task[None] | None = None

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
            )
            await self.router.dispatch(ctx)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Failed to handle MQTT message on %s", message.topic)
        finally:
            sem.release()

    async def _connect_and_consume(self) -> None:
        try:
            async with self._create_client() as client:
                logger.info(
                    "Connected to MQTT broker %s:%d. Subscribing to %s (qos=%d)...",
                    self.broker_host,
                    self.broker_port,
                    self.topic,
                    self.qos,
                )
                await client.subscribe(self.topic, qos=self.qos)
                self._set_connected(True)
                sem = asyncio.Semaphore(self.worker_concurrency)
                async with asyncio.TaskGroup() as tg:
                    async for message in client.messages:
                        if self._stop_event.is_set():
                            break
                        await sem.acquire()
                        tg.create_task(self._handle_message(message, sem))
        finally:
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
            "Starting async MQTT consumer: %s:%d (topic=%r, qos=%d, concurrency=%d)",
            self.broker_host,
            self.broker_port,
            self.topic,
            self.qos,
            self.worker_concurrency,
        )
        self._stop_event.clear()
        self._reader_task = asyncio.create_task(
            self._consume_loop(), name="mqtt-reader"
        )

    async def stop(self) -> None:
        """Stop the MQTT reader and wait for in-flight message tasks to finish."""
        logger.info("Stopping async MQTT consumer...")
        self._stop_event.set()
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader_task
            self._reader_task = None
        self._set_connected(False)
        logger.info("Async MQTT consumer stopped.")
