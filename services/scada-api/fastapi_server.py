"""
Scadaponics SCADA API

Consumes processed telemetry from Kafka and serves it to the SCADA
frontend over REST snapshots and a live WebSocket stream.

The service is read-only: it never writes to Kafka and never sends
actuator commands. It keeps the latest event per device and event type
plus a bounded in-memory history for charting. Long-term history is the
responsibility of the analytics stack.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
from kafka.errors import KafkaError


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:19092",
)

PROCESSED_TOPIC = os.environ.get(
    "PROCESSED_TOPIC",
    "scadaponics.telemetry.processed",
)

CONSUMER_GROUP = os.environ.get(
    "CONSUMER_GROUP",
    "scadaponics-scada-api",
)

CONSUMER_CLIENT_ID = os.environ.get(
    "CONSUMER_CLIENT_ID",
    "scadaponics-scada-api",
)

AUTO_OFFSET_RESET = os.environ.get(
    "AUTO_OFFSET_RESET",
    "latest",
)


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)

    if raw is None or not raw.strip():
        return default

    try:
        return int(raw)
    except ValueError as exc:
        raise RuntimeError(
            f"{name} must be an integer, got {raw!r}"
        ) from exc


def _float_env(name: str, default: float) -> float:
    raw = os.environ.get(name)

    if raw is None or not raw.strip():
        return default

    try:
        return float(raw)
    except ValueError as exc:
        raise RuntimeError(
            f"{name} must be a number, got {raw!r}"
        ) from exc


HISTORY_SIZE = max(1, _int_env("HISTORY_SIZE", 600))
RECENT_EVENTS_SIZE = max(1, _int_env("RECENT_EVENTS_SIZE", 500))

WS_QUEUE_SIZE = _int_env("WS_QUEUE_SIZE", 256)
WS_HEARTBEAT_SECONDS = _float_env("WS_HEARTBEAT_SECONDS", 20.0)

STALE_AFTER_SECONDS = _float_env("STALE_AFTER_SECONDS", 15.0)

KAFKA_POLL_TIMEOUT_MS = _int_env("KAFKA_POLL_TIMEOUT_MS", 1000)
KAFKA_MAX_RECORDS = _int_env("KAFKA_MAX_RECORDS", 200)
KAFKA_RECONNECT_DELAY_SECONDS = _float_env(
    "KAFKA_RECONNECT_DELAY_SECONDS",
    5.0,
)
KAFKA_RECONNECT_MAX_DELAY_SECONDS = _float_env(
    "KAFKA_RECONNECT_MAX_DELAY_SECONDS",
    30.0,
)

SHUTDOWN_JOIN_TIMEOUT_SECONDS = _float_env(
    "SHUTDOWN_JOIN_TIMEOUT_SECONDS",
    10.0,
)

API_HOST = os.environ.get("API_HOST", "0.0.0.0")
API_PORT = _int_env("API_PORT", 8000)
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()

_cors_raw = os.environ.get("CORS_ORIGINS", "*")
CORS_ORIGINS = [
    origin.strip()
    for origin in _cors_raw.split(",")
    if origin.strip()
] or ["*"]
ALLOW_CREDENTIALS = "*" not in CORS_ORIGINS

EVENT_TYPES = (
    "sensors",
    "plants",
    "reservoir",
    "actuators",
    "device",
    "command_ack",
)
ALLOWED_EVENT_TYPES = frozenset(EVENT_TYPES)


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logging.getLogger("kafka").setLevel(logging.WARNING)

logger = logging.getLogger("scadaponics.scada-api")


# ============================================================
# TIME HELPERS
# ============================================================

def iso_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def epoch_to_iso(epoch: float) -> str:
    return (
        datetime.fromtimestamp(epoch, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


# ============================================================
# EVENT STORE
# ============================================================

class DeviceStore:
    """Latest state and bounded history, keyed by device and type."""

    def __init__(self, history_size: int, recent_size: int) -> None:
        self._history_size = history_size
        self._devices: dict[str, dict[str, Any]] = {}
        self._recent: deque[dict] = deque(maxlen=recent_size)

        self.events_seen = 0
        self.invalid_events = 0
        self.last_message_epoch: float | None = None
        self.started_epoch = time.time()

    # --------------------------------------------------------
    # Writes (performed from the event loop thread only)
    # --------------------------------------------------------

    def record_invalid(self, reason: str) -> None:
        self.invalid_events += 1
        logger.warning("Ignored event | %s", reason)

    def record(self, event: dict) -> bool:
        device_id = event.get("device_id")
        event_type = event.get("event_type")

        if not isinstance(device_id, str) or not device_id.strip():
            self.record_invalid("event missing device_id")
            return False

        if event_type not in ALLOWED_EVENT_TYPES:
            self.record_invalid(
                f"unsupported event_type: {event_type!r}"
            )
            return False

        now = time.time()

        self.events_seen += 1
        self.last_message_epoch = now

        device = self._devices.get(device_id)

        if device is None:
            device = {
                "latest": {},
                "latest_epoch": {},
                "history": {
                    name: deque(maxlen=self._history_size)
                    for name in EVENT_TYPES
                },
                "counts": {},
                "last_seen_epoch": now,
            }
            self._devices[device_id] = device

        device["latest"][event_type] = event
        device["latest_epoch"][event_type] = now
        device["history"][event_type].append(event)
        device["counts"][event_type] = (
            device["counts"].get(event_type, 0) + 1
        )
        device["last_seen_epoch"] = now

        self._recent.append(event)

        return True

    # --------------------------------------------------------
    # Reads
    # --------------------------------------------------------

    def list_devices(self) -> list[dict]:
        now = time.time()

        return [
            {
                "device_id": device_id,
                "last_seen": epoch_to_iso(device["last_seen_epoch"]),
                "last_seen_age_seconds": round(
                    now - device["last_seen_epoch"],
                    3,
                ),
                "event_counts": dict(device["counts"]),
            }
            for device_id, device in self._devices.items()
        ]

    def device_snapshot(self, device_id: str) -> dict | None:
        device = self._devices.get(device_id)

        if device is None:
            return None

        now = time.time()

        return {
            "device_id": device_id,
            "last_seen": epoch_to_iso(device["last_seen_epoch"]),
            "last_seen_age_seconds": round(
                now - device["last_seen_epoch"],
                3,
            ),
            "event_counts": dict(device["counts"]),
            "latest": dict(device["latest"]),
            "latest_ages_seconds": {
                event_type: round(now - epoch, 3)
                for event_type, epoch in device["latest_epoch"].items()
            },
        }

    def devices_snapshot(
        self,
        device_id: str | None = None,
    ) -> dict[str, dict]:
        device_ids = (
            [device_id] if device_id is not None
            else list(self._devices)
        )

        snapshot: dict[str, dict] = {}

        for current_id in device_ids:
            device = self.device_snapshot(current_id)

            if device is not None:
                snapshot[current_id] = device

        return snapshot

    def latest(
        self,
        device_id: str,
        event_type: str,
    ) -> dict | None:
        device = self._devices.get(device_id)

        if device is None:
            return None

        return device["latest"].get(event_type)

    def history(
        self,
        device_id: str,
        event_type: str,
        limit: int,
    ) -> list[dict] | None:
        device = self._devices.get(device_id)

        if device is None:
            return None

        events = list(device["history"][event_type])

        return events[-limit:]

    def recent_events(self, limit: int) -> list[dict]:
        return list(self._recent)[-limit:]

    # --------------------------------------------------------
    # Health
    # --------------------------------------------------------

    def last_message_age_seconds(self) -> float | None:
        if self.last_message_epoch is None:
            return None

        return round(time.time() - self.last_message_epoch, 3)


# ============================================================
# WEBSOCKET BROADCASTER
# ============================================================

@dataclass(eq=False)
class WsClient:
    websocket: WebSocket
    queue: asyncio.Queue
    device_id: str | None


class Broadcaster:
    """Fans live events out to connected WebSocket clients."""

    def __init__(self, queue_size: int) -> None:
        self._clients: set[WsClient] = set()
        self._queue_size = queue_size

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def add(
        self,
        websocket: WebSocket,
        device_id: str | None,
    ) -> WsClient:
        client = WsClient(
            websocket=websocket,
            queue=asyncio.Queue(maxsize=self._queue_size),
            device_id=device_id,
        )
        self._clients.add(client)

        return client

    def remove(self, client: WsClient) -> None:
        self._clients.discard(client)

    def broadcast(self, event: dict) -> None:
        device_id = event.get("device_id")
        message = {
            "type": "event",
            "device_id": device_id,
            "event_type": event.get("event_type"),
            "timestamp": event.get("timestamp"),
            "data": event,
        }

        for client in list(self._clients):
            if (
                client.device_id is not None
                and client.device_id != device_id
            ):
                continue

            self._enqueue(client, message)

    def _enqueue(self, client: WsClient, message: dict) -> None:
        """
        Drop the oldest queued message when a client falls behind.

        A slow browser must never stall the Kafka consumption path.
        """

        queue = client.queue

        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()

        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(message)


# ============================================================
# KAFKA CONSUMER THREAD
# ============================================================

class TelemetryConsumer(threading.Thread):
    """
    Blocking kafka-python consumer running outside the event loop.

    Decoded events are handed to the loop thread via
    call_soon_threadsafe, which keeps the store single-writer and the
    async paths race-free.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        dispatch: Any,
        record_invalid: Any,
    ) -> None:
        super().__init__(
            name="scadaponics-scada-consumer",
            daemon=True,
        )
        self._loop = loop
        self._dispatch = dispatch
        self._record_invalid = record_invalid
        self._stop = threading.Event()
        self._consumer: KafkaConsumer | None = None

        self.connected = False
        self.last_error: str | None = None

    def stop(self) -> None:
        self._stop.set()

    # --------------------------------------------------------
    # Loop bridge
    # --------------------------------------------------------

    def _call_in_loop(self, function: Any, argument: Any) -> None:
        try:
            self._loop.call_soon_threadsafe(function, argument)
        except RuntimeError:
            # The event loop is shutting down; drop the message.
            pass

    def _handle_record(self, record: Any) -> None:
        try:
            event = json.loads(record.value)

            if not isinstance(event, dict):
                raise ValueError("Kafka record is not a JSON object")

        except (TypeError, ValueError, UnicodeDecodeError) as exc:
            self._call_in_loop(
                self._record_invalid,
                (
                    f"undecodable record | partition={record.partition} "
                    f"| offset={record.offset} | {exc}"
                ),
            )
            return

        self._call_in_loop(self._dispatch, event)

    # --------------------------------------------------------
    # Thread body
    # --------------------------------------------------------

    def _connect(self) -> KafkaConsumer:
        return KafkaConsumer(
            PROCESSED_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            client_id=CONSUMER_CLIENT_ID,
            auto_offset_reset=AUTO_OFFSET_RESET,
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
        )

    def run(self) -> None:
        delay = KAFKA_RECONNECT_DELAY_SECONDS

        while not self._stop.is_set():
            try:
                logger.info(
                    "Connecting to Kafka | brokers=%s | topic=%s "
                    "| group=%s",
                    KAFKA_BOOTSTRAP_SERVERS,
                    PROCESSED_TOPIC,
                    CONSUMER_GROUP,
                )

                consumer = self._connect()
                self._consumer = consumer
                self.connected = True
                self.last_error = None
                delay = KAFKA_RECONNECT_DELAY_SECONDS

                logger.info("Connected to Kafka.")

                while not self._stop.is_set():
                    records = consumer.poll(
                        timeout_ms=KAFKA_POLL_TIMEOUT_MS,
                        max_records=KAFKA_MAX_RECORDS,
                    )

                    for messages in records.values():
                        for record in messages:
                            self._handle_record(record)

            except KafkaError as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                logger.exception("Kafka communication failure.")

            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                logger.exception(
                    "Unexpected consumer failure."
                )

            finally:
                self.connected = False

                if self._consumer is not None:
                    with contextlib.suppress(Exception):
                        self._consumer.close()

                    self._consumer = None

            if not self._stop.is_set():
                logger.info(
                    "Reconnecting to Kafka in %.1fs",
                    delay,
                )
                self._stop.wait(delay)
                delay = min(
                    delay * 2,
                    KAFKA_RECONNECT_MAX_DELAY_SECONDS,
                )


# ============================================================
# APPLICATION STATE
# ============================================================

store = DeviceStore(
    history_size=HISTORY_SIZE,
    recent_size=RECENT_EVENTS_SIZE,
)

broadcaster = Broadcaster(queue_size=WS_QUEUE_SIZE)


def dispatch_event(event: dict) -> None:
    if store.record(event):
        broadcaster.broadcast(event)


# ============================================================
# LIFESPAN
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()

    consumer = TelemetryConsumer(
        loop=loop,
        dispatch=dispatch_event,
        record_invalid=store.record_invalid,
    )
    app.state.consumer = consumer
    consumer.start()

    logger.info(
        "SCADA API started | brokers=%s | topic=%s | group=%s "
        "| history=%s | cors=%s",
        KAFKA_BOOTSTRAP_SERVERS,
        PROCESSED_TOPIC,
        CONSUMER_GROUP,
        HISTORY_SIZE,
        ",".join(CORS_ORIGINS),
    )

    try:
        yield
    finally:
        logger.info("Shutting down SCADA API.")

        consumer.stop()
        consumer.join(timeout=SHUTDOWN_JOIN_TIMEOUT_SECONDS)

        if consumer.is_alive():
            logger.warning(
                "Kafka consumer thread did not stop within %.1fs",
                SHUTDOWN_JOIN_TIMEOUT_SECONDS,
            )

        logger.info("SCADA API stopped.")


# ============================================================
# FASTAPI APPLICATION
# ============================================================

app = FastAPI(
    title="Scadaponics SCADA API",
    version="1.0.0",
    description=(
        "Read-only telemetry API for the Scadaponics SCADA frontend. "
        "Consumes scadaponics.telemetry.processed from Kafka."
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=ALLOW_CREDENTIALS,
    allow_methods=["*"],
    allow_headers=["*"],
)


def require_event_type(event_type: str) -> None:
    if event_type not in ALLOWED_EVENT_TYPES:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Unknown event_type: {event_type}. "
                f"Allowed: {sorted(ALLOWED_EVENT_TYPES)}"
            ),
        )


# ============================================================
# SYSTEM ROUTES
# ============================================================

@app.get("/", tags=["system"])
def root() -> dict:
    return {
        "service": "scadaponics-scada-api",
        "version": app.version,
        "docs": "/docs",
        "health": "/health",
        "devices": "/api/v1/devices",
        "websocket": "/ws/telemetry",
    }


@app.get("/health", tags=["system"])
def health() -> dict:
    consumer = getattr(app.state, "consumer", None)
    connected = bool(consumer.connected) if consumer else False
    last_error = consumer.last_error if consumer else None

    age = store.last_message_age_seconds()

    if not connected:
        status = "degraded"
    elif age is None:
        status = "waiting"
    elif age > STALE_AFTER_SECONDS:
        status = "stale"
    else:
        status = "ok"

    return {
        "status": status,
        "version": app.version,
        "kafka": {
            "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
            "topic": PROCESSED_TOPIC,
            "group": CONSUMER_GROUP,
            "auto_offset_reset": AUTO_OFFSET_RESET,
            "connected": connected,
            "last_error": last_error,
        },
        "last_message_age_seconds": age,
        "stale_after_seconds": STALE_AFTER_SECONDS,
        "events_seen": store.events_seen,
        "invalid_events": store.invalid_events,
        "devices": len(store.list_devices()),
        "websocket_clients": broadcaster.client_count,
        "uptime_seconds": round(
            time.time() - store.started_epoch,
            3,
        ),
    }


# ============================================================
# TELEMETRY ROUTES
# ============================================================

@app.get("/api/v1/devices", tags=["telemetry"])
def list_devices() -> dict:
    devices = store.list_devices()

    return {
        "count": len(devices),
        "devices": devices,
    }


@app.get("/api/v1/events/recent", tags=["telemetry"])
def recent_events(
    limit: int = Query(
        default=min(50, RECENT_EVENTS_SIZE),
        ge=1,
        le=RECENT_EVENTS_SIZE,
    ),
) -> dict:
    events = store.recent_events(limit)

    return {
        "count": len(events),
        "events": events,
    }


@app.get("/api/v1/devices/{device_id}", tags=["telemetry"])
def get_device(device_id: str) -> dict:
    snapshot = store.device_snapshot(device_id)

    if snapshot is None:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown device: {device_id}",
        )

    return snapshot


@app.get(
    "/api/v1/devices/{device_id}/latest/{event_type}",
    tags=["telemetry"],
)
def get_latest(
    device_id: str,
    event_type: str,
) -> dict:
    require_event_type(event_type)

    event = store.latest(device_id, event_type)

    if event is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No {event_type} event for device {device_id}"
            ),
        )

    return {
        "device_id": device_id,
        "event_type": event_type,
        "event": event,
    }


@app.get(
    "/api/v1/devices/{device_id}/history/{event_type}",
    tags=["telemetry"],
)
def get_history(
    device_id: str,
    event_type: str,
    limit: int = Query(
        default=min(100, HISTORY_SIZE),
        ge=1,
        le=HISTORY_SIZE,
    ),
) -> dict:
    require_event_type(event_type)

    events = store.history(device_id, event_type, limit)

    if events is None:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown device: {device_id}",
        )

    return {
        "device_id": device_id,
        "event_type": event_type,
        "count": len(events),
        "events": events,
    }


# ============================================================
# WEBSOCKET
# ============================================================

async def send_client_messages(client: WsClient) -> None:
    """Send queued events, using idle time to emit heartbeats."""

    while True:
        try:
            message = await asyncio.wait_for(
                client.queue.get(),
                timeout=WS_HEARTBEAT_SECONDS,
            )
        except asyncio.TimeoutError:
            message = {
                "type": "ping",
                "timestamp": iso_now(),
            }

        await client.websocket.send_json(message)


@app.websocket("/ws/telemetry")
async def telemetry_socket(
    websocket: WebSocket,
    device_id: str | None = None,
) -> None:
    await websocket.accept()

    client = broadcaster.add(websocket, device_id)
    sender = asyncio.create_task(send_client_messages(client))

    logger.info(
        "WebSocket connected | device=%s | clients=%s",
        device_id or "*",
        broadcaster.client_count,
    )

    try:
        await websocket.send_json(
            {
                "type": "snapshot",
                "generated_at": iso_now(),
                "device_id": device_id,
                "devices": store.devices_snapshot(device_id),
            }
        )

        # Client payloads are not used yet; receiving keeps the
        # connection open and lets Starlette detect disconnects.
        while True:
            await websocket.receive()

    except WebSocketDisconnect:
        pass

    except Exception:
        logger.exception("WebSocket client failure.")

    finally:
        sender.cancel()

        with contextlib.suppress(asyncio.CancelledError):
            await sender

        broadcaster.remove(client)

        logger.info(
            "WebSocket disconnected | device=%s | clients=%s",
            device_id or "*",
            broadcaster.client_count,
        )


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    uvicorn.run(
        app,
        host=API_HOST,
        port=API_PORT,
        log_level=LOG_LEVEL.lower(),
    )
