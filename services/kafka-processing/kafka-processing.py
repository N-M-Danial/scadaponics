
"""
Scadaponics Kafka Processing Service

Consumes raw MQTT telemetry from Kafka, validates and normalizes
events, then publishes valid events to a processed topic.

Invalid events are routed to a dead-letter topic (DLQ).
"""

from __future__ import annotations

import base64
import json
import logging
import math
import signal
import sys
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"

RAW_TOPIC = "scadaponics.telemetry.raw"
PROCESSED_TOPIC = "scadaponics.telemetry.processed"
DLQ_TOPIC = "scadaponics.telemetry.dlq"

CONSUMER_GROUP = "scadaponics-kafka-processing"

SUPPORTED_SCHEMA_VERSIONS = {1}

EVENT_TYPES = {
    "/telemetry/sensors": "sensors",
    "/telemetry/plants": "plants",
    "/telemetry/reservoir": "reservoir",
    "/status/actuators": "actuators",
    "/status/device": "device",
    "/commands/ack": "command_ack",
}

REQUIRED_ENVELOPE_FIELDS = {
    "device_id",
    "timestamp",
    "sequence",
    "schema_version",
    "topic",
    "received_at",
}

shutdown_requested = False


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("scadaponics.kafka-processing")


# ============================================================
# GENERAL VALIDATION HELPERS
# ============================================================

class ValidationError(Exception):
    """Raised when an event fails structural validation."""


def require_object(value: Any, name: str) -> dict:
    if not isinstance(value, dict):
        raise ValidationError(f"{name} must be a JSON object")

    return value


def require_array(value: Any, name: str) -> list:
    if not isinstance(value, list):
        raise ValidationError(f"{name} must be a JSON array")

    return value


def require_fields(data: dict, fields: set[str], name: str) -> None:
    missing = fields - data.keys()

    if missing:
        raise ValidationError(
            f"{name} missing required fields: {sorted(missing)}"
        )


def require_string(value: Any, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{name} must be a non-empty string")


def require_number(value: Any, name: str) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
    ):
        raise ValidationError(f"{name} must be a finite number")


def require_boolean(value: Any, name: str) -> None:
    if not isinstance(value, bool):
        raise ValidationError(f"{name} must be a boolean")


def validate_timestamp(value: Any, name: str) -> None:
    require_string(value, name)

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise ValidationError(
            f"{name} must be an ISO-8601 timestamp"
        ) from exc

    if parsed.tzinfo is None:
        raise ValidationError(
            f"{name} must include a timezone"
        )


# ============================================================
# EVENT CLASSIFICATION
# ============================================================

def classify_event(event: dict) -> str:
    topic = event.get("topic")

    require_string(topic, "topic")

    for suffix, event_type in EVENT_TYPES.items():
        if topic.endswith(suffix):
            return event_type

    raise ValidationError(
        f"Unsupported event topic: {topic}"
    )


# ============================================================
# ENVELOPE VALIDATION
# ============================================================

def validate_envelope(event: dict) -> None:
    require_fields(
        event,
        REQUIRED_ENVELOPE_FIELDS,
        "event envelope",
    )

    require_string(event["device_id"], "device_id")

    validate_timestamp(event["timestamp"], "timestamp")
    validate_timestamp(event["received_at"], "received_at")

    sequence = event["sequence"]

    if (
        isinstance(sequence, bool)
        or not isinstance(sequence, int)
        or sequence < 1
    ):
        raise ValidationError(
            "sequence must be a positive integer"
        )

    schema_version = event["schema_version"]

    if (
        isinstance(schema_version, bool)
        or not isinstance(schema_version, int)
        or schema_version not in SUPPORTED_SCHEMA_VERSIONS
    ):
        raise ValidationError(
            f"Unsupported schema_version: {schema_version}"
        )


# ============================================================
# EVENT-SPECIFIC VALIDATION
# ============================================================

def validate_sensors(event: dict) -> None:
    sensors = require_object(
        event.get("sensors"),
        "sensors",
    )

    fields = {
        "air_temperature_c",
        "relative_humidity_pct",
        "relative_light_pct",
        "ph",
        "tds_ppm",
        "water_temperature_c",
        "low_water",
    }

    require_fields(sensors, fields, "sensors")

    for field in fields - {"low_water"}:
        require_number(
            sensors[field],
            f"sensors.{field}",
        )

    require_boolean(
        sensors["low_water"],
        "sensors.low_water",
    )

    require_number(
        event.get("tds_conversion_factor"),
        "tds_conversion_factor",
    )


def validate_plants(event: dict) -> None:
    plants = require_array(
        event.get("plants"),
        "plants",
    )

    require_fields(
        event,
        {"plant_count"},
        "plants event",
    )

    count = event["plant_count"]

    if (
        isinstance(count, bool)
        or not isinstance(count, int)
        or count < 0
    ):
        raise ValidationError(
            "plant_count must be a non-negative integer"
        )

    if count != len(plants):
        raise ValidationError(
            f"plant_count ({count}) does not match "
            f"plants array length ({len(plants)})"
        )

    required = {
        "plant_id",
        "age_days",
        "height_cm",
        "leaf_count",
        "biomass_g",
        "health_pct",
    }

    for index, plant in enumerate(plants):
        plant = require_object(
            plant,
            f"plants[{index}]",
        )

        require_fields(
            plant,
            required,
            f"plants[{index}]",
        )

        require_string(
            plant["plant_id"],
            f"plants[{index}].plant_id",
        )

        for field in required - {"plant_id"}:
            if field == "leaf_count":
                continue

            require_number(
                plant[field],
                f"plants[{index}].{field}",
            )

        leaf_count = plant["leaf_count"]

        if (
            isinstance(leaf_count, bool)
            or not isinstance(leaf_count, int)
            or leaf_count < 0
        ):
            raise ValidationError(
                f"plants[{index}].leaf_count "
                "must be a non-negative integer"
            )


def validate_reservoir(event: dict) -> None:
    reservoir = require_object(
        event.get("reservoir"),
        "reservoir",
    )

    fields = {
        "volume_l",
        "ph",
        "ec_ms_cm",
        "tds_ppm_derived",
        "water_temperature_c",
        "dissolved_oxygen_mg_l",
        "nutrient_availability_pct",
        "low_water",
        "low_water_threshold_l",
    }

    require_fields(
        reservoir,
        fields,
        "reservoir",
    )

    for field in fields - {"low_water"}:
        require_number(
            reservoir[field],
            f"reservoir.{field}",
        )

    require_boolean(
        reservoir["low_water"],
        "reservoir.low_water",
    )


def validate_actuators(event: dict) -> None:
    actuators = require_object(
        event.get("actuators"),
        "actuators",
    )

    require_fields(
        actuators,
        {"grow_light", "aeration", "pumps"},
        "actuators",
    )

    for field in ("grow_light", "aeration"):
        if actuators[field] not in ("on", "off"):
            raise ValidationError(
                f"actuators.{field} must be 'on' or 'off'"
            )

    pumps = require_object(
        actuators["pumps"],
        "actuators.pumps",
    )

    for pump_name, pump in pumps.items():
        pump = require_object(
            pump,
            f"actuators.pumps.{pump_name}",
        )

        require_fields(
            pump,
            {"active", "remaining_seconds", "flow_ml_min"},
            f"actuators.pumps.{pump_name}",
        )

        require_boolean(
            pump["active"],
            f"actuators.pumps.{pump_name}.active",
        )

        require_number(
            pump["remaining_seconds"],
            f"actuators.pumps.{pump_name}.remaining_seconds",
        )

        require_number(
            pump["flow_ml_min"],
            f"actuators.pumps.{pump_name}.flow_ml_min",
        )


def validate_device(event: dict) -> None:
    status = require_object(
        event.get("status"),
        "status",
    )

    fields = {
        "device_id",
        "mqtt_connected",
        "uptime_seconds",
        "simulated_time_hours",
        "simulation_speed",
        "low_water",
        "aeration",
    }

    require_fields(status, fields, "status")

    require_string(
        status["device_id"],
        "status.device_id",
    )

    require_boolean(
        status["mqtt_connected"],
        "status.mqtt_connected",
    )

    require_boolean(
        status["low_water"],
        "status.low_water",
    )

    for field in (
        "uptime_seconds",
        "simulated_time_hours",
        "simulation_speed",
    ):
        require_number(
            status[field],
            f"status.{field}",
        )

    if status["aeration"] not in ("on", "off"):
        raise ValidationError(
            "status.aeration must be 'on' or 'off'"
        )


def validate_command_ack(event: dict) -> None:
    fields = {
        "command_topic",
        "accepted",
        "reason",
        "actuator",
    }

    require_fields(
        event,
        fields,
        "command acknowledgement",
    )

    require_string(
        event["command_topic"],
        "command_topic",
    )

    require_boolean(
        event["accepted"],
        "accepted",
    )

    require_string(
        event["reason"],
        "reason",
    )

    require_string(
        event["actuator"],
        "actuator",
    )

    if "state" in event:
        require_string(
            event["state"],
            "state",
        )

    if "duration_seconds" in event:
        require_number(
            event["duration_seconds"],
            "duration_seconds",
        )


VALIDATORS = {
    "sensors": validate_sensors,
    "plants": validate_plants,
    "reservoir": validate_reservoir,
    "actuators": validate_actuators,
    "device": validate_device,
    "command_ack": validate_command_ack,
}


# ============================================================
# NORMALIZATION
# ============================================================

def normalize_event(
    event: dict,
    event_type: str,
    source_partition: int,
    source_offset: int,
) -> dict:
    """
    Preserve original event fields and add processing metadata.
    """

    normalized = dict(event)

    normalized["event_type"] = event_type

    normalized["source"] = {
        "topic": RAW_TOPIC,
        "partition": source_partition,
        "offset": source_offset,
    }

    normalized["processing"] = {
        "processed_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "processor": "scadaponics-kafka-processing",
        "processor_version": "1.0.0",
    }

    return normalized


# ============================================================
# EVENT PROCESSING
# ============================================================

def process_event(
    event: dict,
    source_partition: int,
    source_offset: int,
) -> tuple[str, dict]:

    require_object(event, "event")

    event_type = classify_event(event)

    validate_envelope(event)

    VALIDATORS[event_type](event)

    normalized = normalize_event(
        event,
        event_type,
        source_partition,
        source_offset,
    )

    return event_type, normalized


# ============================================================
# KAFKA CONNECTIONS
# ============================================================

def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda value: json.dumps(
            value,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8"),
    )


# ============================================================
# OFFSET MANAGEMENT
# ============================================================

def commit_message(
    consumer: KafkaConsumer,
    message: Any,
) -> None:
    """
    Commit only the offset immediately after this message.

    Kafka stores the next offset to consume, hence offset + 1.
    """

    partition = TopicPartition(
        message.topic,
        message.partition,
    )

    next_offset = message.offset + 1

    consumer.commit(
        offsets={
            partition: OffsetAndMetadata(
                next_offset,
                "",
            )
        }
    )


# ============================================================
# DEAD-LETTER ROUTING
# ============================================================

def publish_to_dlq(
    producer: KafkaProducer,
    original_payload: bytes,
    error: Exception,
    source_topic: str,
    partition: int,
    offset: int,
) -> None:

    try:
        original_event = json.loads(
            original_payload.decode("utf-8")
        )
        payload_encoding = "json"

    except (UnicodeDecodeError, json.JSONDecodeError):
        original_event = base64.b64encode(
            original_payload
        ).decode("ascii")
        payload_encoding = "base64"

    dlq_event = {
        "failed_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "source_topic": source_topic,
        "source_partition": partition,
        "source_offset": offset,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "payload_encoding": payload_encoding,
        "original_event": original_event,
    }

    producer.send(
        DLQ_TOPIC,
        value=dlq_event,
    ).get(timeout=30)


# ============================================================
# SHUTDOWN HANDLING
# ============================================================

def request_shutdown(signum, frame):
    global shutdown_requested

    logger.info(
        "Shutdown signal received: %s",
        signum,
    )

    shutdown_requested = True


signal.signal(signal.SIGTERM, request_shutdown)
signal.signal(signal.SIGINT, request_shutdown)


# ============================================================
# MESSAGE HANDLING
# ============================================================

def handle_message(
    message: Any,
    consumer: KafkaConsumer,
    producer: KafkaProducer,
) -> None:

    try:
        event = json.loads(
            message.value.decode("utf-8")
        )

        event_type, processed_event = process_event(
            event,
            message.partition,
            message.offset,
        )

        producer.send(
            PROCESSED_TOPIC,
            key=message.key,
            value=processed_event,
        ).get(timeout=30)

        commit_message(
            consumer,
            message,
        )

        logger.info(
            "PROCESSED | type=%s | device=%s | "
            "partition=%s | offset=%s",
            event_type,
            processed_event["device_id"],
            message.partition,
            message.offset,
        )

    except (ValidationError, json.JSONDecodeError, UnicodeDecodeError) as exc:

        logger.warning(
            "INVALID EVENT | partition=%s | offset=%s | error=%s",
            message.partition,
            message.offset,
            exc,
        )

        publish_to_dlq(
            producer,
            message.value,
            exc,
            message.topic,
            message.partition,
            message.offset,
        )

        commit_message(
            consumer,
            message,
        )

        logger.info(
            "ROUTED TO DLQ | partition=%s | offset=%s",
            message.partition,
            message.offset,
        )


# ============================================================
# MAIN PROCESSING LOOP
# ============================================================

def main() -> None:

    logger.info(
        "Starting Scadaponics Kafka Processing Service"
    )

    logger.info(
        "Kafka broker: %s",
        KAFKA_BOOTSTRAP_SERVERS,
    )

    logger.info("Input topic: %s", RAW_TOPIC)
    logger.info("Processed topic: %s", PROCESSED_TOPIC)
    logger.info("DLQ topic: %s", DLQ_TOPIC)

    consumer = None
    producer = None

    try:
        consumer = create_consumer()
        producer = create_producer()

        logger.info("Connected to Kafka.")
        logger.info("Waiting for raw telemetry...")

        while not shutdown_requested:

            records = consumer.poll(
                timeout_ms=1000,
                max_records=100,
            )

            for partition, messages in records.items():

                for message in messages:

                    if shutdown_requested:
                        break

                    handle_message(
                        message,
                        consumer,
                        producer,
                    )

                if shutdown_requested:
                    break

    except KafkaError:
        logger.exception(
            "Kafka communication failure."
        )
        raise

    except Exception:
        logger.exception(
            "Unexpected Kafka Processing Service failure."
        )
        raise

    finally:

        logger.info(
            "Shutting down processing service."
        )

        if producer is not None:
            producer.flush(timeout=30)
            producer.close(timeout=30)

        if consumer is not None:
            consumer.close()

        logger.info(
            "Kafka Processing Service stopped."
        )


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    try:
        main()

    except Exception:
        sys.exit(1)
