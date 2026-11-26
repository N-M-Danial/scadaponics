
#!/usr/bin/env python3
"""
Scadaponics MQTT -> Kafka bridge.

Subscribes to ESP32 simulator telemetry from Mosquitto,
enriches each message, and publishes it to Kafka.
"""

from __future__ import annotations

import json
import time

import paho.mqtt.client as mqtt
from kafka import KafkaProducer


# ============================================================
# MQTT CONFIGURATION
# ============================================================

MQTT_HOST = "mosquitto"
MQTT_PORT = 1883
MQTT_TOPIC = "scadaponics/lab_a/#"


# ============================================================
# KAFKA CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = ["kafka:19092"]
KAFKA_TOPIC = "scadaponics.telemetry.raw"


# ============================================================
# KAFKA PRODUCER
# ============================================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    acks="all",
    retries=5,
    value_serializer=lambda value: json.dumps(
        value, separators=(",", ":")
    ).encode("utf-8"),
)


# ============================================================
# HELPERS
# ============================================================

def utc_now() -> str:
    return time.strftime(
        "%Y-%m-%dT%H:%M:%SZ",
        time.gmtime()
    )


def to_record(message) -> dict:
    """Decode MQTT payload and enrich the telemetry record."""

    try:
        record = json.loads(message.payload)

        if not isinstance(record, dict):
            record = {"payload": record}

    except (json.JSONDecodeError, UnicodeDecodeError):
        record = {
            "payload_raw": message.payload.decode(
                "utf-8", "replace"
            )
        }

    record["topic"] = message.topic
    record["received_at"] = utc_now()

    return record


# ============================================================
# MQTT CALLBACKS
# ============================================================

def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties=None
) -> None:

    if reason_code.is_failure:
        print(
            f"MQTT connection refused: {reason_code}",
            flush=True
        )
        return

    client.subscribe(MQTT_TOPIC, qos=1)

    print(
        f"Connected to MQTT: {MQTT_HOST}:{MQTT_PORT}",
        flush=True
    )

    print(
        f"Subscribed to: {MQTT_TOPIC}",
        flush=True
    )


def on_message(client, userdata, message) -> None:

    record = to_record(message)

    try:
        # Use device_id as the Kafka message key.
        # Messages from the same device will be routed
        # to the same partition, preserving their order.

        device_id = str(
            record.get("device_id", "")
        ).encode("utf-8")

        future = producer.send(
            KAFKA_TOPIC,
            key=device_id,
            value=record
        )

        future.add_callback(on_kafka_success)
        future.add_errback(on_kafka_error)

    except Exception as error:
        print(
            f"Kafka publishing error: {error}",
            flush=True
        )


# ============================================================
# KAFKA CALLBACKS
# ============================================================

def on_kafka_success(metadata) -> None:

    print(
        f"Kafka delivered: "
        f"topic={metadata.topic}, "
        f"partition={metadata.partition}, "
        f"offset={metadata.offset}",
        flush=True
    )


def on_kafka_error(error) -> None:

    print(
        f"Kafka delivery failed: {error}",
        flush=True
    )


# ============================================================
# MAIN
# ============================================================

def main() -> None:

    print("Starting Scadaponics MQTT -> Kafka bridge...")

    # Confirm Kafka connectivity before connecting to MQTT.
    producer.partitions_for(KAFKA_TOPIC)

    print(
        f"Connected to Kafka: {KAFKA_BOOTSTRAP_SERVERS}",
        flush=True
    )

    print(
        f"Publishing to Kafka topic: {KAFKA_TOPIC}",
        flush=True
    )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="scadaponics-mqtt-consumer",
    )

    client.on_connect = on_connect
    client.on_message = on_message

    try:
        client.connect(MQTT_HOST, MQTT_PORT)
        client.loop_forever()

    finally:
        print("Shutting down bridge...", flush=True)

        client.disconnect()
        producer.flush()
        producer.close()

        print("Bridge stopped.", flush=True)


if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:
        print("\nStopped by user.", flush=True)
