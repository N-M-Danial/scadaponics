import os
import signal
import sys
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("scadaponics.kafka-to-iceberg")


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:19092",
)

CHECKPOINT_BASE = os.getenv(
    "CHECKPOINT_BASE",
    "/opt/scadaponics/checkpoints",
)

TOPICS = {
    "scadaponics.telemetry.raw": "telemetry_raw",
    "scadaponics.telemetry.processed": "telemetry_processed",
    "scadaponics.telemetry.dlq": "telemetry_dlq",
}


def main():
    spark = (
        SparkSession.builder
        .appName("Scadaponics-Kafka-to-Iceberg")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    queries = []

    try:
        for topic, table in TOPICS.items():
            logger.info("Configuring stream: %s -> %s", topic, table)

            kafka_df = (
                spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true")
                .load()
            )

            archive_df = kafka_df.select(
                col("topic").alias("kafka_topic"),
                col("partition").alias("kafka_partition"),
                col("offset").alias("kafka_offset"),
                col("timestamp").alias("kafka_timestamp"),
                col("key").cast("string").alias("kafka_key"),
                col("value").cast("string").alias("payload"),
                current_timestamp().alias("ingested_at"),
            )

            query = (
                archive_df.writeStream
                .format("iceberg")
                .outputMode("append")
                .option(
                    "checkpointLocation",
                    f"{CHECKPOINT_BASE}/{table}",
                )
                .trigger(processingTime="10 seconds")
                .toTable(f"scadaponics.bronze.{table}")
            )

            queries.append(query)
            logger.info("Started stream: %s", topic)

        logger.info("All three Kafka-to-Iceberg streams are running.")

        spark.streams.awaitAnyTermination()

    finally:
        for query in queries:
            if query.isActive:
                query.stop()

        spark.stop()


if __name__ == "__main__":
    main()