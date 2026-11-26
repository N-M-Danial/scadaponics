# Workspace layout and migration notes

The project was reorganised from a mixed `streaming/`, `analytics/`,
`scada/backend/` and `scada/frontend/` tree into the current top-level layout.

## Target layout

```text
infrastructure/   Docker Compose file, environment file, examples
services/         one folder per Docker service
simulator/        ESP32 DWC hydroponics simulator
scada/            SCADA web frontend
shared/           shared configuration and schemas
docs/             documentation
```

## Where things moved

| Previous location | Current location |
| --- | --- |
| `streaming/kafka-processing/` | `services/kafka-processing/` |
| `streaming/mqtt-kafka/` | `services/mqtt-kafka/` |
| `streaming/mosquitto/` | `services/mosquitto/` |
| `streaming/hive/` | `services/hive-metastore/` |
| `streaming/kafka/compose.yaml` | `infrastructure/compose.yaml` |
| `scada/backend/fastapi/` | `services/scada-api/` |
| `scada/frontend/css|html|js` | `scada/css|html|js` |
| `streaming/esp32-simulator/` | `simulator/` |
| `analytics/airflow/` | `services/airflow/` |
| `analytics/dbt/` | `services/dbt/` |
| `analytics/minio/` | `services/minio/` |
| `analytics/spark/` | `services/spark/` |

The `streaming/` and `analytics/` directories no longer exist.

## Compose identity

The Compose project is named `scadaponics` through the top-level `name:` key in
`infrastructure/compose.yaml`. All containers use the `scadaponics-` prefix.

## Persisted data

The stack keeps its data in named volumes. The volumes were copied from the
old project-prefixed names so the existing data was preserved:

| Old volume | Current volume |
| --- | --- |
| `kafka_kafka-data` | `scadaponics_kafka-data` |
| `kafka_minio-data` | `scadaponics_minio-data` |
| `kafka_hive-metastore-db-data` | `scadaponics_hive-metastore-db-data` |

The old `kafka_*` volumes and images were left in place for rollback. They can
be removed once the new stack has been verified:

```powershell
docker volume rm kafka_kafka-data kafka_minio-data kafka_hive-metastore-db-data
```

## Verification

```powershell
docker compose -f infrastructure/compose.yaml config --quiet
docker compose -f infrastructure/compose.yaml ps
Invoke-WebRequest http://localhost:8000/health -UseBasicParsing
```

A healthy pipeline with the simulator running reports `"status":"ok"` and a
small `last_message_age_seconds` value.
