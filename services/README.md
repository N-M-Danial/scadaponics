# Services

Each folder here corresponds to a Docker service defined in
`../infrastructure/compose.yaml`, except where noted.

| Folder | Compose service | Purpose |
| --- | --- | --- |
| `kafka/` | `kafka` | KRaft Kafka broker, runtime config and local CLI tools |
| `kafka-ui/` | `kafka-ui` | Kafka web UI |
| `mosquitto/` | `mosquitto` | MQTT broker configuration, data and logs |
| `mqtt-kafka/` | `mqtt-kafka` | MQTT to Kafka bridge |
| `kafka-processing/` | `kafka-processing` | Validates raw telemetry and writes processed and DLQ topics |
| `scada-api/` | `scada-api` | FastAPI service exposing telemetry over HTTP and WebSocket |
| `minio/` | `minio` | S3-compatible object storage (data in a named volume) |
| `hive-metastore/` | `hive-metastore` | Hive metastore service and PostgreSQL JDBC driver |
| `hive-metastore-db/` | `hive-metastore-db` | PostgreSQL backing store for the metastore |

Optional analytics folders that are not part of the running Compose stack:

| Folder | Purpose |
| --- | --- |
| `airflow/` | Placeholder for Airflow orchestration assets |
| `dbt/` | Placeholder for dbt transformation assets |
| `spark/` | Spark dependency checks and future jobs |
