# Scadaponics

Scadaponics is a local hydroponics telemetry and SCADA stack. An ESP32 DWC
simulator publishes sensor and plant data over MQTT; a bridge forwards it to
Kafka; a processing service validates and normalises the events; the SCADA API
exposes the processed stream to a static web frontend; and a Spark Structured
Streaming job archives the Kafka topics to Iceberg tables in MinIO.

## Repository layout

```text
Scadaponics\
├── infrastructure\   Docker Compose definition, environment and Spark config
├── services\         one folder per Docker service
├── simulator\        ESP32 DWC hydroponics simulator (host process)
├── scada\            SCADA web frontend (HTML, CSS, JavaScript)
├── shared\           shared configuration and schemas
└── docs\             project documentation
```

`infrastructure/compose.yaml` drives the whole stack. Service-specific build
files (Dockerfiles) and application code live in their own `services/` folders.

## Services

The Compose project is named `scadaponics` and currently defines 12 services:

| Service | Container | Folder | Host access |
| --- | --- | --- | --- |
| `kafka` | `scadaponics-kafka` | `services/kafka/` | `localhost:9092` |
| `kafka-ui` | `scadaponics-kafka-ui` | `services/kafka-ui/` | <http://localhost:8080> |
| `mosquitto` | `scadaponics-mosquitto` | `services/mosquitto/` | `127.0.0.1:1883` |
| `mqtt-kafka` | `scadaponics-mqtt-kafka` | `services/mqtt-kafka/` | internal |
| `kafka-processing` | `scadaponics-kafka-processing` | `services/kafka-processing/` | internal |
| `scada-api` | `scadaponics-scada-api` | `services/scada-api/` | <http://localhost:8000> |
| `minio` | `scadaponics-minio` | `services/minio/` | <http://localhost:9000>, console <http://localhost:9001> |
| `hive-metastore-db` | `scadaponics-hive-metastore-db` | `services/hive-metastore-db/` | internal PostgreSQL |
| `hive-metastore` | `scadaponics-hive-metastore` | `services/hive-metastore/` | `localhost:9083` |
| `spark-master` | `scadaponics-spark-master` | `services/spark/` | <http://localhost:8081> |
| `spark-worker` | `scadaponics-spark-worker` | `services/spark/` | <http://localhost:8082> |
| `spark-streaming` | `scadaponics-spark-streaming` | `services/spark/streaming/` | internal |

`services/airflow/` and `services/dbt/` are empty placeholders and are not
Compose services.

## Prerequisites

- Docker Desktop with Compose v2 (the stack is currently developed with
  Compose 5.7.1)
- Python 3.11 or newer for the simulator (tested with 3.15.2)
- `paho-mqtt` 2.x (`python -m pip install -r simulator/requirements.txt`)

The Spark image is built locally from `apache/spark:3.5.7-java17` and downloads
its Iceberg and Kafka connector jars during the build. The first build needs
internet access and may take several minutes.

## Start the stack

Run commands from the workspace root:

```powershell
docker compose -f infrastructure/compose.yaml up -d
```

Check status and health:

```powershell
docker compose -f infrastructure/compose.yaml ps
```

Follow logs for one service:

```powershell
docker compose -f infrastructure/compose.yaml logs -f scada-api
docker compose -f infrastructure/compose.yaml logs -f spark-streaming
```

Stop the stack without deleting data:

```powershell
docker compose -f infrastructure/compose.yaml down
```

Rebuild the Python and Spark images after changing their Dockerfiles:

```powershell
docker compose -f infrastructure/compose.yaml up -d --build
```

## Run the simulator

The simulator is a host process, not a Compose service. It publishes to the
Mosquitto broker on `localhost:1883`, so start it after the stack (or after
installing a native Mosquitto broker):

```powershell
cd simulator
python -m pip install -r requirements.txt
python sim/esp32_sim.py --config config/lab_a.toml
```

Keep its terminal open while you want live telemetry. Run its offline checks at
any time:

```powershell
python sim/esp32_sim.py --self-test --config config/lab_a.toml
```

See `simulator/README.md` for MQTT topics, commands and configuration details.

## Open the frontend

The frontend is static. Serve the `scada/` folder and open the HTML page:

```powershell
python -m http.server 5173 --directory scada
```

Then open <http://localhost:5173/html/index.html>. The page talks to the SCADA
API at `http://localhost:8000` and `ws://localhost:8000/ws/telemetry`.

## Data flow

```text
ESP32 simulator (host)
   │  MQTT  scadaponics/lab_a/#
   ▼
Mosquitto ──► mqtt-kafka ──► Kafka  scadaponics.telemetry.raw
                                   │
                                   ▼
                        kafka-processing
                          │            │
                          ▼            ▼
       scadaponics.telemetry.processed  scadaponics.telemetry.dlq
                          │
                          ▼
                      scada-api ──► SCADA frontend

Kafka raw / processed / dlq
   └──► Spark Structured Streaming
          └──► Iceberg bronze tables in MinIO
                 scadaponics.bronze.telemetry_raw
                 scadaponics.bronze.telemetry_processed
                 scadaponics.bronze.telemetry_dlq
```

The live SCADA path uses Kafka plus the in-memory `scada-api` store. Spark,
MinIO and the Hive metastore form a separate analytics path that archives the
same Kafka topics for later querying; `scada-api` does not read Iceberg.

## Spark and Iceberg analytics

`spark-streaming` runs `services/spark/streaming/kafka_to_iceberg.py` against
the local Spark standalone cluster. It consumes all three telemetry topics and
writes them as Iceberg tables through the `scadaponics` catalog.

- Spark master UI: <http://localhost:8081>
- Spark worker UI: <http://localhost:8082>
- Warehouse: `s3a://scadaponics-lakehouse/warehouse` in MinIO
- Catalog metadata: Hive metastore on `localhost:9083` (PostgreSQL backend)
- Checkpoints: named volume `scadaponics_spark-checkpoints`

Inspect tables with Spark SQL:

```powershell
docker exec -it scadaponics-spark-master /opt/spark/bin/spark-sql `
  --master spark://spark-master:7077
```

```sql
SHOW TABLES IN scadaponics.bronze;
SELECT count(*) FROM scadaponics.bronze.telemetry_raw;
```

The streaming job writes in 10-second micro-batches and uses append mode.
Because it reads `raw` and `processed` independently, the same logical event
appears in both bronze tables by design.

## Configuration

- `infrastructure/.env` holds MinIO and Hive metastore database credentials.
  Copy `infrastructure/.env.example` when setting up a new environment. The
  required keys are `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `HMS_DB_USER`,
  `HMS_DB_PASSWORD` and `HMS_DB_NAME`.
- `infrastructure/spark-defaults.conf` defines the Iceberg catalog, Hive
  metastore URI, MinIO endpoint and warehouse location. It contains local
  development credentials and should not be committed with production secrets.
- Compose resolves service, build and bind-mount paths relative to
  `infrastructure/compose.yaml`, so start Compose from any directory as long as
  you pass `-f infrastructure/compose.yaml`.
- Named volumes (`kafka-data`, `minio-data`, `hive-metastore-db-data`,
  `spark-checkpoints`) persist Kafka logs, MinIO objects, Hive metadata and
  Spark streaming checkpoints.

## Useful endpoints

| Endpoint | Purpose |
| --- | --- |
| <http://localhost:8000/health> | SCADA API and Kafka consumer health |
| <http://localhost:8000/docs> | SCADA API OpenAPI UI |
| <http://localhost:8080> | Kafka UI |
| <http://localhost:8081> | Spark master UI |
| <http://localhost:8082> | Spark worker UI |
| <http://localhost:9000> | MinIO S3 API |
| <http://localhost:9001> | MinIO console |
| `localhost:9083` | Hive metastore thrift endpoint |
| `localhost:1883` | Mosquitto MQTT broker |

## Notes and limitations

- This is a local development stack: no authentication, TLS, rate limiting or
  authorization is configured on any service.
- `scada-api` keeps telemetry in memory only and starts at the latest Kafka
  offset, so history resets when it restarts.
- The simulator must be started manually and is not supervised.
- The frontend hardcodes `localhost:8000` and `ws://localhost:8000`.
- The actuator toggles in the frontend are visual-only; publish MQTT commands
  directly to control the simulator.
- `kafka` and `kafka-ui` are configured with `restart: "no"` and will not
  restart automatically after a Docker or host restart.
- See `project_structure.txt` for a detailed current-state handover and
  `docs/migration.md` for the workspace migration history.
