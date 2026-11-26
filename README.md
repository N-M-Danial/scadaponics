# Scadaponics

Scadaponics is a local hydroponics telemetry and SCADA stack. An ESP32 DWC
simulator publishes sensor and plant data over MQTT; a bridge forwards it to
Kafka; a processing service validates and normalises the events; and the SCADA
API exposes the processed stream to the web frontend.

## Repository layout

```text
Scadaponics\
├── infrastructure\   Docker Compose definition and environment file
├── services\         one folder per Docker service
├── simulator\        ESP32 DWC hydroponics simulator
├── scada\            SCADA web frontend (HTML, CSS, JavaScript)
├── shared\           shared configuration and schemas
└── docs\             project documentation
```

Docker is driven entirely from `infrastructure/`; no Docker files live inside
the service or simulator folders.

## Services

`infrastructure/compose.yaml` defines the `scadaponics` Compose project:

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

`services/airflow/`, `services/dbt/` and `services/spark/` hold optional
analytics tooling that is not currently part of the running Compose stack.

## Prerequisites

- Docker Desktop with Compose v2
- Python 3.11 or newer for the simulator
- `paho-mqtt` 2.x (`python -m pip install -r simulator/requirements.txt`)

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
```

Stop the stack without deleting data:

```powershell
docker compose -f infrastructure/compose.yaml down
```

## Run the simulator

The simulator publishes to the Mosquitto broker on `localhost:1883`, so start
it after the stack (or after installing a native Mosquitto broker):

```powershell
cd simulator
python -m pip install -r requirements.txt
python sim/esp32_sim.py --config config/lab_a.toml
```

Run its offline checks at any time:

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

## Configuration

- `infrastructure/.env` holds MinIO and Hive metastore database credentials.
  Copy `infrastructure/.env.example` when setting up a new environment.
- Compose resolves service, build and bind-mount paths relative to
  `infrastructure/compose.yaml`, so start Compose from any directory as long as
  you pass `-f infrastructure/compose.yaml`.
- Named volumes (`kafka-data`, `minio-data`, `hive-metastore-db-data`) persist
  Kafka logs, MinIO objects and Hive metastore metadata.

## Data flow

```text
ESP32 simulator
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
```
