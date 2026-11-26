# ESP32 DWC Kangkung Simulator

A small, single-file Python simulation of an ESP32-controlled deep water culture
(DWC) system with six kangkung plants, a shared 5 L reservoir, sensors, manual
dosing pumps and a grow light. It publishes JSON telemetry over MQTT and accepts
manual actuator commands.

This is an **illustrative model**, not validated kangkung physiology or a
production IoT system. It deliberately uses simple approximations.

## Workspace layout

This simulator lives inside the larger `Scadaponics` workspace:

```text
Scadaponics\
├── infrastructure\   Docker Compose file and environment for all services
├── services\         one folder per Docker service
├── simulator\        this simulator
├── scada\            SCADA web frontend
├── shared\           shared configuration and schemas
└── docs\             project documentation
```

All commands in this README assume the current working directory is the
`simulator` folder, regardless of where the parent `Scadaponics` folder is
located.

## Simulator project layout

```text
sim/esp32_sim.py       all simulator, sensor, actuator and MQTT logic
config/lab_a.toml      lab configuration
mqtt/mosquitto.conf    local unauthenticated Mosquitto broker config
requirements.txt
README.md
```

## Prerequisites

- Windows 10 or 11.
- Python 3.11 or newer (`tomllib` is in the standard library).
- `paho-mqtt` 2.x.
- Eclipse Mosquitto 2.x for Windows, which includes the broker and the
  `mosquitto_pub` / `mosquitto_sub` client tools.

No Docker installation is required for the simulator itself. If the workspace
Docker stack is running, its Mosquitto container already listens on
`localhost:1883`, so you can skip the native Mosquitto installation below.

## Install Python dependencies

From the `simulator` project root:

```powershell
python -m pip install -r requirements.txt
```

## Install and start Mosquitto

Install the native Windows package with winget:

```powershell
winget install --id EclipseFoundation.Mosquitto -e --accept-source-agreements --accept-package-agreements
```

To use the containerised broker instead, start it from the workspace root with
`docker compose -f infrastructure/compose.yaml up -d mosquitto`. It is bound to
`127.0.0.1:1883`, and the client tools are not needed for the simulator itself.

If winget is unavailable, use the Windows installer from
<https://mosquitto.org/download/>. Open a new PowerShell window after installing
so that the updated `PATH` is available. Verify the tools:

```powershell
mosquitto -h
mosquitto_sub --help
```

If `mosquitto` is not on `PATH`, it is normally installed under
`C:\Program Files\Mosquitto\`. Add that directory to `PATH`, or call the
executables with their full paths, for example:

```powershell
& "C:\Program Files\Mosquitto\mosquitto_pub.exe" -h localhost -t test -m hello
```

The commands below assume the Mosquitto tools are on `PATH`.

### Check for an existing Mosquitto service

Some installers register Mosquitto as a Windows service. If that service is
running, the broker is already listening on `localhost:1883`, and the simulator
can use it directly. Check with:

```powershell
Get-Service mosquitto
```

To run the broker with this project's explicit configuration instead, stop the
service first. Use an Administrator PowerShell if necessary:

```powershell
Stop-Service mosquitto
Set-Service mosquitto -StartupType Manual
```

### Run the broker with this project's configuration

From the `simulator` project root:

```powershell
mosquitto -c "mqtt\mosquitto.conf" -v
```

If the command is not on `PATH`, use the full executable path:

```powershell
& "C:\Program Files\Mosquitto\mosquitto.exe" -c "mqtt\mosquitto.conf" -v
```

Keep this terminal open while using the simulator. Expected output includes:

```text
mosquitto version 2.1.4 starting
Opening ipv4 listen socket on port 1883.
mosquitto version 2.1.4 running
```

Stop the broker with `Ctrl+C`.

The broker listens on `localhost:1883`. The supplied `mosquitto.conf` allows
anonymous connections with no TLS. **This is for local development only.** Do
not expose this broker to an untrusted network. For loopback-only access, change
the listener line in `mqtt/mosquitto.conf` from `listener 1883 0.0.0.0` to
`listener 1883 127.0.0.1`.

## Start the simulator

In a second PowerShell window, from the `simulator` project root:

```powershell
python sim/esp32_sim.py --config config/lab_a.toml
```

In this workspace, the project root is:

```text
C:\Users\LENOVO X1 CARBON\Documents\Scadaponics\simulator
```

The simulator uses relative paths for its configuration files, so moving the
whole `simulator` folder does not require code changes.

The simulator starts even when the broker is unavailable. Paho MQTT retries the
connection in the background, and the simulation continues. Telemetry is skipped
while disconnected; commands received after reconnection are handled normally.

Default simulation speed is 20x: one real second is 20 simulated seconds, so a
simulated day takes about 72 real minutes. Change `simulation.speed` in the TOML
file to slow it down or speed it up.

### Inspect the MQTT stream

In a third PowerShell window:

```powershell
mosquitto_sub -h localhost -t "scadaponics/lab_a/#" -v
```

This shows sensor, plant, reservoir, actuator, device and command
acknowledgement messages as they are published.

## MQTT topics

Topic prefix: `scadaponics/lab_a/`

Published by the simulator:

| Topic | Contents |
| --- | --- |
| `telemetry/sensors` | DHT11 air temperature/humidity, relative light, pH, TDS, DS18B20 water temperature, low-water switch |
| `telemetry/plants` | Six plant records: age, height, leaf count, biomass, health |
| `telemetry/reservoir` | Volume, pH, internal EC, derived TDS, water temperature, estimated DO, nutrient availability |
| `status/actuators` | Grow light, aeration, dosing pump activity and remaining time |
| `status/device` | Uptime, simulated time, speed, MQTT connection state, low-water state |
| `commands/ack` | Acknowledgement or rejection for every received command |

Subscribed command topics:

- `commands/light`
- `commands/nutrient_a`
- `commands/nutrient_b`
- `commands/ph_up`
- `commands/ph_down`

Every telemetry/status message includes `device_id`, an ISO-8601 UTC
`timestamp`, a monotonically increasing `sequence` number and
`schema_version`. A sensor message looks like:

```json
{
  "device_id": "esp32-lab-a",
  "timestamp": "2026-11-22T10:00:00Z",
  "sequence": 12,
  "schema_version": 1,
  "sensors": {
    "air_temperature_c": 26.1,
    "relative_humidity_pct": 64.2,
    "relative_light_pct": 84.3,
    "ph": 6.29,
    "tds_ppm": 603.1,
    "water_temperature_c": 26.4,
    "low_water": false
  },
  "tds_conversion_factor": 500.0
}
```

A plant message contains a `plants` array with six objects, for example:

```json
{
  "device_id": "esp32-lab-a",
  "timestamp": "2026-11-22T10:00:10Z",
  "sequence": 13,
  "schema_version": 1,
  "plant_count": 6,
  "plants": [
    {
      "plant_id": "kangkung_1",
      "age_days": 7.01,
      "height_cm": 12.42,
      "leaf_count": 6,
      "biomass_g": 8.31,
      "health_pct": 90.2
    }
  ]
}
```

The reservoir message nests an object under `reservoir` with `volume_l`,
`ph`, `ec_ms_cm`, `tds_ppm_derived`, `water_temperature_c`,
`dissolved_oxygen_mg_l`, `nutrient_availability_pct`, `low_water` and
`low_water_threshold_l`.

### Commands

Light:

```powershell
'{"action":"on"}' | mosquitto_pub -h localhost -t scadaponics/lab_a/commands/light -s
'{"action":"off"}' | mosquitto_pub -h localhost -t scadaponics/lab_a/commands/light -s
```

Dosing, for example nutrient A:

```powershell
'{"action":"activate","duration_seconds":5}' | mosquitto_pub -h localhost -t scadaponics/lab_a/commands/nutrient_a -s
```

The stdin (`-s`) form avoids Windows PowerShell 5.1 stripping the double quotes
from inline JSON. If you use `-m` instead, test your shell's quoting first.

The same payload works on `commands/nutrient_b`, `commands/ph_up` and
`commands/ph_down`.

`duration_seconds` is a number of **simulated seconds** and must be greater than
zero and no more than `actuators.max_dose_duration_s` (300 s by default). Each
pump runs at its configured flow rate (60 ml/min by default), so a 5 s dose
delivers 5 ml. At the default 20x speed a 5 s dose completes in about 0.25 real
seconds.

pH UP and pH DOWN cannot run at the same time. A command that would start the
opposite pump while the first is still active is rejected. Starting a pump that
is already active is also rejected.

A successful acknowledgement on `commands/ack`:

```json
{
  "device_id": "esp32-lab-a",
  "timestamp": "2026-11-22T10:01:00Z",
  "sequence": 24,
  "schema_version": 1,
  "command_topic": "scadaponics/lab_a/commands/nutrient_a",
  "accepted": true,
  "reason": "ok",
  "actuator": "nutrient_a",
  "duration_seconds": 5.0
}
```

A rejection has `"accepted": false` and a human-readable `reason`, for example
`"duration_seconds must be > 0"` or `"invalid JSON payload"`.

Subscribe to everything:

```powershell
mosquitto_sub -h localhost -t "scadaponics/lab_a/#" -v
```

## Configuration

`config/lab_a.toml` contains:

- Device ID and MQTT host/port/topic prefix.
- Simulation speed, timestep, random seed and telemetry intervals in real
  seconds.
- Ambient temperature/humidity, lamp heat, and air/water thermal time constants.
- Initial reservoir volume (5 L in this lab config), pH, EC, water temperature,
  DO, nutrient availability and low-water threshold.
- Six plants, initial sizes, growth rates, temperature/pH optima and water
  uptake.
- Sensor noise, calibration offsets, light levels and the TDS conversion factor
  (500 by default; set 700 if desired).
- Pump flow rates, maximum dose duration, initial light state and aeration.
- Approximate dosing effects per millilitre.

Internal EC is tracked in mS/cm. Measured TDS is derived as
`TDS ppm = EC mS/cm × tds_conversion_factor`, with noise and offset added. The
reservoir telemetry reports both internal EC and derived TDS so they are not
confused.

Assumptions made where the brief was open:

- The physical description says 3 L while the configuration requirements say
  5 L. The supplied `lab_a.toml` uses **5 L**.
- Dosing command durations are simulated seconds, not wall-clock seconds.
- Ambient conditions are constant; there is no automatic day/night cycle.
- Aeration is permanently ON in this version and has no command topic.
- Light and all dosing are manual; there is no automatic control loop.
- Dosing effects are lumped approximations and do not model individual ions.

## Self-test

Run the offline checks without starting the broker:

```powershell
python sim/esp32_sim.py --self-test
```

The self-test verifies plant growth, individual variation, water uptake,
nutrient dosing effects, opposite pH UP/DOWN effects, pH conflict rejection,
low-water threshold behaviour, aeration/DO response, light effects, sensor
outputs, TDS derivation and invalid-command rejection. It prints `PASS`/`FAIL`
for each check and exits non-zero on failure.

## Modelling limitations

- Growth, water use, nutrient use and health are simple illustrative formulas.
  They are not calibrated against real kangkung and must not be used for
  agronomic decisions.
- pH, EC, TDS and dissolved oxygen are lumped approximations. No carbonate
  chemistry, ion balance, precipitation or sensor cross-sensitivity is modelled.
- DHT11 readings are simulated as noisy ambient/lamp-affected values, not as a
  detailed sensor model.
- The photoresistor reports relative light percent only, never PPFD.
- The XKC-Y25 is modelled as a binary switch at a configured volume threshold;
  there is no continuous level measurement.
- Reservoir temperature and DO respond with first-order time constants. Real
  mixing, stratification and biofilm effects are ignored.
- No evaporation, leaks, clogged pumps, pump priming, or nutrient precipitation.
- MQTT uses QoS 0 for telemetry and QoS 1 for command subscriptions. Messages
  published while disconnected are dropped; there is no offline queue.
- The local Mosquitto configuration has no authentication or encryption.
