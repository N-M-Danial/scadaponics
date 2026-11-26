#!/usr/bin/env python3
"""Small ESP32 DWC hydroponics simulator for six kangkung plants.

The model is deliberately simple and illustrative, not validated plant
physiology.  All simulator logic lives in this one file.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
import tomllib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

try:
    import paho.mqtt.client as mqtt
except ImportError:  # The self-test can still run without paho-mqtt.
    mqtt = None


COMMAND_SUFFIXES = (
    "commands/light",
    "commands/nutrient_a",
    "commands/nutrient_b",
    "commands/ph_up",
    "commands/ph_down",
)
DOSE_PUMPS = ("nutrient_a", "nutrient_b", "ph_up", "ph_down")


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def approach(current: float, target: float, dt: float, tau: float) -> float:
    """First-order approach to a target with a time constant in seconds."""
    if tau <= 0:
        return target
    return current + (target - current) * (1.0 - math.exp(-dt / tau))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def load_config(path: str | Path) -> dict:
    with open(path, "rb") as handle:
        return tomllib.load(handle)


@dataclass
class Plant:
    plant_id: str
    age_days: float
    height_cm: float
    leaves: float
    biomass_g: float
    health: float
    variation: float


@dataclass
class Reservoir:
    volume_l: float
    ph: float
    ec_ms_cm: float
    water_temp_c: float
    dissolved_oxygen_mg_l: float
    nutrient_availability_pct: float


class Simulator:
    """Physical state plus sensor and actuator simulation."""

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.device_id = str(cfg["device"]["device_id"])
        self.schema_version = int(cfg["device"]["schema_version"])

        sim_cfg = cfg["simulation"]
        self.speed = float(sim_cfg["speed"])
        self.step_seconds = float(sim_cfg["step_seconds"])
        if self.speed <= 0 or self.step_seconds <= 0:
            raise ValueError("simulation.speed and simulation.step_seconds must be > 0")
        self.rng = random.Random(int(sim_cfg["seed"]))
        self.sim_time_s = 0.0
        self.real_start = time.monotonic()

        env = cfg["environment"]
        self.ambient_temperature_c = float(env["ambient_temperature_c"])
        self.ambient_humidity_pct = float(env["ambient_humidity_pct"])
        self.lamp_air_heat_c = float(env["lamp_air_heat_c"])
        self.lamp_humidity_drop_pct = float(env["lamp_humidity_drop_pct"])
        self.air_temperature_tau_s = float(env["air_temperature_tau_s"])
        self.water_temperature_tau_s = float(env["water_temperature_tau_s"])

        # Air state starts at ambient; the lamp is off initially.
        self.air_temp_c = self.ambient_temperature_c
        self.humidity_pct = self.ambient_humidity_pct

        res = cfg["reservoir"]
        self.reservoir = Reservoir(
            volume_l=float(res["initial_volume_l"]),
            ph=float(res["initial_ph"]),
            ec_ms_cm=float(res["initial_ec_ms_cm"]),
            water_temp_c=float(res["initial_water_temperature_c"]),
            dissolved_oxygen_mg_l=float(res["initial_dissolved_oxygen_mg_l"]),
            nutrient_availability_pct=float(res["initial_nutrient_availability_pct"]),
        )
        self.low_water_threshold_l = float(res["low_water_threshold_l"])
        self.min_ph = float(res["min_ph"])
        self.max_ph = float(res["max_ph"])
        self.min_ec = float(res["min_ec_ms_cm"])
        self.max_ec = float(res["max_ec_ms_cm"])
        self.do_aeration_tau_s = float(res["do_aeration_tau_s"])
        self.do_no_aeration_tau_s = float(res["do_no_aeration_tau_s"])
        self.do_off_target_mg_l = float(res["do_off_target_mg_l"])

        plant_cfg = cfg["plants"]
        self.plant_cfg = plant_cfg
        self.plants = self._make_plants(plant_cfg)

        sensors = cfg["sensors"]
        self.tds_factor = float(sensors["tds_conversion_factor"])
        self.sensor_cfg = sensors

        actuators = cfg["actuators"]
        self.light_on = bool(actuators.get("light_on", False))
        self.aeration_on = bool(actuators.get("aeration_on", True))
        self.max_dose_duration_s = float(actuators["max_dose_duration_s"])
        self.flows = {
            "nutrient_a": float(actuators["nutrient_a_flow_ml_min"]),
            "nutrient_b": float(actuators["nutrient_b_flow_ml_min"]),
            "ph_up": float(actuators["ph_up_flow_ml_min"]),
            "ph_down": float(actuators["ph_down_flow_ml_min"]),
        }
        self.pump_remaining_s = {name: 0.0 for name in DOSE_PUMPS}

        dosing = cfg["dosing"]
        self.dosing = {
            "nutrient_a_ec_per_ml": float(dosing["nutrient_a_ec_per_ml"]),
            "nutrient_b_ec_per_ml": float(dosing["nutrient_b_ec_per_ml"]),
            "nutrient_a_availability_per_ml": float(dosing["nutrient_a_availability_per_ml"]),
            "nutrient_b_availability_per_ml": float(dosing["nutrient_b_availability_per_ml"]),
            "ph_up_per_ml": float(dosing["ph_up_per_ml"]),
            "ph_down_per_ml": float(dosing["ph_down_per_ml"]),
        }

    def _make_plants(self, plant_cfg: dict) -> list[Plant]:
        count = int(plant_cfg["count"])
        if count != 6:
            print(f"Warning: configuration has {count} plants; the lab model expects six.")
        variation = float(plant_cfg["individual_variation"])
        plants: list[Plant] = []
        for index in range(count):
            factor = 1.0 + self.rng.uniform(-variation, variation)
            plants.append(
                Plant(
                    plant_id=f"kangkung_{index + 1}",
                    age_days=float(plant_cfg["initial_age_days"]),
                    height_cm=float(plant_cfg["initial_height_cm"]) * (0.96 + 0.08 * self.rng.random()),
                    leaves=float(plant_cfg["initial_leaves"]) * (0.95 + 0.10 * self.rng.random()),
                    biomass_g=float(plant_cfg["initial_biomass_g"]) * (0.95 + 0.10 * self.rng.random()),
                    health=float(plant_cfg["initial_health"]),
                    variation=factor,
                )
            )
        return plants

    # ------------------------------------------------------------------
    # Simulation
    # ------------------------------------------------------------------
    def advance(self, seconds: float) -> None:
        """Advance the simulation by a number of simulated seconds."""
        if seconds <= 0:
            return
        remaining = seconds
        while remaining > 1e-9:
            dt = min(self.step_seconds, remaining)
            self._step(dt)
            remaining -= dt

    def _step(self, dt: float) -> None:
        day_fraction = dt / 86400.0

        # Run dosing pumps and apply their effects incrementally.
        for name in DOSE_PUMPS:
            remaining = self.pump_remaining_s[name]
            if remaining <= 0:
                continue
            run_s = min(dt, remaining)
            delivered_ml = self.flows[name] * run_s / 60.0
            self._apply_dose(name, delivered_ml)
            self.pump_remaining_s[name] = max(0.0, remaining - run_s)

        # Environment.
        air_target = self.ambient_temperature_c + (self.lamp_air_heat_c if self.light_on else 0.0)
        self.air_temp_c = approach(self.air_temp_c, air_target, dt, self.air_temperature_tau_s)
        self.air_temp_c = clamp(self.air_temp_c, -20.0, 60.0)
        humidity_target = self.ambient_humidity_pct - (
            self.lamp_humidity_drop_pct if self.light_on else 0.0
        )
        self.humidity_pct = approach(
            self.humidity_pct, clamp(humidity_target, 20.0, 95.0), dt, self.air_temperature_tau_s
        )
        self.humidity_pct = clamp(self.humidity_pct, 0.0, 100.0)
        water_target = self.ambient_temperature_c + (
            self.lamp_air_heat_c * 0.75 if self.light_on else 0.0
        )
        self.reservoir.water_temp_c = approach(
            self.reservoir.water_temp_c, water_target, dt, self.water_temperature_tau_s
        )
        self.reservoir.water_temp_c = clamp(self.reservoir.water_temp_c, 0.0, 45.0)

        # Plants.
        pcfg = self.plant_cfg
        light_factor = 1.0 if self.light_on else float(pcfg["dark_growth_factor"])
        temp_factor = clamp(
            math.exp(
                -(
                    (self.reservoir.water_temp_c - float(pcfg["temperature_optimum_c"]))
                    / float(pcfg["temperature_tolerance_c"])
                )
                ** 2
            ),
            0.05,
            1.0,
        )
        nutrient_factor = 0.2 + 0.8 * clamp(
            self.reservoir.nutrient_availability_pct / 100.0, 0.0, 1.0
        )
        ph_factor = max(
            0.05,
            math.exp(
                -(
                    (self.reservoir.ph - float(pcfg["ph_optimum"]))
                    / float(pcfg["ph_tolerance"])
                )
                ** 2
            ),
        )

        water_used_l = 0.0
        ec_used = 0.0
        availability_used = 0.0
        ph_drift = 0.0
        max_biomass = float(pcfg["max_biomass_g"])

        for plant in self.plants:
            maturity = clamp(plant.biomass_g / max_biomass, 0.0, 1.0)
            size_factor = 0.35 + 0.65 * maturity
            age_factor = min(1.0, 0.25 + plant.age_days / 3.0)
            density_factor = max(0.10, 1.0 - maturity)
            health_factor = max(0.10, plant.health / 100.0)
            growth = (
                light_factor
                * temp_factor
                * nutrient_factor
                * ph_factor
                * age_factor
                * density_factor
                * health_factor
                * plant.variation
            )

            plant.height_cm = min(
                float(pcfg["max_height_cm"]),
                plant.height_cm + float(pcfg["height_growth_cm_per_day"]) * growth * day_fraction,
            )
            plant.leaves = min(
                float(pcfg["max_leaves"]),
                plant.leaves + float(pcfg["leaf_growth_per_day"]) * growth * day_fraction,
            )
            plant.biomass_g = min(
                max_biomass,
                plant.biomass_g + float(pcfg["biomass_growth_g_per_day"]) * growth * day_fraction,
            )

            stress = (light_factor + temp_factor + nutrient_factor + ph_factor) / 4.0
            target_health = 100.0 * stress
            plant.health = clamp(
                approach(plant.health, target_health, dt, float(pcfg["health_tau_s"])),
                0.0,
                100.0,
            )

            water_used_l += (
                float(pcfg["water_uptake_l_per_plant_day"])
                * size_factor
                * (0.7 + 0.3 * light_factor)
                * day_fraction
            )
            ec_used += (
                float(pcfg["nutrient_ec_uptake_per_plant_day"])
                * size_factor
                * day_fraction
            )
            availability_used += (
                float(pcfg["nutrient_availability_uptake_pct_per_plant_day"])
                * size_factor
                * day_fraction
            )
            ph_drift += float(pcfg["ph_drift_per_plant_day"]) * size_factor * day_fraction
            plant.age_days += day_fraction

        self.reservoir.volume_l = max(0.0, self.reservoir.volume_l - water_used_l)
        self.reservoir.ec_ms_cm = clamp(
            self.reservoir.ec_ms_cm - ec_used, self.min_ec, self.max_ec
        )
        self.reservoir.nutrient_availability_pct = clamp(
            self.reservoir.nutrient_availability_pct - availability_used, 0.0, 100.0
        )
        self.reservoir.ph = clamp(self.reservoir.ph + ph_drift, self.min_ph, self.max_ph)

        # Estimated dissolved oxygen. Aeration is the only actuator and is ON.
        temperature = self.reservoir.water_temp_c
        saturation = clamp(14.6 - 0.4 * temperature + 0.006 * temperature * temperature, 4.0, 14.0)
        do_target = saturation if self.aeration_on else self.do_off_target_mg_l
        do_tau = self.do_aeration_tau_s if self.aeration_on else self.do_no_aeration_tau_s
        self.reservoir.dissolved_oxygen_mg_l = approach(
            self.reservoir.dissolved_oxygen_mg_l, do_target, dt, do_tau
        )
        # Small plant respiration term.
        self.reservoir.dissolved_oxygen_mg_l = max(
            0.0, self.reservoir.dissolved_oxygen_mg_l - 0.001 * len(self.plants) * dt / 3600.0
        )

        self.sim_time_s += dt

    def _apply_dose(self, pump: str, delivered_ml: float) -> None:
        if delivered_ml <= 0:
            return
        # Dosing adds a small volume as well as dissolved material.
        self.reservoir.volume_l += delivered_ml / 1000.0
        if pump == "nutrient_a":
            self.reservoir.ec_ms_cm += delivered_ml * self.dosing["nutrient_a_ec_per_ml"]
            self.reservoir.nutrient_availability_pct += (
                delivered_ml * self.dosing["nutrient_a_availability_per_ml"]
            )
        elif pump == "nutrient_b":
            self.reservoir.ec_ms_cm += delivered_ml * self.dosing["nutrient_b_ec_per_ml"]
            self.reservoir.nutrient_availability_pct += (
                delivered_ml * self.dosing["nutrient_b_availability_per_ml"]
            )
        elif pump == "ph_up":
            self.reservoir.ph += delivered_ml * self.dosing["ph_up_per_ml"]
        elif pump == "ph_down":
            self.reservoir.ph -= delivered_ml * self.dosing["ph_down_per_ml"]

        self.reservoir.ec_ms_cm = clamp(self.reservoir.ec_ms_cm, self.min_ec, self.max_ec)
        self.reservoir.ph = clamp(self.reservoir.ph, self.min_ph, self.max_ph)
        self.reservoir.nutrient_availability_pct = clamp(
            self.reservoir.nutrient_availability_pct, 0.0, 100.0
        )

    # ------------------------------------------------------------------
    # Sensors and actuators
    # ------------------------------------------------------------------
    def low_water(self) -> bool:
        return self.reservoir.volume_l < self.low_water_threshold_l

    def read_sensors(self) -> dict:
        s = self.sensor_cfg
        rng = self.rng
        light_base = float(s["light_on_pct"]) if self.light_on else float(s["light_off_pct"])
        readings = {
            "air_temperature_c": self.air_temp_c
            + float(s["air_temperature_offset_c"])
            + rng.gauss(0.0, float(s["air_temperature_noise_c"])),
            "relative_humidity_pct": self.humidity_pct
            + float(s["humidity_offset_pct"])
            + rng.gauss(0.0, float(s["humidity_noise_pct"])),
            "relative_light_pct": light_base
            + float(s["light_offset_pct"])
            + rng.gauss(0.0, float(s["light_noise_pct"])),
            "ph": self.reservoir.ph
            + float(s["ph_offset"])
            + rng.gauss(0.0, float(s["ph_noise"])),
            # TDS is a sensor-derived quantity: internal EC x conversion factor.
            "tds_ppm": self.reservoir.ec_ms_cm * self.tds_factor
            + float(s["tds_offset_ppm"])
            + rng.gauss(0.0, float(s["tds_noise_ppm"])),
            "water_temperature_c": self.reservoir.water_temp_c
            + float(s["water_temperature_offset_c"])
            + rng.gauss(0.0, float(s["water_temperature_noise_c"])),
            "low_water": self.low_water(),
        }
        readings["relative_humidity_pct"] = clamp(readings["relative_humidity_pct"], 0.0, 100.0)
        readings["relative_light_pct"] = clamp(readings["relative_light_pct"], 0.0, 100.0)
        readings["ph"] = clamp(readings["ph"], 0.0, 14.0)
        readings["tds_ppm"] = max(0.0, readings["tds_ppm"])
        return {key: round(value, 3) if isinstance(value, float) else value for key, value in readings.items()}

    def set_light(self, on: bool) -> None:
        self.light_on = bool(on)

    def handle_command(self, suffix: str, payload: bytes | str) -> dict:
        """Validate and apply a command. Returns an acknowledgement dictionary."""
        suffix = suffix.strip("/")
        try:
            text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
            command = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return {"accepted": False, "reason": "invalid JSON payload", "actuator": suffix}
        if not isinstance(command, dict):
            return {"accepted": False, "reason": "payload must be a JSON object", "actuator": suffix}

        action = command.get("action")
        if suffix == "light":
            if action not in ("on", "off"):
                return {
                    "accepted": False,
                    "reason": "light action must be 'on' or 'off'",
                    "actuator": "grow_light",
                }
            self.set_light(action == "on")
            return {
                "accepted": True,
                "reason": "ok",
                "actuator": "grow_light",
                "state": action,
            }

        if suffix not in DOSE_PUMPS:
            return {"accepted": False, "reason": f"unknown command topic '{suffix}'", "actuator": suffix}

        if action != "activate":
            return {
                "accepted": False,
                "reason": "dosing action must be 'activate'",
                "actuator": suffix,
            }
        duration = command.get("duration_seconds")
        if (
            isinstance(duration, bool)
            or not isinstance(duration, (int, float))
            or not math.isfinite(float(duration))
        ):
            return {
                "accepted": False,
                "reason": "duration_seconds must be a finite number",
                "actuator": suffix,
            }
        duration = float(duration)
        if duration <= 0:
            return {"accepted": False, "reason": "duration_seconds must be > 0", "actuator": suffix}
        if duration > self.max_dose_duration_s:
            return {
                "accepted": False,
                "reason": f"duration_seconds must be <= {self.max_dose_duration_s:g}",
                "actuator": suffix,
            }
        if self.pump_remaining_s[suffix] > 1e-9:
            return {"accepted": False, "reason": "pump is already active", "actuator": suffix}

        if suffix in ("ph_up", "ph_down"):
            opposite = "ph_down" if suffix == "ph_up" else "ph_up"
            if self.pump_remaining_s[opposite] > 1e-9:
                return {
                    "accepted": False,
                    "reason": f"{opposite} is active; pH UP and pH DOWN cannot run together",
                    "actuator": suffix,
                }

        self.pump_remaining_s[suffix] = duration
        return {
            "accepted": True,
            "reason": "ok",
            "actuator": suffix,
            "duration_seconds": duration,
        }

    def plant_snapshot(self) -> list[dict]:
        return [
            {
                "plant_id": plant.plant_id,
                "age_days": round(plant.age_days, 2),
                "height_cm": round(plant.height_cm, 2),
                "leaf_count": int(round(plant.leaves)),
                "biomass_g": round(plant.biomass_g, 2),
                "health_pct": round(plant.health, 1),
            }
            for plant in self.plants
        ]

    def reservoir_snapshot(self) -> dict:
        return {
            "volume_l": round(self.reservoir.volume_l, 3),
            "ph": round(self.reservoir.ph, 3),
            "ec_ms_cm": round(self.reservoir.ec_ms_cm, 3),
            "tds_ppm_derived": round(self.reservoir.ec_ms_cm * self.tds_factor, 1),
            "water_temperature_c": round(self.reservoir.water_temp_c, 2),
            "dissolved_oxygen_mg_l": round(self.reservoir.dissolved_oxygen_mg_l, 2),
            "nutrient_availability_pct": round(self.reservoir.nutrient_availability_pct, 1),
            "low_water": self.low_water(),
            "low_water_threshold_l": self.low_water_threshold_l,
        }

    def actuator_snapshot(self) -> dict:
        pumps = {}
        for name in DOSE_PUMPS:
            remaining = self.pump_remaining_s[name]
            pumps[name] = {
                "active": remaining > 1e-9,
                "remaining_seconds": round(remaining, 2),
                "flow_ml_min": self.flows[name],
            }
        return {
            "grow_light": "on" if self.light_on else "off",
            "aeration": "on" if self.aeration_on else "off",
            "pumps": pumps,
        }

    def device_snapshot(self, mqtt_connected: bool) -> dict:
        return {
            "device_id": self.device_id,
            "mqtt_connected": mqtt_connected,
            "uptime_seconds": round(time.monotonic() - self.real_start, 1),
            "simulated_time_hours": round(self.sim_time_s / 3600.0, 2),
            "simulation_speed": self.speed,
            "low_water": self.low_water(),
            "aeration": "on" if self.aeration_on else "off",
        }


class MQTTBridge:
    """Paho MQTT client, telemetry publishing and command acknowledgements."""

    def __init__(self, cfg: dict, sim: Simulator):
        self.sim = sim
        self.cfg = cfg
        mqtt_cfg = cfg["mqtt"]
        self.host = str(mqtt_cfg["host"])
        self.port = int(mqtt_cfg["port"])
        self.keepalive = int(mqtt_cfg["keepalive_seconds"])
        self.client_id = str(mqtt_cfg["client_id"])
        self.prefix = str(mqtt_cfg["topic_prefix"])
        if not self.prefix.endswith("/"):
            self.prefix += "/"
        self.seq = 0
        self.connected = False
        self.client = None

    def envelope(self) -> dict:
        self.seq += 1
        return {
            "device_id": self.sim.device_id,
            "timestamp": utc_now(),
            "sequence": self.seq,
            "schema_version": self.sim.schema_version,
        }

    def start(self) -> None:
        if mqtt is None:
            print("paho-mqtt is not installed. MQTT is disabled; simulation continues.")
            return
        try:
            self.client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION2, client_id=self.client_id
            )
            self.client.on_connect = self._on_connect
            self.client.on_disconnect = self._on_disconnect
            self.client.on_message = self._on_message
            self.client.reconnect_delay_set(min_delay=1, max_delay=30)
            self.client.connect_async(self.host, self.port, self.keepalive)
            self.client.loop_start()
            print(f"MQTT: connecting to {self.host}:{self.port} as {self.client_id}")
        except Exception as exc:  # Keep simulating even if MQTT setup fails.
            print(f"MQTT setup failed: {exc}. Simulation continues.")
            self.client = None

    def stop(self) -> None:
        if self.client is not None:
            try:
                self.client.loop_stop()
                self.client.disconnect()
            except Exception:
                pass
            self.connected = False

    def _on_connect(self, client, userdata, flags, reason_code, properties=None) -> None:
        if reason_code == 0:
            self.connected = True
            for suffix in COMMAND_SUFFIXES:
                client.subscribe(self.prefix + suffix, qos=1)
            print(f"MQTT: connected; subscribed to {self.prefix}commands/#")
        else:
            self.connected = False
            print(f"MQTT: connection refused ({reason_code})")

    def _on_disconnect(self, client, userdata, *args) -> None:
        self.connected = False
        print("MQTT: disconnected; reconnecting in the background")

    def _on_message(self, client, userdata, msg) -> None:
        topic = msg.topic
        suffix = topic[len(self.prefix) :] if topic.startswith(self.prefix) else topic
        if suffix.startswith("commands/"):
            suffix = suffix[len("commands/") :]
        result = self.sim.handle_command(suffix, msg.payload)
        ack = self.envelope()
        ack.update(
            {
                "command_topic": topic,
                "accepted": result["accepted"],
                "reason": result["reason"],
                "actuator": result["actuator"],
            }
        )
        for key in ("state", "duration_seconds"):
            if key in result:
                ack[key] = result[key]
        self.publish("commands/ack", ack)
        verdict = "accepted" if result["accepted"] else "rejected"
        print(f"Command {suffix} {verdict}: {result['reason']}")

    def publish(self, suffix: str, payload: dict, qos: int = 0) -> bool:
        if self.client is None or not self.connected:
            return False
        try:
            text = json.dumps(payload, separators=(",", ":"), allow_nan=False)
            info = self.client.publish(self.prefix + suffix, text, qos=qos)
            return info.rc == mqtt.MQTT_ERR_SUCCESS
        except Exception as exc:
            print(f"MQTT publish failed for {suffix}: {exc}")
            return False

    def publish_telemetry(self, now: float, last: dict) -> None:
        if self.client is None or not self.connected:
            return
        sim_cfg = self.cfg["simulation"]

        def due(name: str, interval: float) -> bool:
            previous = last.get(name)
            if previous is None or now - previous >= interval:
                last[name] = now
                return True
            return False

        if due("sensors", float(sim_cfg["sensor_publish_interval_s"])):
            payload = self.envelope()
            payload["sensors"] = self.sim.read_sensors()
            payload["tds_conversion_factor"] = self.sim.tds_factor
            self.publish("telemetry/sensors", payload)

        if due("plants", float(sim_cfg["plants_publish_interval_s"])):
            payload = self.envelope()
            payload["plant_count"] = len(self.sim.plants)
            payload["plants"] = self.sim.plant_snapshot()
            self.publish("telemetry/plants", payload)

        if due("reservoir", float(sim_cfg["reservoir_publish_interval_s"])):
            payload = self.envelope()
            payload["reservoir"] = self.sim.reservoir_snapshot()
            self.publish("telemetry/reservoir", payload)

        if due("actuators", float(sim_cfg["actuators_publish_interval_s"])):
            payload = self.envelope()
            payload["actuators"] = self.sim.actuator_snapshot()
            self.publish("status/actuators", payload)

        if due("device", float(sim_cfg["device_publish_interval_s"])):
            payload = self.envelope()
            payload["status"] = self.sim.device_snapshot(self.connected)
            self.publish("status/device", payload)


def run_loop(sim: Simulator, bridge: MQTTBridge) -> None:
    last_wall = time.monotonic()
    last_publish: dict = {}
    loop_period = clamp(sim.step_seconds / sim.speed, 0.01, 0.20)
    print(
        f"Simulator running: speed {sim.speed:g}x, step {sim.step_seconds:g}s, "
        f"prefix {bridge.prefix}"
    )
    print("Press Ctrl+C to stop.")
    try:
        while True:
            loop_started = time.monotonic()
            real_dt = min(loop_started - last_wall, 1.0)
            last_wall = loop_started
            sim.advance(real_dt * sim.speed)
            bridge.publish_telemetry(time.monotonic(), last_publish)
            elapsed = time.monotonic() - loop_started
            time.sleep(max(0.005, loop_period - elapsed))
    except KeyboardInterrupt:
        print("\nStopping simulator.")
    finally:
        bridge.stop()


def run_self_test(config_path: str) -> int:
    """Exercise the model without requiring an MQTT broker."""
    failures = 0

    def check(name: str, condition: bool, detail: str = "") -> None:
        nonlocal failures
        if condition:
            print(f"PASS: {name}")
        else:
            failures += 1
            print(f"FAIL: {name}" + (f" ({detail})" if detail else ""))

    try:
        cfg = load_config(config_path)
        sim = Simulator(cfg)
    except Exception as exc:
        print(f"FAIL: could not initialise simulator: {exc}")
        return 1

    print(f"Self-test using {config_path}")
    check("six plants initialised", len(sim.plants) == 6, f"got {len(sim.plants)}")
    check(
        "plants have individual variation",
        len({round(p.variation, 6) for p in sim.plants}) > 1,
    )

    initial_heights = [p.height_cm for p in sim.plants]
    initial_biomass = [p.biomass_g for p in sim.plants]
    initial_volume = sim.reservoir.volume_l

    sim.set_light(True)
    sim.advance(6 * 3600)
    check(
        "plants grow with light",
        all(p.height_cm > h for p, h in zip(sim.plants, initial_heights))
        and all(p.biomass_g > b for p, b in zip(sim.plants, initial_biomass)),
    )
    check(
        "individual plants differ in size",
        max(p.height_cm for p in sim.plants) - min(p.height_cm for p in sim.plants) > 0.05,
    )
    check(
        "plant uptake reduces reservoir volume",
        sim.reservoir.volume_l < initial_volume,
        f"{initial_volume:.3f} -> {sim.reservoir.volume_l:.3f} L",
    )

    light_readings = sim.read_sensors()
    check(
        "sensor readings are plausible",
        -10.0 < light_readings["air_temperature_c"] < 60.0
        and 0.0 <= light_readings["relative_humidity_pct"] <= 100.0
        and 0.0 <= light_readings["relative_light_pct"] <= 100.0
        and 0.0 <= light_readings["ph"] <= 14.0
        and light_readings["tds_ppm"] >= 0.0
        and -5.0 < light_readings["water_temperature_c"] < 60.0,
    )
    expected_tds = sim.reservoir.ec_ms_cm * sim.tds_factor
    check(
        "TDS is derived from EC with configured factor",
        abs(light_readings["tds_ppm"] - expected_tds) < 50.0,
        f"reading {light_readings['tds_ppm']}, expected about {expected_tds:.1f}",
    )

    sim.advance(6 * 3600)
    biomass_after_light = sum(p.biomass_g for p in sim.plants)
    water_temp_after_light = sim.reservoir.water_temp_c
    sim.set_light(False)
    sim.advance(6 * 3600)
    dark_biomass_gain = sum(p.biomass_g for p in sim.plants) - biomass_after_light
    water_temp_after_dark = sim.reservoir.water_temp_c
    dark_readings = sim.read_sensors()
    sim.set_light(True)
    sim.advance(6 * 3600)
    light_biomass_gain = sum(p.biomass_g for p in sim.plants) - (
        biomass_after_light + dark_biomass_gain
    )
    check(
        "light increases growth compared with darkness",
        light_biomass_gain > dark_biomass_gain * 1.3,
        f"light {light_biomass_gain:.2f} g vs dark {dark_biomass_gain:.2f} g",
    )
    check(
        "photoresistor distinguishes light and dark",
        light_readings["relative_light_pct"] > 50.0
        and dark_readings["relative_light_pct"] < 20.0,
        f"light {light_readings['relative_light_pct']}, dark {dark_readings['relative_light_pct']}",
    )
    check(
        "grow light warms the water",
        water_temp_after_dark < water_temp_after_light
        and sim.reservoir.water_temp_c > water_temp_after_dark,
        f"light {water_temp_after_light:.2f} C, dark {water_temp_after_dark:.2f} C, "
        f"light again {sim.reservoir.water_temp_c:.2f} C",
    )

    # Nutrient dosing.
    ec_before = sim.reservoir.ec_ms_cm
    availability_before = sim.reservoir.nutrient_availability_pct
    result = sim.handle_command("nutrient_a", b'{"action":"activate","duration_seconds":60}')
    check("valid nutrient command accepted", result["accepted"], result["reason"])
    sim.advance(61)
    check(
        "nutrient dosing raises EC and availability",
        sim.reservoir.ec_ms_cm > ec_before
        and sim.reservoir.nutrient_availability_pct > availability_before,
        f"EC {ec_before:.3f} -> {sim.reservoir.ec_ms_cm:.3f}",
    )

    # pH UP, conflict rejection and pH DOWN.
    ph_before = sim.reservoir.ph
    result = sim.handle_command("ph_up", b'{"action":"activate","duration_seconds":60}')
    check("valid pH UP command accepted", result["accepted"], result["reason"])
    conflict = sim.handle_command("ph_down", b'{"action":"activate","duration_seconds":10}')
    check("simultaneous pH UP/DOWN rejected", not conflict["accepted"], conflict["reason"])
    sim.advance(61)
    ph_after_up = sim.reservoir.ph
    check("pH UP raises pH", ph_after_up > ph_before, f"{ph_before:.3f} -> {ph_after_up:.3f}")

    result = sim.handle_command("ph_down", b'{"action":"activate","duration_seconds":60}')
    check("valid pH DOWN command accepted", result["accepted"], result["reason"])
    sim.advance(61)
    check(
        "pH DOWN lowers pH",
        sim.reservoir.ph < ph_after_up,
        f"{ph_after_up:.3f} -> {sim.reservoir.ph:.3f}",
    )

    # Low-water switch is binary and uses the configured threshold.
    threshold = sim.low_water_threshold_l
    sim.reservoir.volume_l = threshold - 0.1
    check("low-water detected below threshold", sim.read_sensors()["low_water"] is True)
    sim.reservoir.volume_l = threshold + 0.1
    check("low-water clear above threshold", sim.read_sensors()["low_water"] is False)

    # Aeration raises DO.
    sim.reservoir.dissolved_oxygen_mg_l = 2.0
    sim.aeration_on = True
    sim.advance(3600)
    check(
        "aeration increases dissolved oxygen",
        sim.reservoir.dissolved_oxygen_mg_l > 2.5,
        f"DO now {sim.reservoir.dissolved_oxygen_mg_l:.2f} mg/L",
    )

    # Invalid commands.
    invalid_duration = sim.handle_command(
        "nutrient_a", b'{"action":"activate","duration_seconds":-5}'
    )
    invalid_light = sim.handle_command("light", b'{"action":"maybe"}')
    invalid_topic = sim.handle_command("fan", b'{"action":"on"}')
    bad_json = sim.handle_command("light", b"not-json")
    check("negative dose duration rejected", not invalid_duration["accepted"])
    check("invalid light action rejected", not invalid_light["accepted"])
    check("unknown command topic rejected", not invalid_topic["accepted"])
    check("malformed JSON rejected", not bad_json["accepted"])

    # Payload serialisability.
    try:
        json.dumps(sim.read_sensors(), allow_nan=False)
        json.dumps(sim.plant_snapshot(), allow_nan=False)
        json.dumps(sim.reservoir_snapshot(), allow_nan=False)
        json.dumps(sim.actuator_snapshot(), allow_nan=False)
        check("telemetry snapshots are valid JSON-serialisable data", True)
    except (TypeError, ValueError) as exc:
        check("telemetry snapshots are valid JSON-serialisable data", False, str(exc))

    if failures:
        print(f"\nSelf-test FAILED with {failures} failure(s).")
        return 1
    print("\nSelf-test PASSED.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="ESP32 DWC hydroponics simulator")
    parser.add_argument(
        "--config",
        default="config/lab_a.toml",
        help="TOML configuration file (default: config/lab_a.toml)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="run offline model checks without an MQTT broker",
    )
    args = parser.parse_args()

    if args.self_test:
        return run_self_test(args.config)

    try:
        cfg = load_config(args.config)
        sim = Simulator(cfg)
    except Exception as exc:
        print(f"Failed to load simulator: {exc}")
        return 1

    bridge = MQTTBridge(cfg, sim)
    bridge.start()
    run_loop(sim, bridge)
    return 0


if __name__ == "__main__":
    sys.exit(main())
