#!/usr/bin/env python3
"""
Scadaponics laptop + Docker resource monitor (with colors and warnings).

Requirements:
  - Docker Desktop / Docker CLI running
  - py -m pip install psutil

Run:
  python scadaponics_monitor.py
  python scadaponics_monitor.py --interval 10
  python scadaponics_monitor.py --no-color --bell

Colors:  green = OK, yellow = WARN, red = CRIT
Writes CSV logs in the same directory as this script. The CSVs are wiped
and recreated each time the script starts. The terminal is cleared on every
refresh so output never piles up. Press Ctrl+C to stop.
"""

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    import psutil
except ImportError:
    psutil = None

BASE_DIR = Path(__file__).resolve().parent
HOST_LOG = BASE_DIR / "scadaponics_host_metrics.csv"
CONTAINER_LOG = BASE_DIR / "scadaponics_container_metrics.csv"

HOST_FIELDS = [
    "timestamp", "cpu_percent", "ram_percent", "ram_used_gb",
    "ram_available_gb", "system_drive_percent", "system_drive_free_gb",
    "temperature_c",
]
CONTAINER_FIELDS = [
    "timestamp", "name", "cpu_percent", "memory_usage", "memory_limit",
    "memory_percent", "network_io", "block_io", "pids",
]

# ---------------------------------------------------------------------------
# Colors
# ---------------------------------------------------------------------------
OK, WARN, CRIT = 0, 1, 2
RESET = "\033[0m"
ANSI = {OK: "\033[32m", WARN: "\033[33m", CRIT: "\033[1;31m"}
CYAN = "\033[36m"
BOLD = "\033[1m"
DIM = "\033[90m"
USE_COLOR = True


def setup_color(disable):
    """Enable ANSI colors (including on Windows terminals) unless disabled."""
    global USE_COLOR
    USE_COLOR = not (disable or os.environ.get("NO_COLOR") or not sys.stdout.isatty())
    if os.name == "nt":
        os.system("")  # turns on ANSI/VT processing in Windows 10+ consoles


def clear_screen():
    """Clear the terminal and its scrollback so output never piles up."""
    if sys.stdout.isatty():
        print("\033[H\033[2J\033[3J", end="", flush=True)


def paint(text, code):
    return f"{code}{text}{RESET}" if USE_COLOR else text


def paint_level(text, level):
    return paint(text, ANSI[level])


def level_of(value, warn, crit):
    """Return OK / WARN / CRIT for a numeric value."""
    try:
        value = float(value)
    except (TypeError, ValueError):
        return OK
    if value >= crit:
        return CRIT
    if value >= warn:
        return WARN
    return OK


# ---------------------------------------------------------------------------
# CSV helpers
# ---------------------------------------------------------------------------
def reset_csv(path, fields):
    """Wipe the CSV file (if any) and write a fresh header."""
    with path.open("w", newline="", encoding="utf-8") as f:
        csv.DictWriter(f, fieldnames=fields).writeheader()


def append_csv(path, fields, row):
    with path.open("a", newline="", encoding="utf-8") as f:
        csv.DictWriter(f, fieldnames=fields).writerow(row)


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
def get_temperature():
    """Return the highest temperature exposed by psutil, or None."""
    if psutil is None or not hasattr(psutil, "sensors_temperatures"):
        return None
    try:
        sensors = psutil.sensors_temperatures(fahrenheit=False) or {}
        values = [
            entry.current
            for entries in sensors.values()
            for entry in entries
            if entry.current is not None
        ]
        return max(values) if values else None
    except Exception:
        return None


def get_host_metrics():
    if psutil is None:
        raise RuntimeError("psutil is not installed. Run: py -m pip install psutil")

    memory = psutil.virtual_memory()
    drive = psutil.disk_usage(str(Path.home().anchor))
    temp = get_temperature()

    return {
        "cpu_percent": psutil.cpu_percent(interval=None),
        "ram_percent": memory.percent,
        "ram_used_gb": round(memory.used / (1024 ** 3), 2),
        "ram_available_gb": round(memory.available / (1024 ** 3), 2),
        "system_drive_percent": drive.percent,
        "system_drive_free_gb": round(drive.free / (1024 ** 3), 2),
        "temperature_c": round(temp, 1) if temp is not None else "",
    }


def get_docker_metrics(project_filter):
    if shutil.which("docker") is None:
        raise RuntimeError("Docker CLI was not found. Ensure Docker Desktop is installed and on PATH.")

    command = [
        "docker", "stats", "--no-stream",
        "--format", "{{json .}}",
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=30, check=False
    )
    if result.returncode != 0:
        message = result.stderr.strip() or "Docker stats command failed."
        raise RuntimeError(message)

    rows = []
    for line in result.stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue

        name = item.get("Name", "")
        if project_filter.lower() not in name.lower():
            continue

        def numeric_percent(value):
            try:
                return float(str(value).replace("%", "").strip())
            except (TypeError, ValueError):
                return 0.0

        rows.append({
            "name": name,
            "cpu_percent": numeric_percent(item.get("CPUPerc", "0%")),
            "memory_usage": item.get("MemUsage", ""),
            "memory_limit": item.get("MemUsage", "").split("/")[-1].strip()
                            if "/" in item.get("MemUsage", "") else "",
            "memory_percent": numeric_percent(item.get("MemPerc", "0%")),
            "network_io": item.get("NetIO", ""),
            "block_io": item.get("BlockIO", ""),
            "pids": item.get("PIDs", ""),
        })
    return rows


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------
def print_header(args):
    print(paint("Scadaponics resource monitor", BOLD)
          + f" | every {args.interval:g}s | Ctrl+C to stop")
    print(paint(f"Logs (reset at start): {HOST_LOG.name}, {CONTAINER_LOG.name}", DIM))


def print_report(host, containers, args):
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    warnings = []  # list of (level, message)

    def flag(level, message):
        if level != OK:
            warnings.append((level, message))

    # ---- Host ----
    cpu_l = level_of(host["cpu_percent"], args.cpu_warn, args.cpu_alert)
    ram_l = level_of(host["ram_percent"], args.ram_warn, args.ram_alert)
    disk_l = level_of(host["system_drive_percent"], args.disk_warn, args.disk_alert)

    print(f"\n{paint(f'[{stamp}] HOST', CYAN + BOLD)}")
    cpu_txt = paint_level("%5.1f%%" % host["cpu_percent"], cpu_l)
    ram_txt = paint_level("%5.1f%%" % host["ram_percent"], ram_l)
    disk_txt = paint_level("%.1f%%" % host["system_drive_percent"], disk_l)
    print(
        f"CPU {cpu_txt} | "
        f"RAM {ram_txt} "
        f"({host['ram_used_gb']:.1f} GB used, "
        f"{host['ram_available_gb']:.1f} GB available) | "
        f"System drive {disk_txt} "
        f"({host['system_drive_free_gb']:.1f} GB free)"
    )

    flag(cpu_l, f"Host CPU at {host['cpu_percent']:.1f}%")
    flag(ram_l, f"Host RAM at {host['ram_percent']:.1f}% "
                f"(only {host['ram_available_gb']:.1f} GB available)")
    flag(disk_l, f"System drive at {host['system_drive_percent']:.1f}% "
                 f"({host['system_drive_free_gb']:.1f} GB free)")

    if host["temperature_c"] != "":
        temp_l = level_of(host["temperature_c"], args.temp_warn, args.temp_alert)
        print(
            "CPU/system temperature (highest exposed): "
            + paint_level(f"{host['temperature_c']:.1f} C", temp_l)
        )
        flag(temp_l, f"Temperature at {host['temperature_c']:.1f} C")
    else:
        print(paint("Temperature: not exposed by this laptop/driver (not necessarily a fault)", DIM))

    # ---- Containers ----
    if containers:
        print(f"\n{paint('SCADAPONICS CONTAINERS', CYAN + BOLD)}")
        print(paint(
            f"{'CONTAINER':32} {'CPU':>8} {'MEMORY':>22} {'MEM %':>8} {'PIDS':>6}", BOLD
        ))
        for c in containers:
            cpu_cl = level_of(c["cpu_percent"], args.container_cpu_warn, args.container_cpu_alert)
            mem_cl = level_of(c["memory_percent"], args.container_mem_warn, args.container_mem_alert)
            pid_cl = level_of(c["pids"], args.pids_warn, args.pids_alert)

            # Name takes the color of its worst metric
            worst = max(cpu_cl, mem_cl, pid_cl)
            name_txt = "%-32s" % c["name"][:32]
            if worst:
                name_txt = paint_level(name_txt, worst)
            cpu_txt = paint_level("%7.1f%%" % c["cpu_percent"], cpu_cl)
            mem_txt = paint_level("%7.1f%%" % c["memory_percent"], mem_cl)
            pid_txt = paint_level("%6s" % c["pids"], pid_cl)
            print(
                f"{name_txt} {cpu_txt} "
                f"{c['memory_usage'][:22]:>22} "
                f"{mem_txt} {pid_txt}"
            )

            flag(cpu_cl, f"{c['name']} CPU at {c['cpu_percent']:.1f}% "
                         f"(docker reports per-core, so 100% = 1 core)")
            flag(mem_cl, f"{c['name']} memory at {c['memory_percent']:.1f}% of its container limit")
            flag(pid_cl, f"{c['name']} has {c['pids']} PIDs")
    else:
        print(paint(
            f"\nNo running Docker containers matched '{args.project_filter}'.", ANSI[WARN]
        ))
        warnings.append((WARN, f"No containers matched '{args.project_filter}'"))

    # ---- Warning summary ----
    print()
    if not warnings:
        print(paint_level("All metrics within thresholds.", OK))
        return

    warnings.sort(key=lambda w: -w[0])  # criticals first
    crit_count = sum(1 for lvl, _ in warnings if lvl == CRIT)
    header = f"WARNINGS: {len(warnings)} ({crit_count} critical)"
    print(paint_level(header, CRIT if crit_count else WARN))
    for lvl, message in warnings:
        tag = "CRIT" if lvl == CRIT else "WARN"
        print(paint_level(f"  [{tag}] {message}", lvl))

    if crit_count and args.bell:
        print("\a", end="", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description="Monitor laptop and Scadaponics Docker resource use."
    )
    parser.add_argument("--interval", type=float, default=5,
                        help="Sampling interval in seconds (default: 5)")
    parser.add_argument("--project-filter", default="scadaponics",
                        help="Only log container names containing this text")

    # Critical thresholds (red). Names kept from the original script.
    parser.add_argument("--cpu-alert", type=float, default=90)
    parser.add_argument("--ram-alert", type=float, default=90)
    parser.add_argument("--temp-alert", type=float, default=90)
    parser.add_argument("--container-mem-alert", type=float, default=90)
    parser.add_argument("--disk-alert", type=float, default=90)
    parser.add_argument("--container-cpu-alert", type=float, default=200,
                        help="Per-core percentage as reported by docker (default: 200)")
    parser.add_argument("--pids-alert", type=int, default=800)

    # Warning thresholds (yellow).
    parser.add_argument("--cpu-warn", type=float, default=70)
    parser.add_argument("--ram-warn", type=float, default=80)
    parser.add_argument("--temp-warn", type=float, default=80)
    parser.add_argument("--container-mem-warn", type=float, default=70)
    parser.add_argument("--disk-warn", type=float, default=80)
    parser.add_argument("--container-cpu-warn", type=float, default=100)
    parser.add_argument("--pids-warn", type=int, default=400)

    parser.add_argument("--no-color", action="store_true", help="Disable colored output")
    parser.add_argument("--bell", action="store_true",
                        help="Sound the terminal bell on critical warnings")
    args = parser.parse_args()

    if args.interval <= 0:
        parser.error("--interval must be greater than zero")

    setup_color(args.no_color)

    if psutil is None:
        print("Missing optional dependency: psutil")
        print("Install it with: py -m pip install psutil")
        return 1

    reset_csv(HOST_LOG, HOST_FIELDS)
    reset_csv(CONTAINER_LOG, CONTAINER_FIELDS)

    # Prime psutil's non-blocking CPU measurement.
    psutil.cpu_percent(interval=None)

    try:
        while True:
            timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
            try:
                host = get_host_metrics()
                containers = get_docker_metrics(args.project_filter)

                host_row = {"timestamp": timestamp, **host}
                append_csv(HOST_LOG, HOST_FIELDS, host_row)

                for container in containers:
                    append_csv(
                        CONTAINER_LOG,
                        CONTAINER_FIELDS,
                        {"timestamp": timestamp, **container},
                    )

                clear_screen()
                print_header(args)
                print_report(host, containers, args)
            except (RuntimeError, subprocess.SubprocessError, OSError) as exc:
                clear_screen()
                print_header(args)
                print(paint_level(f"\nMONITORING ERROR: {exc}", CRIT))

            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nMonitor stopped. CSV logs have been saved.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())