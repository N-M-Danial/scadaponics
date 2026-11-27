#!/usr/bin/env python3
"""
Scadaponics monitor: executive summary.

Reads the CSVs written by scadaponics_monitor.py and prints an executive
summary: overall verdict, host and per-container statistics, key findings
and recommendations. Standard library only.

Run:
  python scadaponics_summary.py
  python scadaponics_summary.py --out summary.txt
  python scadaponics_summary.py --dir "C:\\path\\to\\csvs" --no-color

Thresholds default to the same values as the monitor script.
"""

import argparse
import csv
import os
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

OK, WARN, CRIT = 0, 1, 2
LEVEL_NAME = {OK: "OK", WARN: "WARN", CRIT: "CRIT"}
RESET = "\033[0m"
ANSI = {OK: "\033[32m", WARN: "\033[33m", CRIT: "\033[1;31m"}
CYAN = "\033[36m\033[1m"
BOLD = "\033[1m"
DIM = "\033[90m"
USE_COLOR = True


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------
class Report:
    """Collects lines so they can be printed in color and saved as plain text."""

    def __init__(self):
        self.plain = []
        self.colored = []

    def add(self, text="", style=""):
        self.plain.append(text)
        self.colored.append("%s%s%s" % (style, text, RESET) if (style and USE_COLOR) else text)

    def add_level(self, text, level):
        self.add(text, ANSI[level])

    def heading(self, text):
        self.add("")
        self.add(text, CYAN)
        self.add("-" * len(text), DIM)


def setup_color(disable):
    global USE_COLOR
    USE_COLOR = not (disable or os.environ.get("NO_COLOR") or not sys.stdout.isatty())
    if os.name == "nt":
        os.system("")  # enable ANSI on Windows 10+ consoles


# ---------------------------------------------------------------------------
# Data helpers
# ---------------------------------------------------------------------------
def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_csv(path):
    if not path.exists():
        raise FileNotFoundError("Not found: %s" % path)
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def parse_ts(value):
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


UNITS = {
    "b": 1, "kb": 1e3, "mb": 1e6, "gb": 1e9,
    "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3,
}


def parse_size_gib(text):
    """'2.407GiB' -> 2.407; '359.7MiB' -> 0.351. Returns None if unparseable."""
    match = re.match(r"\s*([\d.]+)\s*([A-Za-z]+)", str(text or ""))
    if not match:
        return None
    unit = UNITS.get(match.group(2).lower())
    if unit is None:
        return None
    return float(match.group(1)) * unit / (1024 ** 3)


def parse_usage_gib(usage):
    """'2.407GiB / 11.6GiB' -> (2.407, 11.6)."""
    parts = str(usage or "").split("/")
    used = parse_size_gib(parts[0]) if parts else None
    limit = parse_size_gib(parts[1]) if len(parts) > 1 else None
    return used, limit


def percentile(values, p):
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def pct_at_or_above(values, threshold):
    if not values:
        return 0.0
    return 100.0 * sum(1 for v in values if v >= threshold) / len(values)


def fmt_duration(seconds):
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    if h:
        return "%dh %02dm %02ds" % (h, m, s)
    if m:
        return "%dm %02ds" % (m, s)
    return "%ds" % s


def classify(values, warn, crit, tolerance):
    """CRIT/WARN if the metric spent >= tolerance% of samples over a level,
    WARN also if it ever spiked to the critical level."""
    if not values:
        return OK
    if pct_at_or_above(values, crit) >= tolerance:
        return CRIT
    if pct_at_or_above(values, warn) >= tolerance or max(values) >= crit:
        return WARN
    return OK


def growth(values):
    """Average of last quarter minus average of first quarter."""
    if len(values) < 8:
        return 0.0
    q = max(len(values) // 4, 1)
    return statistics.mean(values[-q:]) - statistics.mean(values[:q])


# ---------------------------------------------------------------------------
# Analysis
# ---------------------------------------------------------------------------
def analyze(host_rows, container_rows, args):
    findings = []  # (level, message)
    recs = []

    # ---- Host ----
    host = {
        "cpu": [to_float(r.get("cpu_percent")) for r in host_rows],
        "ram": [to_float(r.get("ram_percent")) for r in host_rows],
        "avail": [to_float(r.get("ram_available_gb")) for r in host_rows],
        "disk": [to_float(r.get("system_drive_percent")) for r in host_rows],
        "temp": [to_float(r.get("temperature_c")) for r in host_rows],
    }
    for key in host:
        host[key] = [v for v in host[key] if v is not None]

    host_specs = [
        ("Host CPU", "cpu", args.cpu_warn, args.cpu_alert),
        ("Host RAM", "ram", args.ram_warn, args.ram_alert),
        ("System drive", "disk", args.disk_warn, args.disk_alert),
        ("Temperature", "temp", args.temp_warn, args.temp_alert),
    ]
    host_levels = {}
    for label, key, warn, crit in host_specs:
        values = host[key]
        level = classify(values, warn, crit, args.tolerance)
        host_levels[key] = level
        if level != OK:
            findings.append((level, "%s: avg %.1f%%, peak %.1f%%, %.0f%% of the time at or above %.0f%%."
                             % (label, statistics.mean(values), max(values),
                                pct_at_or_above(values, warn), warn)))

    # ---- Containers ----
    by_name = {}
    for r in container_rows:
        by_name.setdefault(r.get("name", "?"), []).append(r)

    containers = []
    for name, rows in by_name.items():
        cpu = [v for v in (to_float(r.get("cpu_percent")) for r in rows) if v is not None]
        mem_pct = [v for v in (to_float(r.get("memory_percent")) for r in rows) if v is not None]
        pids = [v for v in (to_float(r.get("pids")) for r in rows) if v is not None]
        used, limit = [], None
        for r in rows:
            u, l = parse_usage_gib(r.get("memory_usage"))
            if u is not None:
                used.append(u)
            if l:
                limit = l
        entry = {
            "name": name, "samples": len(rows),
            "cpu": cpu, "mem_pct": mem_pct, "pids": pids, "used": used, "limit": limit,
            "cpu_level": classify(cpu, args.container_cpu_warn, args.container_cpu_alert, args.tolerance),
            "mem_level": classify(mem_pct, args.container_mem_warn, args.container_mem_alert, args.tolerance),
            "pid_level": classify(pids, args.pids_warn, args.pids_alert, args.tolerance),
            "mem_growth": growth(used),
        }
        entry["level"] = max(entry["cpu_level"], entry["mem_level"], entry["pid_level"])
        containers.append(entry)

    for c in containers:
        short = c["name"]
        if c["cpu_level"] != OK:
            findings.append((c["cpu_level"],
                "%s CPU: avg %.0f%%, peak %.0f%% (docker reports per core, 100%% = 1 core)."
                % (short, statistics.mean(c["cpu"]), max(c["cpu"]))))
        if c["mem_level"] != OK:
            findings.append((c["mem_level"],
                "%s memory: avg %.1f%%, peak %.1f%% of its limit."
                % (short, statistics.mean(c["mem_pct"]), max(c["mem_pct"]))))
        if c["pid_level"] != OK:
            findings.append((c["pid_level"],
                "%s process count: peak %d PIDs." % (short, max(c["pids"]))))
        if c["used"] and c["mem_growth"] >= args.growth_gib and \
                statistics.mean(c["used"][-max(len(c["used"]) // 4, 1):]) > \
                1.2 * max(statistics.mean(c["used"][:max(len(c["used"]) // 4, 1)]), 1e-6):
            findings.append((WARN,
                "%s memory grew by about %.2f GiB over the session (possible leak or unbounded cache)."
                % (short, c["mem_growth"])))

    # ---- Recommendations ----
    total_used = sum(statistics.mean(c["used"]) for c in containers if c["used"])
    limit = next((c["limit"] for c in containers if c["limit"]), None)

    if host_levels.get("ram", OK) != OK:
        minimum = min(host["avail"]) if host["avail"] else 0
        msg = ("Host RAM is the main pressure point (lowest free memory: %.1f GB). "
               "The monitored containers average %.1f GiB combined." % (minimum, total_used))
        if limit:
            msg += " Docker's memory ceiling appears to be %.1f GiB." % limit
        recs.append(msg + " Consider closing other applications, trimming Spark executor/worker memory, "
                    "or lowering the Docker/WSL2 memory limit so the host keeps headroom.")
    if host_levels.get("cpu", OK) != OK:
        recs.append("Host CPU is regularly high. Check which containers drive it (see top consumers) "
                    "and consider staggering Spark jobs or capping container CPUs.")
    if host_levels.get("disk", OK) != OK:
        recs.append("System drive is filling up. Clear old Docker images/volumes (docker system df) "
                    "and MinIO/Kafka retention.")
    for c in containers:
        if c["cpu_level"] == CRIT:
            recs.append("%s is CPU-saturated. Review its workload or add a CPU limit/more cores." % c["name"])
        if c["mem_level"] == CRIT:
            recs.append("%s is near its memory limit. Risk of OOM kill; raise its limit or tune the job."
                        % c["name"])
    if not recs and not findings:
        recs.append("No action needed. Resource usage stayed within thresholds for the whole session.")

    verdict = max([lvl for lvl, _ in findings] + [OK])
    findings.sort(key=lambda f: -f[0])
    return host, host_levels, containers, findings, recs, verdict, total_used, limit


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------
VERDICT_TEXT = {
    OK: "HEALTHY - all monitored resources stayed within thresholds.",
    WARN: "ATTENTION - some resources ran hot; no sustained critical overload.",
    CRIT: "CRITICAL - sustained resource overload detected.",
}


def render(host_rows, container_rows, args):
    (host, host_levels, containers, findings, recs,
     verdict, total_used, limit) = analyze(host_rows, container_rows, args)
    rpt = Report()

    stamps = [t for t in (parse_ts(r.get("timestamp")) for r in host_rows) if t]
    rpt.add("SCADAPONICS EXECUTIVE SUMMARY", CYAN)
    rpt.add("=" * 29, DIM)
    if stamps:
        span = (max(stamps) - min(stamps)).total_seconds()
        rpt.add("Period:   %s -> %s" % (min(stamps).strftime("%Y-%m-%d %H:%M:%S"),
                                       max(stamps).strftime("%H:%M:%S")))
        rpt.add("Duration: %s  |  Host samples: %d  |  Containers tracked: %d"
                % (fmt_duration(span), len(host_rows), len(containers)))
    else:
        rpt.add("Host samples: %d  |  Containers tracked: %d" % (len(host_rows), len(containers)))

    rpt.add("")
    rpt.add_level("VERDICT: " + VERDICT_TEXT[verdict], verdict)

    # Host table
    rpt.heading("HOST")
    rpt.add("%-14s %8s %8s %8s %10s %10s" % ("Metric", "Avg", "P95", "Peak", "Time>=warn", "Time>=crit"), BOLD)
    rows = [
        ("CPU %", "cpu", args.cpu_warn, args.cpu_alert),
        ("RAM %", "ram", args.ram_warn, args.ram_alert),
        ("System drive %", "disk", args.disk_warn, args.disk_alert),
    ]
    if host["temp"]:
        rows.append(("Temp C", "temp", args.temp_warn, args.temp_alert))
    for label, key, warn, crit in rows:
        v = host[key]
        if not v:
            continue
        line = "%-14s %8.1f %8.1f %8.1f %9.0f%% %9.0f%%" % (
            label, statistics.mean(v), percentile(v, 95), max(v),
            pct_at_or_above(v, warn), pct_at_or_above(v, crit))
        rpt.add_level(line, host_levels.get(key, OK))
    if host["avail"]:
        rpt.add("Lowest free RAM: %.1f GB  |  Free drive space (last sample): %.1f GB"
                % (min(host["avail"]),
                   to_float(host_rows[-1].get("system_drive_free_gb")) or 0.0))
    if not host["temp"]:
        rpt.add("Temperature: not exposed by this laptop/driver.", DIM)

    # Containers
    if containers:
        rpt.heading("CONTAINERS (sorted by average CPU)")
        rpt.add("%-30s %7s %7s %8s %8s %9s %6s" %
                ("Container", "AvgCPU%", "MaxCPU%", "AvgMem%", "MaxMem%", "PeakMem", "MaxPID"), BOLD)
        for c in sorted(containers, key=lambda x: -(statistics.mean(x["cpu"]) if x["cpu"] else 0)):
            peak = "%.2fGiB" % max(c["used"]) if c["used"] else "n/a"
            line = "%-30s %7.1f %7.1f %8.1f %8.1f %9s %6d" % (
                c["name"][:30],
                statistics.mean(c["cpu"]) if c["cpu"] else 0, max(c["cpu"]) if c["cpu"] else 0,
                statistics.mean(c["mem_pct"]) if c["mem_pct"] else 0,
                max(c["mem_pct"]) if c["mem_pct"] else 0,
                peak, int(max(c["pids"])) if c["pids"] else 0)
            rpt.add_level(line, c["level"])

        rpt.heading("TOP CONSUMERS")
        by_cpu = sorted(containers, key=lambda x: -(statistics.mean(x["cpu"]) if x["cpu"] else 0))[:3]
        total_cpu = sum(statistics.mean(c["cpu"]) for c in containers if c["cpu"]) or 1
        rpt.add("CPU:    " + "; ".join(
            "%s (%.0f%% of container CPU)" % (c["name"], 100 * statistics.mean(c["cpu"]) / total_cpu)
            for c in by_cpu if c["cpu"]))
        by_mem = sorted(containers, key=lambda x: -(statistics.mean(x["used"]) if x["used"] else 0))[:3]
        rpt.add("Memory: " + "; ".join(
            "%s (%.2f GiB avg)" % (c["name"], statistics.mean(c["used"])) for c in by_mem if c["used"]))
        mem_line = "Total container memory (avg): %.2f GiB" % total_used
        if limit:
            mem_line += " of %.1f GiB limit (%.0f%%)" % (limit, 100 * total_used / limit)
        rpt.add(mem_line)
    else:
        rpt.heading("CONTAINERS")
        rpt.add("No container data found in the CSV.", ANSI[WARN])

    # Findings
    rpt.heading("KEY FINDINGS")
    if findings:
        for level, msg in findings:
            rpt.add_level("[%s] %s" % (LEVEL_NAME[level], msg), level)
    else:
        rpt.add_level("[OK] No threshold breaches.", OK)

    rpt.heading("RECOMMENDATIONS")
    for i, rec in enumerate(recs, 1):
        rpt.add("%d. %s" % (i, rec))

    rpt.add("")
    rpt.add("Thresholds: warn/crit - host CPU %g/%g%%, RAM %g/%g%%, drive %g/%g%%, container CPU %g/%g%% (per core), "
            "container mem %g/%g%%, PIDs %g/%g. A metric is flagged after %g%% of samples at that level."
            % (args.cpu_warn, args.cpu_alert, args.ram_warn, args.ram_alert, args.disk_warn, args.disk_alert,
               args.container_cpu_warn, args.container_cpu_alert, args.container_mem_warn,
               args.container_mem_alert, args.pids_warn, args.pids_alert, args.tolerance), DIM)
    return rpt


def main():
    parser = argparse.ArgumentParser(description="Executive summary of Scadaponics monitor CSVs.")
    parser.add_argument("--dir", type=Path, default=BASE_DIR,
                        help="Folder holding the CSV files (default: this script's folder)")
    parser.add_argument("--host-csv", default="scadaponics_host_metrics.csv")
    parser.add_argument("--container-csv", default="scadaponics_container_metrics.csv")
    parser.add_argument("--out", type=Path, default=None, help="Also save the summary as plain text")
    parser.add_argument("--no-color", action="store_true")

    parser.add_argument("--tolerance", type=float, default=5,
                        help="Percent of samples at a level before a metric is flagged (default: 5)")
    parser.add_argument("--growth-gib", type=float, default=0.25,
                        help="Container memory growth (GiB) that counts as suspicious (default: 0.25)")
    parser.add_argument("--cpu-warn", type=float, default=70)
    parser.add_argument("--cpu-alert", type=float, default=90)
    parser.add_argument("--ram-warn", type=float, default=80)
    parser.add_argument("--ram-alert", type=float, default=90)
    parser.add_argument("--disk-warn", type=float, default=80)
    parser.add_argument("--disk-alert", type=float, default=90)
    parser.add_argument("--temp-warn", type=float, default=80)
    parser.add_argument("--temp-alert", type=float, default=90)
    parser.add_argument("--container-cpu-warn", type=float, default=100)
    parser.add_argument("--container-cpu-alert", type=float, default=200)
    parser.add_argument("--container-mem-warn", type=float, default=70)
    parser.add_argument("--container-mem-alert", type=float, default=90)
    parser.add_argument("--pids-warn", type=float, default=400)
    parser.add_argument("--pids-alert", type=float, default=800)
    args = parser.parse_args()

    setup_color(args.no_color)

    try:
        host_rows = load_csv(args.dir / args.host_csv)
        container_rows = load_csv(args.dir / args.container_csv)
    except FileNotFoundError as exc:
        print("ERROR: %s\nRun scadaponics_monitor.py first, or point --dir at the CSV folder." % exc)
        return 1

    if not host_rows:
        print("The host CSV has no samples yet. Let the monitor run for a few intervals first.")
        return 1

    report = render(host_rows, container_rows, args)
    print("\n".join(report.colored))

    if args.out:
        args.out.write_text("\n".join(report.plain) + "\n", encoding="utf-8")
        print("\nSaved plain-text summary to %s" % args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())