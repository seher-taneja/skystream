#!/usr/bin/env python3
"""Measures SkyStream. Needs only Docker and Python 3.9 or newer. See loadtest/README.md.

    python3 loadtest/run.py quick        a few minutes, to see that everything works
    python3 loadtest/run.py freshness    replay at 1x, 5x, 10x, 20x, 50x
    python3 loadtest/run.py cache        the same readers with the cache off, then on
    python3 loadtest/run.py resilience   kills every service during a 10x replay, then counts
    python3 loadtest/run.py all          the three above
    python3 loadtest/run.py clean        removes the test containers and their data

Everything runs in its own Docker project, "skystream-load", with its own empty volumes. Results go to
loadtest/results/ as JSON (everything) and Markdown (the tables).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "loadtest" / "results"
PROJECT = "skystream-load"
COMPOSE = [
    "docker", "compose", "-p", PROJECT, "--profile", "*",
    "-f", "deploy/compose.yaml", "-f", "loadtest/compose.yaml",
]
API = "http://localhost:8080"
# Consumer group -> its metrics page and the metric with its lag, per partition.
GROUPS = {
    "db-writer": ("http://localhost:8001/metrics", "skystream_db_writer_consumer_lag_records"),
    "state-cache": ("http://localhost:8002/metrics", "skystream_state_cache_consumer_lag_records"),
    "detectors": ("http://localhost:8003/metrics", "skystream_detectors_consumer_lag_records"),
    "api": (API + "/actuator/prometheus", "kafka_consumer_fetch_manager_records_lag"),
}
SERVICES = ["db-writer", "state-cache", "detectors", "alert-writer", "api"]
PORTS = [8000, 8001, 8002, 8003, 8004, 8080, 5432, 6379, 9094]
TOPICS = [("positions.v1", 6), ("alerts.v1", 3), ("positions.dlq", 1)]
RECORDING = [f"positions-2026-12-30T{hour}.jsonl.gz" for hour in range(19, 24)]  # 5 h, no gaps
DRAIN_LIMIT_S = 180


# ---- small helpers -------------------------------------------------------------------------


def say(text: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {text}", flush=True)


def fail(text: str) -> None:
    sys.exit("\n" + text)


def fetch(url: str, timeout: float = 5) -> str | None:
    """None when the service does not answer (for example while it is being restarted)."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.read().decode()
    except (urllib.error.URLError, OSError, ValueError):
        return None


def samples(text: str | None, metric: str) -> list[tuple[dict[str, str], float]]:
    """The lines of one metric in Prometheus text format, as (labels, value)."""
    found = []
    for line in (text or "").splitlines():
        match = re.match(rf"{re.escape(metric)}(?:\{{(.*)\}})? (\S+)", line)
        if match:
            labels = dict(re.findall(r'(\w+)="([^"]*)"', match[1] or ""))
            value = float(match[2])
            if value == value:  # not NaN
                found.append((labels, value))
    return found


def total(text: str | None, metric: str, **labels: str) -> float:
    return sum(v for found, v in samples(text, metric) if labels.items() <= found.items())


def percentiles(before: str | None, after: str | None, metric: str) -> dict | None:
    """p50, p95 and p99 in ms of what a histogram counted between two moments.

    Histograms can be subtracted and added; percentiles cannot, which is why the API exports
    histograms. The true value lies inside a bucket; like Prometheus this assumes it is evenly
    spread there.
    """
    start = {l["le"]: v for l, v in samples(before, metric + "_seconds_bucket")}
    buckets = sorted(
        (float(l["le"].replace("+Inf", "inf")), v - start.get(l["le"], 0.0))
        for l, v in samples(after, metric + "_seconds_bucket")
    )
    if not buckets or buckets[-1][1] <= 0:
        return None
    count = buckets[-1][1]
    result: dict = {"count": int(count)}
    for q in (50, 95, 99):
        wanted, lower, below = count * q / 100, 0.0, 0.0
        for upper, cumulative in buckets:
            if cumulative >= wanted:
                inside = cumulative - below
                share = (wanted - below) / inside if inside else 1.0
                result[f"p{q}"] = round(
                    (lower if upper == float("inf") else lower + (upper - lower) * share) * 1000, 1
                )
                break
            lower, below = upper, cumulative
    return result


def compose(*args: str, check: bool = True, cache: bool = True) -> subprocess.CompletedProcess:
    env = dict(os.environ, LOADTEST_CACHE="true" if cache else "false")
    done = subprocess.run(
        [*COMPOSE, *args], cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if check and done.returncode != 0:
        fail(f"docker compose {' '.join(args)} failed:\n{done.stdout[-1500:]}\n{done.stderr[-3000:]}")
    return done


class Background:
    """A `docker compose run` that goes on while other things happen."""

    def __init__(self, marker: str, *args: str) -> None:
        self.marker = marker
        self.process = subprocess.Popen(
            [*COMPOSE, "run", "--rm", "-T", *args],
            cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def wait_for(self, line: str) -> None:
        """Reads the output up to this line."""
        assert self.process.stdout is not None
        for text in self.process.stdout:
            if text.strip() == line:
                return
        self.result()  # it ended without that line: this reports why

    def result(self) -> dict:
        """Waits for the end and reads the one JSON line that starts with the marker."""
        out, err = self.process.communicate()
        for line in out.splitlines():
            if line.startswith(self.marker + " "):
                return json.loads(line[len(self.marker) + 1 :])
        fail(f"{self.marker} did not finish properly:\n{out[-1500:]}\n{err[-3000:]}")
        raise AssertionError


# ---- the stack -------------------------------------------------------------------------------


def check_ready(files: list[str]) -> None:
    for name in files:
        if not (ROOT / "data" / "recorded" / name).is_file():
            fail(f"data/recorded/{name} is missing. Choose other files with --files.")
    if not (ROOT / ".env").is_file():
        fail(".env is missing (cp .env.example .env).")
    if not (ROOT / "api/build/libs/skystream-api-0.1.0.jar").is_file():
        fail("The API is not built yet. Run: (cd api && gradle bootJar)")
    running = subprocess.run(
        [*COMPOSE, "ps", "-q"], cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if running.returncode != 0:
        fail("Docker does not answer. Is Docker Desktop running?\n" + running.stderr[-1000:])
    if running.stdout.strip():
        return  # our own containers, from an earlier run
    busy = []
    for port in PORTS:
        with socket.socket() as probe:
            probe.settimeout(0.5)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                busy.append(port)
    if busy:
        fail(
            f"Ports {busy} are in use, probably by the normal stack. Two stacks at once would also "
            "spoil the numbers.\nStop it first (your data stays):\n"
            "  docker compose -f deploy/compose.yaml --profile pipeline down\n"
            "and press Ctrl+C in the window of make api."
        )


def lag_now() -> dict[str, int | None]:
    result: dict[str, int | None] = {}
    for group, (url, metric) in GROUPS.items():
        found = [
            v for labels, v in samples(fetch(url), metric)
            if labels.get("topic", "positions.v1") in ("positions.v1", "positions_v1")
        ]
        result[group] = int(sum(found)) if found else None
    return result


def wait_for_no_lag(limit_s: float = DRAIN_LIMIT_S) -> float | None:
    """Seconds until every group has read everything (seen twice in a row); None if it takes
    longer than the limit."""
    start = time.monotonic()
    calm = 0
    while time.monotonic() - start < limit_s:
        lag = lag_now()
        calm = calm + 1 if all(value == 0 for value in lag.values()) else 0
        if calm == 2:
            return round(time.monotonic() - start, 1)
        time.sleep(1)
    return None


def wait_for_api() -> None:
    for _ in range(120):
        if '"UP"' in (fetch(API + "/actuator/health/readiness") or ""):
            return
        time.sleep(1)
    fail("The API did not start. See: docker logs skystream-load-api-1")


def start_stack(cache: bool = True) -> None:
    """An empty stack. The first time this builds the images, which takes a few minutes."""
    compose("down", "-v", "--remove-orphans")
    say("starting an empty test stack")
    compose("build", "db-writer", "state-cache", "detectors", "alert-writer", "airports", "api", "tool")
    compose("up", "-d", "--wait", "kafka", "redis", "timescaledb")
    compose("run", "--rm", "-T", "migrate")
    for name, partitions in TOPICS:
        compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
            "localhost:9092", "--create", "--if-not-exists", "--topic", name, "--partitions",
            str(partitions), "--replication-factor", "1",
        )
    compose("run", "--rm", "-T", "airports")
    compose("up", "-d", "--no-deps", *SERVICES, cache=cache)
    wait_for_api()


def restarts() -> dict[str, int]:
    """How often Docker has restarted each container. A service that runs out of memory comes
    back within seconds, so without this it would only look like a little lag."""
    counts = {}
    for name in [*SERVICES, "redis", "timescaledb", "kafka"]:
        text = output("docker", "inspect", "--format", "{{.RestartCount}}", f"{PROJECT}-{name}-1")
        counts[name] = int(text) if text.isdigit() else 0
    return counts


class Monitor:
    """Samples lag every second and containers every few seconds until stopped."""

    def __init__(self) -> None:
        self.lag: list[tuple[float, dict[str, int | None]]] = []
        self.usage: dict[str, list[tuple[float, float]]] = {}
        self._stop = threading.Event()
        self._start = time.monotonic()
        self._threads = [
            threading.Thread(target=self._loop, args=(self._sample_lag, 1), daemon=True),
            threading.Thread(target=self._loop, args=(self._sample_usage, 3), daemon=True),
        ]
        for thread in self._threads:
            thread.start()

    def _loop(self, sample, every_s: float) -> None:
        while not self._stop.is_set():
            sample()
            self._stop.wait(every_s)

    def _sample_lag(self) -> None:
        self.lag.append((round(time.monotonic() - self._start, 1), lag_now()))

    def _sample_usage(self) -> None:
        done = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        for line in done.stdout.splitlines():
            row = json.loads(line)
            match = re.match(rf"{PROJECT}-(.+)-1$", row["Name"])
            if match:
                cpu = float(row["CPUPerc"].rstrip("%"))
                self.usage.setdefault(match[1], []).append((cpu, megabytes(row["MemUsage"])))

    def stop(self) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=15)

    def max_lag(self) -> dict[str, int]:
        return {g: max((l[g] or 0 for _, l in self.lag), default=0) for g in GROUPS}

    def containers(self) -> dict[str, dict[str, float]]:
        return {
            name: {
                "cpu_avg_percent": round(sum(c for c, _ in rows) / len(rows), 1),
                "cpu_max_percent": round(max(c for c, _ in rows), 1),
                "memory_max_mb": round(max(m for _, m in rows), 1),
            }
            for name, rows in sorted(self.usage.items())
        }


def megabytes(text: str) -> float:
    """'71.3MiB / 100MiB' -> 71.3 (in MiB)."""
    match = re.match(r"([\d.]+)\s*([KMG]?i?B)", text)
    if not match:
        return 0.0
    factor = {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}
    return float(match[1]) * factor.get(match[2], 0.0)


# ---- load ------------------------------------------------------------------------------------


def replay(speed: float, seconds: float, files: list[str]) -> Background:
    """Returns when the first reports are being sent, which is after the files have been read."""
    started = Background(
        "REPLAY", "tool", "python", "-m", "skystream_ingest.replay",
        "--speed", str(speed), "--duration-s", str(seconds),
        *[f"/data/recorded/{name}" for name in files],
    )
    started.wait_for("REPLAY_STARTED")
    return started


def viewers(seconds: int, rate: int = 0, watchers: int = 0, aircraft: list[str] | None = None) -> Background:
    settings = {
        "SECONDS": seconds, "RATE": rate, "WATCHERS": watchers, "AIRCRAFT": ",".join(aircraft or []),
    }
    options = [part for key, value in settings.items() for part in ("-e", f"{key}={value}")]
    return Background("K6", "k6", "run", "--quiet", "--no-color", "--no-usage-report", *options, "/k6/viewers.js")


def aircraft_in_texas(limit: int = 200) -> list[str]:
    body = fetch(API + "/api/v1/aircraft?bbox=-99.5,29.5,-94.5,34.5")
    return [a["icao24"] for a in json.loads(body or '{"aircraft":[]}')["aircraft"]][:limit]


def metrics() -> str:
    text = fetch(API + "/actuator/prometheus", timeout=15)
    if text is None:
        fail("The API stopped answering. See: docker logs skystream-load-api-1")
    return text  # type: ignore[return-value]


def warm_up(files: list[str], seconds: int = 60) -> None:
    """Fills the database and Redis, and lets Java compile its hot code, before measuring."""
    say(f"warming up for {seconds} s")
    background = replay(10, seconds, files)
    viewers(seconds, rate=10, watchers=5).result()
    background.result()
    if wait_for_no_lag() is None:
        fail("The services do not catch up after the warm-up; the machine is too slow or too busy.")


# ---- the three tests -------------------------------------------------------------------------


def freshness(speeds: list[float], seconds: int, watchers: int, files: list[str]) -> dict:
    start_stack()
    warm_up(files, min(60, seconds))
    runs = []
    for speed in speeds:
        # At most 100 minutes of recording per run: it is held in memory while it is replayed.
        length = int(min(seconds, 6000 / speed))
        say(f"{speed:g}x for {length} s, {watchers} open maps")
        background = replay(speed, length, files)
        restarts_before = restarts()
        before = metrics()
        monitor = Monitor()
        load = viewers(length, watchers=watchers)
        sent = background.result()
        drain = wait_for_no_lag()
        monitor.stop()
        after = metrics()
        client = load.result()
        crashed = [name for name, n in restarts().items() if n > restarts_before[name]]
        run = {
            "speed": speed,
            "seconds": length,
            "replay": sent,
            "reports_per_second": round(sent["delivered"] / max(sent["seconds"], 1)),
            "server_delay_ms": percentiles(before, after, "skystream_api_live_server_delay"),
            "arrival_ms": client["arrival_ms"],
            "browser_delay_ms": percentiles(before, after, "skystream_api_live_browser_delay"),
            "max_lag": monitor.max_lag(),
            "drain_s": drain,
            "keeps_up": drain is not None and drain <= 10 and sent["max_late_s"] < 2
            and not crashed,
            "restarted": crashed,
            "connections_cut": client["connections_cut"],
            "containers": monitor.containers(),
            "lag_every_second": monitor.lag,
        }
        runs.append(run)
        say(
            f"  {run['reports_per_second']}/s, server delay {show(run['server_delay_ms'])} ms, "
            f"caught up {drain} s after the end"
        )
        if crashed:
            say(f"  crashed and restarted: {', '.join(crashed)} (out of memory? see docker logs)")
        if drain is None:
            say("  did not catch up in time: higher speeds are skipped")
            break
    return {"watchers": watchers, "runs": runs}


def cache(speed: float, seconds: int, rate: int, files: list[str]) -> dict:
    """Two runs that differ only in the cache switch. Each starts with an empty stack and gets the
    same data in the same order: a board query reads the last 10 minutes, so on one shared stack
    the second run would have had more rows to read than the first."""
    runs = {}
    for on in (False, True):
        name = "on" if on else "off"
        say(f"cache {name}: {rate} requests a second for {seconds} s during a {speed:g}x replay")
        start_stack(cache=on)
        warm_up(files, 120)
        popular = aircraft_in_texas()
        if not popular:
            fail("No aircraft over Texas after the warm-up; choose other files with --files.")
        background = replay(speed, seconds + 45, files)
        viewers(20, rate=rate, aircraft=popular).result()  # not counted
        before = metrics()
        result = viewers(seconds, rate=rate, aircraft=popular).result()
        after = metrics()
        background.result()
        count = {
            kind: total(after, "skystream_api_cache_requests_total", result=kind)
            - total(before, "skystream_api_cache_requests_total", result=kind)
            for kind in ("hit", "miss", "bypass", "error")
        }
        lookups = count["hit"] + count["miss"] + count["error"]
        runs[name] = {
            **result,
            "cache_requests": count,
            "hit_rate_percent": round(100 * count["hit"] / lookups, 1) if lookups else None,
        }
        say(f"  board {show(result['board_ms'])} ms, track {show(result['track_ms'])} ms")
    return {"speed": speed, "seconds": seconds, "rate_per_second": rate, "runs": runs}


def resilience(speed: float, files: list[str], pause_s: int = 25, down_s: int = 5) -> dict:
    start_stack()
    victims = [*SERVICES, "redis", "timescaledb", "kafka"]
    seconds = pause_s * (len(victims) + 2)
    say(f"{speed:g}x for {seconds} s; every {pause_s} s one service is killed for {down_s} s")
    background = replay(speed, seconds, files)
    time.sleep(pause_s)
    for service in victims:
        next_at = time.monotonic() + pause_s
        say(f"  kill {service}")
        compose("kill", service)  # SIGKILL: no chance to finish or to say goodbye
        time.sleep(down_s)
        compose("start", service)
        time.sleep(max(0.0, next_at - time.monotonic()))
    sent = background.result()
    say("replay finished; waiting until everything is read")
    drain = wait_for_no_lag(300)
    if drain is None:
        say(f"  not everything was read within 300 s: {lag_now()}")
    time.sleep(15)  # the alert-writer reads another topic, so its lag is not in the list above
    check = compose(
        "run", "--rm", "-T", "tool", "python", "-m", "skystream_ingest.verify_run",
        "--airports", "/data/ourairports/airports.csv", "--runways", "/data/ourairports/runways.csv",
        check=False,
    )
    lines = [l for l in check.stdout.splitlines() if l.startswith("VERIFY ")]
    if not lines:
        fail(f"The check did not run:\n{check.stdout[-1000:]}\n{check.stderr[-3000:]}")
    found = json.loads(lines[0][7:])
    say(f"  {'nothing lost, nothing twice' if found['ok'] else 'DIFFERENCES'}: {lines[0][7:]}")
    return {
        "speed": speed, "seconds": seconds, "killed": victims, "down_s": down_s,
        "replay": sent, "drain_s": drain, "verify": found,
    }


# ---- results ---------------------------------------------------------------------------------


def show(values: dict | None) -> str:
    """'p50 / p95 / p99', from our histograms or from k6."""
    if not values:
        return "–"
    picked = [values.get("p50", values.get("med")), values.get("p95", values.get("p(95)")),
              values.get("p99", values.get("p(99)"))]
    return " / ".join("–" if v is None else f"{v:.0f}" for v in picked)


def output(*command: str) -> str:
    done = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    return done.stdout.strip()


def environment(files: list[str]) -> dict:
    info = json.loads(output("docker", "info", "--format", "{{json .}}") or "{}")
    return {
        "started_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "commit": output("git", "rev-parse", "--short", "HEAD"),
        "uncommitted_changes": bool(output("git", "status", "--porcelain", "--untracked-files=no")),
        "machine": output("sysctl", "-n", "machdep.cpu.brand_string") or platform.processor() or platform.machine(),
        "docker_cpus": info.get("NCPU"),
        "docker_memory_gb": round(info.get("MemTotal", 0) / 1024**3, 1),
        "files": files,
    }


def markdown(env: dict, results: dict) -> str:
    out = [
        f"# Load test {env['started_utc']}", "",
        f"Commit {env['commit']}{' plus uncommitted changes' if env['uncommitted_changes'] else ''}. "
        f"{env['machine']}, Docker with {env['docker_cpus']} CPUs and {env['docker_memory_gb']} GB. "
        "Everything, including the load generators, ran on this one machine.",
        f"Data: {', '.join(env['files'])}, replayed with fresh timestamps.", "",
    ]
    if "freshness" in results:
        r = results["freshness"]
        out += [
            "## Freshness and throughput", "",
            f"Each speed ran with {r['watchers']} open maps. Delays are p50 / p95 / p99 in ms, "
            "from the moment SkyStream received a report. They leave out the source's own polling interval.", "",
            "| Speed | Seconds | Reports/s | To sending (API) | To arrival (k6) | To arrival (browser) | Largest lag | Caught up after | Keeps up |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        for run in r["runs"]:
            worst = max(run["max_lag"], key=run["max_lag"].get)
            late = run["replay"]["max_late_s"]
            out.append(
                f"| {run['speed']:g}x | {run['seconds']} | {run['reports_per_second']} | {show(run['server_delay_ms'])} | "
                f"{show(run['arrival_ms'])} | {show(run['browser_delay_ms'])} | "
                f"{run['max_lag'][worst]} ({worst}) | "
                f"{'more than ' + str(DRAIN_LIMIT_S) if run['drain_s'] is None else run['drain_s']} s | "
                f"{'yes' if run['keeps_up'] else 'no'}"
                f"{' (restarted: ' + ', '.join(run['restarted']) + ')' if run['restarted'] else ''}"
                f"{f' (the replay tool was {late} s late)' if late >= 2 else ''} |"
            )
        last = r["runs"][-1]
        out += [
            "", f"Containers at {last['speed']:g}x (100% is one CPU):", "",
            "| Container | CPU average | CPU max | Memory max |", "|---|---|---|---|",
        ]
        out += [
            f"| {name} | {c['cpu_avg_percent']}% | {c['cpu_max_percent']}% | {c['memory_max_mb']} MB |"
            for name, c in last["containers"].items()
        ]
        out.append("")
    if "cache" in results:
        r = results["cache"]
        out += [
            "## Cache on and off", "",
            f"{r['rate_per_second']} requests a second at a fixed rate for {r['seconds']} s, during a "
            f"{r['speed']:g}x replay. Response times are p50 / p95 / p99 in ms.", "",
            "| Cache | Hit rate | Airport board | Flight track | Failed | Not sent in time |", "|---|---|---|---|---|---|",
        ]
        out += [
            f"| {name} | {'–' if run['hit_rate_percent'] is None else str(run['hit_rate_percent']) + '%'} | "
            f"{show(run['board_ms'])} | {show(run['track_ms'])} | {run['failed_requests']} | {run['dropped_iterations']} |"
            for name, run in r["runs"].items()
        ]
        out.append("")
    if "resilience" in results:
        r, v = results["resilience"], results["resilience"]["verify"]
        out += [
            "## Resilience", "",
            f"During a {r['speed']:g}x replay each of these was killed (SIGKILL) and started again after "
            f"{r['down_s']} s: {', '.join(r['killed'])}.", "",
            "| Table | Expected | Stored | Missing | Unexpected or twice |", "|---|---|---|---|---|",
        ]
        out += [
            f"| {t} | {v[t]['expected']} | {v[t]['stored']} | {v[t]['missing']} | {v[t]['unexpected']} |"
            for t in ("positions", "alerts")
        ]
        out += [
            "", f"Published {v['messages']} reports; the replay tool dropped {r['replay']['dropped']} and lost "
            f"{r['replay']['lost']} while Kafka was down. Result: {'pass' if v['ok'] else 'FAIL'}.", "",
        ]
    return "\n".join(out)


def save(env: dict, results: dict, name: str) -> None:
    RESULTS.mkdir(exist_ok=True)
    stamp = env["started_utc"].replace(":", "").replace("-", "")[:13]
    path = RESULTS / f"{stamp}-{env['commit']}-{name}"
    path.with_suffix(".json").write_text(json.dumps({"environment": env, **results}, indent=1) + "\n")
    path.with_suffix(".md").write_text(markdown(env, results))
    say(f"saved {path.relative_to(ROOT)}.md and .json")


def main() -> None:
    parser = argparse.ArgumentParser(description="Measures SkyStream. See loadtest/README.md.")
    parser.add_argument("test", choices=["quick", "freshness", "cache", "resilience", "all", "clean"])
    parser.add_argument("--speeds", default="1,5,10,20,50", help="for freshness")
    parser.add_argument("--seconds", type=int, default=300, help="length of each measurement")
    parser.add_argument("--watchers", type=int, default=20, help="open maps during freshness")
    parser.add_argument("--rate", type=int, default=30, help="requests a second for cache")
    parser.add_argument("--files", nargs="+", default=RECORDING, help="names in data/recorded/")
    args = parser.parse_args()
    os.chdir(ROOT)
    if args.test == "clean":
        compose("down", "-v", "--remove-orphans")
        return say("removed the test stack and its data")
    check_ready(args.files)
    env = environment(args.files)
    results: dict = {}
    if args.test == "quick":
        results["freshness"] = freshness([10], 40, 5, args.files)
        results["cache"] = cache(10, 30, 10, args.files)
        results["resilience"] = resilience(10, args.files, pause_s=15)
    if args.test in ("freshness", "all"):
        speeds = [float(s) for s in args.speeds.split(",")]
        results["freshness"] = freshness(speeds, args.seconds, args.watchers, args.files)
        save(env, results, args.test)  # so that a later failure does not lose it
    if args.test in ("cache", "all"):
        results["cache"] = cache(10, args.seconds, args.rate, args.files)
        save(env, results, args.test)
    if args.test in ("resilience", "all"):
        results["resilience"] = resilience(10, args.files)
    save(env, results, args.test)
    compose("down", "-v", "--remove-orphans")
    print("\n" + markdown(env, results))


if __name__ == "__main__":
    main()
