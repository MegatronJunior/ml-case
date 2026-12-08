"""Client-side active probes. All measurements use the same local SOCKS5."""

import json
import math
import os
import re
import statistics
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from common import DEST_PORT, MAX_DOWNLOAD, SOCKS_PORT, integer, now, number

PHASES = ("idle", "loaded", "recovery")
CONTROL = ("before", "after")
METRICS = (
    "mean_ms",
    "median_ms",
    "p95_ms",
    "min_ms",
    "std_ms",
    "ttfb_median_ms",
    "error_fraction",
    "success_count",
)
FEATURES = tuple(f"{phase}_{metric}" for phase in PHASES for metric in METRICS) + (
    "download_bytes",
    "download_seconds",
    "download_goodput_mbps",
    "loaded_minus_idle_median_ms",
    "recovery_minus_loaded_median_ms",
)
METHOD = {
    "before_count": 4,
    "idle_count": 16,
    "loaded_max_count": 30,
    "recovery_count": 16,
    "after_count": 4,
    "interval": 0.5,
    "phase_seconds": 0,
    "http_timeout": 3,
    "connect_timeout": 2,
    "download_timeout": 18,
    "download_bytes": 8 * 1024**2,
    "settle": 1.5,
    "cooldown": 1,
    "retries": 3,
    "ssh_window": 180,
    "retry_delay": 5,
}


def method(overrides):
    if not isinstance(overrides, dict) or set(overrides) - METHOD.keys():
        raise ValueError("Неизвестный параметр методики")
    values = {**METHOD, **overrides}
    for key, value in values.items():
        if key.endswith("_count"):
            integer(value, 2, 1000)
        elif key == "download_bytes":
            integer(value, 1, MAX_DOWNLOAD)
        elif key == "retries":
            integer(value, 0, 20)
        elif key in {"interval", "phase_seconds", "settle", "cooldown", "retry_delay"}:
            number(value, 0, 300)
        else:
            number(value, 0.05, 600)
    if values["connect_timeout"] > min(values["http_timeout"], values["download_timeout"]):
        raise ValueError("connect_timeout должен помещаться в тайм-ауты запросов")
    return values


def percentile(values, p):
    values = sorted(values)
    i = p * (len(values) - 1)
    low = math.floor(i)
    return values[low] + (i - low) * (values[math.ceil(i)] - values[low])


def phase_stats(events):
    times = [e["seconds"] * 1000 for e in events if e["ok"]]
    ttfb = [
        e["ttfb_seconds"] * 1000 for e in events if e["ok"] and e["ttfb_seconds"] is not None
    ]
    return {
        "mean_ms": statistics.mean(times) if times else None,
        "median_ms": statistics.median(times) if times else None,
        "p95_ms": percentile(times, 0.95) if len(times) >= 2 else None,
        "min_ms": min(times) if times else None,
        "std_ms": statistics.pstdev(times) if len(times) >= 2 else None,
        "ttfb_median_ms": statistics.median(ttfb) if ttfb else None,
        "error_fraction": 1 - len(times) / len(events) if events else None,
        "success_count": len(times),
    }


def features(events):
    values = {}
    for phase in PHASES:
        group = [e for e in events if e["phase"] == phase and e["kind"] == "http"]
        values.update({f"{phase}_{name}": val for name, val in phase_stats(group).items()})
    (download,) = (e for e in events if e["kind"] == "download")
    duration, nbytes = download["seconds"], download["bytes"]
    values.update(
        download_bytes=nbytes,
        download_seconds=duration,
        download_goodput_mbps=nbytes * 8 / duration / 1e6 if duration > 0 else None,
    )
    for first, second in (("loaded", "idle"), ("recovery", "loaded")):
        a, b = values[f"{first}_median_ms"], values[f"{second}_median_ms"]
        values[f"{first}_minus_{second}_median_ms"] = (
            a - b if a is not None and b is not None else None
        )
    return values


def curl_version():
    first = subprocess.check_output(["curl", "--version"], text=True).splitlines()[0]
    version = re.search(r"^curl (\d+)\.(\d+)\.(\d+)", first)
    if not version or tuple(map(int, version.groups())) < (7, 72, 0):
        raise ValueError(f"Требуется curl ≥ 7.72: {first}")
    return first


def probe(probe_ip, settings, phase, size=None, started=None):
    kind = "download" if size is not None else "http"
    endpoint = f"/data?bytes={size}" if size is not None else "/health"
    timeout = settings["download_timeout"] if size is not None else settings["http_timeout"]
    args = [
        "curl",
        "--disable",
        "--silent",
        "--show-error",
        "--noproxy",
        "",
        "--proxy",
        f"socks5h://127.0.0.1:{SOCKS_PORT}",
        "--proto",
        "=http",
        "--connect-timeout",
        str(settings["connect_timeout"]),
        "--max-time",
        str(timeout),
        "--output",
        os.devnull,
        "--write-out",
        "%{json}",
        f"http://{probe_ip}:{DEST_PORT}{endpoint}",
    ]
    at = now()
    clock = time.monotonic()
    with subprocess.Popen(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as process:
        if started:
            started.set()
        try:
            stdout, stderr = process.communicate(timeout=timeout + 2)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
        elapsed = time.monotonic() - clock
    try:
        meta = json.loads(stdout)
        http, downloaded = int(meta["http_code"]), int(meta["size_download"])
        seconds = float(meta["time_total"])
        ttfb = float(meta["time_starttransfer"]) or None
    except (ValueError, KeyError, TypeError):
        http, downloaded, seconds, ttfb = 0, 0, elapsed, None
    expected = size if size is not None else len(b"ml-netlab\n")
    ok = process.returncode == 0 and http == 200 and downloaded == expected
    return {
        "at": at,
        "phase": phase,
        "kind": kind,
        "ok": ok,
        "http_code": http,
        "curl_code": process.returncode,
        "bytes": downloaded,
        "seconds": seconds,
        "ttfb_seconds": ttfb,
        "process_seconds": elapsed,
        "error": None if ok else (stderr.strip()[:500] or "HTTP/размер ответа"),
    }


def series(phase, settings, request, record):
    start = time.monotonic()
    count = 0
    while (
        count < settings[f"{phase}_count"]
        or time.monotonic() - start < settings["phase_seconds"]
    ):
        if count:
            time.sleep(settings["interval"])
        record(request(phase))
        count += 1
    return {"seconds": time.monotonic() - start, "count": count}


def loaded(settings, request, record, download_request):
    start = time.monotonic()
    ready = threading.Event()

    def download():
        try:
            row = download_request(ready)
            record(row)
            return row
        finally:
            ready.set()

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(download)
        ready.wait()
        count = 0
        while count < settings["loaded_max_count"] and not future.done():
            record(request("loaded"))
            count += 1
            if count < settings["loaded_max_count"]:
                try:
                    future.result(timeout=settings["interval"])
                except TimeoutError:
                    pass
        result = future.result()
    return {"seconds": time.monotonic() - start, "count": count, "download_ok": result["ok"]}
