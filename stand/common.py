"""Versioned experiment parameters and durable JSON."""

import json
import math
import os
import random
import re
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

XRAY_VERSION = "26.11.9"
XRAY_IMAGE = f"ghcr.io/xtls/xray-core:{XRAY_VERSION}"
PROBE_IMAGE = "python:3.11.14-slim-bookworm"
DEST_PORT = 8080
XRAY_PORT = 8443
UDP_PORT = 19001
SOCKS_PORT = 10808
MAX_DOWNLOAD = 128 * 1024**2
CLASSES = ("no_injected_fault", "congestion", "noncongestion_loss", "rate_limit")
COMPETING_VERSION = 2
METHODOLOGY_VERSIONS = (1, COMPETING_VERSION)
UDP_PAYLOAD_BYTES = 1200
UDP_IPV4_BYTES = UDP_PAYLOAD_BYTES + 28
SPLITS = ("pilot", "train", "validation", "test", "external_test")
SCHEMA = 1
DEFAULT_RANGES = {
    "base_mbps": [8, 12, 16, 20],
    "queue_packets": [40, 80, 120, 200],
    "background_pct": [0, 15],
    "congestion_pct": [75, 120],
    "loss_pct": [0.5, 6],
    "correlation_pct": [0, 25, 50, 75],
    "limit_pct": [35, 65],
}
RANGE_LIMITS = {
    "base_mbps": (1, 20),
    "queue_packets": (4, 1000),
    "background_pct": (0, 15),
    "congestion_pct": (60, 120),
    "loss_pct": (0.01, 20),
    "correlation_pct": (0, 99),
    "limit_pct": (10, 95),
}
UNIFORM = {"background_pct", "congestion_pct", "loss_pct", "limit_pct"}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def atomic(path, content):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        sync_directory(path.parent)
    finally:
        Path(temp).unlink(missing_ok=True)


def sync_directory(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def save(path, value):
    atomic(path, json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def number(value, lower, upper):
    if (
        type(value) not in (int, float)
        or not math.isfinite(value)
        or not lower <= value <= upper
    ):
        raise ValueError(f"Ожидалось число от {lower} до {upper}, получено {value!r}")
    return value


def integer(value, lower, upper):
    if type(value) is not int:
        raise ValueError(f"Ожидалось целое число, получено {value!r}")
    return number(value, lower, upper)


def ranges(overrides=None):
    allowed = DEFAULT_RANGES.keys() | {"congestion_levels_pct"}
    if overrides is not None and (not isinstance(overrides, dict) or set(overrides) - allowed):
        raise ValueError("Неизвестные ключи диапазонов")
    merged = {**DEFAULT_RANGES, **(overrides or {})}
    for key, values in merged.items():
        if not isinstance(values, list) or not values:
            raise ValueError(f"{key}: требуется непустой список")
        if key == "congestion_levels_pct":
            continue
        for value in values:
            check = integer if key == "queue_packets" else number
            check(value, *RANGE_LIMITS[key])
        if key in UNIFORM and (len(values) != 2 or values[0] > values[1]):
            raise ValueError(f"{key}: требуется диапазон [минимум, максимум]")
    for level in merged.get("congestion_levels_pct", ()):
        number(level, *merged["congestion_pct"])
    return merged


def scenario(value):
    expected = {
        "label",
        "base_mbps",
        "queue_packets",
        "background_pct",
        "loss_pct",
        "correlation_pct",
        "limit_pct",
    }
    if not isinstance(value, dict) or value.keys() != expected:
        raise ValueError("Неполные или неизвестные параметры сценария")
    label = integer(value["label"], 0, 3)
    number(value["base_mbps"], *RANGE_LIMITS["base_mbps"])
    integer(value["queue_packets"], *RANGE_LIMITS["queue_packets"])
    background = "congestion_pct" if label == 1 else "background_pct"
    number(value["background_pct"], *RANGE_LIMITS[background])
    number(value["loss_pct"], *(RANGE_LIMITS["loss_pct"] if label == 2 else (0, 0)))
    number(
        value["correlation_pct"], *(RANGE_LIMITS["correlation_pct"] if label == 2 else (0, 0))
    )
    number(value["limit_pct"], *(RANGE_LIMITS["limit_pct"] if label == 3 else (100, 100)))
    return value


def session_name(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", value):
        raise ValueError("Имя сессии: 1–63 латинские буквы, цифры, дефис или подчёркивание")
    return value


def uid(value):
    if not isinstance(value, str) or str(uuid.UUID(value)) != value:
        raise ValueError("Требуется UUID в каноническом формате")
    return value


def class_names(plan):
    if plan.get("methodology_version", 1) == COMPETING_VERSION:
        return (CLASSES[0], "competing_traffic", *CLASSES[2:])
    return CLASSES


def make_plan(name, split, seed, per_class, overrides=None, session_id=None, *, stratify=False):
    session_name(name)
    if split not in SPLITS:
        raise ValueError("Неизвестное назначение сессии")
    integer(per_class, 1, 100_000)
    selected = ranges(overrides)
    levels = selected.get("congestion_levels_pct")
    if levels is not None and len(levels) != per_class:
        raise ValueError(
            "congestion_levels_pct должен задавать уровень для каждого опыта класса"
        )
    rng = random.Random(seed)
    if levels is None and stratify:
        lower, upper = selected["congestion_pct"]
        width = (upper - lower) / 3
        levels = [
            round(rng.uniform(lower + i % 3 * width, lower + (i % 3 + 1) * width), 4)
            for i in range(per_class)
        ]
        rng.shuffle(levels)
    specs = []
    for label in range(len(CLASSES)):
        for i in range(per_class):

            def draw(key):
                return round(rng.uniform(*selected[key]), 4)

            specs.append(
                {
                    "label": label,
                    "base_mbps": rng.choice(selected["base_mbps"]),
                    "queue_packets": rng.choice(selected["queue_packets"]),
                    "background_pct": (
                        levels[i]
                        if label == 1 and levels is not None
                        else draw("congestion_pct" if label == 1 else "background_pct")
                    ),
                    "loss_pct": draw("loss_pct") if label == 2 else 0,
                    "correlation_pct": (
                        rng.choice(selected["correlation_pct"]) if label == 2 else 0
                    ),
                    "limit_pct": draw("limit_pct") if label == 3 else 100,
                }
            )
    rng.shuffle(specs)
    namespace = uuid.UUID(uid(session_id)) if session_id else uuid.uuid4()
    return {
        "schema": SCHEMA,
        "session": name,
        "session_id": str(namespace),
        "split": split,
        "seed": seed,
        "per_class": per_class,
        "ranges": selected,
        "runs": [
            {"run_id": str(uuid.uuid5(namespace, str(i))), "index": i, **spec}
            for i, spec in enumerate(specs, 1)
        ],
    }
