"""Completed JSON is authoritative; attempts, CSV and checkpoint are recoverable."""

import csv
import hashlib
import io
import os
import threading
import uuid
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from client.measure import FEATURES, features, method
from client import reserve
from common import (
    CLASSES,
    COMPETING_VERSION,
    SCHEMA,
    SPLITS,
    atomic,
    class_names,
    integer,
    load,
    now,
    ranges,
    save,
    scenario,
    session_name,
    uid,
)
from competing import evaluate

LABELS = (
    "row",
    "run_id",
    "session_id",
    "split",
    "label",
    "class",
    "control_quality",
    "before_success",
    "after_success",
    "download_ok",
    "attempt",
    "started_at",
    "finished_at",
    "elapsed_seconds",
    "traffic_bytes",
    "provider",
    "note",
)


@contextmanager
def session_lock(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "session.lock").open("a+b") as stream:
        if os.name == "nt":
            import msvcrt

            if stream.seek(0, 2) == 0:
                stream.write(b"\0")
                stream.flush()
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


class Attempt:
    def __init__(self, directory, run_id, token):
        self.path = directory / "attempts" / run_id / token
        self.path.mkdir(parents=True, exist_ok=False)
        self.lock = threading.Lock()
        self.index = 0
        self.events = []
        self.state = {
            "run_id": run_id,
            "token": token,
            "started_at": now(),
            "state": "in_progress",
        }
        save(self.path / "state.json", self.state)

    def record(self, row):
        with self.lock:
            self.index += 1
            row = {**row, "event_index": self.index}
            save(self.path / "events" / f"{self.index:06d}.json", row)
            self.events.append(row)

    def finish(self, state, **details):
        self.state.update(state=state, ended_at=now(), **details)
        save(self.path / "state.json", self.state)


def attempts(directory, run_id):
    return sorted((directory / "attempts" / run_id).glob("*/state.json"))


def csv_string(columns, rows):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue()


def initial_files_digest(directory):
    digest = hashlib.sha256()
    for name in ("plan.json", "method.json"):
        digest.update((directory / name).read_bytes())
    return digest.hexdigest()


def verify_plan(plan):
    session_name(plan["session"])
    namespace = uuid.UUID(uid(plan["session_id"]))
    size = integer(plan["per_class"], 1, 100_000)
    if plan["schema"] != SCHEMA or plan["split"] not in SPLITS or type(plan["seed"]) is not int:
        raise ValueError("Неизвестный формат плана")
    ranges(plan["ranges"])
    counts = Counter()
    for i, run in enumerate(plan["runs"], 1):
        if run["index"] != i or run["run_id"] != str(uuid.uuid5(namespace, str(i))):
            raise ValueError("Нарушена последовательность UUID экспериментов")
        spec = scenario(
            {key: value for key, value in run.items() if key not in {"index", "run_id"}}
        )
        counts[spec["label"]] += 1
    if counts != {label: size for label in range(len(CLASSES))}:
        raise ValueError("План не сбалансирован или повреждён")
    reserve.verify(plan)


def results(directory):
    plan = load(directory / "plan.json")
    metadata = load(directory / "session.json")
    if metadata["initial_sha256"] != initial_files_digest(directory):
        raise ValueError("Сохранённые план или методика изменились")
    verify_plan(plan)
    names = class_names(plan)
    version = plan.get("methodology_version", 1)
    method(load(directory / "method.json"))
    records = {p.stem: load(p) for p in (directory / "completed").glob("*.json")}
    candidates = reserve.candidates(plan)
    ids = {run["run_id"] for run in candidates}
    if records.keys() - ids:
        raise ValueError("Найдены завершённые записи вне сохранённого плана")
    ordered = []
    for run in candidates:
        run_id = run["run_id"]
        if run_id not in records:
            continue
        row = records[run_id]
        token = uid(row["attempt"])
        expected_spec = {k: v for k, v in run.items() if k not in {"run_id", "index"}}
        evidence = row["server"]["evidence"]
        if (
            row["run_id"] != run_id
            or row["session_id"] != plan["session_id"]
            or row["split"] != plan["split"]
            or row["label"] != run["label"]
            or row["class"] != names[run["label"]]
            or evidence["run"] != run_id
            or evidence["spec"] != expected_spec
            or evidence["phase"] != "after"
            or row["server"]["deployment"] != metadata["deployment"]
            or row["features"] != features(row["events"])
        ):
            raise ValueError(f"Несогласованная запись {run_id}")
        if version == COMPETING_VERSION:
            if (
                metadata.get("methodology_version") != version
                or evidence.get("methodology_version") != version
            ):
                raise ValueError(f"Версия методологии не подтверждена для {run_id}")
            if row["label"] == 1:
                ground_truth = evaluate(
                    expected_spec,
                    evidence["shape"],
                    evidence["loaded_samples"],
                    evidence["generator_checks"],
                )
                if (
                    not ground_truth["confirmed"]
                    or ground_truth != evidence["competing_traffic"]
                    or ground_truth["peak_queue_packets"] != evidence["peak_loaded_qlen"]
                    or any(
                        evidence["loaded_delta"][key] != value
                        for key, value in ground_truth["delta"].items()
                    )
                ):
                    raise ValueError(
                        f"Воздействие competing_traffic не подтверждено для {run_id}"
                    )
        count = Counter((e["phase"], e["kind"]) for e in row["events"])
        if any(
            row["phases"][phase]["count"] != count[phase, "http"]
            for phase in ("before", "idle", "loaded", "recovery", "after")
        ):
            raise ValueError(f"Несогласованное количество измерений {run_id}")
        journal = directory / "attempts" / run_id / token / "events"
        raw = [load(p) for p in sorted(journal.glob("*.json"))]
        if raw != row["events"] or [e["event_index"] for e in raw] != list(
            range(1, len(raw) + 1)
        ):
            raise ValueError(f"Исходные измерения отсутствуют или изменены: {run_id}")
        ordered.append(row)
    if "reserve" in plan and any(
        n > plan["per_class"] for n in Counter(r["label"] for r in ordered).values()
    ):
        raise ValueError("Число подтверждённых записей превысило квоту класса")
    return plan, ordered


def tables(rows):
    return {
        "features.csv": csv_string(FEATURES, (r["features"] for r in rows)),
        "labels.csv": csv_string(
            LABELS, ({k: i if k == "row" else r[k] for k in LABELS} for i, r in enumerate(rows))
        ),
    }


def rebuild(directory, rows):
    for name, body in tables(rows).items():
        atomic(directory / name, body)


def recover_attempts(directory, rows):
    for row in rows:
        file = directory / "attempts" / row["run_id"] / row["attempt"] / "state.json"
        state = load(file)
        if state["state"] != "completed":
            save(file, {**state, "state": "completed", "ended_at": row["finished_at"]})


def verify_csv(directory, rows):
    for name, expected in tables(rows).items():
        file = directory / name
        if not file.exists() or file.read_bytes() != expected.encode("utf-8"):
            raise ValueError(
                f"{name} отсутствует или не соответствует JSON. Используйте --repair-csv."
            )


def checkpoint(directory, plan, rows, traffic=None, status="in_progress"):
    if traffic is not None:
        save(directory / "traffic.json", traffic)
    save(
        directory / "checkpoint.json",
        {
            "session_id": plan["session_id"],
            "planned": len(plan["runs"]),
            "completed": len(rows),
            "completed_ids": [row["run_id"] for row in rows],
            "updated_at": now(),
            "status": status,
        },
    )
