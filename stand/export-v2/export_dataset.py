"""Экспорт семи завершённых сессий основного сбора в CSV."""

import argparse
import csv
import io
import json
import sys
from collections import Counter
from pathlib import Path


SESSIONS = (
    ("train-01", "train", 200),
    ("train-02", "train", 200),
    ("train-03", "train", 200),
    ("validation-01", "validation", 100),
    ("validation-02", "validation", 100),
    ("test-01", "test", 100),
    ("test-02", "test", 100),
)
SPLIT_SIZES = {"train": 600, "validation": 200, "test": 200}
LABEL_NAMES = ("no_injected_fault", "competing_traffic", "noncongestion_loss", "rate_limit")
SPEC_COLUMNS = (
    "base_mbps",
    "queue_packets",
    "background_pct",
    "loss_pct",
    "correlation_pct",
    "limit_pct",
)
DELTA_COLUMNS = (
    "vpn_packets",
    "udp_packets",
    "udp_egress_bytes",
    "overlimits",
    "root_bytes",
    "drops",
)
COMPETING_COLUMNS = (
    "confirmed",
    "expected_udp_mbps",
    "observed_udp_mbps",
    "observed_udp_pct_of_base",
    "rate_relative_tolerance",
    "duration_seconds",
    "max_overlap_window_seconds",
    "peak_queue_packets",
    "peak_queue_fraction",
    "legacy_congestion_confirmed",
)


def json_cell(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def metadata_row(row, name, plan_index):
    server = row["server"]
    evidence = server["evidence"]
    competing = evidence.get("competing_traffic", {})
    return {
        "run_id": row["run_id"],
        "session": name,
        "session_id": row["session_id"],
        "split": row["split"],
        "label": row["label"],
        "class": row["class"],
        "methodology_version": evidence["methodology_version"],
        "plan_index": plan_index,
        "attempt_id": row["attempt"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "elapsed_seconds": row["elapsed_seconds"],
        **{key: evidence["spec"][key] for key in SPEC_COLUMNS},
        "loaded_peak_qlen": evidence["peak_loaded_qlen"],
        **{f"loaded_{key}": evidence["loaded_delta"][key] for key in DELTA_COLUMNS},
        **{f"competing_{key}": competing.get(key) for key in COMPETING_COLUMNS},
        "server_json": json_cell(server),
    }


def collect(project, feature_names):
    from client.reserve import candidates
    from client.storage import results, verify_csv
    from common import class_names, load

    splits = {name: [] for name in SPLIT_SIZES}
    meta = []
    seen = set()
    session_ids = set()
    attempt_ids = set()
    source_method = None
    root = project / "data/method-v2"
    for name, split, size in SESSIONS:
        directory = root / name
        method = (directory / "method.json").read_bytes()
        if source_method is None:
            source_method = method
        elif method != source_method:
            raise ValueError(f"{name}: методика отличается от остальных сессий")
        print(f"Проверка {name}", flush=True)
        plan, rows = results(directory)
        verify_csv(directory, rows)
        checkpoint = load(directory / "checkpoint.json")
        run_ids = [row["run_id"] for row in rows]
        labels = Counter(row["label"] for row in rows)
        if (
            plan["session"] != name
            or plan["split"] != split
            or plan["methodology_version"] != 2
            or class_names(plan) != LABEL_NAMES
            or plan["session_id"] in session_ids
            or len(rows) != size
            or len(plan["runs"]) != size
            or labels != dict.fromkeys(range(4), size // 4)
            or checkpoint["status"] != "completed"
            or checkpoint["session_id"] != plan["session_id"]
            or checkpoint["planned"] != size
            or checkpoint["completed"] != size
            or checkpoint["completed_ids"] != run_ids
        ):
            raise ValueError(f"{name}: несогласованная сессия или контрольная точка")
        session_ids.add(plan["session_id"])
        indices = {run["run_id"]: run["index"] for run in candidates(plan)}
        for row in rows:
            run_id, attempt_id = row["run_id"], row["attempt"]
            state = load(directory / "attempts" / run_id / attempt_id / "state.json")
            if (
                run_id in seen
                or attempt_id in attempt_ids
                or set(row["features"]) != set(feature_names)
                or (state["state"], state["run_id"], state["token"])
                != ("completed", run_id, attempt_id)
            ):
                raise ValueError(f"{name}: повтор или несогласованная запись {run_id}")
            seen.add(run_id)
            attempt_ids.add(attempt_id)
            splits[split].append(
                {"run_id": run_id, "split": split, "label": row["label"], **row["features"]}
            )
            meta.append(metadata_row(row, name, indices[run_id]))
    for split, expected in SPLIT_SIZES.items():
        if len(splits[split]) != expected or Counter(
            row["label"] for row in splits[split]
        ) != dict.fromkeys(range(4), expected // 4):
            raise ValueError(f"{split}: неверный размер или баланс классов")
    return splits, meta


def main():
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=here.parent)
    parser.add_argument("--output", type=Path, default=here)
    parser.add_argument(
        "--verify", action="store_true", help="сверить уже сохранённые CSV побайтно"
    )
    args = parser.parse_args()
    project, output = args.project.resolve(), args.output.resolve()
    if output.is_relative_to(project / "data") or output == project:
        parser.error("Укажите отдельный каталог для экспорта вне исходных данных")
    sys.path.insert(0, str(project))
    from client.measure import FEATURES
    from client.storage import csv_string
    from common import atomic

    if len(FEATURES) != 29:
        raise ValueError("Ожидалось 29 исходных признаков")
    splits, metadata = collect(project, FEATURES)
    rows = [row for split in SPLIT_SIZES for row in splits[split]]
    ids = [row["run_id"] for row in rows]
    if ids != [row["run_id"] for row in metadata] or len(ids) != 1000 or len(set(ids)) != 1000:
        raise ValueError("Нарушена связь между таблицами по run_id")
    columns = ("run_id", "split", "label", *FEATURES)
    tables = {f"{split}.csv": (columns, split_rows) for split, split_rows in splits.items()}
    tables["dataset.csv"] = (columns, rows)
    tables["metadata.csv"] = (tuple(metadata[0]), metadata)
    for name, (header, content) in tables.items():
        path = output / name
        payload = csv_string(header, content)
        if not args.verify:
            atomic(path, payload)
        if path.read_bytes() != payload.encode("utf-8"):
            raise ValueError(f"CSV отличается от воспроизводимого экспорта: {path}")
        parsed = list(csv.reader(io.StringIO(payload, newline="")))
        if (
            tuple(parsed[0]) != header
            or len(parsed) != len(content) + 1
            or any(len(row) != len(header) for row in parsed)
        ):
            raise ValueError(f"Неверная структура CSV: {path}")
    print(
        json.dumps(
            {
                "rows": len(rows),
                "split_sizes": {k: len(v) for k, v in splits.items()},
                "class_sizes": dict(Counter(row["label"] for row in rows)),
                "empty_feature_values": sum(
                    row[key] is None for row in rows for key in FEATURES
                ),
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
