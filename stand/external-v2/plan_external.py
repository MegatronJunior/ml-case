"""Создание и локальная проверка планов внешнего сбора."""

import argparse
import contextlib
from collections import Counter
from hashlib import file_digest
from io import StringIO
from itertools import product
from pathlib import Path
import sys
from unittest.mock import patch


OVERRIDES = {
    "A": {
        "base_mbps": [10, 14, 18],
        "queue_packets": [60, 100, 160],
        "correlation_pct": [0, 10, 35, 65],
    },
    "B-weak": {"loss_pct": [0.1, 0.4], "limit_pct": [70, 80]},
    "B-strong": {"loss_pct": [6.2, 8.0], "limit_pct": [20, 30]},
}
PILOTS = {
    "A": "external-a-pilot",
    "B-weak": "external-b-weak-pilot",
    "B-strong": "external-b-strong-pilot",
}
SCHEDULE = (
    ("external-a-pilot", "A", "pilot", 0, 2, 2026120801),
    ("external-b-weak-pilot", "B-weak", "pilot", 0, 2, 2026120802),
    ("external-b-strong-pilot", "B-strong", "pilot", 0, 2, 2026120803),
    ("external-a-01", "A", "external_test", 1, 12, 2026120804),
    ("external-b-weak-01", "B-weak", "external_test", 1, 6, 2026120805),
    ("external-b-strong-01", "B-strong", "external_test", 1, 6, 2026120806),
    ("external-b-weak-02", "B-weak", "external_test", 2, 6, 2026120807),
    ("external-b-strong-02", "B-strong", "external_test", 2, 7, 2026120808),
    ("external-a-02", "A", "external_test", 2, 13, 2026120809),
)


def digest(path):
    with path.open("rb") as file:
        return file_digest(file, "sha256").hexdigest()


def inspect_main(project):
    from client.reserve import candidates
    from common import load

    campaign = load(project / "ops/campaign.json")
    root = project / "data/method-v2"
    methods = []
    ranges = []
    ids, seeds, session_ids = set(), set(), set()
    files = [
        "export-v2.zip",
        "METHODOLOGY_V2.md",
        "ops/campaign.json",
        "client/measure.py",
        "client/collect.py",
        "client/storage.py",
        "client/reserve.py",
        "client/audit.py",
        "common.py",
        "competing.py",
        "server/lab.py",
        "server/network.py",
        "server/probe.py",
    ]
    main = [
        item["name"] for item in campaign if item["split"] in {"train", "validation", "test"}
    ]
    if len(main) != 7:
        raise ValueError("Ожидалось семь исходных сессий")
    for folder in sorted(root.iterdir()):
        if not (folder / "plan.json").is_file():
            continue
        plan = load(folder / "plan.json")
        ids.update(run["run_id"] for run in candidates(plan))
        seeds.add(plan["seed"])
        session_ids.add(plan["session_id"])
        if folder.name in main:
            checkpoint = load(folder / "checkpoint.json")
            if (
                plan["methodology_version"] != 2
                or checkpoint["status"] != "completed"
                or checkpoint["completed"] != len(plan["runs"])
            ):
                raise ValueError(f"{folder.name}: не завершена исходная сессия v2")
            methods.append((folder / "method.json").read_bytes())
            ranges.append(plan["ranges"])
            files.extend(
                f"data/method-v2/{folder.name}/{name}"
                for name in (
                    "plan.json",
                    "method.json",
                    "session.json",
                    "features.csv",
                    "labels.csv",
                    "checkpoint.json",
                )
            )
    if (
        len(methods) != 7
        or any(m != methods[0] for m in methods)
        or any(r != ranges[0] for r in ranges)
    ):
        raise ValueError("Семь исходных сессий должны иметь общие диапазоны и протокол")
    for folder in (project / "data").glob("*/plan.json"):
        plan = load(folder)
        ids.update(run["run_id"] for run in candidates(plan))
        seeds.add(plan["seed"])
        session_ids.add(plan["session_id"])
    return (
        methods[0],
        ranges[0],
        ids,
        seeds,
        session_ids,
        {name: digest(project / name) for name in files},
    )


def check_shape(spec):
    from common import scenario
    from server.network import Namespace, loss_model

    scenario(spec)
    if spec["label"] == 1 and not 75 <= spec["background_pct"] <= 120:
        raise ValueError("Номинальное воздействие выходит за границы competing_traffic")
    if spec["base_mbps"] * spec["background_pct"] / 100 > 24:
        raise ValueError("Номинальная подача превышает предел UDP-генератора")
    rate = round(spec["base_mbps"] * spec["limit_pct"] * 10)
    leaf = {"limit": spec["queue_packets"]}
    if spec["loss_pct"]:
        model, knobs = loss_model(spec)
        if any(not 0 <= v <= 100 for v in knobs.values()):
            raise ValueError("Недопустимый параметр NetEm")
        leaf[f"loss-{model}"] = {key: value / 100 for key, value in knobs.items()}
    snapshot = [
        {"kind": "tbf", "root": True, "handle": "1:", "options": {"rate": rate * 125}},
        {
            "kind": "netem" if spec["loss_pct"] else "pfifo",
            "handle": "10:",
            "parent": "1:1",
            "options": leaf,
        },
    ]
    ns = Namespace(-1, {})
    ns.iface = "offline"
    with patch.object(ns, "read", return_value=snapshot):
        ns.validate(spec=spec)


def endpoint_cases(ranges):
    for base, queue in product(ranges["base_mbps"], ranges["queue_packets"]):
        neutral = {
            "label": 0,
            "base_mbps": base,
            "queue_packets": queue,
            "background_pct": 0,
            "loss_pct": 0,
            "correlation_pct": 0,
            "limit_pct": 100,
        }
        yield neutral
        for background in ranges["congestion_pct"]:
            yield {**neutral, "label": 1, "background_pct": background}
        for loss, correlation in product(ranges["loss_pct"], ranges["correlation_pct"]):
            yield {**neutral, "label": 2, "loss_pct": loss, "correlation_pct": correlation}
        for limit in ranges["limit_pct"]:
            yield {**neutral, "label": 3, "limit_pct": limit}


def main():
    here = Path(__file__).resolve().parent
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--project", type=Path, default=here.parent)
    cli.add_argument("--output", type=Path, default=here)
    args = cli.parse_args()
    project, output = args.project.resolve(), args.output.resolve()
    if (
        output == project
        or output.is_relative_to(project / "data")
        or output.is_relative_to(project / "export-v2")
    ):
        cli.error("Для внешних планов нужен отдельный каталог")
    sys.path.insert(0, str(project))
    from client.audit import audit
    from client.collect import main as plan_cli
    from client.measure import FEATURES
    from client.reserve import candidates
    from client.storage import verify_plan
    from common import atomic, class_names, load, ranges, save

    reference, baseline, ids, seeds, session_ids, immutable = inspect_main(project)
    configs = {group: ranges({**baseline, **changes}) for group, changes in OVERRIDES.items()}
    checked_endpoints = 0
    for group, config in configs.items():
        save(output / "configs" / f"{group}.json", config)
        for spec in endpoint_cases(config):
            check_shape(spec)
            checked_endpoints += 1
    reference_path = output / "configs/method.json"
    atomic(reference_path, reference.decode("utf-8"))
    root = output / "sessions"
    campaign = []
    checked_candidates = 0
    for session, group, split, block, per_class, seed in SCHEDULE:
        if seed in seeds:
            raise ValueError(f"Повтор seed: {session}")
        seeds.add(seed)
        directory = root / session
        expected_ranges = configs[group]
        range_file = output / "configs" / f"{group}.json"
        if split == "pilot":
            expected_ranges = {**expected_ranges, "congestion_levels_pct": [80, 112]}
            range_file = output / "configs" / f"{group}-pilot.json"
            save(range_file, expected_ranges)
        if not (directory / "plan.json").exists():
            with contextlib.redirect_stdout(StringIO()):
                plan_cli(
                    [
                        "--plan-only",
                        "--session",
                        session,
                        "--split",
                        split,
                        "--data-dir",
                        str(root),
                        "--per-class",
                        str(per_class),
                        "--seed",
                        str(seed),
                        "--reserve",
                        "--methodology-version",
                        "2",
                        "--ranges",
                        str(range_file),
                        "--method",
                        str(reference_path),
                    ]
                )
        plan = load(directory / "plan.json")
        verify_plan(plan)
        if (
            plan["session_id"] in session_ids
            or plan["session"] != session
            or plan["split"] != split
            or plan["seed"] != seed
            or plan["methodology_version"] != 2
            or plan["per_class"] != per_class
            or plan["ranges"] != expected_ranges
            or len(plan["runs"]) != 4 * per_class
            or (directory / "method.json").read_bytes() != reference
        ):
            raise ValueError(f"Несогласованный сохранённый план {session}")
        session_ids.add(plan["session_id"])
        for run in candidates(plan):
            check_shape(
                {key: value for key, value in run.items() if key not in {"index", "run_id"}}
            )
            if run["run_id"] in ids:
                raise ValueError(f"Повтор run_id: {session}")
            ids.add(run["run_id"])
            checked_candidates += 1
        summary = audit(directory)
        if (
            summary["completed"]
            or summary["checkpoint_status"] != "planned"
            or summary["attempt_states"]
        ):
            raise ValueError(f"{session}: обнаружены измерения")
        campaign.append(
            {
                "session": session,
                "variant": group,
                "split": split,
                "block": block,
                "per_class": per_class,
                "seed": seed,
                "planned": len(plan["runs"]),
                "reserve": len(plan["reserve"]["runs"]),
                "require_pilot": PILOTS[group] if split != "pilot" else None,
                "plan_sha256": digest(directory / "plan.json"),
                "session_id": plan["session_id"],
            }
        )
    totals = Counter()
    for row in campaign:
        if row["split"] == "external_test":
            totals[row["variant"]] += row["planned"]
    if totals != {"A": 100, "B-weak": 48, "B-strong": 52} or len(FEATURES) != 29:
        raise ValueError("Неверные итоговые квоты или признаки")
    if any(digest(project / name) != checksum for name, checksum in immutable.items()):
        raise ValueError("Исходные файлы изменились во время проверки")
    save(
        output / "campaign.json",
        {
            "methodology_version": 2,
            "sessions": campaign,
            "labels": list(class_names({"methodology_version": 2})),
            "features": list(FEATURES),
        },
    )
    save(output / "source_sha256.json", immutable)
    save(
        output / "offline_checks.json",
        {
            "planned_external": sum(totals.values()),
            "by_variant": dict(totals),
            "planned_pilot": sum(row["planned"] for row in campaign if row["split"] == "pilot"),
            "planned_reserve": sum(row["reserve"] for row in campaign),
            "validated_candidates": checked_candidates,
            "endpoint_checks": checked_endpoints,
            "confirmed_experiments": 0,
            "source_files_checked": len(immutable),
        },
    )
    print(load(output / "offline_checks.json"))


if __name__ == "__main__":
    main()
