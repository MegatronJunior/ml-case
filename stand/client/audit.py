"""Проверка записей сессии и восстановление CSV."""

import argparse
import sys
from collections import Counter
from pathlib import Path

from client import reserve
from client.storage import (
    attempts,
    checkpoint,
    rebuild,
    recover_attempts,
    results,
    session_lock,
    verify_csv,
)
from common import class_names, load
from competing import evaluate


def audit(directory, repair=False):
    if not directory.is_dir():
        raise ValueError("Каталог сессии отсутствует")
    with session_lock(directory):
        plan, rows = results(directory)
        names = class_names(plan)
        if repair:
            rebuild(directory, rows)
            recover_attempts(directory, rows)
            checkpoint(
                directory,
                plan,
                rows,
                status="completed" if len(rows) == len(plan["runs"]) else "paused",
            )
        verify_csv(directory, rows)
        state = load(directory / "checkpoint.json")
        if (
            state["session_id"] != plan["session_id"]
            or state["planned"] != len(plan["runs"])
            or state["completed"] != len(rows)
            or state["completed_ids"] != [r["run_id"] for r in rows]
        ):
            raise ValueError(
                "Checkpoint не соответствует завершённым данным. Используйте --repair-csv."
            )
        labels = Counter(row["label"] for row in rows)
        statuses = Counter()
        reasons = Counter()
        rejected = Counter()
        reserve_started = 0
        confirmation_failures = 0
        for run in reserve.candidates(plan):
            run_id, label = run["run_id"], run["label"]
            files = attempts(directory, run_id)
            if run["index"] > len(plan["runs"]) and files:
                reserve_started += 1
            for file in files:
                attempt = load(file)
                statuses[attempt["state"]] += 1
                if "reserve" in plan and (
                    "congestion_evidence" in attempt or "competing_evidence" in attempt
                ):
                    reserve.check_journal(file, attempt)
                    confirmation_failures += 1
                    if "competing_evidence" in attempt:
                        evidence = attempt["competing_evidence"]
                        ground_truth = evaluate(
                            evidence["spec"],
                            evidence["shape"],
                            evidence["loaded_samples"],
                            evidence["generator_checks"],
                        )
                        expected_spec = {
                            k: v for k, v in run.items() if k not in {"run_id", "index"}
                        }
                        if (
                            ground_truth["confirmed"]
                            or ground_truth != evidence["competing_traffic"]
                            or evidence["spec"] != expected_spec
                        ):
                            raise ValueError(
                                f"Несогласованная неподтверждённая попытка {run_id}"
                            )
                    if attempt["state"] == "unconfirmed":
                        rejected[label] += 1
                        reasons[attempt["reason"]] += 1
        summary = {
            "session": plan["session"],
            "split": plan["split"],
            "planned": len(plan["runs"]),
            "completed": len(rows),
            "classes": {label: labels[i] for i, label in enumerate(names)},
            "attempt_states": dict(statuses),
        }
        if "reserve" in plan:
            main_ids = {run["run_id"] for run in plan["runs"]}
            summary.update(
                checkpoint_status=state["status"],
                reserve_started=reserve_started,
                reserve_confirmed=sum(row["run_id"] not in main_ids for row in rows),
                confirmation_failures=confirmation_failures,
                unconfirmed_by_class={label: rejected[i] for i, label in enumerate(names)},
                exclusion_reasons=dict(reasons),
                observed_feature_gaps=sum(
                    value is None for row in rows for value in row["features"].values()
                ),
                experiment_seconds=round(sum(row["elapsed_seconds"] for row in rows), 3),
            )
        return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session_dir", type=Path)
    parser.add_argument("--repair-csv", action="store_true")
    args = parser.parse_args()
    import json

    print(json.dumps(audit(args.session_dir, args.repair_csv), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as exc:
        print(f"Ошибка аудита: {exc}", file=sys.stderr)
        sys.exit(1)
