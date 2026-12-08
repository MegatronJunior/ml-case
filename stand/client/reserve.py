"""Precommitted reserve candidates and ground-truth failure accounting."""

import hashlib
import uuid
from collections import Counter

from common import COMPETING_VERSION, METHODOLOGY_VERSIONS, class_names, load, make_plan

POLICY = {
    "confirmation_attempts": 2,
    "consecutive_rejections": 4,
    "rate_minimum": 12,
    "rate_percent": 30,
}


def build(name, split, seed, per_class, overrides, session_id=None, *, methodology_version=1):
    if methodology_version not in METHODOLOGY_VERSIONS:
        raise ValueError("Неизвестная версия методологии")
    plan = make_plan(name, split, seed, per_class, overrides, session_id, stratify=True)
    if methodology_version != 1:
        plan["methodology_version"] = methodology_version
    if plan["ranges"]["congestion_pct"] != [75, 120]:
        raise ValueError("Для новых сессий требуется диапазон UDP 75–120%")
    reserve_seed = int.from_bytes(
        hashlib.sha256(f"{seed}:reserve:v1".encode()).digest()[:8], "big"
    )
    overrides = {k: v for k, v in plan["ranges"].items() if k != "congestion_levels_pct"}
    control = methodology_version == COMPETING_VERSION and split == "pilot" and per_class == 2
    size = 0 if control else max(2, (per_class + 1) // 2)
    extra_runs = (
        make_plan(
            name, split, reserve_seed, size, overrides, plan["session_id"], stratify=True
        )["runs"]
        if size
        else []
    )
    namespace = uuid.UUID(plan["session_id"])
    plan["reserve"] = {
        "seed": reserve_seed,
        "per_class": size,
        "policy": POLICY.copy(),
        "runs": [
            {**run, "index": index, "run_id": str(uuid.uuid5(namespace, str(index)))}
            for index, run in enumerate(extra_runs, len(plan["runs"]) + 1)
        ],
    }
    return plan


def candidates(plan):
    return plan["runs"] + plan.get("reserve", {}).get("runs", [])


def verify(plan):
    if "reserve" not in plan:
        return
    expected = build(
        plan["session"],
        plan["split"],
        plan["seed"],
        plan["per_class"],
        plan["ranges"],
        plan["session_id"],
        methodology_version=plan.get("methodology_version", 1),
    )
    if plan != expected:
        raise ValueError("Основной или резервный план не воспроизводится")


def reason(evidence):
    if "competing_traffic" in evidence:
        return ", ".join(
            sorted(key for key, ok in evidence["competing_traffic"]["checks"].items() if not ok)
        )
    counters = evidence.get("loaded_delta")
    if not counters:
        return "missing_queue_counters"
    if not counters["vpn_packets"] or not counters["udp_packets"]:
        return "missing_competing_flow"
    if not counters["overlimits"]:
        return "no_overlimits"
    return "no_drops_and_queue_below_half"


def check_journal(path, state):
    files = sorted((path.parent / "events").glob("*.json"))
    if not files or any(
        load(file)["event_index"] != index for index, file in enumerate(files, 1)
    ):
        raise ValueError(f"Неполный журнал неподтверждённой попытки {state['run_id']}")


def systemic(plan, confirmed, rejected_ids):
    streak = Counter()
    accepted = Counter()
    denied = Counter()
    policy = plan["reserve"]["policy"]
    for run in candidates(plan):
        run_id, label = run["run_id"], run["label"]
        if run_id in confirmed:
            accepted[label] += 1
            streak[label] = 0
        elif run_id in rejected_ids:
            denied[label] += 1
            streak[label] += 1
        else:
            continue
        total = denied[label] + accepted[label]
        if streak[label] >= policy["consecutive_rejections"] or (
            total >= policy["rate_minimum"]
            and denied[label] * 100 >= total * policy["rate_percent"]
        ):
            return class_names(plan)[label], denied[label], total
    return None
