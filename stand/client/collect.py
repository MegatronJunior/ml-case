"""Планирование, запуск и продолжение сбора данных."""

import argparse
import hashlib
import ipaddress
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

from client import reserve
from client.control import (
    CompetingTrafficNotConfirmed,
    CongestionNotConfirmed,
    Fatal,
    Lease,
    Remote,
    Transient,
    Xray,
    probe_address,
    wait_control,
)
from client.measure import METHOD, curl_version, features, loaded, method, probe, series
from client.storage import (
    Attempt,
    attempts,
    checkpoint,
    initial_files_digest,
    rebuild,
    recover_attempts,
    results,
    session_lock,
)
from common import (
    COMPETING_VERSION,
    METHODOLOGY_VERSIONS,
    SPLITS,
    class_names,
    load,
    make_plan,
    now,
    save,
    session_name,
)


def spec(run):
    return {key: value for key, value in run.items() if key not in {"index", "run_id"}}


def control_quality(events):
    phases = [[e["ok"] for e in events if e["phase"] == phase] for phase in ("before", "after")]
    successes = [sum(flags) for flags in phases]
    quality = (
        "ok"
        if all(all(flags) for flags in phases)
        else "degraded" if all(successes) else "unavailable"
    )
    return quality, *successes


class Paused(RuntimeError):
    pass


def check_stop(path):
    if path and path.exists():
        raise Paused("Получен сигнал безопасной остановки")


def experiment(plan, run, record, remote, xray, target, settings, metadata, stop_file=None):
    clock = time.monotonic()
    phases = {}
    version = plan.get("methodology_version", 1)
    with Lease(remote, run["run_id"], record.state["token"], version) as lease:

        def request(phase):
            check_stop(stop_file)
            lease.verify()
            xray.check()
            return probe(target, settings, phase)

        def burst(phase):
            phases[phase] = series(phase, settings, request, record.record)

        burst("before")
        lease.verify()
        applied = lease.send("apply", spec=spec(run), ttl=lease.ttl)
        time.sleep(settings["settle"])
        burst("idle")
        lease.verify()
        lease.send("loaded-start")
        phases["loaded"] = loaded(
            settings,
            request,
            record.record,
            lambda started: probe(
                target, settings, "loaded", size=settings["download_bytes"], started=started
            ),
        )
        lease.verify()
        lease.send("loaded-end")
        burst("recovery")
        check_stop(stop_file)
        lease.verify()
        lease.send("reset")
        burst("after")
        xray.check()
        response = lease.commit()
        response["evidence"]["shape"] = applied["shape"]
    quality, before, after = control_quality(record.events)
    return {
        "run_id": run["run_id"],
        "session_id": plan["session_id"],
        "split": plan["split"],
        "label": run["label"],
        "class": class_names(plan)[run["label"]],
        "attempt": record.state["token"],
        "control_quality": quality,
        "before_success": before,
        "after_success": after,
        "download_ok": phases["loaded"]["download_ok"],
        "started_at": record.state["started_at"],
        "finished_at": now(),
        "elapsed_seconds": time.monotonic() - clock,
        "provider": metadata["provider"],
        "note": metadata["note"],
        "traffic_bytes": response["traffic"]["used_bytes"],
        "server": response,
        "phases": phases,
        "events": record.events,
        "features": features(record.events),
    }


def init(directory, args, settings):
    if args.resume:
        plan, rows = results(directory)
        if plan["session"] != args.session:
            raise ValueError("Имя каталога не совпадает с сохранённой сессией")
        if args.split is not None and args.split != plan["split"]:
            raise ValueError("Назначение существующей сессии задано в plan.json")
        if (
            args.per_class is not None
            or args.seed is not None
            or args.ranges
            or settings
            or args.reserve
            or args.methodology_version
        ):
            raise ValueError(
                "При --resume параметры берутся из сохранённых plan.json и method.json"
            )
        return plan, load(directory / "method.json"), rows
    if (directory / "plan.json").exists():
        raise ValueError("Сессия уже существует. Используйте --resume или другое имя.")
    version = args.methodology_version or 1
    if version != 1 and not args.reserve:
        raise ValueError("Методология 2 требует заранее сохранённого резерва")
    builder = reserve.build if args.reserve else make_plan
    extras = {"methodology_version": version} if args.reserve else {}
    plan = builder(
        args.session,
        args.split or "pilot",
        args.seed if args.seed is not None else 42,
        args.per_class if args.per_class is not None else 3,
        load(args.ranges) if args.ranges else None,
        **extras,
    )
    if plan["split"] == "pilot" and plan["per_class"] > 6:
        raise ValueError(
            "Используйте несколько пилотных сессий или после пилота выберите другой split"
        )
    settings = method(settings)
    save(directory / "method.json", settings)
    save(directory / "plan.json", plan)
    save(
        directory / "session.json",
        {
            "created_at": now(),
            "provider": args.provider,
            "note": args.note,
            "initial_sha256": initial_files_digest(directory),
        },
    )
    return plan, settings, []


def pilot_complete(directory, deployment, methodology_version=1):
    plan, rows = results(directory)
    minimum = Counter(row["label"] for row in rows)
    required = 2 if methodology_version == COMPETING_VERSION else 3
    if (
        plan["split"] != "pilot"
        or plan.get("methodology_version", 1) != methodology_version
        or len(rows) != len(plan["runs"])
        or any(minimum[label] < required for label in range(4))
        or load(directory / "session.json").get("deployment") != deployment
    ):
        raise Fatal(
            f"Требуется полная контрольная сессия методологии {methodology_version} на этом стенде"
        )
    for row in rows:
        evidence = row["server"]["evidence"]
        if row["label"] == 1 and (
            evidence["loaded_delta"]["udp_packets"] <= 0
            or evidence["loaded_delta"]["vpn_packets"] <= 0
        ):
            raise Fatal("Пилот не подтвердил совместный трафик в общей очереди")
    if not any(
        row["label"] == 2 and row["server"]["evidence"]["total_delta"]["drops"] > 0
        for row in rows
    ):
        raise Fatal("Пилот не показал отбрасывание в листовой очереди NetEm")
    if any(
        not any(
            row["label"] == label and row["before_success"] and row["after_success"]
            for row in rows
        )
        for label in range(4)
    ):
        raise Fatal(
            "Требуется успешный контроль до и после хотя бы в одном опыте каждого класса"
        )
    return plan["session_id"]


def profile_digest(config, reference):
    if reference is None:
        return hashlib.sha256(config.read_bytes()).hexdigest()
    original = load(reference)
    observed = load(config)
    (outbound,) = (item for item in observed["outbounds"] if item.get("protocol") == "vless")
    (endpoint,) = outbound["settings"]["vnext"]
    gateway = ipaddress.IPv4Address(endpoint["address"])
    if not gateway.is_private or endpoint["port"] != 28443:
        raise Fatal("Профиль не ограничен локальным лабораторным релеем")
    (reference_outbound,) = (
        item for item in original["outbounds"] if item.get("protocol") == "vless"
    )
    (reference_endpoint,) = reference_outbound["settings"]["vnext"]
    endpoint.update(address=reference_endpoint["address"], port=18443)
    if original != observed:
        raise Fatal("Параметры профиля Xray изменились")
    return hashlib.sha256(reference.read_bytes()).hexdigest()


def update_metadata(directory, state, config, args, plan):
    file = directory / "session.json"
    metadata = load(file)
    profile = profile_digest(config, getattr(args, "profile_reference", None))
    version = plan.get("methodology_version", 1)
    if version != 1 and version not in state.get("methodology_versions", []):
        raise Fatal("Сервер не подтвердил версию методологии")
    if "deployment" in metadata:
        if (
            metadata["deployment"] != state["deployment"]
            or metadata["profile_sha256"] != profile
        ):
            raise Fatal("Сессия привязана к другому развёртыванию или клиентскому профилю")
        if metadata["generation"] != state["generation"]:
            if not args.accept_restart:
                raise Fatal(
                    "Изменилась генерация Xray. Для продолжения после ручной проверки используйте --accept-restart."
                )
            metadata.setdefault("generation_history", []).append(
                {"old": metadata["generation"], "at": now()}
            )
    if plan["split"] != "pilot":
        if not args.pilot:
            raise Fatal("Для сбора укажите --pilot с каталогом проверенной пилотной сессии")
        metadata["pilot_session_id"] = pilot_complete(args.pilot, state["deployment"], version)
    metadata.update(
        deployment=state["deployment"],
        generation=state["generation"],
        profile_sha256=profile,
        curl=curl_version(),
        ssh_direct=True,
    )
    if version != 1:
        metadata["methodology_version"] = version
    save(file, metadata)
    return metadata


def prior_attempt(directory, run_id):
    interrupted = []
    for file in attempts(directory, run_id):
        state = load(file)
        if state["state"] in {"in_progress", "interrupted", "failed", "unconfirmed"}:
            interrupted.append((state["started_at"], state["token"]))
            if state["state"] == "in_progress":
                save(file, {**state, "state": "interrupted", "ended_at": now()})
    return {"run": run_id, "token": max(interrupted)[1]} if interrupted else None


def activate(remote, settings, xray, target, token):
    status = wait_control(remote, settings["ssh_window"], settings["retry_delay"], token)
    xray.ready(target, settings)
    return status


def progress(plan, rows, failed, start, traffic):
    average = sum(row["elapsed_seconds"] for row in rows) / len(rows) if rows else 0
    left = len(plan["runs"]) - len(rows)
    print(
        f"{len(rows)}/{len(plan['runs'])} готово | сбоев {failed} | среднее {average:.1f} с | "
        f"прошло {time.monotonic() - start:.1f} с | осталось около {left * average:.0f} с | "
        f"трафик {traffic['used_bytes'] / 1e9:.4f}/{traffic['budget_bytes'] / 1e9:g} ГБ",
        flush=True,
    )


def collect(directory, plan, rows, settings, args, remote, xray, target):
    clock = time.monotonic()
    stop_file = getattr(args, "stop_file", None)
    check_stop(stop_file)
    completed = {row["run_id"]: row for row in rows}
    quotas = Counter(row["label"] for row in rows)
    resilient = "reserve" in plan
    candidates = reserve.candidates(plan)
    history = {
        run["run_id"]: [load(file) for file in attempts(directory, run["run_id"])]
        for run in candidates
    }
    rejected_ids = {
        run_id
        for run_id, records in history.items()
        if any(item["state"] == "unconfirmed" for item in records)
    }
    pending = [
        run
        for run in candidates
        if run["run_id"] not in completed
        and not ((resilient or plan["split"] == "pilot") and run["run_id"] in rejected_ids)
    ]

    def check_rejection_rate():
        if resilient and (issue := reserve.systemic(plan, completed, rejected_ids)):
            label, rejected, evaluated = issue
            raise Fatal(f"Систематическое неподтверждение {label}: {rejected}/{evaluated}")

    check_rejection_rate()
    if resilient:
        unresolved = [
            item
            for records in history.values()
            for item in records
            if item["state"] in {"in_progress", "interrupted", "failed", "unconfirmed"}
        ]
        latest = max(unresolved, key=lambda item: item["started_at"], default=None)
        initial_token = prior_attempt(directory, latest["run_id"]) if latest else None
    else:
        initial_token = prior_attempt(directory, pending[0]["run_id"]) if pending else None
    state = wait_control(remote, settings["ssh_window"], settings["retry_delay"], initial_token)
    metadata = update_metadata(directory, state, args.client_config, args, plan)
    xray.ready(target, settings)
    failed = sum(
        item["state"] in {"failed", "interrupted", "unconfirmed"}
        for records in history.values()
        for item in records
    )
    traffic = state["traffic"]
    progress(plan, rows, failed, clock, traffic)
    try:
        for run in pending:
            check_stop(stop_file)
            run_id, label = run["run_id"], run["label"]
            if resilient and quotas[label] == plan["per_class"]:
                continue
            owner = prior_attempt(directory, run_id)
            refusals = sum(
                "congestion_evidence" in item or "competing_evidence" in item
                for item in history[run_id]
            )
            for index in range(settings["retries"] + 1):
                check_stop(stop_file)
                if owner:
                    state = activate(remote, settings, xray, target, owner)
                    if state["generation"] != metadata["generation"]:
                        raise Fatal("Генерация Xray изменилась во время сбора")
                token = str(uuid.uuid4())
                owner = {"run": run["run_id"], "token": token}
                attempt = Attempt(directory, run["run_id"], token)
                try:
                    row = experiment(
                        plan, run, attempt, remote, xray, target, settings, metadata, stop_file
                    )
                    if row["server"]["generation"] != metadata["generation"]:
                        raise Fatal("Генерация Xray изменилась во время измерений")
                except (Transient, Fatal, Paused, KeyboardInterrupt) as exc:
                    failed += 1
                    unconfirmed = isinstance(exc, CongestionNotConfirmed)
                    details = {}
                    if unconfirmed:
                        key = (
                            "competing_evidence"
                            if isinstance(exc, CompetingTrafficNotConfirmed)
                            else "congestion_evidence"
                        )
                        details[key] = exc.evidence
                    terminal = False
                    if unconfirmed:
                        refusals += 1
                        terminal = (
                            refusals >= plan["reserve"]["policy"]["confirmation_attempts"]
                            if resilient
                            else index == settings["retries"] and plan["split"] == "pilot"
                        )
                        if resilient:
                            details["reason"] = reserve.reason(exc.evidence)
                    attempt.finish(
                        (
                            "unconfirmed"
                            if terminal
                            else (
                                "interrupted"
                                if isinstance(exc, (Paused, KeyboardInterrupt))
                                else "failed"
                            )
                        ),
                        error=str(exc),
                        **details,
                    )
                    try:
                        remote("cancel", **owner)
                    except (Transient, Fatal):
                        pass
                    if terminal:
                        rejected_ids.add(run_id)
                        print(
                            f"Условия опыта {run['run_id']} не подтверждены после повторов. "
                            "Измерения и состояние очереди сохранены в журнале.",
                            flush=True,
                        )
                        check_rejection_rate()
                        break
                    if not isinstance(exc, Transient):
                        raise
                    if index == settings["retries"]:
                        raise Transient(
                            f"Попытки исчерпаны для {run['run_id']}: {exc}"
                        ) from exc
                    print(f"Попытка {index + 1} для {run['run_id']}: {exc}", flush=True)
                    time.sleep(settings["retry_delay"])
                    continue
                save(directory / "completed" / f'{run["run_id"]}.json', row)
                attempt.finish("completed")
                completed[run_id] = row
                quotas[label] += 1
                rows = [completed[r["run_id"]] for r in candidates if r["run_id"] in completed]
                traffic = row["server"]["traffic"]
                rebuild(directory, rows)
                checkpoint(directory, plan, rows, traffic)
                progress(plan, rows, failed, clock, traffic)
                time.sleep(settings["cooldown"])
                break
    except (Transient, Fatal, Paused, KeyboardInterrupt):
        checkpoint(directory, plan, rows, traffic, status="paused")
        raise
    checkpoint(
        directory,
        plan,
        rows,
        traffic,
        status="completed" if len(rows) == len(plan["runs"]) else "completed_with_unconfirmed",
    )
    if resilient and len(rows) != len(plan["runs"]):
        raise Fatal("Резерв исчерпан до достижения квоты подтверждённых опытов")


def parse(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", required=True, type=session_name)
    parser.add_argument("--split", choices=SPLITS)
    parser.add_argument("--per-class", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--ranges", type=Path)
    parser.add_argument("--method", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument(
        "--reserve", action="store_true", help="предварительно сформировать резерв"
    )
    parser.add_argument("--methodology-version", type=int, choices=METHODOLOGY_VERSIONS)
    parser.add_argument(
        "--stop-file", type=Path, help="безопасно остановиться при появлении файла"
    )
    parser.add_argument(
        "--supervised",
        action="store_true",
        help="различать временный сбой и безопасную остановку",
    )
    parser.add_argument("--provider", default="")
    parser.add_argument("--note", default="")
    parser.add_argument("--pilot", type=Path)
    parser.add_argument("--accept-restart", action="store_true")
    parser.add_argument("--ssh-host")
    parser.add_argument(
        "--ssh-port", default=22, type=int, choices=range(1, 65536), metavar="PORT"
    )
    parser.add_argument("--ssh-identity")
    parser.add_argument("--remote-root", default="/opt/ml-netlab")
    parser.add_argument("--xray-bin", default="xray")
    parser.add_argument("--client-config", type=Path)
    parser.add_argument(
        "--profile-reference",
        type=Path,
        help="исходный профиль для прямого лабораторного релея",
    )
    parser.add_argument("--existing-client", action="store_true")
    for key, default in METHOD.items():
        value_type = (
            int if key.endswith("_count") or key in {"retries", "download_bytes"} else float
        )
        parser.add_argument(
            "--" + key.replace("_", "-"), type=value_type, help=f"по умолчанию {default}"
        )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse(argv)
    directory = args.data_dir / args.session
    overrides = load(args.method) if args.method else {}
    overrides = {
        **overrides,
        **{key: getattr(args, key) for key in METHOD if getattr(args, key) is not None},
    }
    with session_lock(directory):
        plan, settings, rows = init(directory, args, overrides)
        recover_attempts(directory, rows)
        rebuild(directory, rows)
        checkpoint(
            directory,
            plan,
            rows,
            status=(
                "completed"
                if len(rows) == len(plan["runs"])
                else "planned" if not rows else "paused"
            ),
        )
        if args.plan_only:
            import json

            print(json.dumps(plan, ensure_ascii=False, indent=2))
            return
        if len(rows) == len(plan["runs"]):
            print(f"Сессия завершена: {len(rows)} экспериментов")
            return
        if args.client_config is None:
            raise ValueError("Для измерений укажите --client-config")
        remote = Remote(args.ssh_host, args.ssh_port, args.ssh_identity, args.remote_root)
        target = probe_address(load(args.client_config))
        xray = Xray(
            args.xray_bin, args.client_config.resolve(), directory, args.existing_client
        )
        try:
            collect(directory, plan, rows, settings, args, remote, xray, target)
        finally:
            xray.close()


if __name__ == "__main__":
    try:
        main()
    except Paused as error:
        print(f"Сбор остановлен: {error}", file=sys.stderr)
        sys.exit(76)
    except Transient as error:
        print(f"Сбор остановлен: {error}", file=sys.stderr)
        sys.exit(75 if "--supervised" in sys.argv else 1)
    except (OSError, RuntimeError, ValueError, KeyError, KeyboardInterrupt) as error:
        print(f"Сбор остановлен: {error}", file=sys.stderr)
        sys.exit(1)
