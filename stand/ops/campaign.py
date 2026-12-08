"""Подготовка планов основного сбора и проверка итогов сессий."""

import argparse
import contextlib
import hashlib
import io
from datetime import datetime, timedelta, timezone
from pathlib import Path

from client import collect, reserve
from client.audit import audit
from client.measure import FEATURES
from client.storage import results
from common import COMPETING_VERSION, atomic, class_names, load, now, save


DATA = Path("data")
ROOT = DATA / "method-v2"
OPS = Path("ops")
STATE = Path.home() / ".local/state/ml-netlab/campaign-method-v2-r2"
METHOD = DATA / "pilot-03/method.json"
CONTROL = "check-v2-r2"
PREVIOUS_CONTROLS = ("check-v2", "check-v2-r1")
CONTROL_LEVELS = [80, 112]
HISTORICAL_PILOTS = ("pilot-01", "pilot-02", "pilot-03", "pilot-04")
MOSCOW = timezone(timedelta(hours=3))


def historical_manifest():
    old_sessions = [
        session["name"] for session in configurations() if session["split"] != "pilot"
    ]
    protected = [DATA / name for name in (*HISTORICAL_PILOTS, *old_sessions)]
    protected += [ROOT / name for name in PREVIOUS_CONTROLS]
    files = sorted(
        file for directory in protected for file in directory.rglob("*") if file.is_file()
    )
    return {str(file): hashlib.sha256(file.read_bytes()).hexdigest() for file in files}


def check_history(initialize=False):
    manifest = STATE / "historical-pilots.sha256.json"
    current = historical_manifest()
    if not manifest.exists() and initialize:
        save(manifest, current)
    if current != load(manifest):
        raise ValueError("Контрольные суммы прежних пилотов или планов изменились")
    return len(current)


def configurations():
    schedule = load(OPS / "campaign.json")
    if sum(s["per_class"] for s in schedule if s["split"] != "pilot") != 250:
        raise ValueError("План кампании не даёт 250 объектов на класс")
    if len({s["seed"] for s in schedule}) != len(schedule):
        raise ValueError("В расписании повторяется seed")
    return schedule


def prepare():
    check_history(initialize=True)
    config = STATE / "check-v2-ranges.json"
    save(config, {"congestion_levels_pct": CONTROL_LEVELS})
    for session in configurations():
        name, split = session["name"], session["split"]
        size, seed = session["per_class"], session["seed"]
        directory = ROOT / name
        overrides = load(config) if split == "pilot" else None
        if not (directory / "plan.json").exists():
            arguments = [
                "--session",
                name,
                "--split",
                split,
                "--seed",
                str(seed),
                "--per-class",
                str(size),
                "--method",
                str(METHOD),
                "--reserve",
                "--plan-only",
                "--data-dir",
                str(ROOT),
                "--methodology-version",
                str(COMPETING_VERSION),
            ]
            if split == "pilot":
                arguments += ["--ranges", str(config)]
            with contextlib.redirect_stdout(io.StringIO()):
                collect.main(arguments)
        plan, _ = results(directory)
        expected = reserve.build(
            name,
            split,
            seed,
            size,
            overrides,
            plan["session_id"],
            methodology_version=COMPETING_VERSION,
        )
        if plan != expected or (directory / "method.json").read_bytes() != METHOD.read_bytes():
            raise ValueError(f"{name}: сохранённые план и методика отличаются от кампании")
        print(
            f"{name}: {len(plan['runs'])} planned, {len(plan['reserve']['runs'])} reserves",
            flush=True,
        )


def time_file(path):
    return datetime.fromisoformat(path.read_text().strip().replace("Z", "+00:00"))


def session_timing(name):
    segments = sorted(
        (
            directory
            for directory in (STATE / name).glob("segment.*")
            if (directory / "started.txt").is_file()
        ),
        key=lambda directory: time_file(directory / "started.txt"),
    )
    if not segments or not (segments[-1] / "postverified").exists():
        raise ValueError(f"{name}: финальное состояние маршрута и стенда не проверено")
    first, last = segments[0], segments[-1]
    before, after = load(first / "server-before.json"), load(last / "server-after.json")
    used = after["traffic"]["used_bytes"] - before["traffic"]["used_bytes"]
    if used < 0:
        raise ValueError("Показания счётчика TX уменьшились")
    collected = [
        segment
        for segment in segments
        if "Сессия завершена:" not in (segment / "collector.log").read_text(encoding="utf-8")
    ]
    last_measurement = collected[-1] if collected else last
    start, finish = time_file(first / "started.txt"), time_file(
        last_measurement / "finished.txt"
    )
    changed_snapshots = []
    for segment in segments:
        original = segment / "route/production-before.txt"
        final = segment / "production-final.txt"
        if (
            original.is_file()
            and final.is_file()
            and original.read_bytes() != final.read_bytes()
        ):
            changed_snapshots.append(segment.name)
    stop_reasons = [
        line.removeprefix("Сбор остановлен: ")
        for line in (last / "collector.log").read_text(encoding="utf-8").splitlines()
        if line.startswith("Сбор остановлен: ")
    ]
    return {
        "started": start.astimezone(MOSCOW).isoformat(),
        "finished": finish.astimezone(MOSCOW).isoformat(),
        "wall_seconds": (finish - start).total_seconds(),
        "tx_bytes": used,
        "ledger_used_bytes": after["traffic"]["used_bytes"],
        "segments": len(segments),
        "deployment": after["deployment"],
        "snapshot_changes": changed_snapshots,
        "verified_at": time_file(last / "finished.txt").astimezone(MOSCOW).isoformat(),
        "stop_reason": stop_reasons[-1] if stop_reasons else "",
    }


def finish(name, allow_partial=False):
    original_files = check_history()
    directory = ROOT / name
    details = audit(directory)
    timing = session_timing(name)
    plan, rows = results(directory)
    ok = details["classes"] == dict.fromkeys(class_names(plan), plan["per_class"])
    legacy_pressure = sum(
        row["server"]["evidence"]["competing_traffic"]["legacy_congestion_confirmed"]
        for row in rows
        if row["label"] == 1
    )
    details.update(
        timing,
        audited_at=now(),
        historical_files=original_files,
        seed=plan["seed"],
        legacy_pressure_confirmed=legacy_pressure,
    )
    details["complete"] = ok and details["checkpoint_status"] == "completed"
    if name == CONTROL:
        if details["complete"]:
            try:
                details["pilot_id"] = collect.pilot_complete(
                    directory, timing["deployment"], COMPETING_VERSION
                )
            except collect.Fatal as error:
                details["pilot_error"] = str(error)
        details["complete"] = details["complete"] and "pilot_id" in details
        control_report(details, plan, rows)
    save(STATE / name / "summary.json", details)
    collection_log()
    if not details["complete"] and not allow_partial:
        raise ValueError(
            f"{name}: сессия не прошла проверку перед переходом к следующему этапу"
        )


def control_report(audit_summary, plan, rows):
    confirmed = {r["run_id"]: r for r in rows}
    out = [
        "# Техническая проверка методологии 2",
        "",
        f"Подтверждено **{len(rows)}/{len(plan['runs'])}** опытов. Пропущено "
        f"{audit_summary['observed_feature_gaps']}/{len(rows)*len(FEATURES)} значений. "
        f"Время сбора – {audit_summary['wall_seconds']/60:.1f} мин, TX – {audit_summary['tx_bytes']/1e6:.2f} МБ.",
        "",
        "## Маршрут и рабочий VPN",
        "",
        "Прямые подключения SSH и лабораторного Xray проверены захватом SYN на enp1s0 при запуске каждого сегмента. "
        "Рабочий INCY проверен обычным SSH через xray-direct. После сбора сравнены снимки рабочих контейнеров, "
        "их конфигурации и основного маршрута VPS. Экспериментальный стенд в нейтральном состоянии.",
        "",
        "## Сценарий competing_traffic",
        "",
        "Умеренный и тяжёлый сценарии проверены по счётчикам общей очереди, состоянию генератора, "
        "скорости UDP на входе в очередь и наличию обоих потоков в одном интервале. "
        "Прежний критерий перегрузки приведён для описания тяжести воздействия.",
        "",
        "| № | Задано, % | Измерено, Мбит/с | Измерено, % от TBF | Общих окон | VPN / UDP, пакетов | Overlimits | Drops | Пик / лимит | Прежний критерий |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for run in reserve.candidates(plan):
        if run["label"] != 1:
            continue
        row = confirmed.get(run["run_id"])
        if row:
            evidence = row["server"]["evidence"]
            measured = evidence["competing_traffic"]
            queue = measured["delta"]
            outcome = "Да" if measured["legacy_congestion_confirmed"] else "Нет"
            out.append(
                f"| {run['index']} | {run['background_pct']} | {measured['observed_udp_mbps']:.3f} | "
                f"{measured['observed_udp_pct_of_base']:.1f} | {len(measured['overlap_windows'])} | "
                f"{queue['vpn_packets']} / {queue['udp_packets']} | {queue['overlimits']} | {queue['drops']} | "
                f"{measured['peak_queue_packets']} / {run['queue_packets']} | {outcome} |"
            )
        else:
            out.append(
                f"| {run['index']} | {run['background_pct']} | – | – | – | – | – | – | – | – |"
            )
    failed_attempts = []
    directory = ROOT / plan["session"] / "attempts"
    for run in reserve.candidates(plan):
        attempts = sorted(
            (load(path) for path in (directory / run["run_id"]).glob("*/state.json")),
            key=lambda item: item["started_at"],
        )
        for number, item in enumerate(attempts, 1):
            if "competing_evidence" not in item:
                continue
            evidence = item["competing_evidence"]
            measured = evidence["competing_traffic"]
            failed_attempts.append(
                f"| {run['index']} | {run['background_pct']} | {number} | "
                f"{measured['observed_udp_pct_of_base']:.1f} | {item['reason']} |"
            )
    if failed_attempts:
        out += [
            "",
            "### Неподтверждённые воздействия",
            "",
            "| № по плану | Задано, % | Попытка | Измерено, % от TBF | Причина |",
            "| ---: | ---: | ---: | ---: | --- |",
            *failed_attempts,
        ]
    out += [
        "",
        "## Аудит",
        "",
        f"Подтверждено по классам – {class_numbers(audit_summary)}. {exclusions(audit_summary)}",
        "",
        f"Сверены SHA-256 всех {audit_summary['historical_files']} файлов прежних пилотов и планов. "
        "Методика клиентских измерений и состав 29 признаков совпадают с pilot-03.",
        "",
        "Техническая проверка оценивает применение сценариев и целостность записей. "
        "Восемь опытов дают проверку реализации, статистическая разделимость классов здесь не оценивается.",
        "",
        (
            "Контрольная проверка пройдена. Кампания допущена к основному сбору."
            if audit_summary["complete"]
            else "Основной сбор заблокирован до выполнения критериев контрольной проверки."
        ),
    ]
    if audit_summary.get("pilot_error"):
        out += ["", audit_summary["pilot_error"]]
    if audit_summary["stop_reason"]:
        out += ["", audit_summary["stop_reason"] + "."]
    atomic(Path("TECHNICAL_CHECK_V2_R2.md"), "\n".join(out) + "\n")


def class_numbers(summary):
    return ", ".join(f"{label} {count}" for label, count in summary["classes"].items())


def exclusions(summary):
    rejected = sum(summary["unconfirmed_by_class"].values())
    evaluated = rejected + summary["completed"]
    pct = rejected * 100 / evaluated if evaluated else 0
    reasons = ", ".join(
        f"{reason} {count}" for reason, count in summary["exclusion_reasons"].items()
    )
    text = f"Не удалось подтвердить {rejected} из {evaluated} конфигураций ({pct:.1f}%)."
    for label, rejected_count in summary["unconfirmed_by_class"].items():
        if rejected_count:
            total = rejected_count + summary["classes"][label]
            text += f" В {label} – {rejected_count}/{total} ({rejected_count*100/total:.1f}%)."
    return text + (f" Причины – {reasons}." if reasons else "")


def collection_log():
    out = [
        "# Журнал основного сбора по методологии 2",
        "",
        "Планы основных и резервных конфигураций сохранены до начала кампании. "
        "Умеренный, высокий и чрезмерный уровни UDP формируются по равным участкам 75–90, 90–105 и 105–120%. "
        "Резерв выбирается только по целевому классу и порядку в сохранённом плане.",
        "",
        "На подтверждение конкурирующего UDP отводятся две попытки на конфигурацию. Резерв содержит до половины основной квоты "
        "на класс с округлением вверх. Сбор останавливается после четырёх подряд неподтверждённых конфигураций класса "
        "или доли от 30% после 12 оценённых конфигураций этого класса.",
        "",
        "| Сессия | Split | Seed | Квота | Подтверждено | Время, мин | TX, МБ | Неподтверждено | Пропуски | Аудит |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    pilot = STATE / CONTROL / "summary.json"
    if pilot.exists() and not load(pilot)["complete"]:
        status = "Основной сбор остановлен на технической проверке методологии 2."
    else:
        status = ""
    details = []
    count = 0
    splits = {}
    ids = set()
    for session in configurations()[1:]:
        name = session["name"]
        path = STATE / name / "summary.json"
        size = 4 * session["per_class"]
        if not path.exists():
            out.append(
                f"| {name} | {session['split']} | {session['seed']} | {size} | 0 | – | – | – | – | Запланировано |"
            )
            continue
        summary = load(path)
        plan, rows = results(ROOT / name)
        row_ids = {row["run_id"] for row in rows}
        if (
            len(rows) != summary["completed"]
            or ids & row_ids
            or plan["split"] != session["split"]
        ):
            raise ValueError("Итоги сессий или разбиение расходятся с планом")
        ids.update(row_ids)
        rejected = sum(summary["unconfirmed_by_class"].values())
        count += len(rows)
        splits[session["split"]] = splits.get(session["split"], 0) + len(rows)
        out.append(
            f"| {name} | {plan['split']} | {plan['seed']} | {size} | {len(rows)} | "
            f"{summary['wall_seconds']/60:.1f} | {summary['tx_bytes']/1e6:.2f} | {rejected} | "
            f"{summary['observed_feature_gaps']} | {'Пройден' if summary['complete'] else 'Неполная сессия'} |"
        )
        details += [
            "",
            f"**{name}.** Начало {summary['started']}. Конец {summary['finished']}. "
            f"{class_numbers(summary)}. Подтверждено из резерва {summary['reserve_confirmed']}. "
            f"Попыток без подтверждения конкурирующего трафика {summary['confirmation_failures']}. "
            f"Прежний критерий перегрузки выполнен в {summary['legacy_pressure_confirmed']} строках. "
            f"{exclusions(summary)}",
        ]
        if summary.get("stop_reason"):
            details += ["", summary["stop_reason"] + "."]
        if summary.get("snapshot_changes"):
            details += [
                "",
                f"В {len(summary['snapshot_changes'])} сегменте итоговый снимок рабочего VPN отличался от начального. "
                f"Кампания была остановлена на границе сессии. После нового захвата прямого маршрута и проверки рабочего VPN "
                f"аудит возобновлён на сохранённых измерениях. Конец сеанса перепроверки {summary['verified_at']}.",
            ]
    pilot_ids = {row["run_id"] for name in HISTORICAL_PILOTS for row in results(DATA / name)[1]}
    for measurement in (*PREVIOUS_CONTROLS, CONTROL):
        if (ROOT / measurement / "plan.json").exists():
            pilot_ids.update(row["run_id"] for row in results(ROOT / measurement)[1])
    if ids & pilot_ids:
        raise ValueError("В основной набор попали записи из пилотных сессий")
    split_counts = ", ".join(
        f"{split} {splits.get(split, 0)}" for split in ("train", "validation", "test")
    )
    out += [
        "",
        f"Всего **{count}/1000**. Объекты по выборкам – {split_counts}.",
        "",
        status,
        *details,
    ]
    atomic(Path("COLLECTION_LOG_V2.md"), "\n".join(out) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "check", "finish", "partial", "log"))
    parser.add_argument("session", nargs="?")
    args = parser.parse_args()
    if args.action == "prepare":
        prepare()
    elif args.action == "check":
        summary = STATE / args.session / "summary.json"
        if not summary.is_file() or not load(summary)["complete"]:
            raise SystemExit(3)
        details = load(summary)
        check_history()
        if audit(ROOT / args.session)["completed"] != details["completed"]:
            raise ValueError("Сохранённый аудит не соответствует текущему датасету")
    elif args.action == "log":
        collection_log()
    else:
        finish(args.session, args.action == "partial")


if __name__ == "__main__":
    main()
