#!/usr/bin/env python3
"""Развёртывание лабораторного стенда и управление опытами в Linux."""
import argparse
import fcntl
import ipaddress
import json
import os
import re
import secrets
import select
import signal
import stat
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common import (
    COMPETING_VERSION,
    DEST_PORT,
    PROBE_IMAGE,
    UDP_PORT,
    XRAY_IMAGE,
    XRAY_PORT,
    XRAY_VERSION,
    atomic,
    integer,
    load,
    now,
    number,
    save,
    scenario,
    uid,
)
from competing import evaluate, legacy_pressure
from server.network import BASELINE, OWNER, Network, SafetyError, cmd
from server.xray_config import (
    MODES,
    SNI,
    address,
    client_config,
    server_config,
    vless_uri,
    x25519,
)

STATE = ROOT / ".lab"
UNIT = "ml-netlab-watchdog.service"
RESERVE = 32 * 1024**2
WALL_LIMIT = 900


def image(cfg):
    return f'ml-netlab:{cfg["deployment"]}'


def path(name):
    return STATE / name


def info(name):
    return load(path(name + ".json"))


def write(name, value):
    save(path(name + ".json"), value)


@contextmanager
def locked():
    with path("lock").open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


def service(action):
    cmd("systemctl", action, UNIT, timeout=15)


def install_unit():
    unit = Path("/etc/systemd/system") / UNIT
    content = f"""# Managed by ml-netlab at {ROOT}
[Unit]
Description=ML network lab watchdog
After=docker.service
Requires=docker.service

[Service]
Type=simple
WorkingDirectory={ROOT}
ExecStart=/usr/bin/python3 {ROOT}/server/lab.py watchdog
ExecStopPost=/usr/bin/python3 {ROOT}/server/lab.py watchdog-failed
Restart=always
RestartSec=1s
TimeoutStopSec=5s
"""
    if unit.exists() and unit.read_text() != content:
        raise SafetyError(f"Файл {unit} уже существует с другим содержимым")
    if not unit.exists():
        atomic(unit, content)
        unit.chmod(0o644)
        cmd("systemctl", "daemon-reload")


def account(ledger, generation, tx):
    if ledger["generation"] != generation:
        raise SafetyError("Обнаружен неожиданный перезапуск Xray или смена интерфейса")
    if tx < ledger["last_tx"]:
        raise SafetyError("Обнаружен сброс счётчика TX")
    ledger["used_bytes"] += tx - ledger["last_tx"]
    ledger["last_tx"] = tx
    if ledger["used_bytes"] >= ledger["budget_bytes"] - RESERVE:
        raise SafetyError("Достигнут бюджет трафика с учётом защитного резерва")


def renew_ledger(ledger, net):
    try:
        account(ledger, net.generation, net.tx_bytes())
    finally:
        write("traffic", ledger)


def disable_udp(active):
    path("udp.lease").unlink(missing_ok=True)
    if not active or not active.get("udp_pid"):
        return
    pid = active["udp_pid"]
    try:
        fd = os.pidfd_open(pid)
    except ProcessLookupError:
        return
    try:
        argv = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        if active["token"].encode() in argv and str(ROOT / "server/probe.py").encode() in argv:
            signal.pidfd_send_signal(fd, signal.SIGTERM)
            waiter = select.poll()
            waiter.register(fd, select.POLLIN)
            if not waiter.poll(2000):
                raise SafetyError("UDP-генератор не завершился")
    except (FileNotFoundError, ProcessLookupError):
        pass
    finally:
        os.close(fd)


def clear_lease():
    active = info("active") if path("active.json").exists() else None
    disable_udp(active)
    path("active.json").unlink(missing_ok=True)


def prevent(network, reason, uncertain=True):
    ledger = info("traffic")
    if not ledger["hold"]:
        ledger["hold"] = reason
        if uncertain:
            ledger["used_bytes"] += RESERVE
        write("traffic", ledger)
    try:
        clear_lease()
    finally:
        network.stop_xray()


def health(ledger):
    return {key: ledger[key] for key in ("used_bytes", "budget_bytes", "hold")}


def check_owner(active, request):
    if (
        not active
        or active["run"] != uid(request.get("run"))
        or active["token"] != uid(request.get("token"))
    ):
        raise RuntimeError("Сценарий истёк, сброшен или принадлежит другой попытке")


def extend(active, ttl):
    active["deadline"] = time.monotonic() + integer(ttl, 10, WALL_LIMIT)
    write("active", active)
    if active["phase"] == "fault" and active.get("spec", {}).get("background_pct"):
        atomic(path("udp.lease"), f'{active["token"]} {active["deadline"]}\n')


def begin_udp(net, active):
    spec = active["spec"]
    mbps = spec["base_mbps"] * spec["background_pct"] / 100
    if mbps:
        pacing = (
            ("--bounded-catch-up", "--queue-packets", str(spec["queue_packets"]))
            if competing_active(active)
            else ()
        )
        with path("udp.log").open("wb") as stream:
            process = subprocess.Popen(
                net.argv(
                    sys.executable,
                    "-B",
                    str(ROOT / "server/probe.py"),
                    "send",
                    "--bind",
                    net.cfg["xray_ip"],
                    "--dest",
                    net.cfg["udp_ip"],
                    "--port",
                    str(UDP_PORT),
                    "--mbps",
                    str(mbps),
                    "--lease",
                    str(path("udp.lease")),
                    "--token",
                    active["token"],
                    *pacing,
                ),
                stdin=subprocess.DEVNULL,
                stdout=stream,
                stderr=stream,
                start_new_session=True,
                pass_fds=(net.fd,),
            )
        active["udp_pid"] = process.pid
        write("active", active)


def generator_running(net, active):
    spec = active["spec"]
    rate = spec["base_mbps"] * spec["background_pct"] / 100
    pid = active.get("udp_pid")
    if not pid:
        return False
    proc = Path(f"/proc/{pid}")
    expected = [
        sys.executable,
        "-B",
        str(ROOT / "server/probe.py"),
        "send",
        "--bind",
        net.cfg["xray_ip"],
        "--dest",
        net.cfg["udp_ip"],
        "--port",
        str(UDP_PORT),
        "--mbps",
        str(rate),
        "--lease",
        str(path("udp.lease")),
        "--token",
        active["token"],
        "--bounded-catch-up",
        "--queue-packets",
        str(spec["queue_packets"]),
    ]
    try:
        command = proc.joinpath("cmdline").read_bytes().rstrip(b"\0").split(b"\0")
        observed_ns = proc.joinpath("ns/net").stat()
    except (FileNotFoundError, ProcessLookupError):
        return False
    wanted_ns = os.fstat(net.fd)
    return command == [os.fsencode(arg) for arg in expected] and (
        observed_ns.st_dev,
        observed_ns.st_ino,
    ) == (wanted_ns.st_dev, wanted_ns.st_ino)


def differ(before, after):
    delta = {key: after[key] - before[key] for key in before if key != "qlen"}
    if min(delta.values()) < 0:
        raise SafetyError("Сброшены счётчики очереди или потоков")
    return delta


def congestion_evidence(delta, queue_packets, peak):
    return legacy_pressure(delta, queue_packets, peak)


class CongestionNotConfirmed(RuntimeError):
    def __init__(self, active):
        super().__init__("Перегрузка общей очереди под нагрузкой не подтверждена")
        self.evidence = {
            key: active[key]
            for key in ("run", "spec", "shape", "loaded_delta", "peak_loaded_qlen")
        }


class CompetingTrafficNotConfirmed(RuntimeError):
    def __init__(self, active):
        super().__init__("Конкурирующий UDP-трафик не подтверждён серверными измерениями")
        self.evidence = {
            key: active[key]
            for key in (
                "run",
                "spec",
                "shape",
                "loaded_delta",
                "peak_loaded_qlen",
                "loaded_samples",
                "generator_checks",
                "competing_traffic",
            )
        }


def competing_active(active):
    return (
        active.get("methodology_version", 1) == COMPETING_VERSION
        and active["spec"]["label"] == 1
    )


def queue_sample(net, active):
    if not competing_active(active):
        return net.counters()
    before = time.monotonic_ns()
    counters = net.counters(strict=True)
    after = time.monotonic_ns()
    active.setdefault("loaded_samples", []).append(
        {**counters, "time_ns": (before + after) // 2}
    )
    return counters


def sample(net, active):
    if active and active.get("loaded_start") and "loaded_delta" not in active:
        current = queue_sample(net, active)
        differ(active["loaded_start"], current)
        active["peak_loaded_qlen"] = max(active["peak_loaded_qlen"], current["qlen"])
        return current
    return None


def rpc(network, request, watchdog=False):
    cfg = network.cfg
    ledger = info("traffic")
    if ledger["hold"]:
        if watchdog:
            prevent(network, ledger["hold"])
            return {}
        raise SafetyError(ledger["hold"])
    if not ledger["running"]:
        if watchdog:
            return {}
        raise SafetyError("Стенд остановлен")
    action = request.get("action")
    if not watchdog and cmd("systemctl", "is-active", UNIT, check=False).returncode:
        prevent(network, "Watchdog не работает")
        raise SafetyError("Watchdog не работает")
    try:
        with network.namespace(healthy=not watchdog) as net:
            renew_ledger(ledger, net)
            active = info("active") if path("active.json").exists() else None
            if active and active["deadline"] <= time.monotonic():
                clear_lease()
                net.configure(BASELINE)
                write(
                    "watchdog-event",
                    {
                        "at": now(),
                        "event": "expired",
                        "run": active["run"],
                        "source": "watchdog" if watchdog else "rpc",
                    },
                )
                active = None
            shape = active["shape"] if active else None
            net.validate(spec=BASELINE if not shape else None, expected=shape)
            if watchdog:
                if sample(net, active) is not None:
                    write("active", active)
                return {}
            details = {
                "deployment": cfg["deployment"],
                "generation": net.generation,
                "traffic": health(ledger),
                "methodology_versions": [1, COMPETING_VERSION],
            }
            if action == "status":
                return {
                    **details,
                    "busy": active is not None,
                    "watchdog_event": (
                        info("watchdog-event") if path("watchdog-event.json").exists() else None
                    ),
                }
            if action == "claim":
                if active:
                    raise RuntimeError("Стенд уже обслуживает другую попытку")
                version = integer(request.get("methodology_version", 1), 1, COMPETING_VERSION)
                extend(
                    {
                        "run": uid(request.get("run")),
                        "token": uid(request.get("token")),
                        "methodology_version": version,
                        "shape": None,
                        "phase": "before",
                        "claim_at": now(),
                    },
                    request.get("ttl"),
                )
                return details
            check_owner(active, request)
            phase = active["phase"]
            if action == "cancel":
                clear_lease()
                net.configure(BASELINE)
                return details
            if action == "apply" and phase == "before":
                spec = scenario(request.get("spec"))
                if (
                    active.get("methodology_version", 1) == COMPETING_VERSION
                    and spec["label"] == 1
                    and not 75 <= spec["background_pct"] <= 120
                ):
                    raise ValueError(
                        "Для competing_traffic требуется предложенная нагрузка 75–120%"
                    )
                ttl = integer(request.get("ttl"), 10, WALL_LIMIT)
                try:
                    active.update(
                        phase="fault",
                        spec=spec,
                        shape=net.configure(spec),
                        applied_at=now(),
                        applied=net.counters(),
                    )
                    extend(active, ttl)
                    begin_udp(net, active)
                except (OSError, ValueError, SafetyError):
                    clear_lease()
                    net.configure(BASELINE)
                    raise
                return {**details, "shape": active["shape"], "applied": active["applied"]}
            if action == "renew":
                extend(active, request.get("ttl"))
                return details
            if action == "loaded-start" and phase == "fault" and "loaded_start" not in active:
                if competing_active(active):
                    active["generator_checks"] = {
                        "loaded_start": generator_running(net, active)
                    }
                active["loaded_start"] = queue_sample(net, active)
                active["peak_loaded_qlen"] = active["loaded_start"]["qlen"]
                write("active", active)
                return details
            if action == "loaded-end" and phase == "fault" and "loaded_delta" not in active:
                current = sample(net, active)
                if current is None:
                    raise RuntimeError("Начало нагрузки не отмечено")
                active["loaded_delta"] = differ(active["loaded_start"], current)
                if competing_active(active):
                    active["generator_checks"]["loaded_end"] = generator_running(net, active)
                    active["competing_traffic"] = evaluate(
                        active["spec"],
                        active["shape"],
                        active["loaded_samples"],
                        active["generator_checks"],
                    )
                write("active", active)
                return details
            if action == "reset" and phase == "fault" and "loaded_delta" in active:
                final = net.counters()
                delta = differ(active["applied"], final)
                spec = active["spec"]
                if competing_active(active) and not active["competing_traffic"]["confirmed"]:
                    raise CompetingTrafficNotConfirmed(active)
                if spec["background_pct"] and delta["udp_packets"] <= 0:
                    raise RuntimeError("Счётчик конкурирующего UDP не вырос")
                if (
                    spec["label"] == 1
                    and not competing_active(active)
                    and not congestion_evidence(
                        active["loaded_delta"],
                        spec["queue_packets"],
                        active["peak_loaded_qlen"],
                    )
                ):
                    raise CongestionNotConfirmed(active)
                disable_udp(active)
                net.configure(BASELINE)
                active.update(
                    phase="after", shape=None, reset_at=now(), final=final, total_delta=delta
                )
                write("active", active)
                return details
            if action == "commit" and phase == "after":
                evidence = {
                    k: v for k, v in active.items() if k not in {"token", "deadline", "udp_pid"}
                }
                clear_lease()
                return {**details, "evidence": evidence}
            raise RuntimeError(f"Недопустимый этап сценария: {action!r} ({phase})")
    except (SafetyError, KeyError) as exc:
        prevent(
            network, str(exc), uncertain=ledger["used_bytes"] < ledger["budget_bytes"] - RESERVE
        )
        raise SafetyError(str(exc)) from exc


def labeled_run(net, role, *args):
    return cmd(
        "docker",
        "create",
        "--name",
        net.name(role),
        "--label",
        f'{OWNER}={net.cfg["deployment"]}',
        "--network",
        net.name("bridge"),
        "--restart",
        "no",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--read-only",
        "--memory",
        "128m",
        "--cpus",
        "0.5",
        "--pids-limit",
        "64",
        "--log-driver",
        "local",
        "--log-opt",
        "max-size=2m",
        "--log-opt",
        "max-file=2",
        *args,
        timeout=15,
    )


def mount(source, target):
    return f"type=bind,source={path(source)},target={target},readonly"


def open_gate(ns):
    deadline = time.monotonic() + 8
    while True:
        try:
            fd = os.open(path("gate/start"), os.O_WRONLY | os.O_NONBLOCK)
        except OSError:
            if time.monotonic() >= deadline:
                raise SafetyError("Контейнер Xray не ожидает на стартовом FIFO")
            time.sleep(0.1)
            continue
        try:
            os.write(fd, b"ready\n")
        finally:
            os.close(fd)
        break
    while time.monotonic() < deadline:
        if ns.run("ss", "-H", "-ltn", "sport", "=", f":{XRAY_PORT}").strip():
            return
        time.sleep(0.1)
    raise SafetyError("Xray не открыл экспериментальный TCP-порт")


def deploy(args):
    if ROOT != Path("/opt/ml-netlab"):
        raise ValueError(
            "Развёртывание: скопируйте код в /opt/ml-netlab от имени администратора"
        )
    install_unit()
    if not path("config.json").exists():
        subnet = ipaddress.IPv4Network(args.subnet)
        private = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
        if (
            not any(subnet.subnet_of(ipaddress.IPv4Network(n)) for n in private)
            or subnet.prefixlen > 28
        ):
            raise ValueError("Требуется частная сеть IPv4 /28 или крупнее")
        host = address(args.host)
        integer(args.port, 1024, 65535)
        bind = str(ipaddress.IPv4Address(args.bind))
        budget = int(number(args.budget_gb, 0.1, 1000) * 1_000_000_000)
        ledger = (
            info("traffic")
            if path("traffic.json").exists()
            else {
                "used_bytes": 0,
                "last_tx": 0,
                "generation": None,
                "hold": None,
                "running": False,
                "review": [],
            }
        )
        ledger["budget_bytes"] = budget
        write("traffic", ledger)
        cfg = {
            "deployment": str(uuid.uuid4()),
            "subnet": str(subnet),
            "host": host,
            "port": args.port,
            "bind": bind,
            "mode": args.mode,
            "xray_ip": str(subnet[2]),
            "probe_ip": str(subnet[3]),
            "udp_ip": str(subnet[4]),
        }
        write("config", cfg)
    else:
        cfg = info("config")
        if (
            cfg["host"],
            cfg["port"],
            cfg["subnet"],
            cfg["mode"],
            cfg["bind"],
            info("traffic")["budget_bytes"],
        ) != (
            args.host,
            args.port,
            args.subnet,
            args.mode,
            args.bind,
            int(args.budget_gb * 1e9),
        ):
            raise ValueError("Параметры существующего стенда отличаются. См. remove и README.")
    net = Network(cfg)
    ledger = info("traffic")
    if ledger["hold"]:
        raise SafetyError(ledger["hold"])
    if ledger["running"]:
        raise ValueError("Стенд уже запущен. Для проверки используйте status.")
    if ledger["used_bytes"] >= ledger["budget_bytes"] - RESERVE:
        raise SafetyError("Бюджет трафика исчерпан")
    path("gate").mkdir(exist_ok=True, mode=0o755)
    path("gate").chmod(0o755)
    fifo = path("gate/start")
    if not fifo.exists():
        os.mkfifo(fifo, 0o644)
    if not stat.S_ISFIFO(fifo.lstat().st_mode):
        raise SafetyError("Стартовый канал Xray должен быть FIFO")
    fifo.chmod(0o644)
    try:
        cmd(
            "docker",
            "build",
            "--build-arg",
            f"XRAY_IMAGE={XRAY_IMAGE}",
            "--build-arg",
            f"PROBE_IMAGE={PROBE_IMAGE}",
            "--label",
            f'{OWNER}={cfg["deployment"]}',
            "-t",
            image(cfg),
            "-f",
            str(ROOT / "server/Dockerfile"),
            str(ROOT),
            timeout=900,
        )
        if net.resource("network", net.name("bridge"), missing=True) is None:
            cmd(
                "docker",
                "network",
                "create",
                "--driver",
                "bridge",
                "--subnet",
                cfg["subnet"],
                "--label",
                f'{OWNER}={cfg["deployment"]}',
                net.name("bridge"),
            )
        if not all(
            path(name).exists() for name in ("server.json", "client.json", "tls.key", "tls.crt")
        ):
            if any(net.container(role, missing=True) for role in ("xray", "http", "udp")):
                raise SafetyError(
                    "Неполный комплект файлов действующих ресурсов. Выполните remove."
                )
            generate_profiles(cfg)
        validate_profiles(cfg)
        specs = (
            (
                "http",
                "--ip",
                cfg["probe_ip"],
                "--mount",
                mount("tls.crt", "/app/tls.crt"),
                "--mount",
                mount("tls.key", "/app/tls.key"),
                image(cfg),
                "serve",
                "--bind",
                cfg["probe_ip"],
                "--port",
                str(DEST_PORT),
                "--cert",
                "/app/tls.crt",
                "--key",
                "/app/tls.key",
            ),
            (
                "udp",
                "--ip",
                cfg["udp_ip"],
                image(cfg),
                "receive",
                "--bind",
                cfg["udp_ip"],
                "--port",
                str(UDP_PORT),
            ),
            (
                "xray",
                "--ip",
                cfg["xray_ip"],
                "-p",
                f'{cfg["bind"]}:{cfg["port"]}:{XRAY_PORT}/tcp',
                "--mount",
                mount("server.json", "/config.json"),
                "--mount",
                mount("gate", "/gate"),
                "--entrypoint",
                "/bin/sh",
                image(cfg),
                "/app/gate.sh",
            ),
        )
        for role, *params in specs:
            item = net.container(role, missing=True)
            if item is None:
                labeled_run(net, role, *params)
                item = net.container(role)
            if not item["State"]["Running"]:
                cmd("docker", "start", item["Id"], timeout=15)
        with net.namespace() as ns:
            ns.initialize()
            ledger.update(generation=ns.generation, last_tx=ns.tx_bytes(), running=True)
            write("traffic", ledger)
            service("start")
            open_gate(ns)
        return {
            "deployment": cfg["deployment"],
            "port": cfg["port"],
            "client_config": str(path("client.json")),
            "uri_file": str(path("client.vless")),
        }
    except BaseException:
        net.stop_xray()
        ledger["running"] = False
        write("traffic", ledger)
        raise


def generate_profiles(cfg):
    runner = [
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "--cap-drop",
        "ALL",
        "--entrypoint",
        "/usr/local/bin/xray",
    ]
    version = cmd(*runner, image(cfg), "version").stdout.splitlines()[0]
    if not version.startswith(f"Xray {XRAY_VERSION} "):
        raise SafetyError(f"Неожиданная версия Xray: {version}")
    private, public = x25519(cmd(*runner, image(cfg), "x25519").stdout)
    profile = {
        **cfg,
        "uuid": str(uuid.uuid4()),
        "path": "/" + secrets.token_hex(12),
        "short_id": secrets.token_hex(8),
        "public_key": public,
    }
    cmd(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-days",
        "3650",
        "-subj",
        f"/CN={SNI}",
        "-addext",
        f"subjectAltName=DNS:{SNI}",
        "-keyout",
        str(path("tls.key")),
        "-out",
        str(path("tls.crt")),
    )
    write("server", server_config(profile, private))
    write("client", client_config(profile))
    atomic(path("client.vless"), vless_uri(profile) + "\n")
    for name in ("server.json", "tls.key", "tls.crt"):
        path(name).chmod(0o644)


def validate_profiles(cfg):
    runner = [
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "--cap-drop",
        "ALL",
        "--entrypoint",
        "/usr/local/bin/xray",
    ]
    for name in ("server.json", "client.json"):
        cmd(
            *runner,
            "--user",
            "0:0",
            "--mount",
            mount(name, "/config.json"),
            image(cfg),
            "run",
            "-test",
            "-config",
            "/config.json",
        )


def stop(network, remove=False):
    clear_lease()
    ledger = info("traffic")
    try:
        if ledger["running"] and not ledger["hold"]:
            with network.namespace(healthy=False) as ns:
                ns.configure(BASELINE)
                renew_ledger(ledger, ns)
        network.stop_xray()
    except SafetyError as exc:
        prevent(network, str(exc), uncertain=True)
        ledger = info("traffic")
    ledger["running"] = False
    write("traffic", ledger)
    for role in ("xray", "http", "udp"):
        item = network.container(role, missing=True)
        if item:
            if item["State"]["Running"]:
                cmd("docker", "stop", "-t", "2", item["Id"], timeout=10)
            if remove:
                cmd("docker", "rm", item["Id"])
    if remove:
        item = network.resource("network", network.name("bridge"), missing=True)
        if item:
            cmd("docker", "network", "rm", item["Id"])
        artifact = network.resource("image", image(network.cfg), missing=True)
        if artifact:
            cmd("docker", "image", "rm", image(network.cfg))
        for name in (
            "server.json",
            "client.json",
            "client.vless",
            "tls.key",
            "tls.crt",
            "config.json",
            "watchdog-event.json",
            "udp.log",
            "gate/start",
        ):
            path(name).unlink(missing_ok=True)
    return health(info("traffic"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("rpc", "watchdog", "watchdog-failed", "status", "stop", "remove"):
        sub.add_parser(action)
    setup = sub.add_parser("deploy")
    setup.add_argument("--host", required=True)
    setup.add_argument("--port", type=int, default=18443)
    setup.add_argument("--bind", default="0.0.0.0")
    setup.add_argument("--subnet", default="172.30.254.0/28")
    setup.add_argument("--mode", choices=MODES, default="auto")
    setup.add_argument("--budget-gb", type=float, default=300)
    ack = sub.add_parser("ack")
    ack.add_argument("--reason", required=True)
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.exit(2, "Контроллер требует root или ограниченный sudo.\n")
    STATE.mkdir(mode=0o700, exist_ok=True)
    if args.action == "watchdog":
        while True:
            with locked():
                if path("config.json").exists():
                    try:
                        rpc(Network(info("config")), {}, watchdog=True)
                    except (SafetyError, OSError, ValueError) as exc:
                        print(f"Watchdog: {exc}", file=sys.stderr, flush=True)
            time.sleep(1)
    try:
        with locked():
            if args.action == "deploy":
                result = deploy(args)
            elif args.action == "ack":
                ledger = info("traffic")
                if ledger["running"] or not ledger["hold"]:
                    raise ValueError(
                        "Сначала выполните stop/remove и проверьте причину блокировки."
                    )
                ledger["review"].append(
                    {"at": now(), "hold": ledger["hold"], "reason": args.reason}
                )
                ledger["hold"] = None
                write("traffic", ledger)
                result = health(ledger)
            elif args.action == "watchdog-failed":
                if path("config.json").exists() and info("traffic")["running"]:
                    prevent(Network(info("config")), "Служба Watchdog остановилась")
                result = {}
            else:
                net = Network(info("config"))
                if args.action in {"stop", "remove"}:
                    result = stop(net, args.action == "remove")
                else:
                    request = (
                        json.loads(sys.stdin.read(16385))
                        if args.action == "rpc"
                        else {"action": "status"}
                    )
                    result = rpc(net, request)
    except SafetyError as exc:
        print(json.dumps({"ok": False, "fatal": True, "error": str(exc)}, ensure_ascii=False))
        return 2
    except CongestionNotConfirmed as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "fatal": False,
                    "error": str(exc),
                    "code": "congestion_unconfirmed",
                    "evidence": exc.evidence,
                },
                ensure_ascii=False,
            )
        )
        return 1
    except CompetingTrafficNotConfirmed as exc:
        print(
            json.dumps(
                {
                    "ok": False,
                    "fatal": False,
                    "error": str(exc),
                    "code": "competing_traffic_unconfirmed",
                    "evidence": exc.evidence,
                },
                ensure_ascii=False,
            )
        )
        return 1
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        print(json.dumps({"ok": False, "fatal": False, "error": str(exc)}, ensure_ascii=False))
        return 1
    if args.action in {"stop", "remove"}:
        service("stop")
        if args.action == "remove":
            unit = Path("/etc/systemd/system") / UNIT
            if unit.exists() and f"# Managed by ml-netlab at {ROOT}\n" in unit.read_text():
                unit.unlink()
                cmd("systemctl", "daemon-reload")
    print(json.dumps({"ok": True, **result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
