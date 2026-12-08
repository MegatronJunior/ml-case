"""Direct OpenSSH control and an independent lease heartbeat."""

import ipaddress
import json
import re
import shlex
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from client.measure import probe
from common import DEST_PORT, SOCKS_PORT


class ControlError(RuntimeError):
    pass


class Transient(ControlError):
    pass


class Fatal(ControlError):
    pass


class Remote:
    def __init__(self, host, port, identity, root):
        if not host or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.@-]{0,255}", host):
            raise ValueError("--ssh-host: ожидается пользователь@хост IPv4 или DNS")
        command = f"sudo -n /usr/bin/python3 {shlex.quote(root + '/server/lab.py')} rpc"
        self.command = [
            "ssh",
            "-F",
            "/dev/null",
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "ProxyCommand=none",
            "-o",
            "ProxyJump=none",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "ConnectTimeout=5",
            "-o",
            "ServerAliveInterval=4",
            "-o",
            "ServerAliveCountMax=2",
            "-p",
            str(port),
        ]
        if identity:
            self.command += ["-o", "IdentitiesOnly=yes", "-i", str(Path(identity).expanduser())]
        self.command += ["--", host, command]

    def __call__(self, action, **data):
        try:
            result = subprocess.run(
                self.command,
                input=json.dumps({"action": action, **data}),
                encoding="utf-8",
                errors="replace",
                capture_output=True,
                timeout=16,
            )
        except subprocess.TimeoutExpired as exc:
            raise Transient("Истёк тайм-аут управляющего SSH") from exc
        except OSError as exc:
            raise Fatal(f"Не удалось запустить ssh: {exc}") from exc
        if result.returncode == 255:
            raise Transient(f"SSH недоступен: {result.stderr.strip()[:500]}")
        try:
            reply = json.loads(result.stdout.splitlines()[-1])
        except (ValueError, IndexError) as exc:
            raise Fatal(f"Контроллер не вернул JSON: {result.stderr.strip()[:500]}") from exc
        if not reply.get("ok"):
            if reply.get("code") in {"congestion_unconfirmed", "competing_traffic_unconfirmed"}:
                error = (
                    CompetingTrafficNotConfirmed
                    if reply["code"] == "competing_traffic_unconfirmed"
                    else CongestionNotConfirmed
                )
                raise error(reply["error"], reply["evidence"])
            error = Fatal if reply.get("fatal") else Transient
            raise error(reply["error"])
        return reply


class CongestionNotConfirmed(Transient):
    def __init__(self, message, evidence):
        super().__init__(message)
        self.evidence = evidence


class CompetingTrafficNotConfirmed(CongestionNotConfirmed):
    pass


class Lease:
    def __init__(self, remote, run, token, methodology_version=1):
        self.remote, self.owner = remote, {"run": run, "token": token}
        self.stop_event = threading.Event()
        self.thread = None
        self.error = None
        self.ttl = 45
        self.methodology_version = methodology_version

    def send(self, action, **data):
        return self.remote(action, **self.owner, **data)

    def verify(self):
        if self.error is not None:
            raise self.error

    def maintain(self):
        while not self.stop_event.wait(6):
            try:
                self.send("renew", ttl=self.ttl)
            except ControlError as exc:
                self.error = exc
                return

    def __enter__(self):
        contract = (
            {"methodology_version": self.methodology_version}
            if self.methodology_version != 1
            else {}
        )
        self.send("claim", ttl=self.ttl, **contract)
        self.thread = threading.Thread(target=self.maintain, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join()

    def commit(self):
        self.__exit__()
        self.verify()
        return self.send("commit")


def wait_control(remote, window, delay, token=None):
    until = time.monotonic() + window
    while True:
        try:
            state = remote("status")
            if state["busy"] and token:
                try:
                    remote("cancel", **token)
                except Transient:
                    pass
                state = remote("status")
            if not state["busy"]:
                return state
            raise Transient("Активная попытка принадлежит другому клиенту или ещё не истекла")
        except Transient as exc:
            remaining = until - time.monotonic()
            if remaining <= 0:
                raise Transient(f"Окно восстановления SSH исчерпано: {exc}") from exc
            print(f"Ожидание управления: {exc}", flush=True)
            time.sleep(min(max(0.1, delay), remaining))


def probe_address(config):
    if (
        len(config["inbounds"]) != 1
        or config["inbounds"][0]["listen"] != "127.0.0.1"
        or config["inbounds"][0]["port"] != SOCKS_PORT
        or config["inbounds"][0]["protocol"] != "socks"
    ):
        raise ValueError("Ожидается сгенерированный профиль SOCKS на loopback")
    (rule,) = config["routing"]["rules"]
    if str(rule["port"]) != str(DEST_PORT) or rule["network"] != "tcp":
        raise ValueError("Профиль должен разрешать единственный тестовый адрес HTTP")
    (address,) = rule["ip"]
    return str(ipaddress.IPv4Interface(address).ip)


class Xray:
    def __init__(self, executable, config, directory, external=False):
        self.executable, self.config, self.directory = executable, config, directory
        self.external, self.process = external, None

    def check(self):
        if self.process is not None and self.process.poll() is not None:
            raise Transient(f"Процесс Xray завершился с кодом {self.process.returncode}")

    def ready(self, probe_ip, settings, retry=True):
        if not self.external and (self.process is None or self.process.poll() is not None):
            with (self.directory / "xray.log").open("ab") as log:
                import os

                root = Path(__file__).resolve().parents[1]
                self.process = subprocess.Popen(
                    ["bash", str(root / "client" / "start-xray.sh"), str(self.config)],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=log,
                    env={**os.environ, "XRAY_BIN": self.executable},
                )
        deadline = time.monotonic() + (12 if retry else 0)
        while True:
            self.check()
            if probe(probe_ip, settings, "preflight")["ok"]:
                return
            if time.monotonic() >= deadline:
                raise Transient("HTTP через экспериментальный SOCKS недоступен")
            time.sleep(0.5)

    def close(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
