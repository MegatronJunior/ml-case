"""Docker ownership, bounded commands, and traffic control in pinned netns."""

import json
import os
import subprocess
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path

from common import UDP_PORT, XRAY_PORT

OWNER = "org.ml-netlab.id"
BASELINE = {
    "label": 0,
    "base_mbps": 20,
    "queue_packets": 120,
    "background_pct": 0,
    "loss_pct": 0,
    "correlation_pct": 0,
    "limit_pct": 100,
}


def loss_model(spec):
    p = spec["loss_pct"]
    rho = spec["correlation_pct"] / 100
    if rho == 0:
        return "random", {"loss": p}
    return "gemodel", {"p": p * (1 - rho), "r": (100 - p) * (1 - rho), "1-h": 100, "1-k": 0}


class SafetyError(RuntimeError):
    pass


def cmd(*args, fds=(), timeout=6, check=True):
    if args[0] == "docker":
        args = ("docker", "--host", "unix:///var/run/docker.sock", *args[1:])
    try:
        result = subprocess.run(
            args, capture_output=True, text=True, timeout=timeout, pass_fds=fds
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SafetyError(f"{args[0]}: {exc}") from exc
    if check and result.returncode:
        raise SafetyError(f"{args[0]}: {result.stderr.strip()[:500]}")
    return result


class Network:
    def __init__(self, cfg):
        self.cfg = cfg

    def resource(self, kind, name, missing=False):
        result = cmd("docker", kind, "inspect", name, check=False)
        if result.returncode:
            if missing and (
                "no such" in result.stderr.lower() or "not found" in result.stderr.lower()
            ):
                return None
            raise SafetyError(result.stderr.strip())
        entry = json.loads(result.stdout)[0]
        labels = entry.get("Config", entry).get("Labels") or {}
        if labels.get(OWNER) != self.cfg["deployment"]:
            raise SafetyError(f"Ресурс {name} существует и принадлежит другому проекту")
        return entry

    def container(self, role, missing=False):
        return self.resource("container", self.name(role), missing)

    def name(self, role):
        return "ml-netlab-" + role

    @contextmanager
    def namespace(self, healthy=True):
        if healthy:
            for role in ("http", "udp"):
                if not self.container(role)["State"]["Running"]:
                    raise SafetyError(f"Контейнер {role} остановлен")
        inspect = self.container("xray")
        state = inspect["State"]
        if not state["Running"] or state.get("Restarting") or state["Pid"] <= 1:
            raise SafetyError("Экспериментальный Xray остановлен")
        try:
            fd = os.open(f'/proc/{state["Pid"]}/ns/net', os.O_RDONLY)
        except OSError as exc:
            raise SafetyError("Сетевое пространство Xray исчезло") from exc
        try:
            second = self.container("xray")
            if (second["Id"], second["State"]["Pid"], second["State"]["StartedAt"]) != (
                inspect["Id"],
                state["Pid"],
                state["StartedAt"],
            ):
                raise SafetyError("Контейнер Xray изменился при открытии netns")
            identity = os.fstat(fd)
            if identity.st_ino == os.stat("/proc/self/ns/net").st_ino:
                raise SafetyError("Операции с namespace хоста запрещены")
            net = Namespace(fd, self.cfg)
            links = net.read("ip", "-j", "-4", "addr", "show")
            target = [
                link
                for link in links
                if link["ifname"] != "lo"
                and any(a["local"] == self.cfg["xray_ip"] for a in link.get("addr_info", []))
            ]
            others = [link for link in links if link["ifname"] != "lo"]
            attached = second["NetworkSettings"]["Networks"]
            if len(target) != 1 or len(others) != 1 or list(attached) != [self.name("bridge")]:
                raise SafetyError(
                    "Xray должен быть подключён только к экспериментальному bridge"
                )
            net.iface = target[0]["ifname"]
            net.generation = [
                Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                inspect["Id"],
                state["StartedAt"],
                identity.st_ino,
                target[0]["ifindex"],
            ]
            yield net
        finally:
            os.close(fd)

    def stop_xray(self):
        record = self.container("xray", missing=True)
        if record and record["State"]["Running"]:
            cmd("docker", "kill", record["Id"])


class Namespace:
    def __init__(self, fd, cfg):
        self.fd = fd
        self.cfg = cfg

    def argv(self, *args):
        return ("nsenter", f"--net=/proc/self/fd/{self.fd}", "--", *args)

    def run(self, *args):
        return cmd(*self.argv(*args), fds=(self.fd,)).stdout

    def read(self, *args):
        try:
            return json.loads(self.run(*args))
        except ValueError as exc:
            raise SafetyError(f"{args[0]}: получен некорректный JSON") from exc

    def tc(self, *args):
        return self.run("tc", *args)

    def configure(self, spec, initial=False):
        dev = self.iface
        rate = round(spec["base_mbps"] * spec["limit_pct"] * 10)
        verb = "replace" if initial else "change"
        self.tc(
            "qdisc",
            verb,
            "dev",
            dev,
            "root",
            "handle",
            "1:",
            "tbf",
            "rate",
            f"{rate}kbit",
            "burst",
            "32768",
            "limit",
            "262144",
        )
        if not initial:
            self.tc("qdisc", "del", "dev", dev, "parent", "1:1", "handle", "10:")
        leaf = ["qdisc", "add", "dev", dev, "parent", "1:1", "handle", "10:"]
        if spec["loss_pct"]:
            model, parameters = loss_model(spec)
            self.tc(
                *leaf,
                "netem",
                "limit",
                str(spec["queue_packets"]),
                "loss",
                model,
                *(f"{value:.8f}%" for value in parameters.values()),
            )
        else:
            self.tc(*leaf, "pfifo", "limit", str(spec["queue_packets"]))
        return self.validate(spec)

    def validate(self, spec=None, expected=None):
        data = self.read("tc", "-s", "-j", "-d", "qdisc", "show", "dev", self.iface)
        root = next((q for q in data if q.get("root") and q["handle"] == "1:"), {})
        leaf = next((q for q in data if q["handle"] == "10:" and q.get("parent") == "1:1"), {})
        if root.get("kind") != "tbf" or leaf.get("kind") not in {"netem", "pfifo"}:
            raise SafetyError("Общая очередь TBF → NetEm/pfifo отсутствует")
        params = [
            {"kind": item["kind"], "options": item.get("options")} for item in (root, leaf)
        ]
        if not all(p["options"] for p in params):
            raise SafetyError("iproute2 не возвращает параметры qdisc в JSON")
        if expected is not None and params != expected:
            raise SafetyError("Параметры qdisc изменились")
        if spec is not None:
            rate = round(spec["base_mbps"] * spec["limit_pct"] * 10) * 125
            if (
                root["options"].get("rate") != rate
                or leaf["options"].get("limit") != spec["queue_packets"]
                or leaf["kind"] != ("netem" if spec["loss_pct"] else "pfifo")
            ):
                raise SafetyError("Фактические rate/limit/kind отличаются от сценария")
            if spec["loss_pct"]:
                model, parameters = loss_model(spec)
                loss = leaf["options"].get(f"loss-{model}", {})
                for field, wanted in parameters.items():
                    measured = loss.get(field)
                    if (
                        not isinstance(measured, (int, float))
                        or abs(measured * 100 - wanted) >= 0.02
                    ):
                        raise SafetyError(f"NetEm: параметр {field} не подтверждён: {loss}")
                if model == "random" and loss.get("correlation", 0):
                    raise SafetyError("NetEm: обнаружена корреляция для случайных потерь")
        return params

    def initialize(self):
        self.run("ethtool", "-K", self.iface, "tso", "off", "gso", "off", "gro", "off")
        result = self.configure(BASELINE, initial=True)
        self.tc("qdisc", "add", "dev", self.iface, "clsact")
        for pref, proto, match in (
            ("10", "tcp", ("src_port", str(XRAY_PORT))),
            ("20", "udp", ("dst_ip", self.cfg["udp_ip"], "dst_port", str(UDP_PORT))),
        ):
            self.tc(
                "filter",
                "add",
                "dev",
                self.iface,
                "egress",
                "protocol",
                "ip",
                "pref",
                pref,
                "flower",
                "skip_hw",
                "ip_proto",
                proto,
                *match,
                "action",
                "pass",
            )
        self.counters()
        return result

    def tx_bytes(self):
        stats = self.read("ip", "-s", "-j", "link", "show", "dev", self.iface)[0]
        return stats["stats64"]["tx"]["bytes"]

    def counters(self, strict=False):
        data = self.read("tc", "-s", "-j", "qdisc", "show", "dev", self.iface)
        qdiscs = {entry["handle"]: entry for entry in data}
        filters = self.read("tc", "-s", "-j", "filter", "show", "dev", self.iface, "egress")
        counters = defaultdict(list)
        active = [rule for rule in filters if rule.get("options")]
        if strict:
            keys = {
                10: {"eth_type": "ipv4", "ip_proto": "tcp", "src_port": XRAY_PORT},
                20: {
                    "eth_type": "ipv4",
                    "ip_proto": "udp",
                    "dst_ip": self.cfg["udp_ip"],
                    "dst_port": UDP_PORT,
                },
            }
            if (
                set(qdiscs) != {"1:", "10:", "ffff:"}
                or qdiscs["ffff:"]["kind"] != "clsact"
                or len(active) != 2
                or {rule["pref"] for rule in active} != set(keys)
            ):
                raise SafetyError("Не подтверждена единственная общая очередь и её счётчики")
            for rule in active:
                options = rule["options"]
                actions = options.get("actions", ())
                if (
                    rule["protocol"] != "ip"
                    or rule["kind"] != "flower"
                    or rule["chain"] != 0
                    or options.get("keys") != keys[rule["pref"]]
                    or not options.get("skip_hw")
                    or len(actions) != 1
                    or actions[0]["kind"] != "gact"
                    or actions[0].get("control_action") != {"type": "pass"}
                    or actions[0].get("prob", {}).get("random_type") != "none"
                ):
                    raise SafetyError("Обнаружен неожиданный egress-фильтр или действие")
        for rule in filters:
            for action in rule.get("options", {}).get("actions", []):
                if rule.get("kind") == "flower":
                    counters[rule["pref"]].append(action["stats"])
        if any(len(counters[pref]) != 1 for pref in (10, 20)):
            raise SafetyError("Счётчики TCP и UDP в clsact отсутствуют")
        return {
            "vpn_packets": counters[10][0]["packets"],
            "udp_packets": counters[20][0]["packets"],
            "udp_egress_bytes": counters[20][0]["bytes"],
            "overlimits": qdiscs["1:"]["overlimits"],
            "root_bytes": qdiscs["1:"]["bytes"],
            "drops": qdiscs["10:"]["drops"],
            "qlen": qdiscs["10:"]["qlen"],
        }
