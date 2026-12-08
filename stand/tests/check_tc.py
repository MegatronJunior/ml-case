"""Opt-in real Xray and tc test inside two disposable Linux namespaces.

Run as root: unshare --net -- python3 -m tests.check_tc /path/to/xray
This changes only interfaces that this test creates in the namespaces.
"""

import contextlib
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from client.measure import METHOD, probe
from common import XRAY_VERSION, save
from server import lab
from server.network import BASELINE, Namespace, cmd
from server.xray_config import SNI, client_config, server_config, x25519


def spawn(stack, log, args, fds=()):
    output = stack.enter_context(log.open("wb"))
    process = subprocess.Popen(
        args, stdin=subprocess.DEVNULL, stdout=output, stderr=output, pass_fds=fds
    )

    def stop():
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    stack.callback(stop)
    return process


def verify(xray, tmp, stack):
    check = cmd(xray, "version").stdout.splitlines()[0]
    assert check.startswith(f"Xray {XRAY_VERSION} "), check
    inner = spawn(stack, tmp / "namespace.log", ("unshare", "--net", "--", "sleep", "180"))
    self_ns = os.stat("/proc/self/ns/net").st_ino
    handle = f"/proc/{inner.pid}/ns/net"
    for _ in range(50):
        if os.stat(handle).st_ino != self_ns:
            break
        time.sleep(0.02)
    else:
        raise RuntimeError("Второй namespace не создан")

    fd = os.open(handle, os.O_RDONLY)
    stack.callback(os.close, fd)
    outer, inner_ip = "192.0.2.1", "192.0.2.2"
    ns = Namespace(fd, {"udp_ip": outer, "xray_ip": inner_ip})
    ns.iface = "netlab-edge"
    ns.generation = [self_ns, os.fstat(fd).st_ino]
    lab.STATE = tmp / "state"
    lab.STATE.mkdir()
    cmd("ip", "link", "set", "lo", "up")
    cmd("ip", "link", "add", "netlab-client", "type", "veth", "peer", "name", ns.iface)
    cmd("ip", "link", "set", ns.iface, "netns", str(inner.pid))
    cmd("ip", "addr", "add", f"{outer}/24", "dev", "netlab-client")
    cmd("ip", "link", "set", "netlab-client", "up")
    ns.run("ip", "link", "set", "lo", "up")
    ns.run("ip", "addr", "add", f"{inner_ip}/24", "dev", ns.iface)
    ns.run("ip", "link", "set", ns.iface, "up")
    ns.initialize()
    ledger = {
        "budget_bytes": lab.RESERVE + 40_000_000,
        "last_tx": ns.tx_bytes(),
        "used_bytes": 0,
        "generation": ns.generation,
        "hold": None,
        "running": True,
    }
    private, public = x25519(cmd(xray, "x25519").stdout)
    profile = {
        "xray_ip": inner_ip,
        "probe_ip": "127.0.0.1",
        "host": inner_ip,
        "port": 8443,
        "uuid": str(uuid.uuid4()),
        "path": "/test",
        "mode": "auto",
        "short_id": "31a9f95e841477f2",
        "public_key": public,
    }
    crt, key = tmp / "test.crt", tmp / "test.key"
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
        "1",
        "-subj",
        f"/CN={SNI}",
        "-addext",
        f"subjectAltName=DNS:{SNI}",
        "-keyout",
        str(key),
        "-out",
        str(crt),
    )
    save(tmp / "server.json", server_config(profile, private))
    save(tmp / "client.json", client_config(profile))
    probe_script = Path(__file__).resolve().parents[1] / "server" / "probe.py"
    receiver = (sys.executable, str(probe_script), "receive", "--bind", outer)
    spawn(stack, tmp / "receiver.log", receiver)
    spawn(
        stack,
        tmp / "probe.log",
        ns.argv(
            sys.executable,
            str(probe_script),
            "serve",
            "--bind",
            "127.0.0.1",
            "--cert",
            str(crt),
            "--key",
            str(key),
        ),
        (fd,),
    )
    spawn(
        stack,
        tmp / "server.log",
        ns.argv(xray, "run", "-config", str(tmp / "server.json")),
        (fd,),
    )
    spawn(stack, tmp / "client.log", (xray, "run", "-config", str(tmp / "client.json")))
    settings = {**METHOD, "http_timeout": 2, "download_timeout": 7}
    for _ in range(20):
        small = probe(profile["probe_ip"], settings, "before")
        if small["ok"]:
            break
        time.sleep(0.1)
    assert small["ok"], small
    size = 1024**2
    normal = probe(profile["probe_ip"], settings, "loaded", size)
    assert normal["ok"], normal

    congestion = {
        **BASELINE,
        "label": 1,
        "base_mbps": 8,
        "queue_packets": 40,
        "background_pct": 112,
    }
    ns.configure(congestion)
    active = {
        "run": str(uuid.uuid4()),
        "token": str(uuid.uuid4()),
        "phase": "fault",
        "spec": congestion,
    }
    lab.extend(active, 15)
    lab.begin_udp(ns, active)
    stack.callback(lab.clear_lease)
    time.sleep(0.55)
    before = ns.counters()
    congested = probe(profile["probe_ip"], settings, "loaded", size)
    after = ns.counters()
    delta = lab.differ(before, after)
    assert lab.congestion_evidence(
        delta, congestion["queue_packets"], max(before["qlen"], after["qlen"])
    ), delta
    lab.clear_lease()
    stopped = ns.counters()["udp_packets"]
    time.sleep(0.1)
    assert ns.counters()["udp_packets"] == stopped

    loss = {**BASELINE, "label": 2, "loss_pct": 4, "correlation_pct": 50}
    ns.configure(loss)
    before = ns.counters()
    probe(profile["probe_ip"], settings, "loaded", size)
    loss_delta = lab.differ(before, ns.counters())
    assert loss_delta["drops"] > 0, loss_delta

    limit = {**BASELINE, "label": 3, "base_mbps": 8, "limit_pct": 50}
    limit_shape = ns.configure(limit)
    bounded = probe(profile["probe_ip"], settings, "loaded", size)
    assert bounded["ok"] and bounded["seconds"] > normal["seconds"] * 2, (bounded, normal)

    class LocalNetwork:
        cfg = {"deployment": "test"}

        def namespace(self, healthy=True):
            return contextlib.nullcontext(ns)

        def stop_xray(self):
            raise AssertionError("Watchdog erroneously failed closed")

    lab.write("traffic", ledger)
    lab.write(
        "active",
        {
            **active,
            "spec": limit,
            "shape": limit_shape,
            "deadline": time.monotonic() - 0.1,
            "udp_pid": None,
        },
    )
    lab.rpc(LocalNetwork(), {}, watchdog=True)
    assert lab.info("watchdog-event")["source"] == "watchdog"
    assert not lab.path("active.json").exists()
    reset = probe(profile["probe_ip"], settings, "after", size)
    assert reset["ok"] and reset["seconds"] < bounded["seconds"], reset
    ledger = lab.info("traffic")
    lab.account(ledger, ns.generation, ns.tx_bytes())
    assert ledger["used_bytes"] > 3 * size
    print(
        json.dumps(
            {
                "congestion": delta,
                "loss": loss_delta,
                "normal_seconds": normal["seconds"],
                "congestion_bytes": congested["bytes"],
                "rate_limited_seconds": bounded["seconds"],
                "reset_seconds": reset["seconds"],
                "tx_bytes": ledger["used_bytes"],
                "watchdog_reset": True,
            },
            indent=2,
        )
    )


def main():
    if (
        os.geteuid() != 0
        or os.stat("/proc/self/ns/net").st_ino == os.stat("/proc/1/ns/net").st_ino
    ):
        sys.exit("Запустите тест с root через unshare --net.")
    with tempfile.TemporaryDirectory() as folder, contextlib.ExitStack() as stack:
        try:
            verify(str(Path(sys.argv[1]).resolve()), Path(folder), stack)
        except Exception:
            for log in Path(folder).glob("*.log"):
                print(log.name, log.read_text(errors="replace"), file=sys.stderr)
            raise


if __name__ == "__main__":
    main()
