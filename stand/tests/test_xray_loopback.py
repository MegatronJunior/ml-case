"""Opt-in integration test with Xray 26.11.9 and no external destinations."""

import os
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from client.measure import METHOD, probe
from common import XRAY_VERSION, save
from server.probe import ProbeHandler, ThreadingHTTPServer, TLSTarget
from server.xray_config import SNI, client_config, server_config, x25519


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@unittest.skipUnless(os.environ.get("NETLAB_XRAY"), "NETLAB_XRAY не задан")
class Loopback(unittest.TestCase):
    def test_http_and_download_over_real_vless(self):
        xray_bin = os.environ["NETLAB_XRAY"]
        openssl = os.environ.get("NETLAB_OPENSSL", "openssl")
        version = subprocess.check_output([xray_bin, "version"], text=True).splitlines()[0]
        self.assertTrue(version.startswith(f"Xray {XRAY_VERSION} "))
        private, public = x25519(subprocess.check_output([xray_bin, "x25519"], text=True))
        xray_port, socks_port, tls_port = (free_port() for _ in range(3))
        cfg = {
            "xray_ip": "127.0.0.1",
            "probe_ip": "127.0.0.1",
            "host": "127.0.0.1",
            "port": xray_port,
            "uuid": str(uuid.uuid4()),
            "path": "/loopback-probe",
            "mode": "auto",
            "short_id": "31a9f95e841477f2",
            "public_key": public,
        }
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            folder = Path(temp)
            crt, key = folder / "test.crt", folder / "test.key"
            subprocess.run(
                [
                    openssl,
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
                ],
                check=True,
                capture_output=True,
            )
            tls_target = stack.enter_context(TLSTarget(("127.0.0.1", tls_port), crt, key))
            http_probe = stack.enter_context(
                ThreadingHTTPServer(("127.0.0.1", 0), ProbeHandler)
            )
            for service in (tls_target, http_probe):
                worker = threading.Thread(target=service.serve_forever, daemon=True)
                worker.start()
                stack.callback(service.shutdown)
            for name, value in (
                ("XRAY_PORT", xray_port),
                ("SOCKS_PORT", socks_port),
                ("REALITY_PORT", tls_port),
                ("DEST_PORT", http_probe.server_port),
            ):
                stack.enter_context(patch(f"server.xray_config.{name}", value))
            stack.enter_context(patch("client.measure.SOCKS_PORT", socks_port))
            stack.enter_context(patch("client.measure.DEST_PORT", http_probe.server_port))

            def stop(proc):
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=5)

            logs = []
            for name, config in (
                ("server", server_config(cfg, private)),
                ("client", client_config(cfg)),
            ):
                path = folder / f"{name}.json"
                save(path, config)
                checked = subprocess.run(
                    [xray_bin, "run", "-test", "-config", str(path)],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(checked.returncode, 0, checked.stdout + checked.stderr)
                log_path = folder / f"{name}.log"
                log = stack.enter_context(log_path.open("wb"))
                logs.append(log_path)
                process = subprocess.Popen(
                    [xray_bin, "run", "-config", str(path)], stdout=log, stderr=log
                )
                stack.callback(stop, process)

            for _ in range(10):
                out = probe("127.0.0.1", METHOD, "preflight")
                if out["ok"]:
                    break
                time.sleep(0.15)
            self.assertTrue(out["ok"], (out, [p.read_text(errors="replace") for p in logs]))
            download = probe("127.0.0.1", METHOD, "loaded", 262_144)
            self.assertTrue(download["ok"], download)
            self.assertEqual(download["bytes"], 262_144)
            command = [
                "curl",
                "--disable",
                "--noproxy",
                "",
                "--proxy",
                f"socks5h://127.0.0.1:{socks_port}",
                "--max-time",
                "2",
                "--silent",
                f"http://127.0.0.1:{tls_port}/",
            ]
            denied = subprocess.run(command, capture_output=True, timeout=4)
            self.assertNotEqual(denied.returncode, 0)
