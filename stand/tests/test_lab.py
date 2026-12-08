import json
import tempfile
import threading
import time
import unittest
import uuid
from collections import Counter
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import build_opener, ProxyHandler

from client import collect, reserve
from client.audit import audit
from client.control import Fatal, Transient, wait_control
from client.measure import FEATURES, features, method, phase_stats
from client.storage import initial_files_digest, results
from common import load, make_plan, save
from server.network import BASELINE, Namespace, SafetyError
from server.probe import ProbeHandler, ThreadingHTTPServer
from server.xray_config import client_config, server_config, x25519

import sys
import types

if sys.platform == "win32":
    sys.modules.setdefault("fcntl", types.ModuleType("fcntl"))
from server import lab


def event(phase, ms=10, ok=True, kind="http", size=10):
    return {
        "phase": phase,
        "kind": kind,
        "ok": ok,
        "seconds": ms / 1e3,
        "ttfb_seconds": ms / 2e3 if ok else None,
        "bytes": size,
    }


class PlanningAndStatistics(unittest.TestCase):
    def test_seed_balance_and_count(self):
        id_ = str(uuid.uuid4())
        a = make_plan("trainx", "train", 42, 250, session_id=id_)
        self.assertEqual(a, make_plan("trainx", "train", 42, 250, session_id=id_))
        self.assertEqual(
            Counter(row["label"] for row in a["runs"]), {0: 250, 1: 250, 2: 250, 3: 250}
        )
        self.assertEqual(len({r["run_id"] for r in a["runs"]}), 1000)
        other = make_plan("traina", "train", 42, 250)
        self.assertNotEqual(a["session_id"], other["session_id"])
        self.assertEqual([r["label"] for r in a["runs"]], [r["label"] for r in other["runs"]])
        self.assertNotEqual(
            a["runs"], make_plan("trainx", "train", 99, 250, session_id=id_)["runs"]
        )
        with self.assertRaises(ValueError):
            make_plan("x", "train", 0, 0)
        with self.assertRaises(ValueError):
            make_plan("x", "train", 0, 1, {"base_mbps": [27]})

    def test_known_population_statistics(self):
        s = phase_stats([event("idle", m) for m in (1, 2, 3, 4)] + [event("idle", 999, False)])
        self.assertEqual(s["mean_ms"], 2.5)
        self.assertEqual(s["median_ms"], 2.5)
        self.assertAlmostEqual(s["p95_ms"], 3.85)
        self.assertEqual(s["min_ms"], 1)
        self.assertAlmostEqual(s["std_ms"], 1.25**0.5)
        self.assertEqual(s["ttfb_median_ms"], 1.25)
        self.assertAlmostEqual(s["error_fraction"], 0.2)
        self.assertEqual(s["success_count"], 4)

    def test_explicit_congestion_levels_and_server_bounds(self):
        levels = [60, 78, 92, 102, 112, 120]
        plan = make_plan(
            "second",
            "pilot",
            77,
            6,
            {"congestion_pct": [60, 120], "congestion_levels_pct": levels},
        )
        observed = sorted(r["background_pct"] for r in plan["runs"] if r["label"] == 1)
        self.assertEqual(observed, levels)
        self.assertEqual(
            Counter(row["label"] for row in plan["runs"]), {0: 6, 1: 6, 2: 6, 3: 6}
        )
        for row in plan["runs"]:
            lab.scenario({k: v for k, v in row.items() if k not in {"index", "run_id"}})
        with self.assertRaises(ValueError):
            make_plan("second", "pilot", 77, 6, {"congestion_levels_pct": levels[:-1]})
        with self.assertRaises(ValueError):
            make_plan("second", "pilot", 77, 6, {"congestion_levels_pct": [59, *levels[1:]]})

    def test_missing_and_failed(self):
        s = phase_stats([event("loaded", 100, False)])
        self.assertEqual(s["error_fraction"], 1)
        self.assertIsNone(s["p95_ms"])
        self.assertIsNone(s["ttfb_median_ms"])
        self.assertEqual(s["success_count"], 0)
        self.assertIsNone(phase_stats([])["error_fraction"])
        self.assertIsNone(phase_stats([event("idle", 10)])["std_ms"])
        row = features([event("loaded", 200, False, "download", 500_000)])
        self.assertEqual(row["download_goodput_mbps"], 20.0)

    def test_phases_and_experiments_independent(self):
        one = [
            event("idle", 10),
            event("loaded", 20),
            event("recovery", 30),
            event("loaded", 1000, True, "download", 1_000_000),
        ]
        first = features(one)
        second = features([event("idle", 500)] + one[-1:])
        self.assertEqual(first["loaded_minus_idle_median_ms"], 10)
        self.assertEqual(first["recovery_minus_loaded_median_ms"], 10)
        self.assertIsNone(second["loaded_minus_idle_median_ms"])
        self.assertEqual(first, features(one + [event("before", 800), event("after", 999)]))
        self.assertEqual(set(first), set(FEATURES))
        self.assertTrue(
            set(first).isdisjoint(
                {
                    "label",
                    "base_mbps",
                    "queue_packets",
                    "background_pct",
                    "loss_pct",
                    "limit_pct",
                    "session_id",
                    "run_id",
                    "index",
                    "seed",
                    "server",
                    "spec",
                    "split",
                    "control_quality",
                }
            )
        )


class Http(unittest.TestCase):
    def test_probe_http_size_and_validation(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), ProbeHandler) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            base = f"http://127.0.0.1:{server.server_port}"
            opener = build_opener(ProxyHandler({}))
            try:
                with opener.open(base + "/health", timeout=2) as response:
                    self.assertEqual(response.read(), b"ml-netlab\n")
                with opener.open(base + "/data?bytes=65539", timeout=2) as response:
                    self.assertEqual(response.headers["Content-Length"], "65539")
                    self.assertEqual(len(response.read()), 65539)
                for target, code in (
                    ("/data?bytes=0", 400),
                    ("/data?bytes=1&bytes=2", 400),
                    ("/data?bytes=134217729", 400),
                    ("/other", 404),
                ):
                    with self.assertRaises(HTTPError) as error:
                        opener.open(base + target, timeout=2)
                    self.assertEqual(error.exception.code, code)
                    error.exception.close()
            finally:
                server.shutdown()
                worker.join()


class Server(unittest.TestCase):
    def test_accounting_restart_reset_and_budget(self):
        base = {
            "generation": [1],
            "used_bytes": 100,
            "last_tx": 200,
            "budget_bytes": lab.RESERVE + 150,
        }
        value = base.copy()
        lab.account(value, [1], 230)
        self.assertEqual(value["used_bytes"], 130)
        self.assertEqual(value["last_tx"], 230)
        for generation, tx in (([1], 199), ([2], 300), ([1], 250)):
            with self.assertRaises(SafetyError):
                lab.account(base.copy(), generation, tx)

    def test_wait_control_cancels_only_own_attempt_after_failure(self):
        attempts = []
        calls = iter([Transient("lost"), {"busy": True}, {}, {"busy": False}])

        def remote(action, **kwargs):
            attempts.append((action, kwargs))
            reply = next(calls)
            if isinstance(reply, Exception):
                raise reply
            return reply

        with patch("client.control.time.sleep"):
            self.assertEqual(
                wait_control(remote, 3, 0.1, {"run": "a", "token": "b"}), {"busy": False}
            )
        self.assertEqual([a for a, _ in attempts], ["status", "status", "cancel", "status"])
        self.assertEqual(attempts[2][1], {"run": "a", "token": "b"})

    def test_congestion_requires_both_flows_and_queue_pressure(self):
        both = {"udp_packets": 4, "vpn_packets": 2, "overlimits": 8, "drops": 0}
        self.assertFalse(lab.congestion_evidence(both, 40, 4))
        self.assertTrue(lab.congestion_evidence(both, 40, 20))
        self.assertTrue(lab.congestion_evidence({**both, "drops": 2}, 40, 0))
        self.assertFalse(lab.congestion_evidence({**both, "vpn_packets": 0}, 40, 39))

    def test_ownership_check_rejects_mismatched_attempt(self):
        run, token = str(uuid.uuid4()), str(uuid.uuid4())
        lab.check_owner({"run": run, "token": token}, {"run": run, "token": token})
        for active in (None, {"run": run, "token": str(uuid.uuid4())}):
            with self.assertRaises(RuntimeError):
                lab.check_owner(active, {"run": run, "token": token})

    def test_real_netem_json_units(self):
        spec = {
            **BASELINE,
            "label": 2,
            "loss_pct": 2.5,
            "correlation_pct": 75,
            "queue_packets": 80,
        }
        ns = Namespace(-1, {})
        ns.iface = "test"
        dump = [
            {"kind": "tbf", "root": True, "handle": "1:", "options": {"rate": 2_500_000}},
            {
                "kind": "netem",
                "parent": "1:1",
                "handle": "10:",
                "options": {
                    "limit": 80,
                    "loss-gemodel": {"p": 0.00625, "r": 0.24375, "1-h": 1.0, "1-k": 0},
                },
            },
        ]
        with patch.object(ns, "read", return_value=dump):
            ns.validate(spec)
            dump[1]["options"]["loss-gemodel"]["p"] = 0.02
            with self.assertRaises(SafetyError):
                ns.validate(spec)

    def test_profiles_default_to_deny(self):
        cfg = {
            "probe_ip": "172.30.254.3",
            "xray_ip": "172.30.254.2",
            "path": "/test",
            "mode": "auto",
            "uuid": str(uuid.uuid4()),
            "short_id": "abcdef01234567a1",
            "public_key": "A" * 43,
            "host": "127.0.0.1",
            "port": 18443,
        }
        a, b = x25519(f'PrivateKey: {"B"*43}\nPassword (PublicKey): {"A"*43}\nHash32: test')
        self.assertEqual((a, b), ("B" * 43, "A" * 43))
        server = server_config(cfg, a)
        client = client_config(cfg)
        self.assertEqual(
            server["inbounds"][0]["streamSettings"]["xhttpSettings"], {"path": "/test"}
        )
        for value in (server, client):
            self.assertEqual(value["outbounds"][0]["protocol"], "blackhole")
            (rule,) = value["routing"]["rules"]
            self.assertEqual(rule["ip"], ["172.30.254.3/32"])
            self.assertEqual(rule["port"], "8080")
        self.assertEqual(client["inbounds"][0]["listen"], "127.0.0.1")


class FakeRemote:
    def __init__(self, fail_at=None, failures=0):
        self.fail_at = fail_at
        self.failures = failures
        self.owner = None
        self.spec = None
        self.status = {
            "busy": False,
            "traffic": {"used_bytes": 200, "budget_bytes": 1000, "hold": None},
            "deployment": "sim",
            "generation": [1],
        }

    def __call__(self, action, **data):
        if action == "status":
            return {**self.status, "busy": self.owner is not None}
        owner = data["run"], data["token"]
        if action == "claim":
            if self.owner:
                raise Transient("busy")
            self.owner = owner
        if self.owner != owner:
            raise Transient("Watchdog expired")
        if action == self.fail_at and self.failures:
            self.failures -= 1
            if action == "commit":
                self.owner = None
            raise Transient("simulated failure")
        if action == "apply":
            self.spec = data["spec"]
            return {**self.status, "shape": [{"kind": "tbf"}]}
        if action == "commit":
            self.owner = None
            return {
                **self.status,
                "evidence": {"run": owner[0], "spec": self.spec, "phase": "after"},
            }
        if action == "cancel":
            self.owner = None
        return self.status


class FakeXray:
    def ready(self, *_):
        pass

    def check(self):
        pass


class Recovery(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.plan = make_plan("demo", "pilot", 42, 1)
        self.settings = method(
            {
                "retries": 1,
                "interval": 0,
                "settle": 0,
                "cooldown": 0,
                "retry_delay": 0,
                "ssh_window": 0.1,
            }
        )
        self.config = self.directory / "client.json"
        save(self.config, {})
        self.args = types.SimpleNamespace(
            client_config=self.config, accept_restart=False, pilot=None
        )
        save(self.directory / "plan.json", self.plan)
        save(self.directory / "method.json", self.settings)
        save(
            self.directory / "session.json",
            {
                "provider": "",
                "note": "",
                "initial_sha256": initial_files_digest(self.directory),
            },
        )

    def run_collect(self, fake):
        def probe(_, __, phase, size=None, started=None):
            if started:
                started.set()
            return event(phase, 1, False, "download" if size else "http", 123 if size else 0)

        _, rows = results(self.directory)
        with (
            patch("client.collect.probe", side_effect=probe),
            patch("client.collect.curl_version", return_value="curl-test"),
        ):
            collect.collect(
                self.directory,
                self.plan,
                rows,
                self.settings,
                self.args,
                fake,
                FakeXray(),
                "127.0.0.1",
            )

    def test_transient_replay_preserves_partial_attempt_and_failures(self):
        self.run_collect(FakeRemote("loaded-end", 1))
        _, rows = results(self.directory)
        self.assertEqual(len(rows), 4)
        one = rows[0]
        self.assertFalse(one["download_ok"])
        self.assertEqual(one["server"]["evidence"]["shape"], [{"kind": "tbf"}])
        self.assertEqual(one["features"]["idle_error_fraction"], 1)
        history = list((self.directory / "attempts" / one["run_id"]).glob("*/state.json"))
        self.assertEqual({load(p)["state"] for p in history}, {"failed", "completed"})
        failed = next(p for p in history if load(p)["state"] == "failed")
        self.assertTrue(list((failed.parent / "events").glob("*.json")))

    def test_exhaustion_resume_and_repair_no_duplicates(self):
        with self.assertRaisesRegex(Transient, "исчерпаны"):
            self.run_collect(FakeRemote("commit", 2))
        self.assertEqual(load(self.directory / "checkpoint.json")["status"], "paused")
        self.assertEqual(results(self.directory)[1], [])
        self.run_collect(FakeRemote())
        _, completed = results(self.directory)
        self.assertEqual(len(completed), 4)
        self.assertEqual(len({row["run_id"] for row in completed}), 4)
        (self.directory / "features.csv").write_text("wrong")
        (self.directory / "labels.csv").unlink()
        with self.assertRaises(ValueError):
            audit(self.directory)
        self.assertEqual(audit(self.directory, repair=True)["completed"], 4)
        self.assertEqual(audit(self.directory)["attempt_states"], {"completed": 4, "failed": 2})

    def test_successful_rows_are_skipped_after_interruption(self):
        class FailSecond(FakeRemote):
            def __call__(self, action, **data):
                if action == "apply" and data["run"] != self.first:
                    raise Fatal("simulated interruption")
                return super().__call__(action, **data)

        remote = FailSecond()
        remote.first = self.plan["runs"][0]["run_id"]
        with self.assertRaises(Fatal):
            self.run_collect(remote)
        path = self.directory / "completed" / (remote.first + ".json")
        old = path.read_bytes()
        self.run_collect(FakeRemote())
        self.assertEqual(path.read_bytes(), old)
        self.assertEqual(audit(self.directory)["completed"], 4)

    def test_unconfirmed_pilot_keeps_attempts_without_fabricating_a_label(self):
        class NoPressure(FakeRemote):
            def __call__(self, action, **data):
                if action == "reset" and self.spec["label"] == 1:
                    raise collect.CongestionNotConfirmed("no pressure", {"overlimits": 0})
                return super().__call__(action, **data)

        planned = next(r["run_id"] for r in self.plan["runs"] if r["label"] == 1)
        self.run_collect(NoPressure())
        self.assertEqual(
            load(self.directory / "checkpoint.json")["status"], "completed_with_unconfirmed"
        )
        self.assertEqual(audit(self.directory)["completed"], 3)
        history = [
            load(p) for p in (self.directory / "attempts" / planned).glob("*/state.json")
        ]
        self.assertEqual({row["state"] for row in history}, {"failed", "unconfirmed"})
        self.assertTrue(all(row["congestion_evidence"] == {"overlimits": 0} for row in history))
        self.run_collect(NoPressure())
        self.assertEqual(audit(self.directory)["attempt_states"]["unconfirmed"], 1)

    def test_resume_rejects_modified_plan_or_method(self):
        edited = load(self.directory / "plan.json")
        edited["seed"] = 100
        save(self.directory / "plan.json", edited)
        with self.assertRaisesRegex(ValueError, "изменились"):
            results(self.directory)

    def test_reserve_excludes_rejected_scenario_and_preserves_attempts(self):
        self.plan = reserve.build("demo", "pilot", 42, 1, {"congestion_levels_pct": [78]})
        save(self.directory / "plan.json", self.plan)
        metadata = load(self.directory / "session.json")
        save(
            self.directory / "session.json",
            {**metadata, "initial_sha256": initial_files_digest(self.directory)},
        )
        first = next(r["run_id"] for r in self.plan["runs"] if r["label"] == 1)

        class NoPressureInPrimary(FakeRemote):
            def __call__(self, action, **data):
                if action == "reset" and data["run"] == first:
                    raise collect.CongestionNotConfirmed(
                        "simulated pressure failure",
                        {"loaded_delta": {"vpn_packets": 1, "udp_packets": 1, "overlimits": 1}},
                    )
                return super().__call__(action, **data)

        self.run_collect(NoPressureInPrimary())
        summary = audit(self.directory)
        self.assertEqual(summary["completed"], 4)
        self.assertEqual(summary["reserve_confirmed"], 1)
        self.assertEqual(summary["confirmation_failures"], 2)
        self.assertEqual(summary["unconfirmed_by_class"]["congestion"], 1)
        _, rows = results(self.directory)
        self.assertNotIn(first, [row["run_id"] for row in rows])
        self.run_collect(NoPressureInPrimary())
        self.assertEqual(audit(self.directory), summary)

    def test_reserve_plan_is_reproducible_and_limits_systematic_failures(self):
        plan = reserve.build("demo", "train", 100, 25, None)
        self.assertEqual(
            plan, reserve.build("demo", "train", 100, 25, None, plan["session_id"])
        )
        levels = [r["background_pct"] for r in plan["runs"] if r["label"] == 1]
        self.assertTrue(all(75 <= level <= 120 for level in levels))
        self.assertTrue(any(75 <= level < 90 for level in levels))
        self.assertTrue(any(90 <= level < 105 for level in levels))
        self.assertTrue(any(105 <= level <= 120 for level in levels))
        self.assertEqual(
            Counter(r["label"] for r in plan["reserve"]["runs"]), {0: 13, 1: 13, 2: 13, 3: 13}
        )
        failed = [r["run_id"] for r in plan["runs"] if r["label"] == 1][:4]
        self.assertIsNone(reserve.systemic(plan, {}, failed[:1]))
        self.assertEqual(reserve.systemic(plan, {}, failed), ("congestion", 4, 4))


if __name__ == "__main__":
    unittest.main()
