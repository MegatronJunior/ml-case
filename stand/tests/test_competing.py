import unittest
from unittest.mock import Mock

from client import reserve
from common import UDP_PAYLOAD_BYTES, class_names
from competing import evaluate
from server.probe import PAYLOAD_BYTES, configure_send_buffer, next_slot


SPEC = {
    "label": 1,
    "base_mbps": 8,
    "queue_packets": 80,
    "background_pct": 80,
    "loss_pct": 0,
    "correlation_pct": 0,
    "limit_pct": 100,
}
SHAPE = [
    {"kind": "tbf", "options": {"rate": 1_000_000}},
    {"kind": "pfifo", "options": {"limit": 80}},
]
GENERATOR = {"loaded_start": True, "loaded_end": True}


def frame(seconds, vpn, udp, *, qlen=10, drops=0, overlimits=0):
    return {
        "time_ns": seconds * 10**9,
        "vpn_packets": vpn,
        "udp_packets": udp,
        "udp_egress_bytes": udp * 1242,
        "qlen": qlen,
        "drops": drops,
        "overlimits": overlimits,
    }


class CompetingTraffic(unittest.TestCase):
    def test_sender_buffer_covers_software_queue_and_fails_closed(self):
        socket = Mock()
        socket.getsockopt.return_value = (200 + 8) * 4096
        configure_send_buffer(socket, 200)
        self.assertEqual(socket.setsockopt.call_args.args[-1], (200 + 8) * 2048)
        socket.getsockopt.return_value = 212992
        with self.assertRaises(OSError):
            configure_send_buffer(socket, 200)

    def test_pacing_recovers_at_most_two_delayed_slots(self):
        self.assertAlmostEqual(next_slot(5.00, 5.05, 0.1, True), 5.10)
        self.assertAlmostEqual(next_slot(5.00, 5.11, 0.1, True), 5.10)
        self.assertAlmostEqual(next_slot(5.00, 5.50, 0.1, True), 5.40)
        self.assertAlmostEqual(next_slot(5.00, 5.50, 0.1, False), 5.60)

    def test_confirms_shared_traffic_without_queue_pressure(self):
        self.assertEqual(UDP_PAYLOAD_BYTES, PAYLOAD_BYTES)
        measured = evaluate(SPEC, SHAPE, [frame(0, 0, 0), frame(1, 200, 650)], GENERATOR)
        self.assertTrue(measured["confirmed"])
        self.assertAlmostEqual(measured["observed_udp_mbps"], 6.3856)
        self.assertEqual(measured["peak_queue_fraction"], 0.125)
        self.assertFalse(measured["legacy_congestion_confirmed"])
        self.assertEqual(measured["overlap_windows"], [1])

    def test_total_counters_with_separate_flow_windows_are_insufficient(self):
        samples = [frame(0, 0, 0), frame(1, 0, 1300), frame(2, 200, 1300)]
        measured = evaluate(SPEC, SHAPE, samples, GENERATOR)
        self.assertTrue(measured["checks"]["offered_rate"])
        self.assertFalse(measured["checks"]["shared_queue_overlap"])
        self.assertFalse(measured["confirmed"])
        too_wide = evaluate(SPEC, SHAPE, [frame(0, 0, 0), frame(3, 5, 1950)], GENERATOR)
        self.assertFalse(too_wide["confirmed"])

    def test_pressure_cannot_replace_rate_generator_or_shape(self):
        samples = [frame(0, 0, 0), frame(1, 20, 200, qlen=65, drops=2, overlimits=5)]
        measured = evaluate(SPEC, SHAPE, samples, GENERATOR)
        self.assertTrue(measured["legacy_congestion_confirmed"])
        self.assertFalse(measured["confirmed"])
        good_rate = [frame(0, 0, 0), frame(1, 5, 650)]
        self.assertFalse(evaluate(SPEC, SHAPE, good_rate, {"loaded_start": True})["confirmed"])
        wrong_shape = [SHAPE[0], {"kind": "netem", "options": {"limit": 80}}]
        self.assertFalse(evaluate(SPEC, wrong_shape, good_rate, GENERATOR)["confirmed"])
        self.assertFalse(
            evaluate({**SPEC, "limit_pct": 80}, SHAPE, good_rate, GENERATOR)["confirmed"]
        )

    def test_plan_versions_keep_labels_distinct_and_freeze_reserves(self):
        old = reserve.build("demo", "train", 314, 3, None)
        new = reserve.build("demo", "train", 314, 3, None, methodology_version=2)
        self.assertEqual(class_names(old)[1], "congestion")
        self.assertEqual(class_names(new)[1], "competing_traffic")
        self.assertEqual(new["methodology_version"], 2)
        reserve.verify(new)
        reserve.verify(old)
        control = reserve.build(
            "check-v2",
            "pilot",
            23,
            2,
            {"congestion_levels_pct": [80, 112]},
            methodology_version=2,
        )
        self.assertEqual(len(control["runs"]), 8)
        self.assertEqual(control["reserve"]["runs"], [])


if __name__ == "__main__":
    unittest.main()
