"""Reproduce the server-side verification of competing traffic from saved evidence."""

from common import UDP_IPV4_BYTES

RATE_TOLERANCE = 0.15
OVERLAP_WINDOW_SECONDS = 2.5
ETHERNET_HEADER_BYTES = 14


def legacy_pressure(delta, queue_packets, peak):
    return (
        delta["udp_packets"] > 0
        and delta["vpn_packets"] > 0
        and delta["overlimits"] > 0
        and (delta["drops"] > 0 or peak >= queue_packets / 2)
    )


def evaluate(spec, shape, samples, generator_checks):
    if len(samples) < 2:
        raise ValueError("Недостаточно серверных кадров для проверки конкурирующего трафика")
    rate = spec["base_mbps"] * spec["background_pct"] / 100
    expected_shape = (
        len(shape) == 2
        and shape[0]["kind"] == "tbf"
        and shape[0]["options"]["rate"] == round(spec["base_mbps"] * 1000) * 125
        and shape[1]["kind"] == "pfifo"
        and shape[1]["options"]["limit"] == spec["queue_packets"]
        and spec["label"] == 1
        and spec["loss_pct"] == spec["correlation_pct"] == 0
        and spec["limit_pct"] == 100
    )
    first, last = samples[0], samples[-1]
    duration = (last["time_ns"] - first["time_ns"]) / 1e9
    delta = {
        key: last[key] - first[key]
        for key in ("vpn_packets", "udp_packets", "udp_egress_bytes", "overlimits", "drops")
    }
    overlap = []
    for index, (before, after) in enumerate(zip(samples, samples[1:]), 1):
        seconds = (after["time_ns"] - before["time_ns"]) / 1e9
        vpn = after["vpn_packets"] - before["vpn_packets"]
        udp = after["udp_packets"] - before["udp_packets"]
        keys = ("vpn_packets", "udp_packets", "udp_egress_bytes", "overlimits", "drops")
        if seconds <= 0 or any(after[key] < before[key] for key in keys):
            raise ValueError("Счётчики кадра или отметки времени не монотонны")
        if seconds <= OVERLAP_WINDOW_SECONDS and vpn > 0 and udp > 0:
            overlap.append(index)
    if duration <= 0 or min(delta.values()) < 0:
        raise ValueError("Некорректная серия измерений общей очереди")
    l3_bytes = delta["udp_egress_bytes"] - delta["udp_packets"] * ETHERNET_HEADER_BYTES
    mbps = l3_bytes * 8 / duration / 1e6
    peak = max(sample["qlen"] for sample in samples)
    checks = {
        "exclusive_tbf_pfifo": expected_shape,
        "generator": generator_checks == {"loaded_start": True, "loaded_end": True},
        "udp_datagram_size": l3_bytes == delta["udp_packets"] * UDP_IPV4_BYTES,
        "offered_rate": rate * (1 - RATE_TOLERANCE) <= mbps <= rate * (1 + RATE_TOLERANCE),
        "shared_queue_overlap": bool(overlap),
    }
    return {
        "confirmed": all(checks.values()),
        "checks": checks,
        "expected_udp_mbps": rate,
        "observed_udp_mbps": mbps,
        "observed_udp_pct_of_base": 100 * mbps / spec["base_mbps"],
        "rate_relative_tolerance": RATE_TOLERANCE,
        "duration_seconds": duration,
        "max_overlap_window_seconds": OVERLAP_WINDOW_SECONDS,
        "overlap_windows": overlap,
        "peak_queue_packets": peak,
        "peak_queue_fraction": peak / spec["queue_packets"],
        "legacy_congestion_confirmed": legacy_pressure(delta, spec["queue_packets"], peak),
        "delta": delta,
    }
