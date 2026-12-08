"""Analysis of the guest traffic continuity probe, on synthetic observations."""

from __future__ import annotations

import unittest

from space_smoke.guest.continuity_probe import (
    analyze,
    compare,
    iso,
    stall_direction,
    stream_stalls,
    udp_analysis,
)


def _stream(conn: int, progress: list[float], *, gen: int = 0, ended: float | None = None,
            end: str | None = None, established: float | None = 0.0) -> dict[str, object]:
    return {"conn": conn, "gen": gen, "opened": 0.0, "established": established,
            "progress": progress, "rtt": [0.002] * len(progress), "ended": ended, "end": end}


class StallTests(unittest.TestCase):
    def test_waits_longer_than_the_threshold(self) -> None:
        # 0.5 -> 1.5 equals the threshold: not a stall.
        stream = _stream(0, [0.5, 1.5, 1.6, 2.8, 2.9])
        self.assertEqual(stream_stalls(stream, 4.0, 1.0), [
            {"from": 1.6, "to": 2.8, "after_seq": 2, "resumed": True},
            {"from": 2.9, "to": 4.0, "after_seq": 4, "resumed": False},
        ])
        # The wait before a reset ends at the reset; a handshake never stalls.
        self.assertEqual(stream_stalls(_stream(0, [0.5], ended=1.2, end="reset"), 4.0, 1.0), [])
        # An error during the drain after sending stops is no stall.
        self.assertEqual(stream_stalls(_stream(0, [1.6], ended=3.0, end="eof", established=1.5), 2.0, 1.0), [])
        self.assertEqual(stream_stalls(_stream(0, [], established=None), 4.0, 1.0), [])
        self.assertEqual(stream_stalls(_stream(0, [], established=1.0), 2.5, 1.0)[0]["after_seq"], -1)

    def test_direction_from_the_peers_waits(self) -> None:
        resumed = {"after_seq": 10, "resumed": True}
        self.assertEqual(stall_direction(resumed, None, 3, 0.5), "unknown")
        self.assertEqual(stall_direction(resumed, {"gaps": [[13, 0.6]]}, 3, 0.5), "to_peer")
        self.assertEqual(stall_direction(resumed, {"gaps": [[9, 1.4], [14, 1.4]]}, 3, 0.5), "from_peer")
        hung = {"after_seq": 10, "resumed": False}
        open_idle = {"gaps": [], "end": "open", "last_seq": 13, "idle_seconds": 0.6}
        self.assertEqual(stall_direction(hung, open_idle, 3, 0.5), "to_peer")
        self.assertEqual(stall_direction(hung, {**open_idle, "idle_seconds": 0.5}, 3, 0.5), "from_peer")
        self.assertEqual(stall_direction(hung, {**open_idle, "last_seq": 14}, 3, 0.5), "from_peer")
        self.assertEqual(stall_direction(hung, {**open_idle, "end": "eof"}, 3, 0.5), "from_peer")


class UdpTests(unittest.TestCase):
    def test_loss_duplicates_reordering_and_direction(self) -> None:
        sent = [i / 100 for i in range(10)]
        # 4 and 6-9 never come back; 1 and 2 arrive after 3; 3 and 1 twice; 99 was never sent.
        echo_seq = [0, 3, 1, 2, 3, 5, 1, 99]
        echo_at = [0.1, 0.1, 0.1, 0.1, 0.2, 0.2, 0.2, 0.2]
        # The peer got 4 and 7 but not 6, and nothing after 7.
        peer = {"udp": {"highest": 7, "missing": [[6, 6]]}}
        udp = udp_analysis(sent, echo_seq, echo_at, peer)
        self.assertEqual(
            (udp["sent"], udp["received"], udp["lost"], udp["longest_loss"], udp["duplicates"], udp["reordered"]),
            (10, 5, 5, 4, 2, 2),
        )
        self.assertEqual([(r["first_seq"], r["last_seq"], r["count"], r["direction"]) for r in udp["lost_ranges"]],
                         [(4, 4, 1, "from_peer"), (6, 6, 1, "to_peer"), (7, 7, 1, "from_peer"), (8, 9, 2, "to_peer")])
        self.assertEqual((udp["lost_ranges"][3]["from"], udp["lost_ranges"][3]["to"]), (0.08, 0.09))
        self.assertEqual({r["direction"] for r in udp_analysis(sent, echo_seq, echo_at, None)["lost_ranges"]},
                         {"unknown"})


class ReportTests(unittest.TestCase):
    def observed(self, peer: object) -> dict[str, object]:
        return {
            "config": {"peer": "198.18.72.1:18090:18091", "duration_seconds": 3, "connections": 2,
                       "udp_rate": 2, "stall_seconds": 1.0},
            # Seconds start 0.6 into a wall-clock second.
            "start_wall": 1_000.6,
            "stopped": 3.0,
            "ended": 5.0,
            "streams": [
                _stream(0, [0.1, 0.2, 1.8, 2.5]),
                _stream(1, [0.1], ended=0.3, end="reset"),
                _stream(1, [0.5, 0.6], gen=1, ended=2.9, end="eof", established=0.4),
                _stream(0, [], gen=1, ended=2.95, end="abandoned", established=0.5),
                _stream(1, [], gen=2, ended=2.0, end="handshake_timeout", established=None),
            ],
            "udp": {"sent": [0.0, 0.5, 1.0, 1.5, 2.0, 2.5], "echo_seq": [0, 2, 2, 1, 5],
                    "echo_at": [0.01, 1.01, 1.02, 1.03, 2.51], "errors": [[1.5, "error:EPERM"]]},
            "late_at": [1.9, 2.0],
            "late_seconds": [0.3, 0.02],
            "peer": peer,
            "counters": {"cpu_seconds": 0.03, "udp_datagrams_out": 6},
        }

    def test_events_timeline_and_problems(self) -> None:
        peer = {"udp": {"highest": 5, "missing": [[3, 3]]},
                "tcp": [{"conn": 0, "gen": 0, "end": "eof", "last_seq": 3, "idle_seconds": 2.0, "gaps": [[1, 1.6]]},
                        {"conn": 1, "gen": 0, "end": "reset", "last_seq": 0, "idle_seconds": 4.0, "gaps": []}]}
        report = analyze(self.observed(peer))
        tcp = report["tcp"]
        self.assertEqual((tcp["generations"], tcp["records_echoed"], tcp["errors"], tcp["stalls"]), (5, 7, 3, 3))
        self.assertEqual([(e["conn"], e["gen"], e["kind"], e["phase"], e["peer"]) for e in tcp["error_events"]], [
            (1, 0, "reset", "established", {"end": "reset", "last_seq": 0}),
            (1, 2, "handshake_timeout", "handshake", {"end": "unseen"}),
            (1, 1, "eof", "established", {"end": "unseen"}),
        ])
        self.assertEqual(tcp["error_events"][0]["at"], "1970-01-01T00:16:40.900Z")
        self.assertEqual(iso(1.9996), "1970-01-01T00:00:02.000Z")
        self.assertEqual(
            [(s["conn"], s["gen"], s["after_seq"], s["direction"], s["abandoned"], s["probe_late_ms"])
             for s in tcp["stall_events"]],
            [(0, 0, 1, "to_peer", False, 0.0), (0, 1, -1, "unknown", True, 300.0), (1, 1, 1, "unknown", False, 300.0)],
        )
        self.assertEqual((report["udp"]["lost"], report["udp"]["duplicates"], report["udp"]["reordered"]), (2, 1, 1))
        self.assertEqual([(r["from"], r["direction"]) for r in report["udp"]["lost_ranges"]],
                         [("1970-01-01T00:16:42.100Z", "to_peer"), ("1970-01-01T00:16:42.600Z", "from_peer")])
        self.assertEqual(report["udp"]["errors"], [["1970-01-01T00:16:42.100Z", "error:EPERM"]])
        self.assertEqual(report["probe_late_max_ms"], 300.0)
        self.assertEqual(report["overhead"], {"cpu_seconds": 0.03, "cpu_percent": 1.0, "udp_datagrams_out": 2.0})
        self.assertEqual(report["timeline"]["rows"], [
            # at, tcp echoed, errors, stalled, udp sent, lost, duplicates, reordered, max rtt, probe late
            ["1970-01-01T00:16:40Z", 3, 1, 1, 1, 0, 0, 0, 10.0, 0.0],
            ["1970-01-01T00:16:41Z", 2, 0, 3, 2, 0, 1, 1, 530.0, 0.0],
            ["1970-01-01T00:16:42Z", 1, 1, 3, 2, 2, 0, 0, 2.0, 300.0],
            ["1970-01-01T00:16:43Z", 1, 1, 2, 1, 0, 0, 0, 10.0, 0.0],
            ["1970-01-01T00:16:44Z", 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0],
            ["1970-01-01T00:16:45Z", 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0],
        ])
        self.assertEqual(report["problems"], ["3 TCP connection error(s)", "3 TCP stall(s) longer than 1 s"])
        self.assertFalse(analyze(self.observed(None))["peer"]["available"])

    def test_compare_with_a_baseline(self) -> None:
        run = analyze(self.observed(None))
        self.assertEqual(compare(run, run), [])
        quieter = {**run, "udp": {**run["udp"], "loss_ratio": 0.1}}
        self.assertEqual(compare(run, quieter), ["UDP lost 2 of 6 (33.3333%), above the baseline's 10.0000% plus 0"])
        # 0.1 of 6 sent, plus 1, allows 1.6.
        self.assertEqual(len(compare(run, quieter, tolerance=1)), 1)
        self.assertEqual(compare(run, quieter, tolerance=2), [])
        other = {**run, "config": {"peer": "203.0.113.9:1:2", "duration_seconds": 9, "connections": 3,
                                   "udp_rate": 100, "stall_seconds": 2.0}}
        self.assertEqual(compare(run, other), [
            "peer 198.18.72.1:18090:18091 differs from the baseline's 203.0.113.9:1:2",
            "connections 2 differs from the baseline's 3",
            "udp_rate 2 differs from the baseline's 100",
            "stall_seconds 1.0 differs from the baseline's 2.0",
        ])


if __name__ == "__main__":
    unittest.main()
