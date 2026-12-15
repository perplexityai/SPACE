"""Hold TCP and UDP traffic between a sandbox guest and a peer; report what broke.

One standard-library file (Python 3.8 or newer) plays both ends, so the wire
format has one definition. `peer` runs wherever the peer address lives and
serves up to `PEER_SESSIONS` runs at once; `run` runs in the guest; `check` is a one-shot
reachability test; `compare` judges a saved result against a saved baseline.
The operator guide is the "Traffic continuity probe" section of
`space_smoke/scenarios/README.md`.

Guest TCP and UDP are both diverted to the sandbox's net-gateway, which dials
the peer itself. The two ends therefore speak in sequence numbers, so where a
failure was seen needs no clock sync:

- TCP: after `CP1 HELLO session conn gen gap_ms` and the peer's `OK`, each
  connection carries one `RECORD` every `TCP_INTERVAL`; the peer echoes the
  bytes and notes, by sequence, every wait longer than `gap_ms`.
- UDP: numbered `DATAGRAM`s, echoed; the peer notes which numbers it got.
- `CP1 REPORT session` returns the peer's view as JSON. A view that is
  incomplete says so, and the probe then reports the affected directions as
  `unknown`.

A lost datagram the peer never got was lost on the way to it (`to_peer`), one
it got was lost on the way back (`from_peer`). A stall the peer also waited
through had no data reach it; one it did not wait through stalled on the way
back.
"""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
import selectors
import socket
import struct
import sys
import time
from array import array
from collections.abc import Iterable, Iterator, Mapping, Sequence
from itertools import islice
from typing import Any

MAGIC = 0x4350
# magic, connection, sequence, guest send time (monotonic ns)
RECORD = struct.Struct("!HHIQ")
# magic, zero, session, sequence, guest send time (monotonic ns)
DATAGRAM = struct.Struct("!HH8sIQ")
TCP_INTERVAL = 0.05
HANDSHAKE_SECONDS = 3.0
RECONNECT_SECONDS = 1.0
# A black-holed connection never errors; give it up and measure a new one.
ABANDON_MIN_SECONDS = 10.0
DRAIN_SECONDS = 2.0
# For the whole peer report, which the probe reads into memory.
REPORT_SECONDS = 20.0
REPORT_LIMIT_BYTES = 32 << 20
# A loop this late sending is the probe's own stall, not the network's.
LATE_SECONDS = 0.01
# A paused peer backs records up; past this the probe stops queueing more.
SEND_BACKLOG_BYTES = 64 * 1024
LINE_LIMIT = 256
# Bounds what any guest that reaches the peer can make it hold: a byte per
# datagram up to an hour at 1000/s, in at most 64 runs of 4096 connections.
MAX_SEQUENCE = 4_000_000
PEER_SESSIONS = 64
PEER_STREAMS = 4096
PEER_SESSION_IDLE_SECONDS = 4 * 3600
# Below the usual 1024 open files, so the peer never runs out of descriptors.
PEER_CONNECTIONS = 1000
# A connection that has not said HELLO, or not read its REPORT, by then is closed.
PEER_IDLE_SECONDS = 30.0
PEER_SWEEP_SECONDS = 1.0
# Evicted sessions remembered, so a run whose view was dropped is told so.
PEER_EVICTED = 4096
LISTED = 200
# What the peer keeps of a run: gaps per connection and missing UDP ranges.
PEER_KEPT = 10 * LISTED
COMPARED = ("peer", "connections", "udp_rate", "stall_seconds")
TIMELINE_COLUMNS = (
    "at", "tcp_echoed", "tcp_errors", "tcp_stalled", "udp_sent", "udp_lost",
    "udp_duplicates", "udp_reordered", "max_rtt_ms", "probe_late_ms",
)
WIRE = ("tx_packets", "rx_packets", "tx_bytes", "rx_bytes")


def iso(wall: float) -> str:
    seconds, millis = divmod(round(wall * 1000), 1000)
    return f"{time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(seconds))}.{millis:03d}Z"


def ranges(values: Iterable[int]) -> Iterator[list[int]]:
    """Sorted integers as inclusive [first, last] runs."""

    run: list[int] | None = None
    for value in values:
        if run is not None and value == run[1] + 1:
            run[1] = value
            continue
        if run is not None:
            yield run
        run = [value, value]
    if run is not None:
        yield run


def _errno_name(error: OSError) -> str:
    if isinstance(error, ConnectionResetError):
        return "reset"
    return "error:" + errno.errorcode.get(error.errno or 0, type(error).__name__)


# --- analysis (pure) ---------------------------------------------------------


def stream_stalls(stream: Mapping[str, Any], stopped: float, threshold: float) -> list[dict[str, Any]]:
    """Waits longer than `threshold` between echoed records of one connection.

    Progress `i` is the echo of record `i`. Waits run from establishment; the
    last runs to the end of the connection or of sending, and is unresumed.
    """

    if stream.get("established") is None:
        return []
    stalls: list[dict[str, Any]] = []
    previous = float(stream["established"])
    for index, at in enumerate(stream["progress"]):
        if at - previous > threshold:
            stalls.append({"from": previous, "to": at, "after_seq": index - 1, "resumed": True})
        previous = at
    ended = stream.get("ended")
    tail = stopped if ended is None else min(float(ended), stopped)
    if tail - previous > threshold:
        stalls.append(
            {"from": previous, "to": tail, "after_seq": len(stream["progress"]) - 1, "resumed": False}
        )
    return stalls


def stall_direction(
    stall: Mapping[str, Any], seen: Mapping[str, Any] | None, window: int, floor: float, *, sent: int | None = None
) -> str:
    """`to_peer` when the peer waited too near the stalled sequence, `from_peer` when not.

    `sent` is how many records the probe sent on the connection.
    """

    if seen is None:
        return "unknown"
    after = int(stall["after_seq"])
    gaps = seen.get("gaps", ())
    if any(after <= gap[0] <= after + window for gap in gaps):
        return "to_peer"
    # Every connection ends in the probe's drain, so the wait a connection is
    # in, or ended in, counts only when records the probe sent never reached
    # the peer.
    short = sent is None or int(seen["last_seq"]) < sent - 1
    if not stall["resumed"] and seen.get("end") == "open" and short:
        if int(seen["last_seq"]) <= after + window and float(seen["idle_seconds"]) > floor:
            return "to_peer"
    final = seen.get("final_wait")
    if not stall["resumed"] and final is not None and sent is not None:
        if after <= int(final[0]) <= after + window and int(final[0]) < sent - 1:
            return "to_peer"
    # The peer kept the earliest gaps; a later one it dropped may be this stall's.
    if seen.get("gaps_truncated") and (not gaps or after > gaps[-1][0]):
        return "unknown"
    return "from_peer"


def udp_analysis(
    sent: Sequence[float], echo_seq: Sequence[int], echo_at: Sequence[float], peer: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Loss, duplicates and reordering of the echoed UDP stream, in arrival order."""

    counts = bytearray(len(sent))
    duplicates: list[float] = []
    reordered: list[float] = []
    rtts: list[tuple[float, float]] = []
    highest = -1
    for seq, at in zip(echo_seq, echo_at):
        if not 0 <= seq < len(sent):
            continue
        if counts[seq]:
            duplicates.append(at)
        else:
            if seq < highest:
                reordered.append(at)
            highest = max(highest, seq)
            rtts.append((at, at - sent[seq]))
        counts[seq] = min(255, counts[seq] + 1)
    missing: set[int] = set()
    peer_highest = peer_through = -1
    if peer is not None:
        udp = peer.get("udp", {})
        peer_highest = int(udp.get("highest", -1))
        # `missing` lists every number the peer lacks up to `missing_through`.
        peer_through = int(udp.get("missing_through", peer_highest))
        for first, last in udp.get("missing", ()):
            missing.update(range(int(first), int(last) + 1))

    def direction(seq: int) -> str:
        if peer is None:
            return "unknown"
        if seq > peer_highest or seq in missing:
            return "to_peer"
        return "from_peer" if seq <= peer_through else "unknown"

    lost = 0
    longest = 0
    lost_ranges: list[dict[str, Any]] = []
    for seq, count in enumerate(counts):
        if count:
            continue
        lost += 1
        way = direction(seq)
        last = lost_ranges[-1] if lost_ranges else None
        if last is not None and last["last_seq"] == seq - 1 and last["direction"] == way:
            last["last_seq"] = seq
            last["count"] += 1
            last["to"] = sent[seq]
        else:
            lost_ranges.append(
                {"first_seq": seq, "last_seq": seq, "count": 1, "from": sent[seq], "to": sent[seq], "direction": way}
            )
    run = 0
    for count in counts:
        run = 0 if count else run + 1
        longest = max(longest, run)
    return {
        "sent": len(sent),
        "received": len(sent) - lost,
        "lost": lost,
        "longest_loss": longest,
        "duplicates": len(duplicates),
        "reordered": len(reordered),
        "loss_ratio": lost / len(sent) if sent else 0.0,
        "lost_ranges": lost_ranges,
        "lost_range_count": len(lost_ranges),
        "_duplicate_times": duplicates,
        "_reordered_times": reordered,
        "_rtts": rtts,
    }


def analyze(observed: Mapping[str, Any]) -> dict[str, Any]:
    """The report for one run's raw observations (`Probe.run`)."""

    config = observed["config"]
    threshold = float(config["stall_seconds"])
    floor = threshold / 2
    window = math.ceil(threshold / TCP_INTERVAL) + 1
    start_wall = float(observed["start_wall"])
    stopped = float(observed["stopped"])
    peer = observed.get("peer")
    peer_error = observed.get("peer_error")
    peer_cpu = None if peer is None else peer.get("process_cpu_seconds")
    if peer is not None and peer.get("evicted"):
        # Its view restarts partway through the run; what it lacks says nothing.
        peer, peer_error = None, "the peer dropped part of this run's view (too many runs at once)"
    origin = math.floor(start_wall)
    rows = [
        [iso(origin + k)[:-5] + "Z", 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0]
        for k in range(math.floor(start_wall + float(observed["ended"])) - origin + 1)
    ]

    def row(at: float) -> list[Any]:
        return rows[min(math.floor(start_wall + at) - origin, len(rows) - 1)]

    def most(at: float, column: int, seconds: float) -> None:
        row(at)[column] = max(row(at)[column], round(seconds * 1000, 3))

    late = list(zip(observed["late_at"], observed["late_seconds"]))
    for at, seconds in late:
        most(at, 9, seconds)
    errors: list[dict[str, Any]] = []
    stalls: list[dict[str, Any]] = []
    stalled: dict[int, set[tuple[int, int]]] = {}
    echoed = 0
    tcp_rtt = 0.0
    for stream in observed["streams"]:
        conn, gen = int(stream["conn"]), int(stream["gen"])
        seen = None if peer is None else next(
            (s for s in peer.get("tcp", ()) if s["conn"] == conn and s["gen"] == gen), None
        )
        echoed += len(stream["progress"])
        for at, seconds in zip(stream["progress"], stream["rtt"]):
            row(at)[1] += 1
            most(at, 8, seconds)
            tcp_rtt = max(tcp_rtt, seconds)
        if stream.get("end") not in (None, "abandoned"):
            at = float(stream["ended"])
            row(at)[2] += 1
            errors.append({
                "at": iso(start_wall + at), "t": round(at, 3), "conn": conn, "gen": gen, "kind": stream["end"],
                "phase": "established" if stream.get("established") is not None else "handshake",
                "echoed": len(stream["progress"]),
                "peer": None if peer is None else (
                    {"end": "unseen"} if seen is None else {"end": seen["end"], "last_seq": seen["last_seq"]}
                ),
            })
        for stall in stream_stalls(stream, stopped, threshold):
            first = math.floor(start_wall + stall["from"]) - origin
            last = min(math.floor(start_wall + stall["to"]) - origin, len(rows) - 1)
            for k in range(first, last + 1):
                stalled.setdefault(k, set()).add((conn, gen))
            stalls.append({
                "from": iso(start_wall + stall["from"]), "to": iso(start_wall + stall["to"]),
                "t": round(stall["from"], 3), "seconds": round(stall["to"] - stall["from"], 3),
                "conn": conn, "gen": gen, "after_seq": stall["after_seq"], "resumed": stall["resumed"],
                "abandoned": not stall["resumed"] and stream.get("end") == "abandoned",
                "direction": stall_direction(stall, seen, window, floor, sent=stream.get("sent")),
                "probe_late_ms": round(1000 * max(
                    (s for at, s in late if stall["from"] <= at <= stall["to"]), default=0.0), 3),
            })
    for k, keys in stalled.items():
        rows[k][3] = len(keys)

    sent = observed["udp"]["sent"]
    udp = udp_analysis(sent, observed["udp"]["echo_seq"], observed["udp"]["echo_at"], peer)
    for at in sent:
        row(at)[4] += 1
    for lost in udp["lost_ranges"]:
        for seq in range(lost["first_seq"], lost["last_seq"] + 1):
            row(sent[seq])[5] += 1
    # Alternating loss makes a range per datagram; the timeline counts them all.
    udp["lost_ranges"] = udp["lost_ranges"][:LISTED]
    for lost in udp["lost_ranges"]:
        lost["from"], lost["to"] = iso(start_wall + lost["from"]), iso(start_wall + lost["to"])
    for at in udp.pop("_duplicate_times"):
        row(at)[6] += 1
    for at in udp.pop("_reordered_times"):
        row(at)[7] += 1
    udp_rtt = 0.0
    for at, seconds in udp.pop("_rtts"):
        most(at, 8, seconds)
        udp_rtt = max(udp_rtt, seconds)
    udp["max_rtt_ms"] = round(udp_rtt * 1000, 3)
    udp["errors"] = [[iso(start_wall + at), name] for at, name in observed["udp"]["errors"][:LISTED]]
    udp["error_count"] = len(observed["udp"]["errors"])
    if peer is not None:
        udp["peer_source_changes"] = peer.get("udp", {}).get("source_changes", [])

    problems: list[str] = []
    if errors:
        problems.append(f"{len(errors)} TCP connection error(s)")
    if stalls:
        problems.append(f"{len(stalls)} TCP stall(s) longer than {threshold:g} s")
    errors.sort(key=lambda e: e["t"])
    stalls.sort(key=lambda s: s["t"])
    return {
        "version": 1,
        "config": dict(config),
        "start": iso(start_wall),
        "start_wall": start_wall,
        "sending_seconds": round(stopped, 3),
        "tcp": {
            "connections": int(config["connections"]),
            "generations": len(observed["streams"]),
            "records_echoed": echoed,
            "errors": len(errors),
            "stalls": len(stalls),
            "max_rtt_ms": round(tcp_rtt * 1000, 3),
            "error_events": errors[:LISTED],
            "stall_events": stalls[:LISTED],
        },
        "udp": udp,
        "probe_late_max_ms": round(1000 * max((s for _, s in late), default=0.0), 3),
        "peer": {"available": peer is not None, "error": peer_error, "process_cpu_seconds": peer_cpu},
        "overhead": overhead(observed.get("counters", {}), stopped),
        "timeline": {"columns": list(TIMELINE_COLUMNS), "rows": rows},
        "problems": problems,
    }


def overhead(counters: Mapping[str, float], seconds: float) -> dict[str, float]:
    """The probe's own cost per second of sending."""

    if seconds <= 0:
        return {}
    per = {name: round(float(value) / seconds, 2) for name, value in counters.items() if name != "cpu_seconds"}
    cpu = float(counters.get("cpu_seconds", 0.0))
    return {"cpu_seconds": round(cpu, 3), "cpu_percent": round(100 * cpu / seconds, 3), **per}


def incomparable(report: Any) -> str | None:
    """Why `report` cannot be judged against or used as a baseline, or None."""

    if not isinstance(report, Mapping):
        return "it is not a JSON object"
    config, udp = report.get("config"), report.get("udp")
    if not isinstance(config, Mapping) or any(key not in config for key in COMPARED):
        return f"its config lacks one of {', '.join(COMPARED)}"
    if not isinstance(udp, Mapping) or not all(isinstance(udp.get(key), int) for key in ("sent", "lost")):
        return "its udp lacks integer sent and lost counts"
    return None


def compare(run: Mapping[str, Any], baseline: Mapping[str, Any], *, tolerance: int = 0) -> list[str]:
    """Why `run` is worse than `baseline` or not comparable with it.

    UDP loss may reach the baseline's ratio of what this run sent, plus
    `tolerance` datagrams.
    """

    findings: list[str] = []
    for key in COMPARED:
        if run["config"][key] != baseline["config"][key]:
            findings.append(f"{key} {run['config'][key]} differs from the baseline's {baseline['config'][key]}")
    sent, lost = run["udp"]["sent"], run["udp"]["lost"]
    base_sent, base_lost = baseline["udp"]["sent"], baseline["udp"]["lost"]
    # In integers: the ratio as a float can round below the count it came from.
    worse = lost * base_sent > base_lost * sent + tolerance * base_sent if base_sent else lost > tolerance
    if worse:
        findings.append(
            f"UDP lost {lost} of {sent} ({lost / sent if sent else 0.0:.4%}), "
            f"above the baseline's {base_lost / base_sent if base_sent else 0.0:.4%} plus {tolerance}"
        )
    return findings


def summarize(report: Mapping[str, Any]) -> str:
    """A few lines for a person; the JSON is the record."""

    config, tcp, udp = report["config"], report["tcp"], report["udp"]
    lines = [
        f"continuity probe from {report['start']} for {report['sending_seconds']:g} s: "
        f"{config['connections']} TCP connections, UDP {config['udp_rate']}/s, stall > {config['stall_seconds']:g} s, "
        f"peer {config['peer']}",
        f"TCP: {tcp['errors']} error(s), {tcp['stalls']} stall(s), {tcp['records_echoed']} records echoed, "
        f"max RTT {tcp['max_rtt_ms']:g} ms",
        f"UDP: {udp['sent']} sent, {udp['lost']} lost ({udp['loss_ratio']:.4%}, longest run {udp['longest_loss']}), "
        f"{udp['duplicates']} duplicate(s), {udp['reordered']} reordered, max RTT {udp['max_rtt_ms']:g} ms",
        f"probe loop at most {report['probe_late_max_ms']:g} ms late",
    ]
    if not report["peer"]["available"]:
        lines.append(f"peer view unavailable: {report['peer']['error']}")
    for event in tcp["error_events"]:
        seen = "" if event["peer"] is None else f"; peer saw {event['peer']['end']}"
        lines.append(
            f"  {event['at']} TCP conn {event['conn']} gen {event['gen']} {event['kind']} ({event['phase']}){seen}"
        )
    for stall in tcp["stall_events"]:
        state = "" if stall["resumed"] else (", abandoned" if stall["abandoned"] else ", not resumed")
        lines.append(
            f"  {stall['from']} TCP conn {stall['conn']} gen {stall['gen']} stalled {stall['seconds']:g} s{state}; "
            f"{stall['direction']}"
        )
    for lost in udp["lost_ranges"][:LISTED]:
        lines.append(
            f"  {lost['from']} UDP lost seq {lost['first_seq']}-{lost['last_seq']} ({lost['count']}); "
            f"{lost['direction']}"
        )
    cost = report["overhead"]
    if cost:
        payload = cost.get("tcp_bytes_out", 0) + cost.get("udp_bytes_out", 0)
        lines.append(
            f"probe cost: {cost['cpu_percent']:g}% CPU; payload {payload:g} B/s "
            f"out; wire {cost.get('tx_packets', 0):g} packets/s and {cost.get('tx_bytes', 0):g} B/s out, "
            f"{cost.get('rx_packets', 0):g} packets/s in"
        )
    lines.extend(f"PROBLEM: {problem}" for problem in report["problems"])
    return "\n".join(lines)


# --- guest side ----------------------------------------------------------------


def wire_counters() -> dict[str, int]:
    """Every interface's packet and byte counters but loopback, summed."""

    totals = dict.fromkeys(WIRE, 0)
    try:
        names = [name for name in os.listdir("/sys/class/net") if name != "lo"]
    except OSError:
        return {}
    for name in names:
        for counter in WIRE:
            try:
                with open(f"/sys/class/net/{name}/statistics/{counter}", encoding="ascii") as handle:
                    totals[counter] += int(handle.read())
            except (OSError, ValueError):
                pass
    return totals


class Stream:
    """One TCP connection generation."""

    def __init__(self, conn: int, gen: int, at: float) -> None:
        self.conn, self.gen = conn, gen
        self.opened = at
        # Whether the nonblocking connect has completed.
        self.connected = False
        self.established: float | None = None
        self.progress = array("d")
        self.rtt = array("d")
        self.ended: float | None = None
        self.end: str | None = None
        self.next_seq = 0
        self.inbox = bytearray()
        self.outbox = bytearray()
        self.sock: socket.socket | None = None

    def last_progress(self) -> float:
        if self.progress:
            return self.progress[-1]
        return self.opened if self.established is None else self.established

    def observed(self) -> dict[str, Any]:
        return {
            "conn": self.conn, "gen": self.gen, "opened": self.opened, "established": self.established,
            "progress": self.progress, "rtt": self.rtt, "ended": self.ended, "end": self.end,
            "sent": self.next_seq,
        }


class Probe:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.abandon = max(ABANDON_MIN_SECONDS, 5 * args.stall_seconds)
        self.session = os.urandom(8)
        self.selector = selectors.DefaultSelector()
        self.origin = time.monotonic()
        self.start_wall = time.time()
        self.cpu_start = sum(os.times()[:2])
        self.wire_start = wire_counters()
        self.streams: list[Stream] = []
        self.active: list[Stream | None] = [None] * args.connections
        self.reconnect_at = [0.0] * args.connections
        self.generations = [0] * args.connections
        self.udp_sent = array("d")
        self.echo_seq = array("q")
        self.echo_at = array("d")
        self.late_at = array("d")
        self.late_seconds = array("d")
        self.udp_errors: list[list[Any]] = []
        self.counters: dict[str, float] = dict.fromkeys(
            ("tcp_bytes_out", "tcp_bytes_in", "tcp_writes", "udp_bytes_out", "udp_bytes_in",
             "udp_datagrams_out", "udp_datagrams_in"), 0)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.setblocking(False)
        self.udp.connect((args.peer, args.udp_port))
        self.selector.register(self.udp, selectors.EVENT_READ, None)

    def now(self) -> float:
        return time.monotonic() - self.origin

    # TCP

    def open(self, conn: int, at: float) -> None:
        stream = Stream(conn, self.generations[conn], at)
        self.generations[conn] += 1
        self.streams.append(stream)
        self.active[conn] = stream
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        stream.sock = sock
        code = sock.connect_ex((self.args.peer, self.args.tcp_port))
        if code not in (0, errno.EINPROGRESS):
            self.fail(stream, f"connect:{errno.errorcode.get(code, code)}")
            return
        gap_ms = round(self.args.stall_seconds * 500)
        stream.outbox += f"CP1 HELLO {self.session.hex()} {conn} {stream.gen} {gap_ms}\n".encode()
        self.selector.register(sock, selectors.EVENT_READ | selectors.EVENT_WRITE, stream)

    def fail(self, stream: Stream, kind: str) -> None:
        at = self.now()
        stream.ended, stream.end = at, kind
        self.close(stream)
        self.reconnect_at[stream.conn] = at + RECONNECT_SECONDS

    def close(self, stream: Stream) -> None:
        if stream.sock is not None:
            try:
                self.selector.unregister(stream.sock)
            except (KeyError, ValueError):
                pass
            stream.sock.close()
            stream.sock = None
        if self.active[stream.conn] is stream:
            self.active[stream.conn] = None

    def flush(self, stream: Stream) -> None:
        assert stream.sock is not None
        try:
            if stream.outbox:
                sent = stream.sock.send(stream.outbox)
                del stream.outbox[:sent]
                self.counters["tcp_bytes_out"] += sent
                self.counters["tcp_writes"] += 1
        except BlockingIOError:
            pass
        except OSError as error:
            self.fail(stream, _errno_name(error))
            return
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if stream.outbox else 0)
        self.selector.modify(stream.sock, events, stream)

    def receive(self, stream: Stream) -> None:
        assert stream.sock is not None
        try:
            data = stream.sock.recv(65536)
        except BlockingIOError:
            return
        except OSError as error:
            self.fail(stream, _errno_name(error))
            return
        if not data:
            self.fail(stream, "eof")
            return
        at = self.now()
        self.counters["tcp_bytes_in"] += len(data)
        stream.inbox += data
        if stream.established is None:
            if len(stream.inbox) < 3:
                return
            if stream.inbox[:3] != b"OK\n":
                self.fail(stream, "handshake:unexpected reply")
                return
            del stream.inbox[:3]
            stream.established = at
        done = len(stream.inbox) - len(stream.inbox) % RECORD.size
        clock = time.monotonic_ns()
        for offset in range(0, done, RECORD.size):
            magic, conn, seq, sent_ns = RECORD.unpack_from(stream.inbox, offset)
            if magic != MAGIC or conn != stream.conn or seq != len(stream.progress):
                self.fail(stream, "mismatch")
                return
            stream.progress.append(at)
            stream.rtt.append((clock - sent_ns) / 1e9)
        del stream.inbox[:done]

    def ready(self, stream: Stream, mask: int) -> None:
        """Handle one selector event on a connection."""

        if stream.sock is None:
            return
        if mask & selectors.EVENT_WRITE:
            if not stream.connected:
                # Only the first writable event reports how the connect went; a
                # later error is the connection's own, which `flush` names.
                error = stream.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if error:
                    self.fail(stream, f"connect:{errno.errorcode.get(error, error)}")
                    return
                stream.connected = True
            self.flush(stream)
        if mask & selectors.EVENT_READ and stream.sock is not None:
            self.receive(stream)

    def tick(self, at: float) -> None:
        """Send one record per established connection; fail what has waited too long."""

        for stream in self.active:
            if stream is None:
                continue
            if stream.established is None:
                if at - stream.opened > HANDSHAKE_SECONDS:
                    self.fail(stream, "handshake_timeout")
                continue
            if at - stream.last_progress() > self.abandon:
                self.fail(stream, "abandoned")
                continue
            if len(stream.outbox) <= SEND_BACKLOG_BYTES:
                stream.outbox += RECORD.pack(MAGIC, stream.conn, stream.next_seq, time.monotonic_ns())
                stream.next_seq += 1
                self.flush(stream)

    # UDP

    def send_datagram(self) -> None:
        seq = len(self.udp_sent)
        self.udp_sent.append(self.now())
        try:
            self.udp.send(DATAGRAM.pack(MAGIC, 0, self.session, seq, time.monotonic_ns()))
            self.counters["udp_bytes_out"] += DATAGRAM.size
            self.counters["udp_datagrams_out"] += 1
        except OSError as error:
            self.udp_error(error)

    def udp_error(self, error: OSError) -> None:
        if len(self.udp_errors) < 10 * LISTED:
            self.udp_errors.append([self.now(), _errno_name(error)])

    def receive_datagrams(self) -> None:
        while True:
            try:
                data = self.udp.recv(2048)
            except BlockingIOError:
                return
            except OSError as error:
                self.udp_error(error)
                return
            if len(data) != DATAGRAM.size:
                continue
            magic, _, session, seq, _sent = DATAGRAM.unpack(data)
            if magic != MAGIC or session != self.session:
                continue
            self.counters["udp_bytes_in"] += len(data)
            self.counters["udp_datagrams_in"] += 1
            self.echo_seq.append(seq)
            self.echo_at.append(self.now())

    # loop

    def status(self, path: str) -> None:
        at = self.now()
        sending = min(at, float(self.args.duration))
        state = {
            "t": round(at, 1),
            "tcp_errors": sum(1 for s in self.streams if s.end not in (None, "abandoned")),
            "tcp_longest_wait": round(max((sending - s.last_progress() for s in self.active if s), default=0.0), 3),
            "udp_sent": len(self.udp_sent),
            "udp_echoed": len(self.echo_seq),
        }
        with open(path + ".tmp", "w", encoding="utf-8") as handle:
            json.dump(state, handle)
        os.replace(path + ".tmp", path)

    def late(self, at: float, due: float) -> None:
        if at - due > LATE_SECONDS:
            self.late_at.append(at)
            self.late_seconds.append(at - due)

    def run(self) -> dict[str, Any]:
        args = self.args
        stop = float(args.duration)
        interval = 1.0 / args.udp_rate
        next_tcp = next_udp = 0.0
        next_status = 1.0 if args.status else math.inf
        udp_sent = 0
        while True:
            at = self.now()
            if at >= stop + DRAIN_SECONDS:
                break
            sending = at < stop
            if sending:
                for conn, stream in enumerate(self.active):
                    if stream is None and at >= self.reconnect_at[conn]:
                        self.open(conn, at)
                if at >= next_tcp:
                    self.late(at, next_tcp)
                    self.tick(at)
                    # Absolute deadlines; a late loop skips ticks rather than bursting.
                    next_tcp += TCP_INTERVAL * max(1, math.ceil((at - next_tcp) / TCP_INTERVAL))
                if next_udp <= at:
                    self.late(at, next_udp)
                while next_udp <= at and next_udp < stop:
                    self.send_datagram()
                    udp_sent += 1
                    next_udp = udp_sent * interval
            if args.status and at >= next_status:
                self.status(args.status)
                next_status += 1.0
            wake = min(next_tcp, next_udp, next_status) if sending else stop + DRAIN_SECONDS
            for key, mask in self.selector.select(max(0.0, min(wake - self.now(), 0.05))):
                if key.data is None:
                    self.receive_datagrams()
                else:
                    self.ready(key.data, mask)
        ended = self.now()
        for stream in list(self.active):
            if stream is not None:
                self.close(stream)
        self.udp.close()
        wire = wire_counters()
        self.counters.update({name: wire[name] - self.wire_start[name] for name in wire if name in self.wire_start})
        peer, peer_error = fetch_report(args.peer, args.tcp_port, self.session.hex())
        self.counters["cpu_seconds"] = sum(os.times()[:2]) - self.cpu_start
        return {
            "config": {
                "peer": f"{args.peer}:{args.tcp_port}:{args.udp_port}", "duration_seconds": args.duration,
                "connections": args.connections, "udp_rate": args.udp_rate, "stall_seconds": args.stall_seconds,
            },
            "start_wall": self.start_wall,
            "stopped": min(stop, ended),
            "ended": ended,
            "streams": [s.observed() for s in self.streams],
            "udp": {"sent": self.udp_sent, "echo_seq": self.echo_seq, "echo_at": self.echo_at,
                    "errors": self.udp_errors},
            "late_at": self.late_at,
            "late_seconds": self.late_seconds,
            "peer": peer,
            "peer_error": peer_error,
            "counters": self.counters,
        }


def fetch_report(address: str, port: int, session: str) -> tuple[dict[str, Any] | None, str | None]:
    deadline = time.monotonic() + REPORT_SECONDS
    try:
        with socket.create_connection((address, port), timeout=REPORT_SECONDS) as sock:
            sock.sendall(f"CP1 REPORT {session}\n".encode())
            data = bytearray()
            while True:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise socket.timeout(f"the report took longer than {REPORT_SECONDS:g} s")
                sock.settimeout(left)
                chunk = sock.recv(65536)
                if not chunk:
                    break
                data += chunk
                if len(data) > REPORT_LIMIT_BYTES:
                    return None, f"the peer's report is larger than {REPORT_LIMIT_BYTES} bytes"
        report = json.loads(data)
    except (OSError, ValueError) as error:
        return None, f"{type(error).__name__}: {error}"
    if report == {}:
        return None, "the peer has no record of this run"
    if not _peer_report_shape(report):
        return None, "the peer's report is not a continuity peer's view"
    return report, None


def _peer_report_shape(report: Any) -> bool:
    """Whether `report` has the fields `analyze` reads of a peer's view."""

    if not isinstance(report, dict):
        return False
    udp, tcp = report.get("udp"), report.get("tcp")
    if not isinstance(udp, dict) or not isinstance(udp.get("highest"), int):
        return False
    missing = udp.get("missing")
    if not isinstance(missing, list) or not all(isinstance(r, list) and len(r) == 2 for r in missing):
        return False
    if not isinstance(udp.get("missing_through", 0), int):
        return False
    fields = {"conn", "gen", "end", "last_seq", "idle_seconds", "gaps"}
    return isinstance(tcp, list) and all(isinstance(s, dict) and fields <= s.keys() for s in tcp)


def check(args: argparse.Namespace) -> int:
    """One TCP record and one datagram, each echoed; prints what failed."""

    session = os.urandom(8)
    result: dict[str, str] = {}
    try:
        with socket.create_connection((args.peer, args.tcp_port), timeout=HANDSHAKE_SECONDS) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            record = RECORD.pack(MAGIC, 0, 0, time.monotonic_ns())
            sock.sendall(f"CP1 HELLO {session.hex()} 0 0 500\n".encode() + record)
            reply = bytearray()
            while len(reply) < 3 + RECORD.size:
                chunk = sock.recv(64)
                if not chunk:
                    raise ConnectionError("closed before the echo")
                reply += chunk
            result["tcp"] = "ok" if reply == b"OK\n" + record else f"unexpected reply {bytes(reply)!r}"
    except OSError as error:
        result["tcp"] = f"{type(error).__name__}: {error}"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(1.0)
            datagram = DATAGRAM.pack(MAGIC, 0, session, 0, time.monotonic_ns())
            result["udp"] = "no echo in 3 s"
            for _ in range(3):
                sock.sendto(datagram, (args.peer, args.udp_port))
                try:
                    if sock.recv(2048) == datagram:
                        result["udp"] = "ok"
                        break
                except socket.timeout:
                    continue
    except OSError as error:
        result["udp"] = f"{type(error).__name__}: {error}"
    print(json.dumps(result, sort_keys=True))
    return 0 if set(result.values()) == {"ok"} else 1


# --- peer side -----------------------------------------------------------------


class PeerSession:
    def __init__(self, at: float, *, evicted: bool = False) -> None:
        self.seen = bytearray()
        self.received = 0
        self.duplicates = 0
        self.source: Any = None
        self.source_changes: list[list[Any]] = []
        self.streams: dict[tuple[int, int], PeerStream] = {}
        self.touched = at
        # An earlier view of this run was dropped, so this one starts partway.
        self.evicted = evicted

    def datagram(self, seq: int, source: Any) -> None:
        if source != self.source:
            if self.source is not None and len(self.source_changes) < LISTED:
                self.source_changes.append([seq, iso(time.time()), f"{source[0]}:{source[1]}"])
            self.source = source
        if seq >= len(self.seen):
            self.seen.extend(bytes(seq + 1 - len(self.seen)))
        if self.seen[seq]:
            self.duplicates += 1
        else:
            self.received += 1
            self.seen[seq] = 1

    def report(self, at: float) -> dict[str, Any]:
        missing = list(islice(ranges(seq for seq, got in enumerate(self.seen) if not got), PEER_KEPT + 1))
        through = len(self.seen) - 1
        if len(missing) > PEER_KEPT:
            through = missing.pop()[0] - 1
        return {
            "clock": iso(time.time()),
            "process_cpu_seconds": round(sum(os.times()[:2]), 3),
            "evicted": self.evicted,
            "udp": {
                "received": self.received, "duplicates": self.duplicates, "highest": len(self.seen) - 1,
                "missing": missing, "missing_through": through, "source_changes": self.source_changes,
            },
            "tcp": [stream.report(at) for stream in self.streams.values()],
        }


class PeerStream:
    def __init__(self, sock: socket.socket, at: float) -> None:
        self.sock = sock
        self.accepted = at
        self.inbox = bytearray()
        self.outbox = bytearray()
        self.key: tuple[int, int] | None = None
        self.floor = 0.5
        self.last_at = 0.0
        self.last_seq = -1
        self.gaps: list[list[float]] = []
        self.gaps_truncated = False
        # [last_seq, seconds] of the wait the connection ended in, past the floor.
        self.final_wait: list[float] | None = None
        self.end = "open"
        self.opened = iso(time.time())
        self.ended: str | None = None
        self.closing = False

    def wait(self, at: float) -> None:
        """Note the wait since the last record when it is longer than the floor."""

        if at - self.last_at <= self.floor:
            return
        if len(self.gaps) < PEER_KEPT:
            self.gaps.append([self.last_seq, round(at - self.last_at, 3)])
        else:
            self.gaps_truncated = True

    def report(self, at: float) -> dict[str, Any]:
        assert self.key is not None
        return {
            "conn": self.key[0], "gen": self.key[1], "end": self.end, "last_seq": self.last_seq,
            "idle_seconds": round(at - self.last_at, 3), "gaps": self.gaps, "gaps_truncated": self.gaps_truncated,
            "final_wait": self.final_wait, "opened": self.opened, "ended": self.ended,
        }


class Peer:
    def __init__(self, args: argparse.Namespace) -> None:
        self.selector = selectors.DefaultSelector()
        self.sessions: dict[bytes, PeerSession] = {}
        self.evicted: dict[bytes, None] = {}
        self.live: set[PeerStream] = set()
        self.swept = time.monotonic()
        self.listener = socket.create_server((args.address, args.tcp_port), backlog=128)
        self.listener.setblocking(False)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((args.address, args.udp_port))
        self.udp.setblocking(False)
        self.selector.register(self.listener, selectors.EVENT_READ, "listen")
        self.selector.register(self.udp, selectors.EVENT_READ, "udp")
        print(f"{iso(time.time())} peer on tcp {args.address}:{args.tcp_port} udp {args.address}:{args.udp_port}",
              flush=True)

    def session(self, key: bytes) -> PeerSession:
        at = time.monotonic()
        found = self.sessions.get(key)
        if found is None:
            for old in [k for k, s in self.sessions.items() if at - s.touched > PEER_SESSION_IDLE_SECONDS]:
                self.evict(old)
            while len(self.sessions) >= PEER_SESSIONS:
                self.evict(min(self.sessions, key=lambda k: self.sessions[k].touched))
            found = self.sessions[key] = PeerSession(at, evicted=key in self.evicted)
            self.evicted.pop(key, None)
        found.touched = at
        return found

    def evict(self, key: bytes) -> None:
        del self.sessions[key]
        self.evicted[key] = None
        if len(self.evicted) > PEER_EVICTED:
            del self.evicted[next(iter(self.evicted))]

    def serve(self) -> None:
        while True:
            self.poll(1.0)

    def poll(self, timeout: float) -> None:
        """Serve what is ready within `timeout`, then close connections idle too long."""

        for key, mask in self.selector.select(timeout):
            if key.data == "listen":
                self.accept()
            elif key.data == "udp":
                self.datagrams()
            else:
                self.service(key.data, mask)
        at = time.monotonic()
        if at - self.swept >= PEER_SWEEP_SECONDS:
            self.swept = at
            # A measured connection may rightly wait as long as a drop lasts.
            for stream in [s for s in self.live if s.key is None or s.closing]:
                if at - stream.accepted > PEER_IDLE_SECONDS:
                    self.finish(stream)

    def accept(self) -> None:
        try:
            sock, _ = self.listener.accept()
        except OSError:
            return
        if len(self.live) >= PEER_CONNECTIONS:
            sock.close()
            return
        sock.setblocking(False)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        stream = PeerStream(sock, time.monotonic())
        self.live.add(stream)
        self.selector.register(sock, selectors.EVENT_READ, stream)

    def datagrams(self) -> None:
        while True:
            try:
                data, source = self.udp.recvfrom(2048)
            except OSError:
                return
            if len(data) != DATAGRAM.size:
                continue
            magic, _, session, seq, _sent = DATAGRAM.unpack(data)
            if magic != MAGIC or seq > MAX_SEQUENCE:
                continue
            self.session(session).datagram(seq, source)
            try:
                self.udp.sendto(data, source)
            except OSError:
                pass

    def finish(self, stream: PeerStream, end: str | None = None) -> None:
        if stream not in self.live:
            return
        self.live.discard(stream)
        if end is not None and stream.end == "open":
            stream.end, stream.ended = end, iso(time.time())
        if stream.key is not None and not stream.closing:
            # Not a gap: no later record shows whether data was lost or merely not sent.
            waited = time.monotonic() - stream.last_at
            if waited > stream.floor:
                stream.final_wait = [stream.last_seq, round(waited, 3)]
        try:
            self.selector.unregister(stream.sock)
        except (KeyError, ValueError):
            pass
        stream.sock.close()

    def service(self, stream: PeerStream, mask: int) -> None:
        if mask & selectors.EVENT_WRITE and stream.outbox:
            try:
                del stream.outbox[: stream.sock.send(stream.outbox)]
            except BlockingIOError:
                pass
            except OSError as error:
                self.finish(stream, _errno_name(error))
                return
            if stream.closing and not stream.outbox:
                self.finish(stream)
                return
        if mask & selectors.EVENT_READ:
            try:
                data = stream.sock.recv(65536)
            except BlockingIOError:
                data = None
            except OSError as error:
                self.finish(stream, _errno_name(error))
                return
            if data == b"":
                self.finish(stream, "eof")
                return
            if data:
                self.take(stream, data)
        if stream not in self.live:
            return
        # Echoes a guest does not read; a report is as large as the run's view.
        if len(stream.outbox) > 1 << 20 and not stream.closing:
            self.finish(stream, "error:backlog")
            return
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if stream.outbox else 0)
        self.selector.modify(stream.sock, events, stream)

    def take(self, stream: PeerStream, data: bytes) -> None:
        if stream.key is None:
            stream.inbox += data
            line, found, rest = bytes(stream.inbox).partition(b"\n")
            if not found:
                if len(stream.inbox) > LINE_LIMIT:
                    self.finish(stream)
                return
            stream.inbox.clear()
            data = rest
            words = line.decode("ascii", "replace").split()
            if len(words) == 3 and words[:2] == ["CP1", "REPORT"] and _hex8(words[2]):
                found_session = self.sessions.get(bytes.fromhex(words[2]))
                body = {} if found_session is None else found_session.report(time.monotonic())
                stream.outbox += json.dumps(body).encode()
                stream.closing = True
                stream.key = (-1, -1)
                return
            if len(words) != 6 or words[:2] != ["CP1", "HELLO"] or not _hex8(words[2]) \
                    or not all(word.isdigit() for word in words[3:]):
                self.finish(stream)
                return
            session = self.session(bytes.fromhex(words[2]))
            if len(session.streams) >= PEER_STREAMS:
                self.finish(stream)
                return
            stream.key = (int(words[3]), int(words[4]))
            stream.floor = int(words[5]) / 1000
            stream.last_at = time.monotonic()
            session.streams[stream.key] = stream
            stream.outbox += b"OK\n"
        if stream.closing:
            return
        stream.outbox += data
        stream.inbox += data
        done = len(stream.inbox) - len(stream.inbox) % RECORD.size
        at = time.monotonic()
        for offset in range(0, done, RECORD.size):
            seq = RECORD.unpack_from(stream.inbox, offset)[2]
            stream.wait(at)
            stream.last_at, stream.last_seq = at, seq
        del stream.inbox[:done]


def _hex8(text: str) -> bool:
    return len(text) == 16 and all(c in "0123456789abcdef" for c in text)


# --- command line ----------------------------------------------------------------


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    peer = commands.add_parser("peer", help="echo probes' TCP and UDP and keep each run's view")
    peer.add_argument("--address", required=True)
    check_parser = commands.add_parser("check", help="exit 1 unless one TCP record and one datagram echo")
    run = commands.add_parser("run", help="measure, then write the result JSON")
    for sub in (peer, check_parser, run):
        sub.add_argument("--tcp-port", type=int, default=18090)
        sub.add_argument("--udp-port", type=int, default=18091)
    for sub in (check_parser, run):
        sub.add_argument("--peer", required=True)
    run.add_argument("--duration", type=int, default=600)
    run.add_argument("--connections", type=int, default=10)
    run.add_argument("--udp-rate", type=int, default=100)
    run.add_argument("--stall-seconds", type=float, default=1.0)
    run.add_argument("--out", required=True)
    run.add_argument("--status")
    comparing = commands.add_parser("compare", help="exit 1 if RUN is worse than BASELINE")
    comparing.add_argument("baseline")
    comparing.add_argument("run")
    comparing.add_argument("--udp-loss-tolerance", type=int, default=0)
    args = parser.parse_args(argv)
    if args.command == "peer":
        Peer(args).serve()
        return 0
    if args.command == "check":
        return check(args)
    if args.command == "compare":
        try:
            with open(args.baseline, encoding="utf-8") as b, open(args.run, encoding="utf-8") as r:
                baseline, result = json.load(b), json.load(r)
        except (OSError, ValueError) as error:
            parser.error(f"cannot read a result: {error}")
        for name, report in (("baseline", baseline), ("run", result)):
            if why := incomparable(report):
                parser.error(f"the {name} is not a continuity result: {why}")
        # A run fails on its own TCP errors and stalls, as the scenario fails it.
        findings = list(result.get("problems", [])) + compare(result, baseline, tolerance=args.udp_loss_tolerance)
        print("\n".join(findings) or "no worse than the baseline")
        return 1 if findings else 0
    if args.stall_seconds < 4 * TCP_INTERVAL or min(args.connections, args.udp_rate, args.duration) < 1:
        parser.error("needs --stall-seconds >= 0.2 and positive --connections, --udp-rate and --duration")
    report = analyze(Probe(args).run())
    with open(args.out + ".tmp", "w", encoding="utf-8") as handle:
        json.dump(report, handle)
    os.replace(args.out + ".tmp", args.out)
    print(summarize(report), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
