"""Long-lived guest TCP and UDP flows survive what runs underneath them."""

from __future__ import annotations

import ipaddress
import json
import math
import os
import shlex
import tempfile
import time
import uuid
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from typing import Any

import space_smoke as smoke
from space_smoke.guest.continuity_probe import compare, incomparable, summarize
from space_smoke.runtime import InconclusiveSmoke, ScenarioTimedOut, SmokeConfigurationError

ENVIRONMENT = (
    "SPACE_SMOKE_CONTINUITY_PEER",
    "SPACE_SMOKE_CONTINUITY_DURATION_SECONDS",
    "SPACE_SMOKE_CONTINUITY_CONNECTIONS",
    "SPACE_SMOKE_CONTINUITY_UDP_RATE",
    "SPACE_SMOKE_CONTINUITY_STALL_SECONDS",
    "SPACE_SMOKE_CONTINUITY_OUTPUT",
    "SPACE_SMOKE_CONTINUITY_BASELINE",
    "SPACE_SMOKE_CONTINUITY_UDP_LOSS_TOLERANCE",
)
MAX_DURATION_SECONDS = 3600
_GUEST_DIR = "/tmp/space-smoke-continuity"
_POLL_SECONDS = 10
# The drain, the peer report and the analysis after the last send.
_RESULT_GRACE_SECONDS = 60
# Polls go through the API; a busy control plane must not end the measurement.
_POLL_OUTAGE_SECONDS = 120
# The guest's guardrails drop these, and the gateway answers UDP to its
# resolvers itself.
_UNREACHABLE = tuple(
    ipaddress.ip_network(net)
    for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8", "169.254.0.0/16",
                "1.1.1.1/32", "8.8.8.8/32")
)
# DNS, and QUIC and DNS over QUIC, which the guardrails reject.
_UDP_PORTS_TAKEN = (53, 443, 853)


@dataclass(frozen=True)
class Settings:
    peer: str
    tcp_port: int
    udp_port: int
    duration: int
    connections: int
    udp_rate: int
    stall_seconds: float
    output: Path
    baseline: dict[str, Any] | None
    udp_loss_tolerance: int


def _number(name: str, default: float, lower: float, upper: float) -> float:
    raw = os.environ.get(name) or str(default)
    try:
        value = float(raw)
    except ValueError as error:
        raise SmokeConfigurationError(f"{name} must be a number") from error
    if not math.isfinite(value) or not lower <= value <= upper:
        raise SmokeConfigurationError(f"{name} must be between {lower:g} and {upper:g}")
    return value


def _integer(name: str, default: int, lower: int, upper: int) -> int:
    value = _number(name, default, lower, upper)
    if value != int(value):
        raise SmokeConfigurationError(f"{name} must be an integer")
    return int(value)


def _settings() -> Settings:
    raw = os.environ.get("SPACE_SMOKE_CONTINUITY_PEER", "")
    parts = raw.split(":")
    try:
        address = ipaddress.IPv4Address(parts[0])
        ports = [int(port) for port in parts[1:]]
    except ValueError as error:
        raise SmokeConfigurationError(
            "SPACE_SMOKE_CONTINUITY_PEER must be IPV4[:TCP_PORT[:UDP_PORT]], the address a peer listens on"
        ) from error
    if len(ports) > 2 or any(not 1 <= port <= 65535 for port in ports):
        raise SmokeConfigurationError("SPACE_SMOKE_CONTINUITY_PEER has invalid ports")
    if any(address in network for network in _UNREACHABLE):
        raise SmokeConfigurationError(f"a guest cannot reach a continuity peer at {address}")
    ports += [18090, 18091][len(ports):]
    if ports[1] in _UDP_PORTS_TAKEN:
        raise SmokeConfigurationError(f"the gateway or the guardrails take UDP port {ports[1]}")
    baseline = None
    if path := os.environ.get("SPACE_SMOKE_CONTINUITY_BASELINE"):
        try:
            baseline = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise SmokeConfigurationError(f"cannot read the baseline {path}: {error}") from error
        if why := incomparable(baseline):
            raise SmokeConfigurationError(f"the baseline {path} is not a continuity result: {why}")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    output = os.environ.get("SPACE_SMOKE_CONTINUITY_OUTPUT") or str(
        Path(tempfile.gettempdir()) / "space-smoke-continuity" / f"{stamp}-{uuid.uuid4().hex[:8]}.json"
    )
    return Settings(
        peer=str(address),
        tcp_port=ports[0],
        udp_port=ports[1],
        duration=_integer("SPACE_SMOKE_CONTINUITY_DURATION_SECONDS", 600, 10, MAX_DURATION_SECONDS),
        connections=_integer("SPACE_SMOKE_CONTINUITY_CONNECTIONS", 10, 1, 64),
        udp_rate=_integer("SPACE_SMOKE_CONTINUITY_UDP_RATE", 100, 1, 1000),
        stall_seconds=_number("SPACE_SMOKE_CONTINUITY_STALL_SECONDS", 1.0, 0.2, 60),
        output=Path(output),
        baseline=baseline,
        udp_loss_tolerance=_integer("SPACE_SMOKE_CONTINUITY_UDP_LOSS_TOLERANCE", 0, 0, 1_000_000),
    )


@smoke.scenario(
    "ecw.guest_traffic_continuity",
    sandbox=smoke.SandboxConfig(timeout=MAX_DURATION_SECONDS + 1800, allow_internet_access=True),
    tier="manual",
    manual_reason=(
        "Needs a continuity peer an operator started at SPACE_SMOKE_CONTINUITY_PEER, "
        "and measures for 10 minutes by default while the operator changes the cluster."
    ),
    rerun_environment=ENVIRONMENT,
    timeout_minutes=MAX_DURATION_SECONDS // 60 + 20,
)
def guest_traffic_continuity(test: smoke.Ecw) -> None:
    """Ten sequence-checked TCP connections and a 100/s UDP stream run without resets, stalls or loss.

    The probe only measures: whatever is changed underneath it (a firewall
    rules push, a load test) is done by an operator in parallel. It fails on
    any TCP error or stall and, given a saved baseline, on more UDP loss than
    the baseline's ratio. The "Traffic continuity probe" section of
    `space_smoke/scenarios/README.md` is the operator guide.
    """

    settings = _settings()
    run_dir = f"{_GUEST_DIR}/{uuid.uuid4().hex}"
    probe = f"{run_dir}/continuity_probe.py"
    peer = f"--peer {settings.peer} --tcp-port {settings.tcp_port} --udp-port {settings.udp_port}"
    source = files("space_smoke.guest").joinpath("continuity_probe.py").read_text(encoding="utf-8")

    with test.phase("install the continuity probe"):
        installed = test.run_command_when_ready(
            f"umask 077 && mkdir -p {run_dir} && printf %s {shlex.quote(source)} > {probe}",
            failure_message="the continuity probe could not be installed",
        )
        test.expect_command(installed, stdout="")

    with test.phase("read the guest clock"):
        clocks = [_guest_clock(test)]

    with test.phase("reach the peer from the guest"):
        checked = test.run_command(f"python3 {probe} check {peer}", timeout=30)
    if checked.exit_code != 0:
        raise InconclusiveSmoke(
            f"the guest cannot reach the continuity peer at {settings.peer}: {checked.stdout.strip()} "
            f"{checked.stderr.strip()}; is it running where the sandbox's traffic goes?"
        )

    with test.phase(f"measure for {settings.duration} s"):
        process = test.start_background_process(
            f"cd {run_dir} && exec python3 {probe} run {peer} --duration {settings.duration} "
            f"--connections {settings.connections} --udp-rate {settings.udp_rate} "
            f"--stall-seconds {settings.stall_seconds:g} --out result.json --status status.json > probe.log 2>&1",
            timeout=settings.duration + _RESULT_GRACE_SECONDS,
        )
        print(f"continuity probe started at {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}", flush=True)
        _await_result(test, run_dir, process.pid, settings.duration)

    with test.phase("read the result"):
        result = test.run_command(f"cat {run_dir}/result.json", timeout=60)
        clocks.append(_guest_clock(test))
    report = json.loads(result.stdout)
    report["runner_clock"] = {"start": clocks[0], "end": clocks[1]}
    report["sandbox_id"] = test.sandbox.sandbox_id
    settings.output.parent.mkdir(parents=True, exist_ok=True)
    settings.output.write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    summary = summarize(report)
    print(summary, flush=True)
    print(f"continuity result: {settings.output}", flush=True)

    findings = list(report["problems"])
    if settings.baseline is not None:
        findings += compare(report, settings.baseline, tolerance=settings.udp_loss_tolerance)
    test.record(
        "continuity",
        {
            "result": str(settings.output),
            "summary": summary.splitlines()[:40],
            "tcp": {key: value for key, value in report["tcp"].items() if not key.endswith("_events")},
            "udp": {key: value for key, value in report["udp"].items() if key not in ("lost_ranges", "errors")},
            "overhead": report["overhead"],
        },
    )
    test.verify(
        not findings,
        "guest traffic was disturbed: " + "; ".join(findings),
        result=str(settings.output),
        tcp_error_events=report["tcp"]["error_events"][:20],
        tcp_stall_events=report["tcp"]["stall_events"][:20],
        udp_lost_ranges=report["udp"]["lost_ranges"][:20],
    )
    if settings.baseline is None and report["udp"]["lost"]:
        test.warn(
            f"UDP lost {report['udp']['lost']} of {report['udp']['sent']} with no baseline to judge it against",
            result=str(settings.output),
        )


def _guest_clock(test: smoke.Ecw) -> dict[str, float]:
    """The guest's wall clock against the runner's, read across one command."""

    before = time.time()
    clock = test.run_command("python3 -c 'import time; print(repr(time.time()))'")
    after = time.time()
    return {
        "guest_minus_runner_seconds": round(float(clock.stdout) - (before + after) / 2, 3),
        "uncertainty_seconds": round((after - before) / 2, 3),
    }


def _await_result(test: smoke.Ecw, run_dir: str, pid: int, duration: int) -> None:
    """Poll the probe's status until it writes its result; print its progress."""

    # The probe writes its result just before it exits, so a gone probe is
    # checked for a result again.
    poll = (
        f"cd {run_dir} && if [ -e result.json ]; then echo done; "
        f"elif kill -0 {pid} 2>/dev/null; then cat status.json 2>/dev/null || echo '{{}}'; "
        "elif [ -e result.json ]; then echo done; "
        "else echo gone; tail -c 2000 probe.log; fi"
    )
    deadline = time.monotonic() + duration + _RESULT_GRACE_SECONDS
    reached = time.monotonic()
    failures: list[str] = []
    while True:
        test.wait(_POLL_SECONDS)
        try:
            polled = test.sandbox.run(poll, timeout=30)
        except ScenarioTimedOut:
            raise
        except Exception as error:  # noqa: BLE001 - a lost poll leaves the probe running
            failures.append(f"{type(error).__name__}: {error}"[:300])
            if time.monotonic() - reached > _POLL_OUTAGE_SECONDS:
                raise InconclusiveSmoke(
                    f"the guest could not be polled for {_POLL_OUTAGE_SECONDS} s: {failures[-1]}"
                ) from error
            continue
        reached = time.monotonic()
        first, _, rest = polled.stdout.strip().partition("\n")
        if first == "done":
            break
        if first == "gone":
            raise InconclusiveSmoke(f"the continuity probe exited without a result: {rest[-1000:]}")
        if time.monotonic() > deadline:
            raise InconclusiveSmoke(f"the continuity probe overran its duration: {first}")
        try:
            status = json.loads(first)
        except ValueError:
            status = {}
        if status:
            print(
                f"continuity t={status['t']:g}/{duration}s tcp errors={status['tcp_errors']} "
                f"longest wait={status['tcp_longest_wait']:g}s udp sent={status['udp_sent']} "
                f"echoed={status['udp_echoed']}",
                flush=True,
            )
    if failures:
        test.record("continuity_poll_failures", failures[-10:])
