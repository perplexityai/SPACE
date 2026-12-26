#!/usr/bin/env python3
"""Save the local backends' telemetry for failed Kind smoke scenarios.

The Kind bench's Tempo, Loki and Prometheus die with the CI runner, and with
them the traces and lines that would explain a failure. Given the typed smoke
log, this reads each failed scenario's sandbox ids from its `RESULT` evidence,
and first those its failure summary names (a template build's VM, which the
build engine creates and the scenario never sees), and writes, below the
output directory:

- each sandbox's Tempo searches (`{span.sandbox_id="<uuid>"}`, its failed
  traces first) and the traces they name, fetched by ID;
- each sandbox's Loki lines that mention it;
- a Prometheus snapshot of the `space_*` series over the run, summed by
  service;
- the metrics pipeline's own account of the run: the Collector's and
  Prometheus's newest log entries, and the counters each keeps of the points
  it received, sent, refused and dropped;
- last, so they never spend the budget those counters need, the traces and
  lines of each other sandbox the lines above report failing, such as a fork
  child whose create the API rolled back before any id reached the scenario.

With no failed scenario to name a sandbox (a step that failed before or
between scenarios), it saves the window's error traces, the Prometheus
snapshot and the pipeline's account instead. Every read is bounded in count, bytes and time, a
backend that does not answer is recorded and skipped, and the script exits 0
whatever happens: it gathers evidence and never decides a verdict.

Usage: collect-failure-telemetry.py --out DIR [--log FILE ...] [--since EPOCH]
"""

from __future__ import annotations

import argparse
import calendar
import json
import re
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import Iterable
from contextlib import suppress
from pathlib import Path

RESULT_PREFIX = "RESULT: "
PASSING_VERDICTS = {"pass", "warn"}
# The summary repeats each failed scenario's sandbox, also for a scenario
# whose RESULT line was lost.
SUMMARY_SANDBOX = re.compile(r"^\s+sandbox_id: (\S+)\s*$")
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
# A sandbox a failure message names: a runtime path below `sandboxes/`, or the
# id after `sandbox`, `sandbox_id` or `sbx_`. Other ids in the message (build,
# template, org) are not sandboxes and are left out.
NAMED_SANDBOX = re.compile(
    r"(?:sandboxes/|\bsandbox(?:[ _]id)?[\"':= ]+|\bsbx_)"
    r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})",
    re.IGNORECASE,
)

KIND_CONTEXT = "kind-space-local"
# The localhost forwards the Tiltfile keeps open, and the Service each
# forwards to, for when they are gone.
BACKENDS = {
    "tempo": ("http://127.0.0.1:13200", "space-traces", "svc/tempo", 3200, "/ready"),
    "loki": ("http://127.0.0.1:13101", "space-logs", "svc/loki", 3100, "/ready"),
    "prometheus": ("http://127.0.0.1:19090", "space-metrics", "svc/prometheus", 9090, "/-/ready"),
}

# What stands between a service's export and a query's answer. A sample a
# service sent and a scenario never read was lost in one of them, and only
# their own logs and counters say which and why.
PIPELINE_NAMESPACE = "space-metrics"
# Each workload, and what begins one of its own log entries after kubectl's
# timestamp, where it prints more than entries. The Kind profile turns on the
# Collector's debug exporter, which prints sampled batches in full, thousands
# of lines each: the newest lines of its raw log are one batch's data points
# and say nothing of an export it failed. At that rate the kubelet rotates the
# log every few seconds and kubectl reads only the newest file, so the
# Collector's entries reach back seconds, not the run; PIPELINE_SERIES, which
# Prometheus keeps for the whole run, is the account to read first.
PIPELINE_WORKLOADS: dict[str, re.Pattern[bytes] | None] = {
    "collector": re.compile(rb"^\S+ (?:\d{4}-\d{2}-\d{2}T|\{)"),
    "prometheus": None,
}
PIPELINE_LOG_TAIL_LINES = 2000
# How kubectl says a container never restarted.
NO_PREVIOUS_CONTAINER = "previous terminated container"
# Read as Prometheus scraped them, a series each, never summed: a refusal
# shows in one label value (a response code, an exporter) and nowhere else.
# `le=""` leaves out the classic histograms' buckets.
PIPELINE_SERIES = {
    "collector": '{job="collector", __name__=~"otelcol_.+", le=""}',
    "prometheus-samples": '{job="prometheus", __name__=~"prometheus_tsdb_.*samples.*_total"}',
    "prometheus-otlp-requests": (
        '{job="prometheus", __name__="prometheus_http_requests_total", handler=~".*otlp.*"}'
    ),
}

MAX_SANDBOXES = 8
MAX_TRACES_PER_SANDBOX = 25
MAX_ERROR_TRACES = 10
LOKI_LINE_LIMIT = 1000
MAX_FILE_BYTES = 4 * 1024 * 1024
MAX_TOTAL_BYTES = 48 * 1024 * 1024
PROMETHEUS_POINTS = 120
MAX_METRICS = 400
REQUEST_TIMEOUT_SECONDS = 20.0
# Tempo search withholds the newest 30 s whatever `end` says.
TEMPO_SEARCH_CUTOFF_SECONDS = 30
DEFAULT_WINDOW_SECONDS = 3 * 3600


def canonical_sandbox_id(value: object) -> str | None:
    """The bare UUID, the form every service's `sandbox_id` carries."""
    if not isinstance(value, str):
        return None
    candidate = value.strip().lower().removeprefix("sbx_")
    return candidate if UUID.match(candidate) else None


def failed_sandboxes(lines: list[str]) -> dict[str, list[str]]:
    """Each failed scenario's sandbox ids, in the order the log names them."""
    found: dict[str, list[str]] = {}

    def add(scenario: str, value: object) -> None:
        sandbox_id = canonical_sandbox_id(value)
        if sandbox_id is not None and sandbox_id not in found.setdefault(scenario, []):
            found[scenario].append(sandbox_id)

    scenario = "unknown"
    for line in lines:
        if line.startswith("=== RUN "):
            scenario = line.removeprefix("=== RUN ").strip(" =\n")
        if line.startswith(RESULT_PREFIX):
            try:
                report = json.loads(line.removeprefix(RESULT_PREFIX))
            except json.JSONDecodeError:
                continue
            if not isinstance(report, dict) or report.get("verdict") in PASSING_VERDICTS:
                continue
            name = str(report.get("scenario_id") or scenario)
            found.setdefault(name, [])
            # The sandbox the failure names comes first: it is the one that
            # failed, and the evidence may not name it at all.
            summary = report.get("summary")
            for value in NAMED_SANDBOX.findall(summary if isinstance(summary, str) else ""):
                add(name, value)
            evidence = report.get("evidence")
            if isinstance(evidence, dict):
                add(name, evidence.get("sandbox_id"))
                ids = evidence.get("sandbox_ids")
                for value in ids if isinstance(ids, list) else ():
                    add(name, value)
        match = SUMMARY_SANDBOX.match(line)
        if match:
            add("summary", match.group(1))
    return found


class Collector:
    def __init__(self, out: Path, since: int, until: int, deadline: float) -> None:
        self.out = out
        self.since = since
        self.until = until
        self.deadline = deadline
        self.written = 0
        self.index: dict[str, object] = {
            "window": {"start": since, "end": until},
            "files": [],
            "errors": [],
        }
        self.urls: dict[str, str] = {}
        self.forwards: list[subprocess.Popen[bytes]] = []

    def remaining(self) -> float:
        return self.deadline - time.monotonic()

    def error(self, what: str, detail: object) -> None:
        self.index["errors"].append({"what": what, "detail": str(detail)[:500]})

    def write(self, name: str, body: bytes) -> None:
        if self.written >= MAX_TOTAL_BYTES:
            self.error(name, "output budget exhausted; not written")
            return
        if len(body) > MAX_FILE_BYTES:
            body = body[:MAX_FILE_BYTES]
            self.error(name, f"truncated to {MAX_FILE_BYTES} bytes")
        path = self.out / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        self.written += len(body)
        self.index["files"].append(name)

    def get(self, backend: str, path: str, params: dict[str, str]) -> bytes | None:
        base = self.urls.get(backend)
        if base is None:
            return None
        timeout = min(REQUEST_TIMEOUT_SECONDS, self.remaining())
        if timeout <= 1:
            self.error(f"{backend} {path}", "time budget exhausted")
            return None
        url = f"{base}{path}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                return response.read(MAX_FILE_BYTES + 1)
        except (urllib.error.URLError, OSError, ValueError) as error:
            detail = error
            if isinstance(error, urllib.error.HTTPError):
                with suppress(OSError):
                    detail = f"{error}: {error.read(500).decode(errors='replace')}"
            self.error(f"{backend} {path}", detail)
            return None

    def get_json(self, backend: str, path: str, params: dict[str, str]) -> object | None:
        body = self.get(backend, path, params)
        if body is None:
            return None
        try:
            return json.loads(body)
        except json.JSONDecodeError as error:
            self.error(f"{backend} {path}", error)
            return None

    def connect(self) -> None:
        """Use each localhost forward, or open a forward of our own to the Service."""
        for name, (url, namespace, service, port, ready) in BACKENDS.items():
            if self._ready(url + ready):
                self.urls[name] = url
                continue
            local = _free_port()
            try:
                forward = subprocess.Popen(
                    ["kubectl", "--context", KIND_CONTEXT, "-n", namespace, "port-forward",
                     "--address=127.0.0.1", service, f"{local}:{port}"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except OSError as error:
                self.error(f"{name} forward", error)
                continue
            self.forwards.append(forward)
            url = f"http://127.0.0.1:{local}"
            for _ in range(20):
                if self._ready(url + ready):
                    self.urls[name] = url
                    break
                if forward.poll() is not None or self.remaining() < 5:
                    break
                time.sleep(0.5)
            if name not in self.urls:
                self.error(f"{name} forward", "backend did not answer")
        self.index["backends"] = dict(self.urls)

    def close(self) -> None:
        for forward in self.forwards:
            forward.terminate()
            with suppress(subprocess.TimeoutExpired):
                forward.wait(timeout=5)

    @staticmethod
    def _ready(url: str) -> bool:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                return response.status == 200
        except (urllib.error.URLError, OSError, ValueError):
            return False

    def traces(self, label: str, queries: list[tuple[str, str]], limit: int) -> list[str]:
        """Save each named Tempo search and the traces they name, in query
        order, up to `limit` traces in all; return the trace IDs."""
        trace_ids: list[str] = []
        for name, query in queries:
            if len(trace_ids) >= limit:
                break
            params = {
                "q": query,
                "start": str(self.since - TEMPO_SEARCH_CUTOFF_SECONDS),
                "end": str(self.until + 60),
                "limit": str(limit),
            }
            body = self.get("tempo", "/api/search", params)
            if body is None:
                continue
            self.write(f"{label}/tempo-search-{name}.json", body)
            try:
                found = json.loads(body).get("traces") or []
            except (json.JSONDecodeError, AttributeError):
                continue
            for trace in found:
                trace_id = str(trace.get("traceID") or "")
                if trace_id and trace_id not in trace_ids and len(trace_ids) < limit:
                    trace_ids.append(trace_id)
        for trace_id in trace_ids:
            trace = self.get("tempo", f"/api/v2/traces/{trace_id}", {})
            if trace is not None:
                self.write(f"{label}/trace-{trace_id}.json", trace)
        return trace_ids

    def logs(self, label: str, sandbox_id: str) -> tuple[int, bytes | None]:
        """Save the Loki lines that mention one sandbox, containers and node
        journals alike; return their count and the response body."""
        body = self.get(
            "loki",
            "/loki/api/v1/query_range",
            {
                "query": f'{{log_source=~".+"}} |= "{sandbox_id}"',
                "start": f"{self.since}000000000",
                "end": f"{self.until}000000000",
                "limit": str(LOKI_LINE_LIMIT),
                "direction": "forward",
            },
        )
        if body is None:
            return 0, None
        self.write(f"{label}/loki-lines.json", body)
        try:
            streams = json.loads(body)["data"]["result"]
        except (json.JSONDecodeError, KeyError, TypeError):
            return 0, body
        return sum(len(stream.get("values") or ()) for stream in streams), body

    def metrics(self) -> None:
        """Save the run's `space_*` series, summed by service, one query per metric.

        Native histograms keep only their count and sum: their buckets would
        multiply the snapshot many times over and add little to it.
        """
        body = self.get_json(
            "prometheus",
            "/api/v1/label/__name__/values",
            {"match[]": '{__name__=~"space_.+"}', "start": str(self.since), "end": str(self.until)},
        )
        names = body.get("data") if isinstance(body, dict) else None
        if not isinstance(names, list):
            return
        step = max(15, (self.until - self.since) // PROMETHEUS_POINTS)
        snapshot: dict[str, object] = {"step": step, "metrics": {}}
        for name in names[:MAX_METRICS]:
            result = self.get_json(
                "prometheus",
                "/api/v1/query_range",
                {
                    "query": f"sum by (service_name) ({name})",
                    "start": str(self.since),
                    "end": str(self.until),
                    "step": str(step),
                },
            )
            data = result.get("data") if isinstance(result, dict) else None
            if not isinstance(data, dict):
                continue
            series = []
            for item in data.get("result") or ():
                entry = {"service_name": item.get("metric", {}).get("service_name", "")}
                if "values" in item:
                    entry["values"] = item["values"]
                if "histograms" in item:
                    entry["histogram_count_sum"] = [
                        [point[0], point[1].get("count"), point[1].get("sum")]
                        for point in item["histograms"]
                    ]
                series.append(entry)
            snapshot["metrics"][name] = series
        if len(names) > MAX_METRICS:
            self.error("prometheus", f"{len(names)} metrics; kept the first {MAX_METRICS}")
        self.write("prometheus/space-series.json", json.dumps(snapshot).encode())

    def pipeline_logs(self) -> None:
        """Save the Collector's and Prometheus's logs, and those of a container that restarted.

        A restart is evidence of its own: the Collector's delta-to-cumulative
        state and its queue are memory only.
        """
        since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.since))
        for workload, entry in PIPELINE_WORKLOADS.items():
            for suffix, previous in (("", False), ("-previous", True)):
                timeout = min(REQUEST_TIMEOUT_SECONDS, self.remaining())
                if timeout <= 1:
                    self.error(f"{workload} logs", "time budget exhausted")
                    return
                command = [
                    "kubectl", "--context", KIND_CONTEXT, "-n", PIPELINE_NAMESPACE, "logs",
                    f"deploy/{workload}", "--all-containers", "--timestamps",
                    f"--since-time={since}",
                ]
                if previous:
                    command.append("--previous")
                what = f"{workload}{suffix} logs"
                # Through a file, read a line at a time: the log is as large
                # as the kubelet lets it grow, and only its newest entries
                # are held.
                try:
                    with tempfile.TemporaryFile() as output:
                        done = subprocess.run(
                            command, stdout=output, stderr=subprocess.PIPE, timeout=timeout, check=False
                        )
                        output.seek(0)
                        kept, cut = newest_entries(output, entry)
                    stderr = done.stderr.decode(errors="replace")
                    if done.returncode == 0:
                        if cut:
                            self.error(what, f"older entries dropped to keep {MAX_FILE_BYTES} bytes")
                        self.write(f"pipeline/{workload}{suffix}.log", kept)
                    elif not (previous and NO_PREVIOUS_CONTAINER in stderr):
                        # No earlier container is the usual case, and no error.
                        self.error(what, stderr)
                except (OSError, subprocess.SubprocessError) as error:
                    self.error(what, error)

    def pipeline_metrics(self) -> None:
        """Save the Collector's and Prometheus's own counters over the run."""
        step = max(15, (self.until - self.since) // PROMETHEUS_POINTS)
        snapshot: dict[str, object] = {"step": step, "series": {}}
        for name, selector in PIPELINE_SERIES.items():
            result = self.get_json(
                "prometheus",
                "/api/v1/query_range",
                {"query": selector, "start": str(self.since), "end": str(self.until), "step": str(step)},
            )
            data = result.get("data") if isinstance(result, dict) else None
            if isinstance(data, dict):
                snapshot["series"][name] = data.get("result") or []
        if snapshot["series"]:
            try:
                self.write("pipeline/series.json", json.dumps(snapshot).encode())
            except OSError as error:
                self.error("pipeline/series.json", error)


def newest_entries(lines: Iterable[bytes], entry: re.Pattern[bytes] | None) -> tuple[bytes, bool]:
    """A log's newest lines, and whether the byte bound cost it older ones.

    With `entry`, only the lines that begin a log entry. A log in which no
    line does has changed its form, and keeps its raw tail: better that than
    nothing. Both bounds drop from the old end, at a line.
    """
    raw: deque[bytes] = deque(maxlen=PIPELINE_LOG_TAIL_LINES)
    entries: deque[bytes] = deque(maxlen=PIPELINE_LOG_TAIL_LINES)
    for line in lines:
        raw.append(line)
        if entry is not None and entry.match(line):
            entries.append(line)
    kept = entries or raw
    size = sum(map(len, kept))
    cut = False
    while len(kept) > 1 and size > MAX_FILE_BYTES:
        size -= len(kept.popleft())
        cut = True
    return b"".join(kept), cut


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _kind_cluster_created() -> int | None:
    """When this run's Kind control plane started: the earliest useful window."""
    try:
        created = subprocess.run(
            ["docker", "inspect", "-f", "{{.Created}}", "space-local-control-plane"],
            capture_output=True, text=True, timeout=10, check=True,
        ).stdout.strip()
        stamp = created.split(".")[0].removesuffix("Z")
        return calendar.timegm(time.strptime(stamp, "%Y-%m-%dT%H:%M:%S"))
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def failed_peers(body: bytes, known: Iterable[str]) -> list[str]:
    """Other sandboxes a sandbox's Loki lines report failing, in line order.

    A line counts when it is a WARN or ERROR entry, or a `*_failed` sandbox
    event, and names a `sandbox_id`: a fork child whose create lost its row
    fails this way, and its id never reaches the scenario's evidence.
    """
    seen = set(known)
    peers: list[str] = []
    try:
        streams = json.loads(body)["data"]["result"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return peers
    for stream in streams if isinstance(streams, list) else ():
        for value in (stream.get("values") or ()) if isinstance(stream, dict) else ():
            # Loki sends each value as [timestamp, line]; skip any other shape.
            if not (isinstance(value, list) and len(value) > 1 and isinstance(value[1], str)):
                continue
            try:
                entry = json.loads(value[1])
            except json.JSONDecodeError:
                continue
            if not isinstance(entry, dict):
                continue
            event = entry.get("event_type")
            failing = entry.get("level") in ("WARN", "ERROR") or (
                isinstance(event, str) and event.endswith("_failed")
            )
            sandbox_id = canonical_sandbox_id(entry.get("sandbox_id"))
            if failing and sandbox_id is not None and sandbox_id not in seen:
                seen.add(sandbox_id)
                peers.append(sandbox_id)
    return peers


def export_order(scenarios: dict[str, list[str]]) -> list[str]:
    """Every sandbox once: each scenario's first, then the rest in log order.

    The cap on exported sandboxes then costs no failed scenario its first
    sandbox while another scenario still has a second one in the list.
    """
    first = [ids[0] for ids in scenarios.values() if ids]
    rest = [sandbox for ids in scenarios.values() for sandbox in ids[1:]]
    return list(dict.fromkeys(first + rest))


def collect(collector: Collector, args: argparse.Namespace) -> None:
    lines: list[str] = []
    for log in args.log:
        try:
            lines += log.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError as error:
            collector.error(f"read {log}", error)
    scenarios = failed_sandboxes(lines)
    collector.index["failed_scenarios"] = scenarios

    try:
        collector.connect()
        # First, and cheap: the sandbox exports below may spend the budget.
        collector.pipeline_logs()
        sandboxes = export_order(scenarios)
        if len(sandboxes) > MAX_SANDBOXES:
            collector.error("sandboxes", f"{len(sandboxes)} found; kept the first {MAX_SANDBOXES}")
        summary: dict[str, dict[str, object]] = {}
        peers: dict[str, list[str]] = {}
        scenario_sandboxes = sandboxes[:MAX_SANDBOXES]
        pending: deque[str] = deque()

        def export(sandbox_id: str) -> None:
            label = f"sandbox-{sandbox_id}"
            # A busy sandbox has more traces than the bound, so take first
            # those with a span in error status. That is a span its
            # instrumentation marked failed, or one holding an ERROR-level
            # event; a failed detached finalizer or publication marks its
            # own root, since it logs only a WARN.
            selector = f'span.sandbox_id="{sandbox_id}"'
            trace_ids = collector.traces(
                label,
                [("errors", f"{{{selector} && status=error}}"), ("all", f"{{{selector}}}")],
                MAX_TRACES_PER_SANDBOX,
            )
            line_count, body = collector.logs(label, sandbox_id)
            summary[sandbox_id] = {"trace_ids": trace_ids, "loki_lines": line_count}
            if body is None:
                return
            # A failed peer joins only while the cap has room left by the
            # scenarios' own sandboxes, so it never displaces one of them.
            planned = set(scenario_sandboxes) | set(summary) | set(pending)
            room = MAX_SANDBOXES - len(planned)
            found = failed_peers(body, planned)[: max(room, 0)]
            if found:
                peers[sandbox_id] = found
                pending.extend(found)

        for sandbox_id in scenario_sandboxes:
            export(sandbox_id)
        if not sandboxes:
            collector.index["error_trace_ids"] = collector.traces(
                "errors",
                [("errors", '{resource.service.name=~"space-.+|containerd-shim-space-v2" && status=error}')],
                MAX_ERROR_TRACES,
            )
        # Run-wide counters before optional peer exports, which may spend
        # the remaining budget.
        collector.metrics()
        collector.pipeline_metrics()
        while pending:
            export(pending.popleft())
        collector.index["sandboxes"] = summary
        if peers:
            collector.index["failed_peers"] = peers
    finally:
        collector.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--log", type=Path, action="append", default=[])
    parser.add_argument("--since", type=int, default=0, help="window start, epoch seconds")
    parser.add_argument("--budget", type=float, default=240.0, help="seconds")
    args = parser.parse_args()
    now = int(time.time())
    since = args.since or _kind_cluster_created() or now - DEFAULT_WINDOW_SECONDS
    since = max(since, now - DEFAULT_WINDOW_SECONDS)
    # Built before anything can fail, so index.json, with what failed, is
    # always written.
    collector = Collector(args.out, since, now, time.monotonic() + args.budget)
    try:
        args.out.mkdir(parents=True, exist_ok=True)
        collect(collector, args)
    except Exception as error:  # noqa: BLE001 - evidence collection never fails its caller
        traceback.print_exc()
        collector.error("collection stopped", f"{type(error).__name__}: {error}")
    with suppress(OSError):
        args.out.mkdir(parents=True, exist_ok=True)
        (args.out / "index.json").write_text(
            json.dumps(collector.index, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    print(
        f"failure telemetry: {len(collector.index['files'])} files, "
        f"{collector.written} bytes, {len(collector.index['errors'])} errors in {args.out}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
