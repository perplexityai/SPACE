"""What the Kind failure-telemetry collector exports for a failed scenario.

Never reaches a backend or a cluster: these cases read the typed smoke log,
or answer for kubectl and Prometheus themselves.
"""

import importlib.util
import json
import pathlib
import subprocess
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "infra/space/kind/scripts/collect-failure-telemetry.py"
spec = importlib.util.spec_from_file_location("kind_collect_failure_telemetry", SCRIPT)
telemetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telemetry)

WORKER = "00000000-0000-7000-8000-00000000a001"
BUILD_VM = "00000000-0000-7000-8000-00000000b001"
BUILD_ID = "00000000-0000-7000-8000-00000000c001"
SOCKET_FAILURE = (
    "sandbox start failed: code: 'Internal error', message: \"spaced-host launch failed: "
    "code: 'Deadline expired before operation could complete', message: \\\"unix socket "
    "/space/run/firecracker/sandboxes/{sandbox}/spaced-host.sock did not accept connections "
    "within 1000ms: No such file or directory (os error 2)\\\"\""
)


def result(scenario, verdict, summary, evidence):
    report = {"scenario_id": scenario, "verdict": verdict, "summary": summary, "evidence": evidence}
    return "RESULT: " + json.dumps(report)


def test_failed_build_vm_named_by_the_failure_comes_before_the_scenario_sandbox():
    # The scenario's own sandbox is in the evidence; the template build's VM,
    # which failed, only in the summary.
    summary = (
        f"build smoke-base-private failed: {{'buildID': '{BUILD_ID}', 'reason': "
        f"{{'message': '{SOCKET_FAILURE.format(sandbox=BUILD_VM)}'}}}}"
    )
    lines = [
        "=== RUN local.node_group_boundary_schedules ===",
        result("local.node_group_boundary_schedules", "fail", summary,
               {"sandbox_id": WORKER, "sandbox_ids": [WORKER], "build_id": BUILD_ID}),
        f"    sandbox_id: {WORKER}",
    ]
    found = telemetry.failed_sandboxes(lines)
    assert found["local.node_group_boundary_schedules"] == [BUILD_VM, WORKER]
    assert BUILD_ID not in found["local.node_group_boundary_schedules"]


def test_infra_error_with_no_evidence_sandbox_exports_the_one_its_failure_names():
    # The build failed before the scenario made a sandbox, so the evidence
    # names none.
    sandbox = "00000000-0000-7000-8000-00000000b002"
    lines = [result("local.unanswered_template_deleted_after_wait", "infra_error",
                    "BuildException: " + SOCKET_FAILURE.format(sandbox=sandbox), {"phases": []})]
    assert telemetry.failed_sandboxes(lines) == {
        "local.unanswered_template_deleted_after_wait": [sandbox],
    }


def test_named_forms_and_case_are_canonical():
    upper = BUILD_VM.upper()
    prefixed = "00000000-0000-7000-8000-00000000b003"
    lines = [result("s", "fail", f"sandbox {upper} gone; sandbox_id={WORKER}; sbx_{prefixed}", {})]
    assert telemetry.failed_sandboxes(lines) == {"s": [BUILD_VM, WORKER, prefixed]}


def test_passing_scenario_summary_is_not_read():
    lines = [result("s", "pass", SOCKET_FAILURE.format(sandbox=BUILD_VM), {"sandbox_id": WORKER})]
    assert telemetry.failed_sandboxes(lines) == {}


def test_each_failed_scenario_keeps_its_first_sandbox_under_the_cap():
    many = [f"00000000-0000-7000-8000-{index:012x}" for index in range(telemetry.MAX_SANDBOXES)]
    order = telemetry.export_order({"first": many, "second": [WORKER], "third": [many[0], BUILD_VM]})
    assert order[:2] == [many[0], WORKER]
    assert WORKER in order[: telemetry.MAX_SANDBOXES]
    assert sorted(order) == sorted({*many, WORKER, BUILD_VM})


def collector_in(out):
    return telemetry.Collector(out, since=1_000, until=1_600, deadline=time.monotonic() + 60)


def answered(command, stdout, log=b"", code=0, stderr=b""):
    """kubectl's answer: its log goes to the file it was handed, as the real one's does."""
    stdout.write(log)
    return subprocess.CompletedProcess(command, code, None, stderr)


def workload_of(command):
    return next(part for part in command if part.startswith("deploy/")).removeprefix("deploy/")


NEVER_RESTARTED = b'Error from server (BadRequest): previous terminated container "x" in pod "y" not found'


def test_pipeline_logs_keep_each_workload_and_only_a_restarted_ones_previous_container(
    tmp_path, monkeypatch
):
    calls = []

    def kubectl(command, *, stdout, **_):
        calls.append(command)
        workload = workload_of(command)
        if "--previous" in command and workload == "prometheus":
            return answered(command, stdout, code=1, stderr=NEVER_RESTARTED)
        return answered(command, stdout, f"{workload} line\n".encode())

    monkeypatch.setattr(telemetry.subprocess, "run", kubectl)
    collector = collector_in(tmp_path)
    collector.pipeline_logs()

    assert collector.index["files"] == [
        "pipeline/collector.log", "pipeline/collector-previous.log", "pipeline/prometheus.log",
    ]
    assert (tmp_path / "pipeline/collector-previous.log").read_bytes() == b"collector line\n"
    # A workload that never restarted has no previous container: not an error.
    assert collector.index["errors"] == []
    assert all(
        command[:6] == ["kubectl", "--context", telemetry.KIND_CONTEXT, "-n", "space-metrics", "logs"]
        and "--since-time=1970-01-01T00:16:40Z" in command
        for command in calls
    )


def test_pipeline_logs_record_every_read_that_fails_and_go_on(tmp_path, monkeypatch):
    def kubectl(command, *, stdout, **_):
        if "deploy/collector" in command and "--previous" not in command:
            raise subprocess.TimeoutExpired(command, 20)
        if "deploy/collector" in command:
            raise FileNotFoundError("kubectl")
        if "--previous" in command:
            # Not the answer of a container that never restarted.
            return answered(command, stdout, code=1, stderr=b"The connection to the server was refused")
        return answered(command, stdout, code=1, stderr=b'namespaces "space-metrics" not found')

    monkeypatch.setattr(telemetry.subprocess, "run", kubectl)
    collector = collector_in(tmp_path)
    collector.pipeline_logs()

    assert collector.index["files"] == []
    assert [error["what"] for error in collector.index["errors"]] == [
        "collector logs", "collector-previous logs", "prometheus logs", "prometheus-previous logs",
    ]
    assert "not found" in collector.index["errors"][2]["detail"]
    assert "refused" in collector.index["errors"][3]["detail"]


def test_a_log_that_cannot_be_written_does_not_cost_the_next_one(tmp_path, monkeypatch):
    monkeypatch.setattr(
        telemetry.subprocess, "run",
        lambda command, *, stdout, **_: answered(command, stdout, f"{workload_of(command)} line\n".encode()),
    )
    collector = collector_in(tmp_path)
    write = collector.write

    def full_disk(name, body):
        if "collector" in name:
            raise OSError(28, "No space left on device")
        write(name, body)

    monkeypatch.setattr(collector, "write", full_disk)
    collector.pipeline_logs()

    assert collector.index["files"] == ["pipeline/prometheus.log", "pipeline/prometheus-previous.log"]
    assert [error["what"] for error in collector.index["errors"]] == [
        "collector logs", "collector-previous logs",
    ]


STAMP = b"2026-01-02T03:04:05.000000006Z "
EXPORT_FAILED = STAMP + b"2026-01-02T03:04:05.000Z\terror\tExporting failed. Dropping data.\n"
BATCH = [
    STAMP + b"2026-01-02T03:04:04.000Z\tinfo\tResourceMetrics #0\n",
    STAMP + b"Timestamp: 2026-01-02 03:04:04 +0000 UTC\n",
    STAMP + b"     -> cluster_id: Str(kind-local)\n",
    STAMP + b"Bucket (0, 1], Count: 2\n",
    STAMP + b'\t{"resource": {}, "otelcol.component.id": "debug"}\n',
]
COLLECTOR_ENTRY = telemetry.PIPELINE_WORKLOADS["collector"]


def test_collector_log_keeps_its_entries_and_not_the_batches_it_prints(tmp_path, monkeypatch):
    # One printed batch outruns the line bound many times over, and the
    # failed export before it is the line that matters.
    printed = BATCH[:1] + BATCH[1:4] * telemetry.PIPELINE_LOG_TAIL_LINES + BATCH[4:]
    log = EXPORT_FAILED + b"".join(printed)
    monkeypatch.setattr(
        telemetry.subprocess, "run", lambda command, *, stdout, **_: answered(command, stdout, log)
    )
    collector = collector_in(tmp_path)
    collector.pipeline_logs()

    assert (tmp_path / "pipeline/collector.log").read_bytes() == EXPORT_FAILED + BATCH[0]
    # Prometheus prints only entries, in a form of its own: kept as they are, newest last.
    kept = (tmp_path / "pipeline/prometheus.log").read_bytes().splitlines(keepends=True)
    assert len(kept) == telemetry.PIPELINE_LOG_TAIL_LINES
    assert kept[-1] == BATCH[4]
    assert collector.index["errors"] == []


def test_log_in_an_unknown_form_keeps_its_raw_tail():
    log = BATCH[1:4]
    assert telemetry.newest_entries(log, COLLECTOR_ENTRY) == (b"".join(log), False)
    json_entry = STAMP + b'{"level":"warn","msg":"Exporting failed"}\n'
    assert telemetry.newest_entries([*log, json_entry], COLLECTOR_ENTRY) == (json_entry, False)


def test_byte_bound_drops_the_oldest_entries_whole_and_says_so(tmp_path, monkeypatch):
    long = STAMP + b"2026-01-02T03:04:04.000Z\tinfo\t" + b"x" * (telemetry.MAX_FILE_BYTES // 3) + b"\n"
    kept, cut = telemetry.newest_entries([long, long, long, EXPORT_FAILED], COLLECTOR_ENTRY)
    assert (kept, cut) == (long + long + EXPORT_FAILED, True)

    monkeypatch.setattr(
        telemetry.subprocess, "run",
        lambda command, *, stdout, **_: answered(command, stdout, long * 3 + EXPORT_FAILED),
    )
    collector = collector_in(tmp_path)
    collector.pipeline_logs()
    assert (tmp_path / "pipeline/collector.log").read_bytes().endswith(EXPORT_FAILED)
    assert {error["what"] for error in collector.index["errors"]} == {
        "collector logs", "collector-previous logs", "prometheus logs", "prometheus-previous logs",
    }
    assert all("older entries dropped" in error["detail"] for error in collector.index["errors"])


def test_pipeline_metrics_keep_every_series_unsummed(tmp_path, monkeypatch):
    refused = {
        "metric": {"__name__": "prometheus_http_requests_total", "code": "400",
                   "handler": "/api/v1/otlp/v1/metrics"},
        "values": [[1_015, "1"]],
    }

    def prometheus(backend, path, params):
        assert (backend, path) == ("prometheus", "/api/v1/query_range")
        if "handler" in params["query"]:
            return {"status": "success", "data": {"resultType": "matrix", "result": [refused]}}
        if "otelcol" in params["query"]:
            return None  # this read failed; the others are still kept
        return {"status": "success", "data": {"resultType": "matrix", "result": []}}

    collector = collector_in(tmp_path)
    monkeypatch.setattr(collector, "get_json", prometheus)
    collector.pipeline_metrics()

    snapshot = json.loads((tmp_path / "pipeline/series.json").read_text())
    assert snapshot["series"] == {"prometheus-samples": [], "prometheus-otlp-requests": [refused]}


def test_pipeline_metrics_write_nothing_when_prometheus_does_not_answer(tmp_path, monkeypatch):
    collector = collector_in(tmp_path)
    monkeypatch.setattr(collector, "get_json", lambda *_: None)
    collector.pipeline_metrics()
    assert collector.index["files"] == []


def loki_body(*entries):
    values = [[str(index), json.dumps(entry)] for index, entry in enumerate(entries)]
    return json.dumps({"data": {"result": [{"stream": {}, "values": values}]}}).encode()


def test_failed_peers_name_a_fork_child_the_scenario_never_saw():
    # The fork's create lost its row, so the API answered with an error and
    # no child id; only the source's lines name the child.
    child = "00000000-0000-7000-8000-00000000d001"
    body = loki_body(
        {"level": "INFO", "message": "space sandbox event", "sandbox_id": BUILD_VM},
        {"level": "WARN", "message": "sandbox create lost the lifecycle CAS", "sandbox_id": child},
        {"level": "INFO", "event_type": "create_failed", "sandbox_id": child},
        {"level": "WARN", "event_type": "fork_failed", "sandbox_id": WORKER},
    )
    assert telemetry.failed_peers(body, [WORKER]) == [child]


def test_failed_peers_read_failed_events_and_skip_unparsable_lines():
    child = "00000000-0000-7000-8000-00000000d002"
    body = json.dumps({"data": {"result": [{"values": [
        ["0", "not json"],
        ["1", json.dumps({"level": "INFO", "event_type": "create_failed", "sandbox_id": f"sbx_{child}"})],
    ]}]}}).encode()
    assert telemetry.failed_peers(body, []) == [child]
    assert telemetry.failed_peers(b"garbage", []) == []
