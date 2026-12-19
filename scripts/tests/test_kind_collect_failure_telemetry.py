"""Which sandboxes the Kind failure-telemetry collector exports for a failed scenario.

Never reaches a backend: these cases only read the typed smoke log.
"""

import importlib.util
import json
import pathlib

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
