"""Discover and run SPACE smoke scenarios."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shlex
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from space_smoke.adapters import run_api_key_name
from space_smoke.registry import SUBSTRATES, TIERS, Scenario
from space_smoke.runtime import SmokeConfigurationError, _sigterm_raises, execute_scenario
from space_smoke.scenarios import REGISTRY
from space_smoke.services import (
    SUITE_BOOTSTRAPPED_ENV,
    SUITE_ECW_API_KEY_ENV,
    MissingToolError,
    SmokeServices,
    repair_orphaned_kind_faults,
)
from space_smoke.sharding import (
    JOINT_SURFACES,
    joint_inventories,
    named_withheld,
    select_shard,
    shard_positions,
)
from space_smoke.suite import (
    KNOWN_FAILURES_ENV,
    RESULT_PREFIX,
    KnownFailure,
    ScenarioProcessResult,
    is_known_failure,
    load_known_failures,
    run_scenarios,
    suite_exit_code,
)


def _describe(scenario_id: str) -> int:
    scenario = REGISTRY.get(scenario_id)
    payload = {
        "id": scenario.id,
        "category": scenario.category,
        "title": scenario.title,
        "invariant": scenario.invariant,
        "fixture": scenario.fixture_name,
        "api_surfaces": sorted(scenario.api_surfaces),
        "quarantined": scenario.quarantined,
        "tier": scenario.tier,
        "manual_reason": scenario.manual_reason,
        "telemetry_mode": scenario.telemetry_mode,
        "storage_credentials": scenario.storage_credentials,
        "test_hooks": scenario.test_hooks,
        "drain_v1": scenario.drain_v1,
        "browser": scenario.browser,
        "selected_api_surface": os.environ.get("SPACE_SMOKE_API_SURFACE", "ecw"),
        "sandbox": {
            "count": scenario.sandbox_count,
            "template": scenario.sandbox.template,
            "timeout_seconds": scenario.sandbox.timeout,
            "lifecycle": (
                {
                    "on_timeout": scenario.sandbox.lifecycle.on_timeout,
                    "auto_resume": scenario.sandbox.lifecycle.auto_resume,
                }
                if scenario.sandbox.lifecycle is not None
                else None
            ),
            "network": (
                {
                    "allow_public_traffic": (
                        scenario.sandbox.network.allow_public_traffic
                    ),
                    "allow_out": list(scenario.sandbox.network.allow_out),
                    "deny_out": list(scenario.sandbox.network.deny_out),
                }
                if scenario.sandbox.network is not None
                else None
            ),
        },
        "timeout_minutes": scenario.timeout_minutes,
        "rerun_environment": list(scenario.rerun_environment),
        "templates": (
            sorted(scenario.templates) if scenario.templates is not None else None
        ),
    }
    print(json.dumps(payload, indent=2))
    return 0


def _run(scenario_id: str) -> int:
    scenario = REGISTRY.get(scenario_id)
    template = os.environ.get("E2B_TEMPLATE") or None
    # Naming a scenario bypasses its tier, never its template prerequisites.
    if not scenario.applies_to(template):
        supported = ", ".join(sorted(scenario.templates or ()))
        print(
            f"ERROR: {scenario_id} applies to template(s) {supported}; "
            f"the selected template is {template}",
            file=sys.stderr,
        )
        return 2
    try:
        services = SmokeServices.from_environment(scenario)
    except MissingToolError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    except SmokeConfigurationError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    # Named on its own, a v1 drain scenario is skipped on a drain v2 bench as
    # a suite run skips it, not run into the API's refusal: nothing runs, and
    # the run ends incomplete (2) with the reason, never as a pass.
    if _drain_v1_skipped(scenario, services):
        print(f"SKIPPED {scenario_id}: {DRAIN_V1_SKIP_REASON}", flush=True)
        print(
            RESULT_PREFIX
            + json.dumps(
                {
                    "scenario_id": scenario_id,
                    "verdict": "skipped",
                    "summary": f"skipped: {DRAIN_V1_SKIP_REASON}",
                    "evidence": {},
                    "cleanup_failures": [],
                },
                sort_keys=True,
            ),
            flush=True,
        )
        return 2
    # Outside the scenario's budget: the repair may wait out two rollouts.
    try:
        if repair_orphaned_kind_faults(os.environ):
            print(
                "REPAIRED: a limiter fault, warm-pool readiness state, environment placement gate "
                "or rollout pace an earlier run left recorded",
                flush=True,
            )
    except Exception as error:  # noqa: BLE001 - a fault left up makes any verdict untrustworthy
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 2
    result = execute_scenario(
        title=scenario.title,
        body=lambda context: scenario.run(context, services),
        timeout_seconds=scenario.timeout_minutes * 60,
        cleanup_timeout_seconds=scenario.cleanup_timeout_seconds,
    )
    print(f"{result.verdict.value.upper()}: {result.summary}", flush=True)
    for diagnostic in result.diagnostics:
        print("TRACEBACK:", file=sys.stderr, flush=True)
        print(diagnostic, file=sys.stderr, end="", flush=True)
    if result.exit_code != 0:
        print(f"RERUN: {_rerun_command(scenario)}", flush=True)
    print(
        RESULT_PREFIX
        + json.dumps(
            {
                "scenario_id": scenario_id,
                "verdict": result.verdict.value,
                "summary": result.summary,
                "evidence": result.evidence,
                "cleanup_failures": result.cleanup_failures,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    return result.exit_code


def _rerun_command(scenario: Scenario[Any]) -> str:
    assignments = []
    names = dict.fromkeys(
        (
            "SPACE_SMOKE_BACKEND",
            "SPACE_SMOKE_API_SURFACE",
            "SPACE_SMOKE_SCENARIO_PACKAGES",
            "E2B_TEMPLATE",
            *scenario.rerun_environment,
        )
    )
    for name in names:
        value = os.environ.get(name)
        if value:
            assignments.append(f"{name}={shlex.quote(value)}")
    command = [
        "uv",
        "run",
        "--frozen",
        "--python",
        "3.11",
        "-m",
        "space_smoke",
        "run",
        scenario.id,
    ]
    return " ".join((*assignments, *(shlex.quote(part) for part in command)))


def _print_started(scenario_id: str) -> None:
    print(f"\n=== RUN {scenario_id} ===", flush=True)


def _print_line(line: str) -> None:
    print(line, end="", flush=True)


def _print_finished(result: ScenarioProcessResult) -> None:
    print(
        f"=== END {result.scenario_id} (exit {result.exit_code}) ===",
        flush=True,
    )


def _verdict_and_summary(result: ScenarioProcessResult) -> tuple[str, str]:
    report = result.report or {}
    verdict = report.get("verdict")
    if not isinstance(verdict, str):
        verdict = "fail" if result.exit_code == 1 else "infra_error"
    summary = report.get("summary")
    if not isinstance(summary, str):
        summary = f"scenario process exited {result.exit_code} without a result"
    return verdict, summary


def _cleanup_failures(result: ScenarioProcessResult) -> list[str]:
    failures = (result.report or {}).get("cleanup_failures")
    return [str(failure) for failure in failures] if isinstance(failures, list) else []


def _one_line(text: str) -> str:
    """A multi-line message (a failed command's captured stderr, say) on one line."""
    return " | ".join(line.strip() for line in text.splitlines() if line.strip())


def _failure_detail(result: ScenarioProcessResult) -> str:
    verdict, summary = _verdict_and_summary(result)
    detail = f"{result.scenario_id} [{verdict}]: {_one_line(summary)}"
    evidence = (result.report or {}).get("evidence")
    if isinstance(evidence, dict) and evidence.get("sandbox_id"):
        detail += f" (sandbox_id={evidence['sandbox_id']})"
    cleanup_failures = _cleanup_failures(result)
    if cleanup_failures:
        detail += f"; cleanup failures: {'; '.join(map(_one_line, cleanup_failures))}"
    return detail


# How much of a scenario's own output to repeat when it exited without a result.
OUTPUT_TAIL_LINES = 5


def _print_not_passed(
    results: tuple[ScenarioProcessResult, ...],
    scenarios: tuple[Scenario[Any], ...],
    *,
    api_surface: str,
    known_failures: dict[str, KnownFailure],
    known_failures_path: str | None,
) -> None:
    """Repeat every scenario that did not pass where the log ends.

    Each verdict is printed inside its scenario's own block, and a full
    inventory run is thousands of lines long, so otherwise the log ends on a
    count and the reader searches upward for which scenario failed and why.
    Under GitHub Actions each one is also an annotation, which the run page
    shows without opening the log.
    """
    not_passed = tuple(result for result in results if result.exit_code != 0)
    if not not_passed:
        return
    reruns = {scenario.id: _rerun_command(scenario) for scenario in scenarios}
    print(f"\nNOT PASSED on the {api_surface} API surface ({len(not_passed)}):")
    for result in not_passed:
        verdict, summary = _verdict_and_summary(result)
        print(f"  {verdict.upper()} {result.scenario_id}: {summary}")
        evidence = (result.report or {}).get("evidence")
        if result.last_phase is not None:
            print(f"    last phase: {result.last_phase}")
        if isinstance(evidence, dict) and evidence.get("sandbox_id"):
            print(f"    sandbox_id: {evidence['sandbox_id']}")
        for failure in _cleanup_failures(result):
            first, *rest = failure.splitlines() or [""]
            print(f"    cleanup failure: {first}")
            for line in rest:
                print(f"      {line}")
        if result.report is None:
            for line in result.stdout.splitlines()[-OUTPUT_TAIL_LINES:]:
                print(f"    | {line}")
        listed = known_failures.get(result.scenario_id)
        excused = is_known_failure(result, known_failures)
        if listed is not None:
            if excused:
                print(f"    known failure: {listed.reason}")
            else:
                print(
                    f"    listed in {known_failures_path} for phase \"{listed.phase}\"; "
                    "not excused"
                )
        rerun = reruns.get(result.scenario_id)
        if rerun is not None:
            print(f"    rerun: {rerun}")
        if os.environ.get("GITHUB_ACTIONS") == "true":
            if excused:
                level = "notice"
            else:
                level = "warning" if result.exit_code == 42 else "error"
            title = f"typed smoke ({api_surface}): {result.scenario_id}"
            message = _failure_detail(result)
            if rerun is not None:
                message += f"\nrerun: {rerun}"
            print(
                f"::{level} title={_workflow_command_value(title, for_property=True)}"
                f"::{_workflow_command_value(message)}"
            )
    sys.stdout.flush()


def _print_known_failures(
    results: tuple[ScenarioProcessResult, ...],
    known_failures: dict[str, KnownFailure],
    *,
    path: str,
    api_surface: str,
) -> None:
    """Account for the run's known-failures list where the log ends.

    A listed result that `is_known_failure` excuses is reported and excused;
    any other result that did not pass counts as it would unlisted and is
    reported under NOT PASSED. One that passed is an unexpected pass:
    it still passes the run, but is raised so the list shrinks once its defect
    is fixed. A listed scenario this pass did not run is not mentioned; the
    other API surface's pass may run it.
    """

    ran = tuple(result for result in results if result.scenario_id in known_failures)
    excused = tuple(result for result in ran if is_known_failure(result, known_failures))
    passed = tuple(result for result in ran if result.exit_code == 0)
    # A scenario the pass ran more than once names which run each line
    # excuses, so a reader of the log (kind_parallel_report.py) excuses that
    # attempt alone.
    runs = Counter(result.scenario_id for result in results)
    attempt: dict[int, int] = {}
    seen: Counter[str] = Counter()
    for result in results:
        seen[result.scenario_id] += 1
        attempt[id(result)] = seen[result.scenario_id]
    print(
        f"KNOWN FAILURES ({path}): {len(excused)} failed as listed, "
        f"{len(ran) - len(excused) - len(passed)} failed otherwise, "
        f"{len(passed)} passed unexpectedly"
    )
    for result in excused:
        reason = known_failures[result.scenario_id].reason
        which = f" (run {attempt[id(result)]})" if runs[result.scenario_id] > 1 else ""
        print(f"  KNOWN FAILURE {result.scenario_id}{which}: {reason}")
    for result in passed:
        reason = known_failures[result.scenario_id].reason
        print(
            f"  UNEXPECTED PASS {result.scenario_id}: listed as \"{reason}\"; "
            "remove it from the list if it keeps passing"
        )
        if os.environ.get("GITHUB_ACTIONS") == "true":
            title = f"typed smoke ({api_surface}): {result.scenario_id}"
            message = f"unexpected pass of a known failure listed in {path}: {reason}"
            print(
                f"::warning title={_workflow_command_value(title, for_property=True)}"
                f"::{_workflow_command_value(message)}"
            )
    sys.stdout.flush()


def _workflow_command_value(text: str, *, for_property: bool = False) -> str:
    """Escape text for a GitHub Actions workflow command (`::error title=…::…`)."""
    escaped = text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    if for_property:
        escaped = escaped.replace(":", "%3A").replace(",", "%2C")
    return escaped


def _write_failure_details(results: tuple[ScenarioProcessResult, ...]) -> None:
    path = os.environ.get("SPACE_SMOKE_FAILURE_DETAILS_PATH")
    failures = tuple(result for result in results if result.exit_code != 0)
    if not path or not failures:
        return
    try:
        Path(path).write_text(
            "\n".join(_failure_detail(result) for result in failures) + "\n",
            encoding="utf-8",
        )
    except OSError as error:
        print(f"WARN: could not write smoke failure details: {error}", file=sys.stderr)


def _run_all(
    *,
    category: str | None = None,
    shard: tuple[int, int] | None = None,
    tiers: tuple[str, ...] | None = None,
) -> int:
    template = os.environ.get("E2B_TEMPLATE") or None
    backend = os.environ.get("SPACE_SMOKE_BACKEND", "kind")
    known_failures_path = os.environ.get(KNOWN_FAILURES_ENV) or None
    known_failures: dict[str, KnownFailure] = {}
    if known_failures_path is not None:
        try:
            known_failures = load_known_failures(
                Path(known_failures_path), {scenario.id for scenario in REGISTRY}
            )
        except OSError as error:
            print(
                f"ERROR: cannot read the known-failures list {known_failures_path}: "
                f"{error.strerror or error}",
                file=sys.stderr,
            )
            return 2
        except ValueError as error:
            print(f"ERROR: {error}", file=sys.stderr)
            return 2
    selected_tiers = tiers if tiers is not None else tuple(
        part.strip() for part in os.environ.get("SPACE_SMOKE_TIERS", "routine").split(",")
    )
    included = tuple(
        part.strip()
        for part in os.environ.get("SPACE_SMOKE_INCLUDE_SCENARIOS", "").split(",")
        if part.strip()
    )
    named = _run_scenarios()
    try:
        if "manual" in selected_tiers and not named:
            raise ValueError("manual scenarios run only by name, not through --all or --category")
        eligible = REGISTRY.select(
            category=category, template=template, tiers=selected_tiers,
            include_scenarios=included,
        )
        if named:
            eligible = _named_selection(named, category=category, template=template)
    except (ValueError, KeyError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    print(f"NAMED SCENARIOS: {', '.join(named)}" if named else f"TIERS: {', '.join(selected_tiers)}")
    if included and not named:
        print(f"ADDITIONAL MAIN SCENARIOS: {', '.join(included)}")
    # Withheld cases are visible holes in coverage, never passes. A named run
    # withholds nothing it names (below), and lists nothing else.
    for held in () if named else REGISTRY.select(
        category=category, template=template, include_quarantined=True, tiers=TIERS,
    ):
        if held.quarantined is not None:
            print(f"QUARANTINED {held.id}: {held.quarantined}")
        elif held.tier == "manual":
            print(f"MANUAL {held.id}: {held.manual_reason}")
        elif held.tier not in selected_tiers and held.id not in included:
            print(f"SKIPPED {held.id}: tier {held.tier} is not selected")
    api_surface = os.environ.get("SPACE_SMOKE_API_SURFACE", "ecw")
    if category is None:
        eligible = tuple(
            scenario for scenario in eligible if api_surface in scenario.api_surfaces
        )
    unsupported = tuple(
        scenario for scenario in eligible if api_surface not in scenario.api_surfaces
    )
    if unsupported:
        print(
            f"ERROR: the {api_surface!r} API surface does not support: "
            + ", ".join(scenario.id for scenario in unsupported),
            file=sys.stderr,
        )
        return 2
    scenarios = tuple(scenario for scenario in eligible if backend in scenario.backends)
    # Backend-inapplicable scenarios are a visible skip on an implicit
    # selection — a skip is not a pass, and hiding it would read as coverage.
    for skipped in eligible:
        if skipped not in scenarios:
            backends = ", ".join(sorted(skipped.backends))
            print(f"SKIPPED {skipped.id}: runs only on backend(s) {backends}")
    browser_selection = os.environ.get(BROWSER_SCENARIOS_ENV) or "run"
    if browser_selection not in BROWSER_SELECTIONS:
        print(
            f"ERROR: {BROWSER_SCENARIOS_ENV} must be one of "
            f"{', '.join(BROWSER_SELECTIONS)}, not {browser_selection!r}",
            file=sys.stderr,
        )
        return 2
    # Withheld before the shard partition, from every surface's inventory
    # alike: a run that withholds them partitions only what it can run, as
    # if they did not exist.
    if browser_selection == "withhold":
        for withheld in scenarios:
            if withheld.browser is not None:
                print(f"SKIPPED {withheld.id}: withheld from this run ({BROWSER_SCENARIOS_ENV}=withhold)")
        scenarios = tuple(scenario for scenario in scenarios if scenario.browser is None)
    # A misspelt substrate is refused before the bootstrap; on Kind the bench's
    # own substrate is read once it has run (_apply_substrate).
    substrate_requests = _substrate_requests(backend)
    for variable, substrate in substrate_requests.items():
        if substrate not in SUBSTRATES:
            print(
                f"ERROR: {variable} must be one of "
                f"{', '.join(sorted(SUBSTRATES))}, not {substrate!r}",
                file=sys.stderr,
            )
            return 2
    requested_substrates = set(substrate_requests.values())
    requested_substrate = (
        next(iter(requested_substrates)) if len(requested_substrates) == 1 else None
    )
    # A named run runs every occurrence it names: one withheld here, by its
    # template, backend, browser, or requested substrate, fails the pass before
    # anything runs.
    withheld = named_withheld(
        REGISTRY,
        named,
        template=template,
        backend=backend,
        browser_selection=browser_selection,
        substrate=requested_substrate,
    )
    if withheld:
        print(
            f"ERROR: {RUN_SCENARIOS_ENV} names scenarios this run cannot run: "
            + "; ".join(f"{scenario_id} ({reason})" for scenario_id, reason in withheld),
            file=sys.stderr,
        )
        return 2
    if shard is not None:
        index, count = shard
        # When the caller specifies a substrate ahead of sharding (e.g.
        # SPACE_SMOKE_SUBSTRATE=direct), filter before LPT bin-packing so
        # Kubernetes-only scenarios do not skew Direct shard loads. Keep the
        # unfiltered list if filtering would empty it so `_apply_substrate`
        # still runs and reports any bench substrate mismatch.
        if requested_substrate is not None:
            substrate_matching = tuple(
                scenario for scenario in scenarios if requested_substrate in scenario.substrates
            )
            if substrate_matching:
                scenarios = substrate_matching
        # Partition the eligible inventory, not execution: scenarios mutate
        # cluster-wide state and must remain serial within an isolated shard.
        # An `--all` pass balances its surface together with the others a
        # sharded run covers, from the same registry and filters, so every
        # pass of the run computes one partition.
        inventories = None
        if category is None and api_surface in JOINT_SURFACES:
            inventories = joint_inventories(
                REGISTRY,
                template=template,
                tiers=selected_tiers,
                include_scenarios=included,
                backend=backend,
                browser_selection=browser_selection,
                run_scenarios=named,
                substrate=requested_substrate,
            )
        inventory = scenarios
        scenarios = select_shard(
            scenarios,
            index=index,
            count=count,
            api_surface=api_surface,
            inventories=inventories,
        )
        if named:
            # A named run's share keeps each occurrence apart, in the order the
            # run named them, so a caller can put last one that disturbs the
            # bench, and `A, B, A` runs in that order. That holds within this
            # pass's surface: smoke-kind-typed.sh `all` runs the ECW pass,
            # then the native one.
            scenarios = tuple(
                inventory[position]
                for position in shard_positions(
                    inventory, index=index, count=count, api_surface=api_surface,
                    inventories=inventories,
                )
            )
        print(f"SHARD {index}/{count}: {len(scenarios)} scenarios ({api_surface})")
        # Fewer named runs than shards leave some shards nothing, which is
        # their whole share.
        if not scenarios and named:
            return 0
        # The joint partition need not give a shard work on every surface: a
        # long scenario can fill one shard's load by itself. That pass has
        # nothing to run while the shard's other pass covers its share. A
        # whole joint shard with nothing, or a surface with no eligible
        # scenarios, still fails below.
        if not scenarios and inventory and inventories is not None:
            others = tuple(
                surface
                for surface in JOINT_SURFACES
                if surface != api_surface
                and select_shard(
                    inventories[surface],
                    index=index,
                    count=count,
                    api_surface=surface,
                    inventories=inventories,
                )
            )
            if others:
                print(
                    f"SHARD {index}/{count}: no {api_surface} scenarios; this shard's "
                    f"share of the joint partition is on the {', '.join(others)} surface"
                )
                return 0
    selection = f"category {category!r}" if category is not None else "this run"
    if not scenarios:
        print(
            f"ERROR: no smoke scenarios apply to {selection} on the "
            f"{backend!r} backend.",
            file=sys.stderr,
        )
        return 2

    try:
        required_tools = tuple(
            dict.fromkeys(
                tool for scenario in scenarios for tool in scenario.required_tools
            )
        )
        # The suite's own bootstrap always runs every check, whatever the
        # caller's environment says; its scenarios rely on that. The only
        # exception is SPACE_SMOKE_FIXTURE_VERIFIED=1 with SKIP_BOOTSTRAP=1,
        # set by the Bazel rules_systemtest Kind wrapper immediately after
        # up.sh verified a freshly provisioned cluster and its image provenance.
        suite_environment = dict(os.environ)
        suite_environment.pop(SUITE_BOOTSTRAPPED_ENV, None)
        suite_environment.pop(SUITE_ECW_API_KEY_ENV, None)
        fixture_verified = (
            suite_environment.get("SPACE_SMOKE_BACKEND", "kind") == "kind"
            and suite_environment.get("SKIP_BOOTSTRAP") == "1"
            and suite_environment.get("SPACE_SMOKE_FIXTURE_VERIFIED") == "1"
        )
        services = SmokeServices.from_environment(
            scenarios[0], suite_environment, required_tools=required_tools
        )
        provenance_checked = True if fixture_verified else services.bootstrap()
    except MissingToolError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    except SmokeConfigurationError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    except Exception as error:  # noqa: BLE001 - suite bootstrap boundary
        print(f"ERROR: {type(error).__name__}: {error}", file=sys.stderr)
        return 2

    share = scenarios
    scenarios, substrate_error = _apply_substrate(scenarios, services, backend)
    if substrate_error is not None:
        print(f"ERROR: {substrate_error}", file=sys.stderr)
        return 2
    if not scenarios:
        return _mode_emptied(selection, "substrate", shard)
    scenarios, telemetry_error = _apply_telemetry_mode(scenarios, services)
    if not scenarios:
        return _mode_emptied(selection, "telemetry mode", shard, telemetry_error)
    scenarios, storage_error = _apply_storage_credentials(scenarios, services)
    telemetry_error = telemetry_error or storage_error
    if not scenarios:
        return _mode_emptied(selection, "storage credentials mode", shard, telemetry_error)
    scenarios, rust_build_error = _apply_rust_build(scenarios, services)
    telemetry_error = telemetry_error or rust_build_error
    if not scenarios:
        return _mode_emptied(selection, "Rust build", shard, telemetry_error)
    scenarios = _apply_drain_v1(scenarios, services)
    if not scenarios:
        return _mode_emptied(selection, "drain v2 state", shard, telemetry_error)
    scenarios, browser_error = _apply_browser(scenarios, browser_selection, services)
    telemetry_error = telemetry_error or browser_error
    if not scenarios:
        return _mode_emptied(selection, "browser state", shard, telemetry_error)

    # A named occurrence a bench mode skipped did not run: the pass runs the
    # rest and ends incomplete.
    not_run = Counter(scenario.id for scenario in share) - Counter(scenario.id for scenario in scenarios)
    if named and not_run:
        telemetry_error = telemetry_error or (
            f"{RUN_SCENARIOS_ENV} names scenarios this bench's modes skipped: "
            + ", ".join(f"{scenario_id} x{count}" for scenario_id, count in sorted(not_run.items()))
        )

    environment = dict(os.environ)
    # Only this suite's own bootstrap may vouch for its scenarios.
    environment.pop(SUITE_BOOTSTRAPPED_ENV, None)
    if environment.get("SPACE_SMOKE_BACKEND", "kind") == "kind":
        environment["SKIP_BOOTSTRAP"] = "1"
        # The scenarios skip the checks this bootstrap ran only if it ran the
        # provenance check too; a busy Tilt skips it, and each scenario then
        # repeats it once Tilt is idle.
        if provenance_checked:
            environment[SUITE_BOOTSTRAPPED_ENV] = "1"
        elif services.kind is not None:
            print(
                "NOTE: the image provenance check did not run (Tilt was still updating); "
                "each scenario runs the full bootstrap"
            )
    environment.pop(SUITE_ECW_API_KEY_ENV, None)
    # One run-owned ECW credential for every scenario, minted once here and
    # revoked once they end, where each scenario would mint and revoke its own.
    # It is revoked only once no scenario process is running: one still
    # cleaning up after an interrupt deletes its sandboxes with it. It is found
    # by its run-unique name, so a mint whose reply was lost is revoked too.
    suite_key = (
        run_api_key_name("suite")
        if environment.get("SPACE_SMOKE_BACKEND", "kind") == "kind"
        and services.kind is not None
        and services.owns_api_key
        else None
    )
    processes: list[subprocess.Popen[str]] = []
    # From the mint on, SIGTERM unwinds into the `finally` too; a second
    # interrupt, which ends the wait for a running scenario, still unwinds.
    with _sigterm_raises():
        try:
            if suite_key is not None:
                try:
                    environment[SUITE_ECW_API_KEY_ENV] = services.kind.mint_api_key(suite_key)
                except Exception as error:  # noqa: BLE001 - suite setup boundary
                    # The `finally` revokes it: the create may have committed
                    # without its reply arriving.
                    print(f"ERROR: mint the suite's ECW credential: {type(error).__name__}: {error}", file=sys.stderr)
                    return 2
            label = f" {category}" if category is not None else ""
            print(f"Running {len(scenarios)}{label} smoke scenarios sequentially.")
            results = run_scenarios(
                scenarios,
                environment=environment,
                on_start=_print_started,
                line_sink=_print_line,
                on_result=_print_finished,
                processes=processes,
            )
        finally:
            if suite_key is not None:
                if any(process.poll() is None for process in processes):
                    # Its reader may have gone with the interrupt.
                    with contextlib.suppress(OSError):
                        print(
                            "NOTE: the suite's ECW credential was left for a scenario still running",
                            flush=True,
                        )
                    raise SystemExit(2)
                if not _revoke_suite_key(services, suite_key):
                    telemetry_error = telemetry_error or "the suite's ECW credential was not revoked"
    _write_failure_details(results)

    passed = sum(result.exit_code == 0 for result in results)
    warned = sum(result.exit_code == 42 for result in results)
    failed = sum(result.exit_code == 1 for result in results)
    incomplete = len(results) - passed - warned - failed
    print(
        f"SUITE: {passed} passed, {warned} warned, {failed} failed, "
        f"{incomplete} inconclusive or infrastructure errors"
    )
    _print_not_passed(
        results,
        scenarios,
        api_surface=api_surface,
        known_failures=known_failures,
        known_failures_path=known_failures_path,
    )
    if known_failures_path is not None:
        _print_known_failures(
            results, known_failures, path=known_failures_path, api_surface=api_surface
        )
    # Only a listed scenario's failure in its listed phase is left out; every
    # other result decides the run as it would unlisted.
    exit_code = suite_exit_code(
        tuple(result for result in results if not is_known_failure(result, known_failures))
    )
    if telemetry_error is not None:
        print(f"ERROR: {telemetry_error}", file=sys.stderr)
        if exit_code in (0, 42):
            exit_code = 2
    return exit_code


def _revoke_suite_key(services: SmokeServices, name: str) -> bool:
    """Revoke the suite's ECW credential by name; whether that succeeded, a failure printed."""

    assert services.kind is not None
    try:
        services.kind.revoke_api_key(name)
    except Exception as error:  # noqa: BLE001 - reported, then the suite's status decides
        print(
            f"ERROR: revoke the suite's ECW credential {name}: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return False
    return True


def _mode_emptied(
    selection: str, mode: str, shard: tuple[int, int] | None, error: str | None = None
) -> int:
    """Exit status for a selection that a bench-mode filter left with nothing to run.

    Unsharded (or as the only shard), that's an error: nothing in the
    selection applies to this bench.
    A shard is one slice of the inventory, and the balancer can give a long
    mode-specific scenario a shard of its own, so on a bench in another mode
    that slice is empty while the other shards still cover everything that
    applies. Each skipped scenario has already been printed as SKIPPED. An
    earlier mode filter's error (the bench not running a mode the runner asked
    for) still fails the run.
    """

    if error is not None:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    # A named run's share holds only what it named, so a shard left empty
    # skipped named occurrences: they did not run.
    if _run_scenarios():
        print(
            f"ERROR: this bench's {mode} skipped every scenario {RUN_SCENARIOS_ENV} gave {selection}",
            file=sys.stderr,
        )
        return 2
    if shard is None or shard[1] == 1:
        print(
            f"ERROR: no smoke scenarios apply to {selection} on a bench in this {mode}.",
            file=sys.stderr,
        )
        return 2
    index, count = shard
    print(f"SHARD {index}/{count}: nothing in it applies to this bench's modes; nothing to run")
    return 0


def _apply_telemetry_mode(
    scenarios: tuple[Scenario, ...], services: SmokeServices
) -> tuple[tuple[Scenario, ...], str | None]:
    """Skip the scenarios that read another telemetry mode's backends.

    Returns the scenarios to run and, when the bench does not run the mode
    SPACE_KIND_TELEMETRY_MODE asked for, the error that must fail the suite.
    """

    declared = tuple(scenario for scenario in scenarios if scenario.telemetry_mode is not None)
    if not declared:
        return scenarios, None
    # Read from the bench, not this runner's environment, so a SKIP_BOOTSTRAP
    # run is classified by what the bench actually runs. Only a known mode
    # skips: a bench the probe cannot classify keeps these scenarios, whose own
    # reads then report it, and the rest of the selection runs regardless.
    try:
        bench_mode = services.telemetry_mode()
    except Exception as error:  # noqa: BLE001 - the scenarios report their own reads
        names = ", ".join(scenario.id for scenario in declared)
        print(
            f"WARN: could not read the bench's telemetry mode, so {names} will run: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return scenarios, None
    # A runner that names a mode, as CI does, relies on these scenarios to prove
    # it; a bench in another mode is an error, never a skip.
    requested = os.environ.get("SPACE_KIND_TELEMETRY_MODE") or None
    if requested is not None and requested != bench_mode:
        return scenarios, (
            f"SPACE_KIND_TELEMETRY_MODE={requested}, but the bench runs telemetry mode {bench_mode}"
        )
    runnable = tuple(
        scenario for scenario in scenarios if scenario.telemetry_mode in (None, bench_mode)
    )
    skipped_scenarios = tuple(scenario for scenario in declared if scenario not in runnable)
    for skipped in skipped_scenarios:
        print(
            f"SKIPPED {skipped.id}: needs telemetry mode {skipped.telemetry_mode}; "
            f"the bench runs {bench_mode}"
        )
    if skipped_scenarios and os.environ.get("SPACE_SMOKE_STRICT_TELEMETRY") == "1":
        names = ", ".join(scenario.id for scenario in skipped_scenarios)
        return runnable, (
            f"SPACE_SMOKE_STRICT_TELEMETRY=1: shard includes telemetry_mode scenario(s) "
            f"({names}) that cannot run on a telemetry_mode={bench_mode} bench; "
            f"update _KIND_SMOKE_OTEL_SHARDS in bazel/systemtest/BUILD.bazel and "
            f".github/workflows/bazel-kind-matrix-ci.yml"
        )
    return runnable, None


def _apply_storage_credentials(
    scenarios: tuple[Scenario, ...], services: SmokeServices
) -> tuple[tuple[Scenario, ...], str | None]:
    """Skip the scenarios that exercise the other storage credentials mode.

    As for the telemetry mode: the bench's mode is read from the cluster, a
    bench the probe cannot classify keeps the scenarios, and a runner that
    names a mode the bench does not run fails the suite.
    """

    declared = tuple(scenario for scenario in scenarios if scenario.storage_credentials is not None)
    if not declared:
        return scenarios, None
    try:
        bench_mode = services.storage_credentials()
    except Exception as error:  # noqa: BLE001 - the scenarios report their own reads
        names = ", ".join(scenario.id for scenario in declared)
        print(
            f"WARN: could not read the bench's storage credentials mode, so {names} will run: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return scenarios, None
    requested = os.environ.get("SPACE_KIND_STORAGE_CREDENTIALS") or None
    if requested is not None and requested != bench_mode:
        return scenarios, (
            f"SPACE_KIND_STORAGE_CREDENTIALS={requested}, but the bench runs storage credentials mode {bench_mode}"
        )
    runnable = tuple(
        scenario for scenario in scenarios if scenario.storage_credentials in (None, bench_mode)
    )
    for skipped in declared:
        if skipped not in runnable:
            print(
                f"SKIPPED {skipped.id}: needs storage credentials mode {skipped.storage_credentials}; "
                f"the bench runs {bench_mode}"
            )
    return runnable, None


def _apply_rust_build(
    scenarios: tuple[Scenario, ...], services: SmokeServices
) -> tuple[tuple[Scenario, ...], str | None]:
    """Skip the scenarios that need test hooks on a bench of release binaries.

    As for the other modes, the bench's build is read from the cluster. A
    runner that names a build (SPACE_KIND_RUST_BUILD) fails the suite when the
    bench runs the other one, or when its build cannot be read: the release
    lane's result means nothing on test-hook binaries.
    """

    declared = tuple(scenario for scenario in scenarios if scenario.test_hooks is not None)
    requested = os.environ.get("SPACE_KIND_RUST_BUILD") or None
    if not declared and requested is None:
        return scenarios, None
    try:
        bench_build = services.rust_build()
    except Exception as error:  # noqa: BLE001 - the scenarios report their own reads
        if requested is not None:
            return scenarios, (
                f"SPACE_KIND_RUST_BUILD={requested}, but the bench's Rust build could not be read: "
                f"{type(error).__name__}: {error}"
            )
        names = ", ".join(scenario.id for scenario in declared)
        print(
            f"WARN: could not read the bench's Rust build, so {names} will run: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return scenarios, None
    if requested is not None and requested != bench_build:
        return scenarios, (
            f"SPACE_KIND_RUST_BUILD={requested}, but the bench runs the {bench_build} Rust build"
        )
    if bench_build != "release":
        return scenarios, None
    for skipped in declared:
        print(
            f"SKIPPED {skipped.id}: needs test hooks ({skipped.test_hooks}); "
            "the bench runs release binaries"
        )
    return tuple(scenario for scenario in scenarios if scenario.test_hooks is None), None


def _apply_drain_v1(
    scenarios: tuple[Scenario, ...], services: SmokeServices
) -> tuple[Scenario, ...]:
    """Skip the scenarios that drive v1 drains on a bench running drain v2.

    With SPACE_DRAIN_V2_ENABLED on, the admin API refuses every v1 `:drain`
    (v1 and v2 drains never run together), so a v1 drain scenario can only
    fail there. The switch is read from the bench's public API, which is
    what refuses; a bench the read cannot classify keeps the scenarios, whose
    own drains then report it.
    """

    declared = tuple(scenario for scenario in scenarios if scenario.drain_v1)
    if not declared:
        return scenarios
    try:
        drain_v2 = services.drain_v2_enabled()
    except Exception as error:  # noqa: BLE001 - the scenarios report their own reads
        names = ", ".join(scenario.id for scenario in declared)
        print(
            f"WARN: could not read whether the bench runs drain v2, so {names} will run: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return scenarios
    if not drain_v2:
        return scenarios
    for skipped in declared:
        print(f"SKIPPED {skipped.id}: {DRAIN_V1_SKIP_REASON}")
    return tuple(scenario for scenario in scenarios if not scenario.drain_v1)


# Why a v1 drain scenario does not run on a drain v2 bench, as a suite run
# and a run of the one scenario both say it.
DRAIN_V1_SKIP_REASON = (
    "drives v1 drains, which this bench's API refuses: the bench runs drain v2 "
    "(SPACE_DRAIN_V2_ENABLED=true on its public API); run it on a bench with drain v2 off"
)


def _drain_v1_skipped(scenario: Scenario[Any], services: SmokeServices) -> bool:
    """Whether a run of `scenario` alone skips it as a suite run would
    (`_apply_drain_v1`): it drives v1 drains and the Kind bench runs drain v2.
    A bench the read cannot classify runs it, and its drain reports why."""

    if not scenario.drain_v1 or os.environ.get("SPACE_SMOKE_BACKEND", "kind") != "kind":
        return False
    try:
        return services.drain_v2_enabled()
    except Exception as error:  # noqa: BLE001 - the scenario reports its own reads
        print(
            f"WARN: could not read whether the bench runs drain v2, so {scenario.id} will run: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )
        return False


BROWSER_SCENARIOS_ENV = "SPACE_SMOKE_BROWSER_SCENARIOS"
# The scenarios an `--all` pass runs instead of its tier selection, comma
# separated, as often as listed and, within each API surface's pass, in the
# order listed, manual ones included
# (scripts/tests/smoke-kind-parallel.sh --scenario and --repeat).
RUN_SCENARIOS_ENV = "SPACE_SMOKE_RUN_SCENARIOS"


def _run_scenarios() -> tuple[str, ...]:
    return tuple(
        part.strip() for part in os.environ.get(RUN_SCENARIOS_ENV, "").split(",") if part.strip()
    )


def _named_selection(
    named: tuple[str, ...], *, category: str | None, template: str | None
) -> tuple[Scenario[Any], ...]:
    """A named run's selection, in place of the tier selection: exactly
    these, in this order and as often as listed, manual ones included, but
    each only where its templates allow, as naming one scenario (`_run`)
    keeps them. An unknown ID is a `KeyError`."""

    if category is not None:
        raise ValueError(f"{RUN_SCENARIOS_ENV} selects for --all, not --category")
    return tuple(
        scenario for scenario in map(REGISTRY.get, named) if scenario.applies_to(template)
    )
BROWSER_SELECTIONS = ("run", "require", "withhold")


def _apply_browser(
    scenarios: tuple[Scenario, ...], selection: str, services: SmokeServices
) -> tuple[tuple[Scenario, ...], str | None]:
    """Hold back the scenarios that drive a browser this run cannot launch.

    SPACE_SMOKE_BROWSER_SCENARIOS=withhold has already left them out, before
    the shard partition, as Kind CI does unless Pull CI selected them
    (ci/kind-console-paths.txt). Otherwise each browser they declare is probed
    once. Unset or `run`, a scenario whose browser cannot launch, or whose
    Playwright is not installed, is skipped, visibly, with the reason: a skip
    is not a pass. `require`, as CI sets when it selected them, relies on
    them to run; a browser that cannot launch is then an error, never a
    skip, like a mode the bench does not run. Returns the scenarios to run
    and that error.
    """

    declared = tuple(scenario for scenario in scenarios if scenario.browser is not None)
    if not declared:
        return scenarios, None
    reasons = {
        browser: services.browser_unavailable(browser)
        for browser in sorted({str(scenario.browser) for scenario in declared})
    }
    unavailable = tuple(scenario for scenario in declared if reasons[str(scenario.browser)] is not None)
    runnable = tuple(scenario for scenario in scenarios if scenario not in unavailable)
    if selection == "require" and unavailable:
        missing = "; ".join(
            f"{browser}: {reason}" for browser, reason in reasons.items() if reason is not None
        )
        names = ", ".join(scenario.id for scenario in unavailable)
        return runnable, (
            f"{BROWSER_SCENARIOS_ENV}=require, but {names} cannot run here ({missing})"
        )
    for skipped in unavailable:
        print(f"SKIPPED {skipped.id}: needs a {skipped.browser} browser; {reasons[str(skipped.browser)]}")
    return runnable, None


def _substrate_requests(backend: str) -> dict[str, str]:
    """The substrate each set variable asks the bench to run, by variable.

    SPACE_SMOKE_SUBSTRATE on any backend, and on Kind the bring-up's
    SPACE_KIND_SUBSTRATE too, which the runner then checks against the bench.
    """

    variables = ["SPACE_SMOKE_SUBSTRATE"]
    if backend == "kind":
        variables.append("SPACE_KIND_SUBSTRATE")
    return {variable: value for variable in variables if (value := os.environ.get(variable))}


def _apply_substrate(
    scenarios: tuple[Scenario, ...], services: SmokeServices, backend: str
) -> tuple[tuple[Scenario, ...], str | None]:
    """Skip the scenarios the bench's control-plane substrate does not serve.

    On Kind the substrate is read from the bench, as the other modes are. A
    runner that names one (SPACE_SMOKE_SUBSTRATE or SPACE_KIND_SUBSTRATE)
    fails the suite when the bench runs the other or cannot be read, before
    anything runs: every scenario's result depends on it. Unnamed, a bench the
    probe cannot classify keeps the inventory. On the deployed backend
    SPACE_SMOKE_SUBSTRATE is the only selector; unset, it filters nothing.
    """

    requests = _substrate_requests(backend)
    if backend != "kind":
        substrate = requests.get("SPACE_SMOKE_SUBSTRATE")
        if substrate is None:
            return scenarios, None
    else:
        try:
            substrate = services.substrate()
        except Exception as error:  # noqa: BLE001 - the scenarios report their own reads
            if requests:
                variable, requested = next(iter(requests.items()))
                return scenarios, (
                    f"{variable}={requested}, but the bench's substrate could not be read: "
                    f"{type(error).__name__}: {error}"
                )
            print(
                "WARN: could not read the bench's substrate, so every scenario will run: "
                f"{type(error).__name__}: {error}",
                file=sys.stderr,
            )
            return scenarios, None
        for variable, requested in requests.items():
            if requested != substrate:
                return scenarios, (
                    f"{variable}={requested}, but the bench runs the {substrate} substrate"
                )
    runnable = tuple(scenario for scenario in scenarios if substrate in scenario.substrates)
    for skipped in scenarios:
        if skipped not in runnable:
            substrates = ", ".join(sorted(skipped.substrates))
            print(f"SKIPPED {skipped.id}: runs only on substrate(s) {substrates}")
    return runnable, None


def _parse_shard(value: str) -> tuple[int, int]:
    try:
        index, count = (int(part) for part in value.split("/"))
        if 1 <= index <= count:
            return index, count
    except ValueError:
        pass
    raise argparse.ArgumentTypeError(
        "shard must be INDEX/COUNT with 1 <= INDEX <= COUNT"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    inventory = subparsers.add_parser("list")
    inventory.add_argument("--tier", action="append", choices=sorted(TIERS))
    inventory.add_argument("--prefix", help="only scenarios whose ID starts with this")
    inventory.add_argument(
        "--shard",
        type=_parse_shard,
        metavar="INDEX/COUNT",
        help="only one duration-balanced partition of the listed scenarios, for runs by name "
        "on several benches (1-based)",
    )
    inventory.add_argument(
        "--api-surface",
        choices=JOINT_SURFACES,
        default="native",
        help="the surface whose duration hints weigh the partition (default: native)",
    )
    describe = subparsers.add_parser("describe")
    describe.add_argument("scenario")
    validate = subparsers.add_parser("validate")
    validate.add_argument("scenario")
    validate.add_argument("--backend", required=True)
    validate.add_argument("--api-surface", required=True)
    validate.add_argument("--substrate", default="")
    run = subparsers.add_parser("run")
    run.add_argument("scenario", nargs="?")
    run.add_argument("--all", action="store_true", dest="run_all")
    run.add_argument("--category", choices=REGISTRY.categories)
    run.add_argument(
        "--tier", action="append", choices=("routine", "main"),
        help="implicit selection tier; repeat to combine (default: SPACE_SMOKE_TIERS or routine)",
    )
    run.add_argument(
        "--shard",
        type=_parse_shard,
        metavar="INDEX/COUNT",
        help="run one duration-balanced partition on an isolated backend (1-based)",
    )
    args = parser.parse_args()

    if args.command == "list":
        listed = tuple(
            scenario
            for scenario in REGISTRY
            if (args.tier is None or scenario.tier in args.tier)
            and (args.prefix is None or scenario.id.startswith(args.prefix))
        )
        if args.shard is not None:
            index, count = args.shard
            listed = select_shard(listed, index=index, count=count, api_surface=args.api_surface)
        for scenario in listed:
            print(f"{scenario.id}\t{scenario.invariant}")
        return 0
    if args.command == "describe":
        return _describe(args.scenario)
    if args.command == "validate":
        try:
            scenario = REGISTRY.get(args.scenario)
        except KeyError:
            print(f"ERROR: unknown smoke scenario: {args.scenario}", file=sys.stderr)
            return 2
        if args.backend not in scenario.backends:
            backends = ", ".join(sorted(scenario.backends))
            print(
                f"ERROR: {args.scenario} runs only on backend(s) {backends}, not {args.backend}",
                file=sys.stderr,
            )
            return 2
        if args.api_surface not in scenario.api_surfaces:
            surfaces = ", ".join(sorted(scenario.api_surfaces))
            print(
                f"ERROR: {args.scenario} supports API surface(s) {surfaces}, not {args.api_surface}",
                file=sys.stderr,
            )
            return 2
        if args.substrate and args.substrate not in scenario.substrates:
            substrates = ", ".join(sorted(scenario.substrates))
            print(
                f"ERROR: {args.scenario} runs only on substrate(s) {substrates}, "
                f"not the deployed {args.substrate} Kind bench",
                file=sys.stderr,
            )
            return 2
        return 0
    selectors = sum(
        (
            args.scenario is not None,
            args.run_all,
            args.category is not None,
        )
    )
    if selectors != 1:
        parser.error("run requires exactly one scenario, --all, or --category")
    if args.shard is not None and args.scenario is not None:
        parser.error("--shard requires --all or --category")
    if args.tier is not None and args.scenario is not None:
        parser.error("--tier requires --all or --category; a named scenario runs regardless of tier")
    selection = {"tiers": tuple(args.tier)} if args.tier is not None else {}
    if args.run_all:
        return _run_all(shard=args.shard, **selection)
    if args.category is not None:
        return _run_all(category=args.category, shard=args.shard, **selection)
    assert args.scenario is not None
    return _run(args.scenario)


if __name__ == "__main__":
    raise SystemExit(main())
