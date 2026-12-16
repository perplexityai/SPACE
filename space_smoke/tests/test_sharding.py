"""Sharding preserves the discovered inventory and scenario failure semantics."""

from contextlib import redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest import mock

import pytest

from space_smoke.__main__ import _run_all, main
from space_smoke.scenarios import REGISTRY
from space_smoke.suite import ScenarioProcessResult


def _inventory(surface):
    return {
        scenario.id
        for scenario in REGISTRY
        if surface in scenario.api_surfaces
        and "kind" in scenario.backends
        and scenario.quarantined is None
        and scenario.tier == "routine"
        and scenario.applies_to(None)
    }


# One more shard than the smaller surface has scenarios, so that surface always
# leaves a shard with nothing to run, whatever the inventory grows to.
_EMPTY_PASS_COUNT = min(len(_inventory(surface)) for surface in ("ecw", "native")) + 1


@pytest.mark.parametrize("count", [4, 8, 12, 14, _EMPTY_PASS_COUNT])
def test_shards_run_every_eligible_scenario_once_and_propagate_failures(count):
    """Each (surface, scenario) pair of a sharded run runs on exactly one shard."""

    seen = []
    empty_passes = []

    def execute(scenarios, **kwargs):
        surface = kwargs["environment"].get("SPACE_SMOKE_API_SURFACE")
        seen.extend((surface, scenario.id) for scenario in scenarios)
        assert kwargs["environment"]["SKIP_BOOTSTRAP"] == "1"
        return tuple(
            ScenarioProcessResult(s.id, 1 if i == 0 else 0, "", "")
            for i, s in enumerate(scenarios)
        )

    for surface in ("ecw", "native"):
        with (
            mock.patch.dict(
                "os.environ",
                {"SPACE_SMOKE_BACKEND": "kind", "SPACE_SMOKE_API_SURFACE": surface},
                clear=True,
            ),
            mock.patch(
                "space_smoke.__main__.SmokeServices.from_environment",
                **{
                    "return_value.telemetry_mode.return_value": "otel",
                    "return_value.browser_unavailable.return_value": None,
                    "return_value.storage_credentials.return_value": "exchange",
                    "return_value.substrate.return_value": "kubernetes",
                    "return_value.drain_v2_enabled.return_value": False,
                },
            ) as bootstrap,
            mock.patch("space_smoke.__main__.run_scenarios", side_effect=execute),
            redirect_stdout(StringIO()),
        ):
            for index in range(1, count + 1):
                before = len(seen)
                bootstraps = bootstrap.call_count
                status = _run_all(shard=(index, count))
                # A pass whose share is empty skips its bootstrap and passes;
                # one that ran scenarios reports the first one's failure.
                if len(seen) == before:
                    assert status == 0
                    assert bootstrap.call_count == bootstraps
                    empty_passes.append((surface, index))
                else:
                    assert status == 1
    expected = {(surface, sid) for surface in ("ecw", "native") for sid in _inventory(surface)}
    assert len(seen) == len(expected)
    assert set(seen) == expected
    if count == _EMPTY_PASS_COUNT:
        assert empty_passes, "a shard with nothing to run was never exercised"


@pytest.mark.parametrize("shard", ["0/2", "3/2", "1/0", "1", "a/2", "1/2/3"])
def test_invalid_shard_fails_before_bootstrap(shard):
    with (
        mock.patch("sys.argv", ["space-smoke", "run", "--all", "--shard", shard]),
        mock.patch("space_smoke.__main__.SmokeServices.from_environment") as bootstrap,
        pytest.raises(SystemExit) as raised,
    ):
        main()
    assert raised.value.code == 2
    bootstrap.assert_not_called()


def test_shard_cli_routes_to_the_selected_inventory():
    with (
        mock.patch("sys.argv", ["space-smoke", "run", "--all", "--shard", "2/3"]),
        mock.patch("space_smoke.__main__._run_all", return_value=42) as run,
    ):
        assert main() == 42
    run.assert_called_once_with(shard=(2, 3))


def _listed(*args):
    out = StringIO()
    with mock.patch("sys.argv", ["space-smoke", "list", *args]), redirect_stdout(out):
        assert main() == 0
    return [line.split("\t", 1)[0] for line in out.getvalue().splitlines()]


def test_a_listed_set_splits_into_shards_that_run_by_name_each_once():
    """The drain set, manual scenarios included, runs by name; its listed
    shards cover it exactly once and each holds a share of it."""

    selection = ["--prefix", "native.v2_", "--tier", "routine", "--tier", "manual"]
    listed = _listed(*selection)
    assert listed and all(scenario_id.startswith("native.v2_") for scenario_id in listed)
    shards = [_listed(*selection, "--shard", f"{index}/4") for index in range(1, 5)]
    assert sorted(scenario_id for shard in shards for scenario_id in shard) == sorted(listed)
    assert all(shards)


def test_shard_cannot_silently_ignore_a_named_scenario():
    with (
        mock.patch(
            "sys.argv",
            ["space-smoke", "run", "ecw.command_round_trip", "--shard", "1/2"],
        ),
        pytest.raises(SystemExit) as raised,
    ):
        main()
    assert raised.value.code == 2


def test_empty_shard_does_not_bootstrap_or_report_green():
    count = len(tuple(REGISTRY)) + 1
    with (
        mock.patch.dict("os.environ", {}, clear=True),
        mock.patch("space_smoke.__main__.SmokeServices.from_environment") as bootstrap,
    ):
        assert _run_all(shard=(count, count)) == 2
    bootstrap.assert_not_called()


def test_the_joint_partition_is_lighter_than_balancing_each_surface_alone(monkeypatch):
    from space_smoke.sharding import select_shard

    # Each surface has one heavy and one light case. Independent balancing
    # stacks the heavy cases on shard one; joint balancing separates them.
    weights = {surface: {f"{surface}.heavy": 100, f"{surface}.light": 10}
               for surface in ("ecw", "native")}
    monkeypatch.setattr("space_smoke.sharding._DURATION_SECONDS", weights)
    pools = {surface: tuple(SimpleNamespace(id=name) for name in cases)
             for surface, cases in weights.items()}

    def loads(joint):
        return [sum(
            weights[surface][scenario.id]
            for surface, scenarios in pools.items()
            for scenario in select_shard(
                scenarios, index=index, count=2, api_surface=surface,
                inventories=pools if joint else None,
            )
        ) for index in (1, 2)]

    assert loads(joint=False) == [200, 20]
    assert loads(joint=True) == [110, 110]


def test_substrate_filtered_sharding_balances_direct_shards():
    from space_smoke.sharding import _DURATION_SECONDS, joint_inventories, select_shard

    inventories = joint_inventories(
        REGISTRY,
        template=None,
        tiers=("routine",),
        include_scenarios=(),
        backend="kind",
        browser_selection="run",
        substrate="direct",
    )
    assert all(
        "direct" in scenario.substrates
        for scenarios in inventories.values()
        for scenario in scenarios
    )
    expected = {
        (surface, scenario.id)
        for surface in ("ecw", "native")
        for scenario in REGISTRY
        if surface in scenario.api_surfaces
        and "kind" in scenario.backends
        and "direct" in scenario.substrates
        and scenario.quarantined is None
        and scenario.tier == "routine"
        and scenario.applies_to(None)
    }
    seen = []
    shard_loads = []
    for index in range(1, 6):
        load = 0
        for surface in ("ecw", "native"):
            share = select_shard(
                inventories[surface],
                index=index,
                count=5,
                api_surface=surface,
                inventories=inventories,
            )
            for scenario in share:
                seen.append((surface, scenario.id))
                load += _DURATION_SECONDS.get(surface, {}).get(scenario.id, 30)
        shard_loads.append(load)

    assert len(seen) == len(expected)
    assert set(seen) == expected
    assert max(shard_loads) - min(shard_loads) <= 15


def test_named_withheld_rejects_substrate_incompatible_scenarios():
    from space_smoke.sharding import named_withheld

    k8s_only = next(
        scenario
        for scenario in REGISTRY
        if "kubernetes" in scenario.substrates
        and "direct" not in scenario.substrates
        and "kind" in scenario.backends
        and scenario.browser is None
    )
    withheld = named_withheld(
        REGISTRY,
        (k8s_only.id,),
        template=None,
        backend="kind",
        browser_selection="run",
        substrate="direct",
    )
    assert len(withheld) == 1
    assert withheld[0][0] == k8s_only.id
    assert "substrate" in withheld[0][1]

    allowed = named_withheld(
        REGISTRY,
        (k8s_only.id,),
        template=None,
        backend="kind",
        browser_selection="run",
        substrate="kubernetes",
    )
    assert allowed == []


def test_kind_kubernetes_shards_balance_active_scenarios_without_drain_v1_skew():
    from space_smoke.sharding import _DURATION_SECONDS, joint_inventories, select_shard

    inventories = joint_inventories(
        REGISTRY,
        template=None,
        tiers=("routine",),
        include_scenarios=(),
        backend="kind",
        browser_selection="withhold",
        substrate="kubernetes",
    )
    expected = {
        (surface, scenario.id)
        for surface in ("ecw", "native")
        for scenario in inventories[surface]
    }
    seen = []
    active_loads = []
    drain_v1_counts = []
    for index in range(1, 15):
        active_load = 0
        drain_v1_count = 0
        for surface in ("ecw", "native"):
            share = select_shard(
                inventories[surface],
                index=index,
                count=14,
                api_surface=surface,
                inventories=inventories,
            )
            for scenario in share:
                seen.append((surface, scenario.id))
                if scenario.drain_v1:
                    drain_v1_count += 1
                else:
                    active_load += _DURATION_SECONDS.get(surface, {}).get(scenario.id, 30)
        active_loads.append(active_load)
        drain_v1_counts.append(drain_v1_count)

    assert len(seen) == len(expected)
    assert set(seen) == expected
    assert max(active_loads) - min(active_loads) <= 10
    assert max(drain_v1_counts) <= 1
