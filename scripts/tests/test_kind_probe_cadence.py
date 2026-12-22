"""Kind probes run faster than the chart defaults, within the same budgets.

A pod is Ready only at its first passing readiness probe after its startup
probe passes, so on the Kind bench the probe periods are bring-up time. The
API's fast cadence lives in values-kind.yaml, which the caller-provided-cluster
chart does not pass, so its default render must stay as it was. space-postgres
runs only on the bench, so its values.yaml carries the fast cadence. Either
way the time before a restart and the time before a failing pod leaves its
Service must not shrink.
"""

from kind_chart_render import API_CHART, KIND_DIR, object_named, render

KIND_VALUES = API_CHART / "values-kind.yaml"
POSTGRES_CHART = KIND_DIR / "charts/space-postgres"
# The kubelet's failureThreshold when a probe leaves it unset.
KUBELET_FAILURE_THRESHOLD = 3


def _probes(documents: list[dict], kind: str, name: str) -> dict:
    container = object_named(documents, kind, name)["spec"]["template"]["spec"]["containers"][0]
    return {probe: container[probe] for probe in ("startupProbe", "readinessProbe")}


def _budget(probe: dict) -> int:
    return probe["periodSeconds"] * probe.get("failureThreshold", KUBELET_FAILURE_THRESHOLD)


def test_api_chart_defaults_keep_the_five_second_probes():
    for name in ("space-api", "space-admin-api"):
        probes = _probes(render(API_CHART, "space"), "Deployment", name)
        assert probes["startupProbe"]["periodSeconds"] == 5, name
        assert probes["startupProbe"]["failureThreshold"] == 18, name
        readiness = probes["readinessProbe"]
        assert (readiness["initialDelaySeconds"], readiness["periodSeconds"]) == (3, 5), name
        assert readiness["failureThreshold"] == 3, name


def test_kind_api_probes_every_second_with_the_default_budgets():
    defaults = _probes(render(API_CHART, "space"), "Deployment", "space-api")
    kind = _probes(render(API_CHART, "space", "--values", str(KIND_VALUES)), "Deployment", "space-api")
    for probe in ("startupProbe", "readinessProbe"):
        assert kind[probe]["periodSeconds"] == 1, probe
        assert _budget(kind[probe]) == _budget(defaults[probe]), probe
    assert kind["readinessProbe"]["initialDelaySeconds"] == 0


def test_postgres_probes_fast_without_shrinking_its_budgets():
    probes = _probes(render(POSTGRES_CHART, "space"), "StatefulSet", "space-postgres")
    startup, readiness = probes["startupProbe"], probes["readinessProbe"]
    assert startup["periodSeconds"] == 1
    # 13 x 5 s, the old first liveness restart window (30 s + 2 x 15 s).
    assert _budget(startup) >= 65
    # pg_isready is an exec for the whole run: no faster than every 2 s.
    assert readiness["periodSeconds"] == 2
    assert _budget(readiness) >= 5 * KUBELET_FAILURE_THRESHOLD
