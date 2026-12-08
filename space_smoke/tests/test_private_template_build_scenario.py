"""A negative build probe must not turn auth failures or acceptance green."""

import contextlib
import threading
import time

import pytest

from space_smoke.adapters import (
    EcwConfig,
    EcwControlPlaneHttpError,
    KindConfig,
    KindHarness,
)
from space_smoke.runtime import (
    CallsCancelled,
    InvariantViolation,
    ResourceScope,
    ScenarioContext,
    SubprocessExecutor,
)
from space_smoke import private_template_build
from space_smoke.capabilities import EcwSandboxReconcileUnmatched
from space_smoke.private_template_build import PrivateTemplateBuildAssertions
from space_smoke.services import CREATE_LOOKUP_SECONDS


@pytest.fixture
def builds():
    return PrivateTemplateBuildAssertions(
        ScenarioContext(ResourceScope(), {}),
        KindHarness(SubprocessExecutor(), KindConfig(), environment={}),
        EcwConfig(api_key="unused"),
    )


@pytest.mark.parametrize("status", [200, 202, 401, 403, 404, 429, 500])
def test_only_not_found_satisfies_a_private_base_denial(builds, monkeypatch, status):
    def request(config, method, path, body=None):
        if status >= 400:
            raise EcwControlPlaneHttpError(method, path, status)
        return {"status": "building"}

    monkeypatch.setattr(builds, "_ecw", request)

    if status == 404:
        builds._expect_not_found(builds.config, "POST", "/build")
    else:
        with pytest.raises(InvariantViolation):
            builds._expect_not_found(builds.config, "POST", "/build")


def test_cleanup_failure_is_reported_and_other_resources_are_still_cleaned(builds):
    cleaned = []
    builds.resources.defer("key", lambda: cleaned.append("key"), critical=True)

    def fail_delete():
        raise RuntimeError("delete failed")

    builds.resources.defer("template", fail_delete, critical=True)

    with pytest.raises(InvariantViolation, match="cleanup failed"):
        builds.cleanup()

    assert cleaned == ["key"]
    assert builds.context.evidence["build_cleanup_failures"] == [
        "template: RuntimeError: delete failed"
    ]


class _BlockedCreateSdk:
    """An ECW client whose create blocks until released, as one an interrupt
    left inside its request; nothing matches its metadata meanwhile."""

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.killed: list[str] = []

    def __call__(self, _config):
        return self

    def create(self, **_options):
        self.entered.set()
        self.release.wait(10)
        killed = self.killed

        class Sandbox:
            sandbox_id = "derived-1"

            def kill(self) -> None:
                killed.append(self.sandbox_id)

            def run(self, _command):
                raise RuntimeError("the build was interrupted")

        return Sandbox()

    def kill_matching(self, _metadata) -> None:
        raise EcwSandboxReconcileUnmatched("nothing matched yet")


def _guest_in_flight(builds, monkeypatch):
    sdk = _BlockedCreateSdk()
    monkeypatch.setattr(private_template_build, "EcwSdk", sdk)
    worker = threading.Thread(
        target=_run_quietly, args=(builds._verify_guest, builds.config, "derived", "true"), daemon=True
    )
    worker.start()
    # The create runs after its cleanup is armed, so cleanup has something to run.
    assert sdk.entered.wait(10), "the derived-template create never started"
    return sdk, worker


def _run_quietly(call, *args) -> None:
    with contextlib.suppress(RuntimeError):
        call(*args)


def test_cleanup_waits_for_an_in_flight_create_and_kills_what_it_returns(builds, monkeypatch):
    waiting = threading.Event()

    class WatchedEvent(threading.Event):
        """The create's `returned` event; says when cleanup starts waiting on it."""

        def wait(self, timeout=None):
            waiting.set()
            return super().wait(timeout)

    monkeypatch.setattr(private_template_build, "Event", WatchedEvent)
    sdk, worker = _guest_in_flight(builds, monkeypatch)
    # The create answers only once cleanup is waiting on it; a cleanup that
    # never waits never releases it, and scans before it could commit.
    released: list[bool] = []

    def release_once_waited() -> None:
        released.append(waiting.wait(10))
        sdk.release.set()

    releaser = threading.Thread(target=release_once_waited, daemon=True)
    releaser.start()
    failures = builds.resources.close(timeout_seconds=60)
    releaser.join(15)
    worker.join(10)

    assert released == [True], "cleanup never waited for the create"
    assert not failures
    assert sdk.killed == ["derived-1"]


def test_cleanup_names_a_create_still_in_flight_at_its_bound(builds, monkeypatch):
    sdk, worker = _guest_in_flight(builds, monkeypatch)
    # Cleanup's time less the lookup reserve leaves half a second to wait.
    failures = builds.resources.close(timeout_seconds=CREATE_LOOKUP_SECONDS + 0.5)
    sdk.release.set()
    worker.join(10)

    assert [failure.name for failure in failures] == ["delete derived-template sandbox"]
    assert "still in flight when cleanup ended" in failures[0].detail
    assert sdk.killed == []


def test_a_build_cancelled_before_its_create_leaves_cleanup_nothing_to_wait_for(builds, monkeypatch):
    sdk = _BlockedCreateSdk()
    monkeypatch.setattr(private_template_build, "EcwSdk", sdk)

    def cancelled() -> None:
        raise CallsCancelled("the concurrent calls were interrupted")

    monkeypatch.setattr(private_template_build, "cancellation_point", cancelled)
    with pytest.raises(CallsCancelled):
        builds._verify_guest(builds.config, "derived", "true")
    started = time.monotonic()
    failures = builds.resources.close(timeout_seconds=60)

    assert not sdk.entered.is_set()
    assert not failures
    assert time.monotonic() - started < 1
