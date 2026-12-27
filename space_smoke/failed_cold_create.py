"""A cold create whose node gives it up, and what the control plane keeps of it.

sandbox-manager gives up a cold start whose node-manager call times out: its
cleanup rolls the node's row back to `created` and reports that to the control
plane, which retires the execution. The control plane's row must not rest
there, because nothing starts or removes it again and the API shows it as
`creating` for good.

The fault is the only direct manipulation: node-manager is held (SIGSTOP) on
every sandbox worker, since the create picks its own, until the start has timed
out. It is then released, which the node's cleanup needs before it can report.
"""

from __future__ import annotations

import time
from functools import partial
from typing import TYPE_CHECKING

from space_smoke.capabilities import FailedColdCreateControl
from space_smoke.runtime import Compensation, ResourceScope

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

# A public operation's settled states.
TERMINAL_OPERATION_STATES = ("succeeded", "failed", "canceled", "expired")
# The states a create shows until it either runs or fails.
UNSETTLED_SANDBOX_STATES = ("creating", "created", "starting")
# From the pod's binding: the kubelet starting the pod, sandbox-manager
# reaching its first node-manager call, and that call's 5 s limit
# (`START_NODE_METADATA_TIMEOUT`).
START_TIMEOUT_GRACE_SECONDS = 20
# What the failure-path delete may wait inside the scenario's cleanup budget.
CLEANUP_DELETE_SECONDS = 60


class FailedColdCreateAssertions:
    """Fail a cold create on its node, then check that nothing of it is left waiting."""

    def __init__(
        self, fixture: KindEcw, control: FailedColdCreateControl, scope: ResourceScope
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._operation_id = ""
        self._sandbox_id = ""

    def create_while_node_managers_held(self, *, template: str) -> None:
        """Start a cold create that no node-manager answers until its start has timed out."""

        held: list[Compensation] = []
        try:
            for node in self._control.sandbox_pool_nodes():
                # Armed before the hold, so a hold whose reply is lost still
                # continues node-manager when the scenario ends.
                held.append(
                    self._scope.defer(
                        f"continue node-manager on {node}",
                        partial(self._control.release_node_manager, node),
                        critical=True,
                    )
                )
                self._control.hold_node_manager(node)
            self._operation_id, self._sandbox_id = self._control.native_create_accepted(
                template=template, metadata={"space_smoke_role": "failed-cold-create"}
            )
            self._scope.defer("delete the failed create", self._delete_leftover, critical=True)
            self._fixture.record("sandbox_id", self._sandbox_id)
            self._fixture.record("create_operation_id", self._operation_id)
            self._fixture.record("node", self._bound_node(timeout=60))
            self._fixture.wait(
                START_TIMEOUT_GRACE_SECONDS, reason="the start timing out on node-manager"
            )
        finally:
            for compensation in held:
                compensation.release()

    def _bound_node(self, *, timeout: float) -> str:
        deadline = time.monotonic() + timeout
        while True:
            for pod in self._control.sandbox_pods(self._sandbox_id):
                if pod.node_name:
                    return pod.node_name
            self._fixture.verify(
                time.monotonic() < deadline,
                "the create's pod wasn't placed on a node",
                sandbox_id=self._sandbox_id,
            )
            self._fixture.wait(1)

    def expect_create_failed(self, *, timeout: float) -> None:
        """The create operation settles as failed, rather than reporting a sandbox."""

        deadline = time.monotonic() + timeout
        while True:
            record = self._control.operation(self._operation_id)
            if record.get("state") in TERMINAL_OPERATION_STATES:
                break
            self._fixture.verify(
                time.monotonic() < deadline, "the create didn't settle", operation=record
            )
            self._fixture.wait(2)
        self._fixture.record("create_operation", record)
        self._fixture.verify(
            record.get("state") == "failed",
            "the create didn't fail although its node gave it up",
            operation=record,
        )

    def expect_nothing_left_creating(self, *, timeout: float) -> None:
        """The sandbox is gone or reported as failed, and it has no pod."""

        deadline = time.monotonic() + timeout
        while True:
            state = self._state()
            pods = [pod.pod_name for pod in self._control.sandbox_pods(self._sandbox_id)]
            if state not in UNSETTLED_SANDBOX_STATES and not pods:
                break
            self._fixture.verify(
                time.monotonic() < deadline,
                "the failed create still shows as in progress or still has a pod",
                control_plane_state=state,
                pods=pods,
            )
            self._fixture.wait(2)
        self._fixture.record("state_after_failed_create", state or "gone")
        self._fixture.verify(
            state in (None, "failed", "deleted"),
            "the failed create left a sandbox that is neither gone nor failed",
            control_plane_state=state,
        )

    def _state(self) -> str | None:
        """The control plane's state for the sandbox, or None once it is gone."""

        if not self._control.native_sandbox_present(self._sandbox_id):
            return None
        try:
            return self._control.native_sandbox_state(self._sandbox_id)
        except RuntimeError:
            # Removed between the two reads.
            if not self._control.native_sandbox_present(self._sandbox_id):
                return None
            raise

    def _delete_leftover(self) -> None:
        if self._state() in (None, "deleted"):
            return
        operation_id = self._control.api_delete(self._sandbox_id)
        deadline = time.monotonic() + CLEANUP_DELETE_SECONDS
        while self._control.operation(operation_id).get("state") not in TERMINAL_OPERATION_STATES:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"deleting sandbox {self._sandbox_id} didn't settle")
            time.sleep(2)
        if self._state() not in (None, "deleted"):
            raise RuntimeError(f"sandbox {self._sandbox_id} is still there after its delete")
