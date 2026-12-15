"""Run-owned multi-tenant builds using the public ECW and Admin APIs."""

from __future__ import annotations

import random
import re
import secrets
import time
import uuid
from dataclasses import replace
from functools import partial
from threading import Event

from space_smoke.adapters import (
    EcwConfig,
    EcwControlPlaneHttpError,
    EcwSdk,
    KindHarness,
    _ecw_control_plane_json,
    run_api_key_name,
)
from space_smoke.capabilities import EcwSandboxReconcileUnmatched, RateLimitProbe
from space_smoke.fixtures import retry_sandbox_delete
from space_smoke.runtime import (
    ResourceScope,
    ScenarioContext,
    SmokeConfigurationError,
    cancellation_point,
    cleanup_seconds_left,
    primary_failure,
    run_concurrently,
)
from space_smoke.services import CREATE_LOOKUP_SECONDS, CREATE_RETURN_WAIT_SECONDS

# The template delete route's answers to a lost lock race, by envelope code:
# `contention_disposition` in `crates/l40_api/api/src/routes/admin/support.rs`,
# rendered with `retryable: true` by the templates module's
# `contention_envelope`. The run's sibling deletes run concurrently and can
# lose such a race to each other.
DELETE_CONTENTION_MESSAGES = {
    "conflict": "operation conflicted with a concurrent admin write; retry the request",
    "service_unavailable": "operation conflicted with a concurrent change; retry the request",
}
# The error envelope's retry contract: at most five attempts, backing off from
# one second with jitter, a mutation replayed with the same Idempotency-Key.
DELETE_ATTEMPTS = 5


class PrivateTemplateBuildAssertions:
    def __init__(
        self, context: ScenarioContext, kind: KindHarness, config: EcwConfig
    ) -> None:
        self.context = context
        self.kind = kind
        self.config = config
        self.prefix = f"smoke-base-{uuid.uuid4().hex[:16]}"
        self.base = self.prefix + "-private"
        self.marker = secrets.token_hex(16)
        # The marker must survive guest boots for both child builds and their
        # sandboxes. /tmp may be cleared on boot, unlike the template's /opt.
        self.marker_path = "/opt/private-build-sentinel"
        self.resources = ResourceScope()
        self.cleanup_guard = context.scope.defer(
            "clean up multi-tenant build resources", self._cleanup, critical=True
        )
        self.owner: EcwConfig | None = None
        self.foreign: EcwConfig | None = None
        self.owner_org_id = ""
        self.foreign_org_id = ""
        self.digest = ""
        self.templates: list[str] = []

    def owner_probe(self) -> RateLimitProbe:
        assert self.owner is not None
        return EcwSdk(self.owner)

    def foreign_probe(self) -> RateLimitProbe:
        assert self.foreign is not None
        return EcwSdk(self.foreign)

    def _key(self, org_id: str, user_id: str) -> EcwConfig:
        name = run_api_key_name("build")
        self.resources.defer(
            "revoke run-owned build key",
            lambda: self.kind.revoke_api_key(name, org_id=org_id),
            critical=True,
        )
        secret = self.kind.mint_api_key(name, org_id=org_id, user_id=user_id)
        return replace(self.config, api_key=secret)

    def prepare(self) -> None:
        admin = self.kind.admin_request
        foreign_org = self.kind.environment.get("SPACE_SMOKE_BUILD_FOREIGN_ORG_ID")
        if not foreign_org:
            raise SmokeConfigurationError(
                "set SPACE_SMOKE_BUILD_FOREIGN_ORG_ID to a dedicated test organization"
            )
        foreign_org = str(uuid.UUID(foreign_org))
        owner_id = admin("GET", "cluster")["managing_org_id"]
        owner_users = admin("GET", f"orgs/{owner_id}/users")
        foreign_users = admin("GET", f"orgs/{foreign_org}/users")
        self.context.verify(bool(owner_users), "managing org has no build owner")
        self.context.verify(bool(foreign_users), "foreign test org has no service user")
        self.context.verify(owner_id != foreign_org, "build keys share an organization")
        self.owner = self._key(owner_id, owner_users[0]["id"])
        self.foreign = self._key(foreign_org, foreign_users[0]["id"])
        self.owner_org_id = owner_id
        self.foreign_org_id = foreign_org
        self.context.record("build_owner_org", owner_id)
        self.context.record("build_foreign_org", foreign_org)
        self._own_template(self.base)
        admin("POST", "templates", {"name": self.base}, expected=(201,))
        admin(
            "PUT",
            f"templates/{self.base}:visibility",
            {"visibility": "org_specific"},
        )
        self._build(
            self.owner,
            self.base,
            "seed:latest",
            f"printf %s {self.marker} > {self.marker_path}",
        )
        alias = self._ecw(self.owner, "GET", f"/templates/aliases/{self.base}")
        self.context.verify(alias["public"] is False, "base is not private")
        releases = admin("GET", "template-releases")
        matches = [row for row in releases if row["template_name"] == self.base]
        self.context.verify(len(matches) == 1, "private base release is ambiguous")
        self.digest = matches[0]["content_hash"]
        self.context.verify(
            re.fullmatch(r"(?:sha256|blake3):[0-9a-f]{64}", self.digest) is not None,
            "private base publication has no full immutable digest",
        )
        self.context.record("private_base", self.base)
        self.context.record("private_base_digest", self.digest)

    def build_shared_control_and_owner_children(self) -> None:
        """The foreign tenant's shared-seed control and the owner's children, at once.

        Neither build reads what the other makes: the control derives from the
        shared seed under the foreign key, the owner's children from the
        private base under the owner's. Both finish before the denials, so a
        denial still follows a build the foreign key was seen to make.
        """

        failure = primary_failure(
            run_concurrently([self.build_shared_control, self.build_owner_children])
        )
        if failure is not None:
            raise failure

    def build_shared_control(self) -> None:
        assert self.foreign is not None
        name = self.prefix + "-shared-control"
        self._own_template(name)
        self._build(self.foreign, name, "seed:latest", "test -r /etc/os-release")
        self._verify_guest(self.foreign, name, "test -r /etc/os-release")

    def build_owner_children(self) -> None:
        assert self.owner is not None
        command = f'test "$(cat {self.marker_path})" = {self.marker}'
        for selector, base in self._selectors():
            name = self.prefix + "-owner-" + selector
            self._own_template(name)
            self._build(self.owner, name, base, command)
            self._verify_guest(self.owner, name, command)

    def reject_foreign_children(self) -> None:
        assert self.foreign is not None
        for selector, base in (*self._selectors(), ("absent", self.prefix + "-absent")):
            name = self.prefix + "-denied-" + selector
            self._own_template(name)
            spec = self._allocate(self.foreign, name)
            path = f"/templates/{name}/builds/{spec['buildID']}"
            self._expect_not_found(
                self.foreign,
                "POST",
                "/v2" + path,
                {"fromTemplate": base, "steps": [], "force": True},
            )
            self._expect_not_found(self.foreign, "GET", path + "/status")
            self.context.record("denied_" + selector, True)

    def _selectors(self) -> tuple[tuple[str, str], ...]:
        return (
            ("tag", self.base + ":latest"),
            ("digest", self.base + "@" + self.digest),
        )

    def _expect_not_found(self, config, method, path, body=None) -> None:
        try:
            self._ecw(config, method, path, body)
        except EcwControlPlaneHttpError as error:
            self.context.verify(
                error.status == 404, f"expected hidden base, got HTTP {error.status}"
            )
            return
        self.context.verify(False, "foreign or absent private base was accepted")

    @staticmethod
    def _ecw(config: EcwConfig, method: str, path: str, body=None):
        return _ecw_control_plane_json(
            config,
            method,
            path,
            body=body,
            idempotency_key=None,
            expected_status=None,
            timeout=30,
        )

    def _allocate(self, config: EcwConfig, name: str):
        return self._ecw(
            config,
            "POST",
            "/v3/templates",
            {
                "name": name,
                "tags": ["latest"],
                "cpuCount": 1,
                "memoryMB": 1024,
            },
        )

    def _build(self, config: EcwConfig, name: str, base: str, command: str) -> None:
        spec = self._allocate(config, name)
        path = f"/templates/{name}/builds/{spec['buildID']}"
        cancellation_point()
        self._ecw(
            config,
            "POST",
            "/v2" + path,
            {
                "fromTemplate": base,
                "force": True,
                "steps": [{"type": "RUN", "args": [command, "root"]}],
            },
        )
        self.context.record(name + "_build_id", spec["buildID"])
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            status = self._ecw(config, "GET", path + "/status")
            self.context.verify(
                status["status"] != "error", f"build {name} failed: {status}"
            )
            if status["status"] == "ready":
                return
            self.context.wait(2)
        self.context.verify(False, f"build {name} did not finish within 600 seconds")

    def _verify_guest(self, config: EcwConfig, name: str, command: str) -> None:
        sdk = EcwSdk(config)
        metadata = {
            "space_smoke_run": self.prefix,
            "space_smoke_instance": uuid.uuid4().hex,
        }
        created = []
        returned = Event()

        def delete_sandbox() -> None:
            if created:
                created[0].kill()
            else:
                sdk.kill_matching(metadata)

        def delete_created() -> None:
            # An interrupted concurrent build can still be inside its create.
            # Wait for it once, here and not in the delete's retries, within
            # cleanup's time less a lookup, as Native creates do; then kill
            # what it returned, or what its metadata finds.
            left = cleanup_seconds_left()
            returned.wait(
                CREATE_RETURN_WAIT_SECONDS if left is None else max(0.0, left - CREATE_LOOKUP_SECONDS)
            )
            try:
                retry_sandbox_delete(delete_sandbox)
            except EcwSandboxReconcileUnmatched:
                if created:
                    retry_sandbox_delete(delete_sandbox)
                    return
                if not returned.is_set():
                    raise RuntimeError(
                        f"create space_smoke_instance={metadata['space_smoke_instance']} still in "
                        "flight when cleanup ended; left for the leftover check"
                    ) from None
                raise

        # Before the compensation is armed: a build cancelled here sends no
        # create, so its cleanup has nothing to wait for.
        cancellation_point()
        cleanup = self.resources.defer(
            "delete derived-template sandbox", delete_created, critical=True
        )
        try:
            sandbox = sdk.create(template=name, timeout=120, metadata=metadata)
            created.append(sandbox)
        finally:
            returned.set()
        self.context.record(name + "_sandbox_id", sandbox.sandbox_id)
        result = sandbox.run(command)
        self.context.verify(
            result.exit_code == 0, "derived sandbox did not contain expected base files"
        )
        cleanup.release()

    def _own_template(self, name: str) -> None:
        # An interrupted concurrent build stops here, and before its build POST
        # and its sandbox create: its cleanup may already be running and would
        # not see what it created next.
        cancellation_point()
        # One compensation, armed with the first template, deletes them all.
        if not self.templates:
            self.resources.defer(
                "delete run-owned templates", self._delete_templates, critical=True
            )
        self.templates.append(name)

    def _delete_templates(self) -> None:
        # Every other template at once, then the private base, which two of
        # them were built from, last as before.
        base, *derived = self.templates
        failures = [
            f"{name}: {type(outcome).__name__}: {outcome}"
            for name, outcome in zip(
                derived,
                run_concurrently([partial(self._delete_template, name) for name in derived]),
            )
            if isinstance(outcome, BaseException)
        ]
        try:
            self._delete_template(base)
        except Exception as error:  # noqa: BLE001 - reported with the others
            failures.append(f"{base}: {type(error).__name__}: {error}")
        if failures:
            raise RuntimeError("run-owned template cleanup failed: " + "; ".join(failures))

    def _delete_template(self, name: str) -> None:
        admin = self.kind.admin_request
        # One key for every attempt, so a replay adopts the delete operation
        # an attempt committed before it lost the race instead of adding one.
        key = str(uuid.uuid4())
        for attempt in range(1, DELETE_ATTEMPTS + 1):
            response = admin(
                "DELETE",
                f"templates/{name}",
                expected=(202, 404, 409, 503),
                idempotency_key=key,
            )
            code = (response or {}).get("code")
            if code not in DELETE_CONTENTION_MESSAGES:
                break
            status = 409 if code == "conflict" else 503
            refusal = f"HTTP {status}: {response.get('message')}"
            if (
                response.get("retryable") is not True
                or response.get("message") != DELETE_CONTENTION_MESSAGES[code]
            ):
                raise SmokeConfigurationError(f"Kind admin DELETE templates/{name}: {refusal}")
            self.context.record(name + "_delete_contention_refusals", attempt)
            self.context.verify(
                attempt < DELETE_ATTEMPTS,
                f"template {name} delete lost a lock race on all "
                f"{DELETE_ATTEMPTS} attempts: {refusal}",
            )
            self.context.wait(2 ** (attempt - 1) * random.uniform(1, 1.5))
        if response and "operation_id" in response:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                status = admin("GET", "operations/" + response["operation_id"])
                if status["state"] == "succeeded":
                    break
                self.context.verify(
                    status["state"] not in {"failed", "canceled", "expired"},
                    f"template cleanup failed: {name}",
                )
                self.context.wait(0.5)
        admin("GET", f"templates/{name}", expected=(404,))

    def _cleanup(self) -> None:
        failures = self.resources.close()
        self.context.verify(
            not failures,
            "multi-tenant build cleanup failed",
            build_cleanup_failures=[
                f"{failure.name}: {failure.detail}" for failure in failures
            ],
        )
        self.context.record("build_cleanup_complete", True)

    def cleanup(self) -> None:
        self.cleanup_guard.release()
