"""Environment composition and fixture construction shared by smoke scenarios."""

from __future__ import annotations

import importlib.util
import os
import random
import secrets
import shutil
import time
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, replace
from functools import partial
from threading import Event, Lock
from typing import Any, Protocol, TypeVar, cast

from space_smoke.adapters import (
    EcwConfig,
    EcwSdk,
    KindConfig,
    KindHarness,
    REMOTE_API,
    UNPINNED_CLUSTER,
    ecw_error_http_status,
    ecw_error_retry_after,
    run_api_key_name,
    validate_loopback_environment,
)
from space_smoke.capabilities import (
    DrainV2Control,
    ColdEvictionControl,
    CommandSandbox,
    CommandSandboxFactory,
    DurableLifecycleSandbox,
    EcwCreateAttempt,
    EcwCreateNotDelivered,
    EcwForkResult,
    EcwLifecycle,
    EcwSandbox,
    EcwSandboxDeleteRetryable,
    EcwSandboxes,
    EcwSandboxPages,
    EncryptedResuspendControl,
    ForkableSandbox,
    KindEnvironment,
    NetworkConfig,
    NodeCtlFacetControl,
    ProcessSandbox,
    ResidentLifecycleSandbox,
    SandboxInfo,
    SandboxPages,
    StoppableLifecycleSandbox,
    StoppedReplacementControl,
    WarmPoolCandidate,
)
from space_smoke.config import SandboxConfig
from space_smoke.direct_node import DirectNodeConfig, DirectNodeRecoveryFixture
from space_smoke.encrypted_resuspend import ByokIdentity, prepare_byok_identity
from space_smoke.fixtures import (
    CommandSandboxFixture,
    Ecw,
    KindAdmin,
    KindEcw,
    KindNetworkEcw,
    KindTemplateCapture,
    create_owned_ecw_sandbox,
    retry_sandbox_delete,
)
from space_smoke.native import NativeConfig, NativeSandboxFactory
from space_smoke.native_hardening import NativeHardeningFixture
from space_smoke.native_recovery import KindNativeHardeningFixture
from space_smoke.runtime import (
    Compensation,
    ScenarioContext,
    ScenarioTimedOut,
    SmokeConfigurationError,
    SubprocessExecutor,
    cleanup_seconds_left,
)
from space_smoke.execution_environment import ExecutionEnvironmentAdmission
from space_smoke.template_build import build_dedicated_template


class MissingToolError(RuntimeError):
    """A command required by the selected environment is unavailable."""


class ScenarioDefinition(Protocol):
    @property
    def id(self) -> str: ...

    @property
    def fixture_type(self) -> type[Any]: ...

    @property
    def sandbox(self) -> SandboxConfig: ...

    @property
    def required_tools(self) -> tuple[str, ...]: ...

    @property
    def api_surfaces(self) -> frozenset[str]: ...


Fixture = TypeVar("Fixture")
SANDBOX_CREATE_ATTEMPTS = 3
# Bounded retry policy for transient HTTP 429 rejections on create() and fork().
# Honors a server Retry-After header when present, capped to keep smoke scenarios
# within their execution budget.
SANDBOX_RATE_LIMIT_MAX_RETRIES = 4
SANDBOX_RATE_LIMIT_BASE_SECONDS = 1.0
SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS = 15.0
SANDBOX_RATE_LIMIT_JITTER_RATIO = 0.25
# What a run-owned Native create's delete keeps of cleanup's time for its
# own label lookup once it stops waiting for the create call to return: a
# list request or two within Native's 15 s request timeout.
CREATE_LOOKUP_SECONDS = 20.0
# How long that delete waits for the call when cleanup has no deadline.
CREATE_RETURN_WAIT_SECONDS = 120.0
SANDBOX_CREATE_RETRY_SECONDS = 1.0
KIND_BACKEND = "kind"
DEPLOYED_BACKEND = "deployed"
REQUIRE_EXIT_RETENTION_ENV = "SPACE_SMOKE_REQUIRE_EXIT_RETENTION"
ECW_API_SURFACE = "ecw"
NATIVE_API_SURFACE = "native"
# Set by the suite runner on the scenarios it launches once its own bootstrap
# has passed; a scenario run on its own does every bootstrap check itself.
SUITE_BOOTSTRAPPED_ENV = "SPACE_SMOKE_SUITE_BOOTSTRAPPED"
# The secret of the ECW credential the suite runner minted on Kind for its
# scenarios and revokes once they end, in place of one each scenario mints and
# revokes. A BYOK scenario mints its own still: its key belongs to its own
# organization.
SUITE_ECW_API_KEY_ENV = "SPACE_SMOKE_SUITE_ECW_API_KEY"


@dataclass(frozen=True)
class SmokeServices:
    """Concrete environment dependencies used to construct typed fixtures."""

    kind: KindEnvironment | None
    ecw: EcwSandboxes | None
    api_key: str
    owns_api_key: bool
    template_override: str | None = None
    native: CommandSandboxFactory | None = None
    api_surface: str = ECW_API_SURFACE
    direct_node: DirectNodeConfig | None = None
    # Reads the Kind bench's modes for the suite. Set on the kind backend
    # whatever the fixture, unlike `kind`, which only fixtures given Kind
    # controls receive.
    bench: KindHarness | None = None

    def bootstrap(self) -> bool:
        """Prepare the selected environment once before suite dispatch.

        Returns whether the bootstrap checked that every SPACE pod runs the
        latest build of its image.
        """

        return self.kind.bootstrap() if self.kind is not None else False

    def telemetry_mode(self) -> str:
        """The telemetry mode of the Kind bench, read from the cluster."""

        if self.bench is None:
            raise SmokeConfigurationError(
                "the telemetry mode is only readable on the kind backend"
            )
        return self.bench.telemetry_mode()

    def storage_credentials(self) -> str:
        """The storage credentials mode of the Kind bench, read from the cluster."""

        if self.bench is None:
            raise SmokeConfigurationError(
                "the storage credentials mode is only readable on the kind backend"
            )
        return self.bench.storage_credentials_mode()

    def rust_build(self) -> str:
        """The Rust build (`test-hooks` or `release`) the Kind bench runs."""

        if self.bench is None:
            raise SmokeConfigurationError(
                "the Rust build is only readable on the kind backend"
            )
        return self.bench.rust_build()

    def drain_v2_enabled(self) -> bool:
        """Whether the Kind bench's public API runs drain v2
        (`SPACE_DRAIN_V2_ENABLED`), read from the cluster."""

        if self.bench is None:
            raise SmokeConfigurationError(
                "whether drain v2 is on is only readable on the kind backend"
            )
        return self.bench.drain_v2_enabled()

    def substrate(self) -> str:
        """The control-plane substrate (`kubernetes` or `direct`) the Kind bench runs."""

        if self.bench is None:
            raise SmokeConfigurationError(
                "the substrate is only readable on the kind backend"
            )
        return self.bench.substrate()

    def browser_unavailable(self, browser: str) -> str | None:
        """Why this runner cannot launch `browser` for a web UI scenario, or None.

        A property of the runner's host, not of the bench: the scenario's
        browser runs beside the suite and reaches the bench's UI forward.
        """

        from space_smoke.console import browser_unavailable

        return browser_unavailable(browser)

    def fixture(
        self,
        fixture_type: type[Fixture],
        context: ScenarioContext,
        *,
        scenario_id: str,
        sandbox: SandboxConfig,
        sandbox_count: int = 1,
    ) -> Fixture:
        if fixture_type is KindTemplateCapture:
            if self.kind is None:
                raise SmokeConfigurationError("template capture faults require the kind backend")
            with context.phase("bootstrap kind stack"):
                self.kind.bootstrap()
            return cast(Fixture, KindTemplateCapture(context, cast(Any, self.kind)))
        if fixture_type is KindAdmin:
            if self.kind is None:
                raise SmokeConfigurationError("KindAdmin requires the kind backend")
            kind = self.kind
            with context.phase("bootstrap kind stack"):
                kind.bootstrap()
            ecw = self._mint_run_key(context, kind) if self.owns_api_key else self.ecw
            fixture = KindAdmin(context)
            fixture._template_selector = self.template_override or sandbox.template
            fixture._template_build_control = cast(Any, kind)
            fixture._template_builder = cast(Any, ecw)
            fixture._reconcile_queue_gc_control = cast(Any, kind)
            fixture._leader_election_control = cast(Any, kind)
            fixture._console_control = cast(Any, kind)
            fixture._execution_environment_control = cast(Any, kind)
            fixture._campaign_control = cast(Any, kind)
            fixture._environment_placement_gate_control = cast(Any, kind)
            fixture._firewall_rules_control = cast(Any, kind)
            if isinstance(ecw, EcwSdk):
                fixture._ecw_creator = ecw
                fixture._warm_pool_policy_ecw = ecw
                # Nothing is created until the scenario asks for a sandbox.
                fixture._probe_sandboxes = _ScenarioSandboxes(
                    context=context,
                    ecw=ecw,
                    scenario_id=scenario_id,
                    template=self.template_override or sandbox.template,
                    timeout=sandbox.timeout,
                    lifecycle=sandbox.lifecycle,
                    allow_internet_access=None,
                    network=None,
                )
            fixture._warm_pool_policy_control = cast(Any, kind)
            if isinstance(kind, KindHarness) and isinstance(ecw, EcwSdk):
                from space_smoke.private_template_build import PrivateTemplateBuildAssertions

                fixture._private_template_build_setup = partial(
                    PrivateTemplateBuildAssertions, context, kind, ecw.config
                )
            return cast(Fixture, fixture)
        if fixture_type is DirectNodeRecoveryFixture:
            if self.direct_node is None:
                raise SmokeConfigurationError("node recovery configuration is missing")
            return cast(Fixture, DirectNodeRecoveryFixture(context, self.direct_node))
        if fixture_type not in (
            CommandSandboxFixture,
            Ecw,
            KindEcw,
            KindNetworkEcw,
            NativeHardeningFixture,
            KindNativeHardeningFixture,
        ):
            raise SmokeConfigurationError(
                f"unsupported smoke fixture: {fixture_type.__name__}"
            )
        if fixture_type in (NativeHardeningFixture, KindNativeHardeningFixture):
            if self.api_surface != NATIVE_API_SURFACE or not isinstance(
                self.native, NativeSandboxFactory
            ):
                raise SmokeConfigurationError(
                    "Native hardening requires a native client"
                )
            return cast(Fixture, fixture_type(context, self.native.config, scenario_id))
        if fixture_type is CommandSandboxFixture:
            if self.api_surface == NATIVE_API_SURFACE:
                return cast(
                    Fixture,
                    self._native(
                        context,
                        scenario_id=scenario_id,
                        sandbox_config=sandbox,
                        sandbox_count=sandbox_count,
                    ),
                )
            fixture_type = cast(type[Fixture], Ecw)
        if fixture_type in (KindEcw, KindNetworkEcw) and self.kind is None:
            raise SmokeConfigurationError(
                "this scenario's fixture carries privileged control-plane "
                "operations and runs only on the kind backend "
                "(SPACE_SMOKE_BACKEND=kind)"
            )
        return cast(
            Fixture,
            self._ecw(
                context,
                scenario_id=scenario_id,
                sandbox_config=sandbox,
                sandbox_count=sandbox_count,
                fixture_type=cast(type[Ecw], fixture_type),
            ),
        )

    def _mint_run_key(
        self,
        context: ScenarioContext,
        kind: KindEnvironment,
        byok_identity: ByokIdentity | None = None,
    ) -> EcwSandboxes | None:
        """Mint the scenario's ECW key; the ECW client that carries its secret.

        The revoke is armed before the create is sent, by the key's run-unique
        name, so a create whose reply is lost is still revoked. The server
        picks the secret, so the client is built from the create's answer.
        """

        name = run_api_key_name("ecw")
        org = {} if byok_identity is None else {"org_id": byok_identity.org_id}
        context.record("ecw_api_key_name", name)
        context.scope.defer(
            "revoke run-scoped ECW credential",
            lambda: kind.revoke_api_key(name, **org),
            critical=True,
        )
        with context.phase("mint run-scoped ECW credential"):
            if byok_identity is None:
                secret = kind.mint_api_key(name)
            else:
                secret = kind.mint_api_key(
                    name, org_id=byok_identity.org_id, user_id=byok_identity.user_id
                )
        if isinstance(self.ecw, EcwSdk):
            return EcwSdk(replace(self.ecw.config, api_key=secret))
        return self.ecw

    def _ecw(
        self,
        context: ScenarioContext,
        *,
        scenario_id: str,
        sandbox_config: SandboxConfig,
        sandbox_count: int,
        fixture_type: type[Ecw] = Ecw,
    ) -> Ecw:
        if sandbox_count <= 0:
            raise SmokeConfigurationError("smoke sandbox count must be positive")
        kind = self.kind
        if kind is not None:
            with context.phase("bootstrap kind stack"):
                kind.bootstrap()
        byok_identity: ByokIdentity | None = None
        if sandbox_config.kind_byok:
            if kind is None or fixture_type is not KindEcw or not self.owns_api_key:
                raise SmokeConfigurationError(
                    "BYOK setup requires KindEcw and a run-owned ECW credential"
                )
            with context.phase("enroll run-owned BYOK organization"):
                byok_identity = prepare_byok_identity(context, kind)
        ecw = self.ecw
        if self.owns_api_key:
            if kind is None:
                raise SmokeConfigurationError(
                    "deployed ECW smoke credentials must be supplied by the caller"
                )
            ecw = self._mint_run_key(context, kind, byok_identity)
        template = self.template_override or sandbox_config.template
        if sandbox_config.kind_dedicated_template:
            if kind is None or fixture_type is not KindEcw or ecw is None:
                raise SmokeConfigurationError("a dedicated template requires KindEcw")
            with context.phase("build the scenario-owned minimal template"):
                built = build_dedicated_template(
                    context.scope, cast(Any, kind), cast(Any, ecw)
                )
                template = built.alias
                context.record(
                    "dedicated_template",
                    {"alias": built.alias, "build_seconds": built.elapsed_seconds},
                )
        admission: ExecutionEnvironmentAdmission | None = None
        if sandbox_config.kind_execution_environment is not None:
            if kind is None or fixture_type is not KindEcw:
                raise SmokeConfigurationError("an execution environment's seed requires KindEcw")
            name = sandbox_config.kind_execution_environment
            admission = ExecutionEnvironmentAdmission(
                context, cast(Any, kind), context.scope, name
            )
            with context.phase(f"admit {name} on every node"):
                admission.admit()
            with context.phase(f"build seed bound to {name}"):
                template = admission.build_seed()
        before_create = None
        warm_pool_candidate: WarmPoolCandidate | None = None
        if sandbox_config.kind_cold_create is not None:
            if kind is None or fixture_type is not KindEcw:
                raise SmokeConfigurationError("configured cold create requires KindEcw")
            with context.phase("establish owned disabled cold-create config"):
                release = kind.acquire_cold_create_setup()
                context.scope.defer(
                    "release Kind cold-create setup Lease", release, critical=True
                )
                selection = kind.prepare_cold_create(
                    template, sandbox_config.kind_cold_create
                )
                template = selection.template
                before_create = selection.verify
                context.record("cold_config_id", selection.config_id)
                context.record(
                    "cold_config_ownership_receipt", selection.ownership_receipt
                )
                context.record("cold_template_pin", template)
        if sandbox_config.kind_warm_pool is not None:
            if kind is None or fixture_type is not KindEcw:
                raise SmokeConfigurationError("configured warm pool requires KindEcw")
            with context.phase("establish owned ready warm-pool slot"):
                release = kind.acquire_cold_create_setup()
                context.scope.defer(
                    "release Kind warm-pool setup Lease", release, critical=True
                )
                selection = kind.prepare_warm_pool(
                    template, sandbox_config.kind_warm_pool
                )
                context.scope.defer(
                    "restore owned warm-pool config",
                    selection.restore,
                    critical=True,
                )
                template = selection.template
                before_create = selection.verify
                warm_pool_candidate = kind.warm_pool_candidate(selection.config_id)
                context.record("warm_pool_config_id", selection.config_id)
                context.record(
                    "warm_pool_config_ownership_receipt",
                    selection.ownership_receipt,
                )
                context.record("warm_pool_template_pin", template)
                context.record(
                    "warm_pool_candidate_sandbox_id", warm_pool_candidate.sandbox_id
                )
                context.record("warm_pool_candidate_state", warm_pool_candidate.state)
        if ecw is None:
            raise SmokeConfigurationError("ECW client is unavailable")
        sandboxes = _ScenarioSandboxes(
            context=context,
            ecw=ecw,
            scenario_id=scenario_id,
            template=template,
            timeout=sandbox_config.timeout,
            lifecycle=sandbox_config.lifecycle,
            allow_internet_access=sandbox_config.allow_internet_access,
            network=sandbox_config.network,
            envs=sandbox_config.envs,
            before_create=before_create,
            # Privileged scenarios drive sandboxes across workers (cross-node
            # restores, forced failures), and the local rows those leave are
            # reclaimed by SPACE after the configured quiescence. Each
            # scenario removes its own so none outlives it into another
            # scenario's view of a worker.
            after_teardown_delete=(
                kind.reclaim_local_sandbox_everywhere
                if kind is not None and fixture_type is KindEcw
                else None
            ),
        )
        phase = "create sandbox" if sandbox_count == 1 else "create sandbox collection"
        with context.phase(phase):
            for _ in range(sandbox_count):
                sandboxes.create(sandbox_config.metadata)
        sandbox = sandboxes.items[0]
        fixture = fixture_type(
            context,
            sandbox,
            sandboxes,
            _sandbox_timeout=sandbox_config.timeout,
            _encrypted_resuspend_control=(
                cast(EncryptedResuspendControl, kind)
                if kind is not None and fixture_type is KindEcw
                else None
            ),
        )
        if isinstance(fixture, KindNetworkEcw):
            fixture._network_policy_observer = cast(Any, kind)
        if isinstance(fixture, KindEcw):
            # `fixture` requires kind (enforced above); the harness provides
            # the named privileged operations.
            fixture._retention_control = cast(Any, kind)
            fixture._cold_create_observer = cast(Any, kind)
            fixture._cross_node_control = cast(Any, kind)
            fixture._concurrent_restore_control = cast(Any, kind)
            fixture._rate_limiter_control = cast(Any, kind)
            fixture._unscheduled_pod_backlog_control = cast(Any, kind)
            fixture._node_group_control = cast(Any, kind)
            fixture._node_selector_extras_control = cast(Any, kind)
            fixture._node_fence_control = cast(Any, kind)
            fixture._pending_backup_control = cast(Any, kind)
            fixture._teardown_restart_control = cast(Any, kind)
            fixture._retained_only_copy_control = cast(Any, kind)
            fixture._orphaned_restore_pod_gc_control = cast(Any, kind)
            fixture._warm_pool_worker_readiness_control = cast(Any, kind)
            fixture._orphaned_sandbox_lost_control = cast(Any, kind)
            fixture._reconcile_queue_gc_control = cast(Any, kind)
            fixture._unanswered_template_control = cast(Any, kind)
            fixture._template_build_control = cast(Any, kind)
            fixture._template_builder = cast(Any, ecw)
            fixture._rate_limit_probe = cast(Any, ecw)
            fixture._node_drain_control = cast(Any, kind)
            fixture._template_cache_control = cast(Any, kind)
            fixture._cold_eviction_control = cast(Any, kind)
            fixture._snapshot_reaper_control = cast(Any, kind)
            fixture._startup_recovery_control = cast(Any, kind)
            fixture._console_control = cast(Any, kind)
            fixture._campaign_control = cast(Any, kind)
            fixture._suspend_codec_control = cast(Any, kind)
            fixture._telemetry_control = cast(Any, kind)
            fixture._leader_election_control = cast(Any, kind)
            fixture._sandbox_network_isolation_control = cast(Any, kind)
            fixture._storage_exchange_control = cast(Any, kind)
            fixture._template_selector = template
            fixture._execution_environment = admission
            fixture._execution_environment_control = cast(Any, kind)
            fixture._environment_placement_gate_control = cast(Any, kind)
            fixture._warm_pool_observer = cast(Any, kind)
            fixture._warm_pool_candidate = warm_pool_candidate
            if isinstance(kind, KindHarness) and isinstance(ecw, EcwSdk):
                from space_smoke.private_template_build import (
                    PrivateTemplateBuildAssertions,
                )

                fixture._private_template_build_setup = partial(
                    PrivateTemplateBuildAssertions, context, kind, ecw.config
                )
        return fixture

    def _native(
        self,
        context: ScenarioContext,
        *,
        scenario_id: str,
        sandbox_config: SandboxConfig,
        sandbox_count: int,
    ) -> CommandSandboxFixture:
        if sandbox_count <= 0:
            raise SmokeConfigurationError("smoke sandbox count must be positive")
        if self.native is None:
            raise SmokeConfigurationError("Native client is unavailable")
        native = self.native
        kind = self.kind
        if sandbox_config.kind_byok:
            if kind is None or not isinstance(native, NativeSandboxFactory):
                raise SmokeConfigurationError(
                    "native BYOK setup requires the kind backend and a native client"
                )
            with context.phase("enroll run-owned BYOK organization"):
                byok_identity = prepare_byok_identity(context, kind)
                # The sandbox delete below is deferred after the identity
                # cleanup, so it runs first and with this member's session.
                native = native.as_member(byok_identity.email, byok_identity.password)
        run_metadata = {
            "space_smoke_scenario": scenario_id,
            "space_smoke_run": uuid.uuid4().hex,
        }
        sandboxes: list[DurableLifecycleSandbox] = []
        phase = "create sandbox" if sandbox_count == 1 else "create sandbox collection"
        with context.phase(phase):
            for _ in range(sandbox_count):
                sandbox = cast(
                    DurableLifecycleSandbox,
                    native.create(
                        {
                            **run_metadata,
                            "space_smoke_instance": uuid.uuid4().hex,
                        }
                    ),
                )
                context.scope.defer(
                    f"delete Native sandbox {sandbox.sandbox_id}",
                    partial(native.delete, sandbox),
                    critical=True,
                )
                sandboxes.append(sandbox)
        sandbox_ids = [sandbox.sandbox_id for sandbox in sandboxes]
        context.record("sandbox_id", sandbox_ids[0])
        context.record("sandbox_ids", sandbox_ids)
        collection = _NativeScenarioSandboxes(native, tuple(sandboxes))

        def create_owned_sandbox(
            *,
            idle_timeout: str | None = None,
            auto_lifecycle: Mapping[str, object] | None = None,
        ) -> DurableLifecycleSandbox:
            # Cleanup owns the create until the create call returns, or until
            # cleanup's own deadline: its delete is armed before the request.
            # In cleanup it waits until the API has answered with the id or the
            # call has returned (it may be a `run_concurrently` worker that
            # outlived its interrupt), within the time cleanup has left less
            # `CREATE_LOOKUP_SECONDS`, so a create blocked after its answer (in
            # its readiness wait, say) holds nobody's budget. It reads whether
            # the call had returned, then deletes by the answered id, else
            # looks the create's label up once and reads the id again, since
            # the answer may land during the lookup, even one that fails; a
            # lookup that fails with no answer fails cleanup with its own
            # error, and cleanup's deadline is never caught. Only when nothing
            # was found and the call had not returned does cleanup fail, by
            # name; the next run's leftover check reports what it may still
            # store. Native create also deletes a sandbox whose wait failed.
            instance = uuid.uuid4().hex
            accepted: list[DurableLifecycleSandbox] = []
            returned = Event()
            known = Event()

            def on_accepted(sandbox: DurableLifecycleSandbox) -> None:
                accepted.append(sandbox)
                known.set()

            def delete_created() -> None:
                left = cleanup_seconds_left()
                known.wait(
                    CREATE_RETURN_WAIT_SECONDS if left is None else max(0.0, left - CREATE_LOOKUP_SECONDS)
                )
                done = returned.is_set()
                found = None
                if not accepted:
                    try:
                        found = native.sandbox_labelled("space_smoke_instance", instance)
                    except ScenarioTimedOut:
                        raise
                    except Exception:
                        if not accepted:
                            raise
                targets = accepted[:1] or ([found] if found is not None else [])
                for sandbox in targets:
                    native.delete(sandbox)
                if not targets and not done:
                    raise RuntimeError(
                        f"create space_smoke_instance={instance} still in flight when cleanup ended; "
                        "left for the leftover check"
                    )

            context.scope.defer(
                f"delete the Native sandbox labelled space_smoke_instance={instance}",
                delete_created,
                critical=True,
            )
            try:
                return cast(
                    DurableLifecycleSandbox,
                    native.create(
                        {**run_metadata, "space_smoke_instance": instance},
                        idle_timeout=idle_timeout,
                        auto_lifecycle=auto_lifecycle,
                        accepted=on_accepted,
                    ),
                )
            finally:
                returned.set()
                known.set()

        def create_ecw_pool_claim(
            template: str, metadata: Mapping[str, str]
        ) -> tuple[str, Compensation]:
            if not isinstance(kind, KindHarness):
                raise SmokeConfigurationError("ECW pool claims require the local Kind backend")
            name = run_api_key_name("ecw-pool-claim")
            context.record("ecw_pool_claim_api_key_name", name)
            context.scope.defer(
                "revoke run-scoped ECW credential",
                lambda: kind.revoke_api_key(name),
                critical=True,
            )
            with context.phase("mint run-scoped ECW pool-claim credential"):
                secret = kind.mint_api_key(name)
            creator = EcwSdk(
                EcwConfig(
                    api_key=secret,
                    api_url=kind.config.api_url,
                    api_host=kind.environment.get("ECW_API_HOST", "api.local.e2b.test"),
                )
            )
            return create_owned_ecw_sandbox(context.scope, creator, template, metadata)

        return CommandSandboxFixture(
            context,
            sandboxes[0],
            collection,
            _durable_lifecycle=sandboxes[0],
            _resident_lifecycle=cast(ResidentLifecycleSandbox, sandboxes[0]),
            _stoppable_lifecycle=cast(StoppableLifecycleSandbox, sandboxes[0]),
            _local_cleanup_control=(
                cast(ColdEvictionControl, kind) if kind is not None else None
            ),
            _node_ctl_facet_control=(
                cast(NodeCtlFacetControl, kind) if kind is not None else None
            ),
            _encrypted_resuspend_control=(
                cast(EncryptedResuspendControl, kind) if kind is not None else None
            ),
            _stopped_replacement_control=(
                cast(StoppedReplacementControl, kind) if kind is not None else None
            ),
            _drain_v2_control=(cast(DrainV2Control, kind) if kind is not None else None),
            _create_sandbox=create_owned_sandbox,
            _processes=cast(ProcessSandbox, sandboxes[0]),
            _create_ecw_pool_claim=create_ecw_pool_claim if kind is not None else None,
        )

    @classmethod
    def from_environment(
        cls,
        scenario: ScenarioDefinition,
        environment: Mapping[str, str] | None = None,
        *,
        required_tools: Iterable[str] | None = None,
    ) -> SmokeServices:
        if scenario.fixture_type is DirectNodeRecoveryFixture:
            values = dict(os.environ if environment is None else environment)
            if (
                values.get("SPACE_SMOKE_BACKEND") != DEPLOYED_BACKEND
                or values.get("SPACE_SMOKE_API_SURFACE") != "node"
            ):
                raise SmokeConfigurationError(
                    "node recovery requires deployed backend and node API surface"
                )
            if shutil.which("ssh") is None:
                raise MissingToolError("node recovery requires ssh")
            return cls(
                kind=None,
                ecw=None,
                api_key="",
                owns_api_key=False,
                direct_node=DirectNodeConfig.from_environment(values),
                api_surface="node",
            )
        if scenario.fixture_type not in (
            CommandSandboxFixture,
            Ecw,
            KindAdmin,
            KindEcw,
            KindNetworkEcw,
            KindTemplateCapture,
            NativeHardeningFixture,
            KindNativeHardeningFixture,
        ):
            raise SmokeConfigurationError(
                f"unsupported smoke fixture: {scenario.fixture_type.__name__}"
            )
        values = dict(os.environ if environment is None else environment)
        backend = values.get("SPACE_SMOKE_BACKEND", KIND_BACKEND)
        if backend not in {KIND_BACKEND, DEPLOYED_BACKEND}:
            raise SmokeConfigurationError(
                "SPACE_SMOKE_BACKEND must be 'kind' or 'deployed'"
            )
        if scenario.fixture_type is KindNetworkEcw and backend != KIND_BACKEND:
            raise SmokeConfigurationError("gateway observation requires the kind backend")
        if scenario.fixture_type is KindTemplateCapture and backend != KIND_BACKEND:
            raise SmokeConfigurationError("template capture faults require the kind backend")
        if (
            scenario.fixture_type is KindNativeHardeningFixture
            and backend != KIND_BACKEND
        ):
            raise SmokeConfigurationError(
                "native recovery requires the kind backend; deployed clusters are unsupported"
            )
        api_surface = values.get("SPACE_SMOKE_API_SURFACE", ECW_API_SURFACE)
        if api_surface not in {ECW_API_SURFACE, NATIVE_API_SURFACE}:
            raise SmokeConfigurationError(
                "SPACE_SMOKE_API_SURFACE must be 'ecw' or 'native'"
            )
        if api_surface not in scenario.api_surfaces:
            raise SmokeConfigurationError(
                f"{scenario.id} does not support the {api_surface!r} API surface"
            )

        selected_tools = (
            scenario.required_tools if required_tools is None else required_tools
        )
        for tool in selected_tools:
            if shutil.which(tool) is None:
                raise MissingToolError(f"required command not found: {tool}")

        if api_surface == NATIVE_API_SURFACE:
            token = values.get("SPACE_API_TOKEN") or None
            if token is None:
                raise SmokeConfigurationError(
                    "Native smokes require a non-empty SPACE_API_TOKEN"
                )
            api_url = values.get("SPACE_API_URL", "http://127.0.0.1:8080")
            data_plane_url = values.get("SPACE_DATA_PLANE_URL", api_url)
            template = values.get("SPACE_TEMPLATE") or scenario.sandbox.template
            kind = bench = None
            if backend == KIND_BACKEND:
                bench = KindHarness(
                    SubprocessExecutor(base_env=values),
                    KindConfig(
                        cluster=values.get("KIND_CLUSTER", "space-local"),
                        api_url=api_url,
                        data_plane_url=data_plane_url,
                        skip_bootstrap=values.get("SKIP_BOOTSTRAP", "0") == "1",
                        bootstrap_timeout=int(values.get("BOOTSTRAP_TIMEOUT", "1800")),
                    ),
                    environment=values,
                )
            if bench is not None and scenario.fixture_type is CommandSandboxFixture:
                validate_loopback_environment(api_url, False, scenario_id=scenario.id)
                validate_loopback_environment(
                    data_plane_url,
                    False,
                    scenario_id=scenario.id,
                    endpoint_name="SPACE_DATA_PLANE_URL",
                )
                kind = bench
            return cls(
                kind=kind,
                bench=bench,
                ecw=None,
                api_key="",
                owns_api_key=False,
                native=NativeSandboxFactory(
                    NativeConfig(
                        api_url=api_url,
                        data_plane_url=data_plane_url,
                        token=token,
                        template=template,
                        ready_timeout_seconds=float(
                            values.get("SPACE_READY_TIMEOUT_SECS", "180")
                        ),
                        reports_exited_processes=_require_exit_retention(
                            values, backend
                        ),
                    )
                ),
                api_surface=api_surface,
            )

        if importlib.util.find_spec("e2b") is None:
            raise SmokeConfigurationError(
                "smoke client dependencies are unavailable; "
                "run with `uv run -m space_smoke ...`"
            )

        supplied_key = values.get("E2B_API_KEY") or None
        template_override = values.get("E2B_TEMPLATE") or None
        if backend == DEPLOYED_BACKEND:
            domain = values.get("E2B_DOMAIN") or None
            if supplied_key is None:
                raise SmokeConfigurationError(
                    "deployed ECW smokes require a non-empty E2B_API_KEY"
                )
            if domain is None:
                raise SmokeConfigurationError(
                    "deployed ECW smokes require a non-empty E2B_DOMAIN"
                )
            # A caller inside the target cluster reaches the ECW surface through
            # the space-api and space-data-plane Services, because the ECW
            # hostnames resolve only in the consuming VPCs that hold the
            # PrivateLink records. Endpoint selection then has to be explicit:
            # the SDK derives every URL from the domain otherwise.
            api_url = values.get("E2B_API_URL") or None
            api_host = values.get("ECW_API_HOST") or None
            if api_url is not None and api_host is None:
                raise SmokeConfigurationError(
                    "E2B_API_URL requires ECW_API_HOST: the API selects its ECW "
                    "handler by Host header, and a request carrying the "
                    "endpoint's own host answers 404, which reads as a bad key"
                )
            return cls(
                kind=None,
                ecw=EcwSdk(
                    EcwConfig(
                        api_key=supplied_key,
                        domain=domain,
                        api_url=api_url,
                        api_host=api_host,
                        data_plane_url=values.get("ECW_DATA_PLANE_BASE_URL") or None,
                        data_plane_domain=values.get("ECW_DATA_PLANE_DOMAIN") or None,
                    )
                ),
                api_key=supplied_key,
                owns_api_key=False,
                template_override=template_override,
            )

        if shutil.which("kubectl") is None:
            raise MissingToolError("required command not found: kubectl")
        api_url = values.get("API_URL", "http://127.0.0.1:8080")
        data_plane_url = values.get("ECW_DATA_PLANE_BASE_URL", "http://127.0.0.1:8090")
        allow_remote = values.get("SPACE_SMOKE_ALLOW_REMOTE_API", "0") == "1"
        validate_loopback_environment(
            api_url,
            allow_remote,
            scenario_id=scenario.id,
        )
        validate_loopback_environment(
            data_plane_url,
            allow_remote,
            scenario_id=scenario.id,
            endpoint_name="ECW_DATA_PLANE_BASE_URL",
        )

        suite_key = None if scenario.sandbox.kind_byok else values.get(SUITE_ECW_API_KEY_ENV) or None
        # Empty when the run owns its key: the admin API mints the secret, and
        # the fixture builds its ECW client from that answer.
        api_key = supplied_key or suite_key or ""
        kind_config = KindConfig(
            cluster=values.get("KIND_CLUSTER", "space-local"),
            api_url=api_url,
            data_plane_url=data_plane_url,
            skip_bootstrap=values.get("SKIP_BOOTSTRAP", "0") == "1",
            bootstrap_timeout=int(values.get("BOOTSTRAP_TIMEOUT", "1800")),
            suite_bootstrapped=values.get(SUITE_BOOTSTRAPPED_ENV) == "1",
        )
        executor = SubprocessExecutor(base_env=values)
        kind = KindHarness(executor, kind_config, environment=values)
        if supplied_key is None and suite_key is None:
            # The run will mint its own key through the admin API, which only an
            # isolated local Kind cluster's harness may call. Refuse here, before
            # anything is created, rather than at the mint and again in cleanup.
            refusal = _owned_key_refusal(scenario, kind, api_url, kind_config.context)
            if refusal is not None:
                raise SmokeConfigurationError(refusal)
        domain = values.get("E2B_DOMAIN", "local.e2b.test")
        ecw = EcwSdk(
            EcwConfig(
                api_key=api_key,
                domain=domain,
                api_url=api_url,
                api_host=values.get("ECW_API_HOST", "api.local.e2b.test"),
                data_plane_url=data_plane_url,
                data_plane_domain=values.get("ECW_DATA_PLANE_DOMAIN", domain),
            )
        )
        return cls(
            kind=kind,
            ecw=ecw,
            api_key=api_key,
            owns_api_key=supplied_key is None and suite_key is None,
            template_override=template_override,
            bench=kind,
        )


def _owned_key_refusal(
    scenario: ScenarioDefinition, kind: KindHarness, api_url: str, context: str
) -> str | None:
    """Why this run cannot mint its own ECW key, or None.

    A BYOK scenario refuses a supplied key, so it is not told to supply one.
    Whether any other scenario accepts one is not known here, so its message
    says both ways out.
    """

    shortfall = kind.isolation_shortfall()
    if shortfall == REMOTE_API:
        need = (
            "the admin API, which the harness calls only on an isolated local Kind "
            f"cluster, and {api_url} is not a loopback API"
        )
        owned_need = "the isolated local Kind API"
    elif shortfall == UNPINNED_CLUSTER:
        need = (
            f"the admin API, which on the Kind context {context} needs a cluster named "
            "space-local-<suffix> or space-oss-<10 hex digits> and "
            "SPACE_SMOKE_KIND_CLUSTER_UID set to its kube-system namespace UID "
            "(infra/space/kind/README.md)"
        )
        owned_need = "that cluster name and SPACE_SMOKE_KIND_CLUSTER_UID"
    else:
        return None
    if scenario.sandbox.kind_byok:
        return f"{scenario.id} needs a run-owned ECW key, which the harness mints through {need}"
    return (
        f"without E2B_API_KEY the harness mints the run's ECW key through {need}. "
        "E2B_API_KEY lets a scenario that accepts a supplied key run without that mint; "
        f"a scenario that needs a run-owned key, such as the BYOK ones, needs {owned_need}"
    )


def _require_exit_retention(values: Mapping[str, str], backend: str) -> bool:
    """Kind builds its templates from this tree; deployed templates may predate it."""

    override = values.get(REQUIRE_EXIT_RETENTION_ENV)
    if not override:
        return backend == KIND_BACKEND
    if override not in {"0", "1"}:
        raise SmokeConfigurationError(f"{REQUIRE_EXIT_RETENTION_ENV} must be '1' or '0'")
    return override == "1"


def repair_orphaned_kind_faults(environment: Mapping[str, str]) -> bool:
    """On the kind backend, undo an orphaned limiter, warm-pool readiness, or rollout-pace fault, or refuse.

    Runs before every scenario, whatever its fixture: a scenario that takes no
    Lease would otherwise run against shrunk caps, a store scaled to zero,
    held worker template-managers / readiness env, or a control-plane
    Deployment that rolls without the charts' pace.
    """

    values = dict(environment)
    if values.get("SPACE_SMOKE_BACKEND", KIND_BACKEND) != KIND_BACKEND:
        return False
    harness = KindHarness(
        SubprocessExecutor(base_env=values),
        KindConfig(
            cluster=values.get("KIND_CLUSTER", "space-local"),
            api_url=values.get("API_URL", "http://127.0.0.1:8080"),
        ),
        environment=values,
    )
    limiter = harness.repair_orphaned_limiter_faults()
    pace = harness.repair_orphaned_rollout_pace()
    readiness = harness.repair_orphaned_warm_pool_readiness_faults()
    return pace or limiter or readiness


@dataclass(frozen=True)
class _NativeScenarioSandboxes:
    factory: CommandSandboxFactory
    items: tuple[CommandSandbox, ...]

    def list_pages(self, *, limit: int, max_pages: int) -> SandboxPages[SandboxInfo]:
        return self.factory.list_pages(
            limit=limit,
            max_pages=max_pages,
            stop_after_sandbox_ids={sandbox.sandbox_id for sandbox in self.items},
        )

    def delete(self, sandbox: CommandSandbox) -> int:
        self.factory.delete(sandbox)
        return 1


def _is_definitive_client_rejection(status: int | None) -> bool:
    """HTTP 4xx rejections (except 408 Request Timeout) guarantee no sandbox was created."""

    return status is not None and 400 <= status < 500 and status != 408


def _rate_limit_backoff_seconds(retry_index: int, retry_after: float | None) -> float:
    """Compute a bounded jittered delay for a 429 retry."""

    if retry_after is not None:
        base = min(max(0.0, retry_after), SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS)
    else:
        base = min(
            SANDBOX_RATE_LIMIT_BASE_SECONDS * (2**retry_index),
            SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS,
        )
    jitter_cap = max(base, SANDBOX_RATE_LIMIT_BASE_SECONDS) * SANDBOX_RATE_LIMIT_JITTER_RATIO
    return min(
        base + random.uniform(0.0, jitter_cap),
        SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS,
    )


class _ScenarioSandboxes:
    """Run-scoped sandbox collection with cleanup armed before every create."""

    def __init__(
        self,
        *,
        context: ScenarioContext,
        ecw: EcwSandboxes,
        scenario_id: str,
        template: str,
        timeout: int,
        lifecycle: EcwLifecycle | None,
        allow_internet_access: bool | None,
        network: NetworkConfig | None,
        envs: Mapping[str, str] | None = None,
        before_create: Callable[[], None] | None = None,
        after_teardown_delete: Callable[[str], None] | None = None,
    ) -> None:
        self._before_create = before_create
        self._after_teardown_delete = after_teardown_delete
        self._context = context
        self._ecw = ecw
        self._template = template
        self._timeout = timeout
        self._lifecycle = lifecycle
        self._allow_internet_access = allow_internet_access
        self._network = network
        self._envs = dict(envs) if envs is not None else None
        self._run_metadata = {
            "space_smoke_scenario": scenario_id,
            "space_smoke_run": uuid.uuid4().hex,
        }
        self._created: list[EcwSandbox] = []
        self._fork_children: set[str] = set()
        self._fork_lock = Lock()

    @property
    def items(self) -> tuple[EcwSandbox, ...]:
        return tuple(self._created)

    def create(
        self,
        metadata: Mapping[str, str] | None = None,
        *,
        network: NetworkConfig | None = None,
        allow_internet_access: bool | None = None,
        template: str | None = None,
        retry_rate_limit: bool = True,
    ) -> EcwSandbox:
        if self._before_create is not None:
            self._before_create()
        create_metadata = self._create_metadata(metadata)
        created: list[EcwSandbox] = []
        cleanup = self._arm_cleanup(create_metadata, created)
        dns_retries = 0
        rate_limit_retries = 0
        attempt = 0

        while True:
            if attempt and self._before_create is not None:
                try:
                    self._before_create()
                except BaseException:
                    cleanup.disarm()
                    raise
            try:
                sandbox = self._ecw.create(
                    template=self._template if template is None else template,
                    timeout=self._timeout,
                    metadata=create_metadata,
                    lifecycle=self._lifecycle,
                    allow_internet_access=(
                        self._allow_internet_access
                        if allow_internet_access is None
                        else allow_internet_access
                    ),
                    network=self._network if network is None else network,
                    **({"envs": self._envs} if self._envs is not None else {}),
                )
                break
            except EcwCreateNotDelivered:
                if dns_retries + 1 >= SANDBOX_CREATE_ATTEMPTS:
                    cleanup.disarm()
                    raise
                dns_retries += 1
                attempt += 1
                try:
                    time.sleep(SANDBOX_CREATE_RETRY_SECONDS)
                except BaseException:
                    cleanup.disarm()
                    raise
            except Exception as error:
                status = ecw_error_http_status(error)
                if (
                    status == 429
                    and retry_rate_limit
                    and rate_limit_retries < SANDBOX_RATE_LIMIT_MAX_RETRIES
                ):
                    delay = _rate_limit_backoff_seconds(
                        rate_limit_retries,
                        ecw_error_retry_after(error),
                    )
                    rate_limit_retries += 1
                    attempt += 1
                    try:
                        time.sleep(delay)
                    except BaseException:
                        cleanup.disarm()
                        raise
                    continue
                if _is_definitive_client_rejection(status):
                    cleanup.disarm()
                raise
        created.append(sandbox)
        self._record_created_sandbox(sandbox)
        return sandbox

    def attempt_create(
        self,
        *,
        allow_internet_access: bool | None = None,
        network: NetworkConfig | None = None,
        template: str | None = None,
        refused_statuses: Collection[int] = (),
    ) -> EcwCreateAttempt:
        """Issue a tracked raw create when the HTTP response is the invariant.

        `refused_statuses` names server statuses the scenario expects as a
        refusal its create path undoes, such as the 503 of an unschedulable
        create, which deletes its row.
        """

        create_metadata = self._create_metadata()
        observed_ids: list[str] = []
        cleanup = self._arm_cleanup(create_metadata, [], observed_ids=observed_ids)
        observed = self._ecw.attempt_create(
            template=self._template if template is None else template,
            timeout=self._timeout,
            metadata=create_metadata,
            allow_internet_access=allow_internet_access,
            network=network,
        )
        # A client rejection is definitive. Success and server failures remain
        # commit-ambiguous, so run-marker reconciliation stays armed for them.
        if 400 <= observed.status_code < 500:
            cleanup.disarm()
        elif observed.status_code in refused_statuses and observed.sandbox_id is None:
            # Trusted only once the run's markers list no sandbox. One the list
            # doesn't show is one cleanup's reconciliation couldn't find either.
            listed = self._ecw.list_pages(create_metadata, limit=10, max_pages=1)
            if not listed.has_more and not any(listed.pages):
                cleanup.disarm()
        if observed.sandbox_id is not None:
            observed_ids.append(observed.sandbox_id)
            self._context.record("sandbox_id", observed.sandbox_id)
            sandbox_ids = self._context.evidence.setdefault("sandbox_ids", [])
            assert isinstance(sandbox_ids, list)
            sandbox_ids.append(observed.sandbox_id)
        return observed

    def fork(
        self,
        source: EcwSandbox,
        *,
        idempotency_key: str | None = None,
        timeout: int | None = None,
        retry_rate_limit: bool = True,
    ) -> EcwForkResult:
        """Track a fork before attaching its data plane, including replayed children."""

        if source not in self._created:
            raise SmokeConfigurationError("fork source must belong to this scenario")
        forkable = cast(ForkableSandbox, source)
        key = idempotency_key or f"space-smoke-fork-{secrets.token_hex(16)}"
        lifetime = self._timeout if timeout is None else timeout
        child_ids: list[str] = []

        def record_child(response: Mapping[str, Any]) -> None:
            child_id = str(response["sandboxID"])
            self._context.verify(
                child_id != source.sandbox_id,
                "fork returned the source sandbox instead of a new identity",
                fork_source_id=source.sandbox_id,
                fork_child_id=child_id,
            )
            with self._fork_lock:
                if child_id in self._fork_children:
                    compensation.disarm()
                else:
                    self._fork_children.add(child_id)
                    child_ids.append(child_id)
                    sandbox_ids = self._context.evidence.setdefault("sandbox_ids", [])
                    assert isinstance(sandbox_ids, list)
                    sandbox_ids.append(child_id)

        def cleanup() -> None:
            if not child_ids:
                # Replay the original operation, never create a replacement.
                # Child expiry inherits the source's lifecycle and may pause.
                record_child(
                    forkable.fork_response(timeout=lifetime, idempotency_key=key)
                )
            for child_id in child_ids:
                retry_sandbox_delete(partial(forkable.delete_forked, child_id))
                if self._after_teardown_delete is not None:
                    self._after_teardown_delete(child_id)

        # A lost response still leaves an operation recoverable by this key.
        # Record its child before SDK construction, which can also fail.
        compensation = self._context.scope.defer(
            "delete fork child", cleanup, critical=True
        )
        rate_limit_retries = 0
        while True:
            try:
                response = forkable.fork_response(timeout=lifetime, idempotency_key=key)
                break
            except Exception as error:
                status = ecw_error_http_status(error)
                if (
                    status == 429
                    and retry_rate_limit
                    and rate_limit_retries < SANDBOX_RATE_LIMIT_MAX_RETRIES
                ):
                    delay = _rate_limit_backoff_seconds(
                        rate_limit_retries,
                        ecw_error_retry_after(error),
                    )
                    rate_limit_retries += 1
                    try:
                        time.sleep(delay)
                    except BaseException:
                        compensation.disarm()
                        raise
                    continue
                if _is_definitive_client_rejection(status):
                    compensation.disarm()
                raise
        record_child(response)
        child = self._ecw.attach_fork(response)
        self._created.append(child)
        return EcwForkResult(child, response)

    def _create_metadata(
        self,
        metadata: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        supplied = dict(metadata or {})
        reserved = set(supplied) & {
            *self._run_metadata,
            "space_smoke_instance",
        }
        if reserved:
            raise SmokeConfigurationError(
                "scenario metadata cannot override run identity: "
                + ", ".join(sorted(reserved))
            )
        return {
            **self._run_metadata,
            "space_smoke_instance": uuid.uuid4().hex,
            **supplied,
        }

    def _arm_cleanup(
        self,
        create_metadata: Mapping[str, str],
        created: list[EcwSandbox],
        *,
        observed_ids: list[str] | None = None,
    ) -> Compensation:
        def delete() -> None:
            if created:
                created[0].kill()
            else:
                self._ecw.kill_matching(create_metadata)

        def cleanup() -> None:
            retry_sandbox_delete(delete)
            # Only at teardown: a scenario that deletes mid-body may be
            # asserting on the local rows the delete leaves behind. A raw
            # create reports its id in `observed_ids`; a create whose id was
            # never seen is killed by metadata above and left to the eviction.
            if self._after_teardown_delete is None:
                return
            ids = [created[0].sandbox_id] if created else list(observed_ids or ())
            for sandbox_id in ids:
                self._after_teardown_delete(sandbox_id)

        return self._context.scope.defer(
            f"kill run-scoped sandbox {create_metadata['space_smoke_instance']}",
            cleanup,
            critical=True,
        )

    def _record_created_sandbox(self, sandbox: EcwSandbox) -> None:
        self._created.append(sandbox)
        self._context.evidence.setdefault("sandbox_id", sandbox.sandbox_id)
        sandbox_ids = self._context.evidence.setdefault("sandbox_ids", [])
        assert isinstance(sandbox_ids, list)
        sandbox_ids.append(sandbox.sandbox_id)

    def delete(self, sandbox: CommandSandbox) -> int:
        target = cast(EcwSandbox, sandbox)

        def record_error(error: EcwSandboxDeleteRetryable) -> None:
            self._context.record("delete_error_type", type(error).__name__)
            self._context.record("delete_error", str(error))

        return retry_sandbox_delete(
            target.kill,
            on_attempt=lambda attempt: self._context.record("delete_attempts", attempt),
            on_retryable_error=record_error,
        )

    def list_pages(self, *, limit: int, max_pages: int) -> EcwSandboxPages:
        return self._ecw.list_pages(
            self._run_metadata,
            limit=limit,
            max_pages=max_pages,
        )
