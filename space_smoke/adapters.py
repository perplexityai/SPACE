"""Concrete SDK and kubectl adapters shared by smoke scenarios."""

from __future__ import annotations

import base64
import contextlib
import contextvars
import hashlib
import importlib
import io
import ipaddress
import json
import math
import os
import re
import secrets
import shlex
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from functools import partial
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from typing import Any, BinaryIO, NoReturn, cast
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.request import HTTPHandler, HTTPSHandler, Request, build_opener, urlopen

from space_smoke.capabilities import (
    CallAnswer,
    DrainPreviewRefused,
    DrainV2Status,
    PausedCaptureRetention,
    PublishedSuspend,
    NodeCliOutcome,
    ControllerLease,
    ControllerPod,
    NodeContainer,
    LimiterProbeOutcome,
    PodNetwork,
    FirewallRulesReadback,
    HeldProcesses,
    NodeServiceContainer,
    TcpProbe,
    TcpTarget,
    AdminNodeGroupView,
    DEDICATED_NODE_TAINT_KEY,
    DedicatedOrgToleration,
    SandboxPodBoundaryRender,
    CensusPublication,
    FencePolicy,
    NodeSnapshot,
    NodeCtlFacetRun,
    NodeCtlIdentity,
    NodeHolds,
    NodeTemplatePresence,
    OccupiedNetworkSlot,
    PendingBackupRow,
    SaWriteOutcome,
    SandboxNodeSlots,
    WhoAmI,
    GuestMetadata,
    TemplateBuildJob,
    TemplateBuildResult,
    TemplateRecipe,
    SandboxPodRender,
    AdminNodeView,
    SandboxResidency,
    SandboxRowState,
    StoppedResidency,
    EncryptedSnapshotObservation,
    ExecutionRow,
    RestoreCallerOutcome,
    SandboxPodView,
    ColdCreatePod,
    ColdCreateSelection,
    ConsoleApiResponse,
    ConsoleServiceResponse,
    DurableLifecycleSandbox,
    EcwCommandResult,
    EcwCreateAttempt,
    EcwCreateNotDelivered,
    EcwDataPlaneNotFound,
    EcwFileEntry,
    EcwFilesystemEvent,
    EcwFilesystemEventType,
    EcwLifecycle,
    EcwPermissionDenied,
    EcwProcess,
    EcwPublicPort,
    EcwSandbox,
    EcwSandboxBusy,
    EcwSandboxDeleteRetryable,
    EcwSandboxInfo,
    EcwSandboxPages,
    EcwSandboxReconcileUnmatched,
    EcwSandboxState,
    EcwSandboxUnavailable,
    EcwWatchHandle,
    KindColdCreateConfig,
    KindWarmPoolConfig,
    NetworkConfig,
    ProcessInfo,
    RetentionSweeperConfig,
    ColdEvictionConfig,
    SnapshotReaperConfig,
    SandboxPodPlacement,
    ScenarioWarmPoolRow,
    SnapshotRecord,
    StorageExchangeOutcome,
    StorageObject,
    StorageRequestResult,
    StorageSession,
    ReconcileQueueRef,
    ReleaseStorageRow,
    RestoreActivation,
    RestoreFailure,
    TransferJobView,
    SnapshotRowFacts,
    TemplateCacheGcConfig,
    WarmPoolCandidate,
    WarmPoolSelection,
)
from space_smoke.credmgr_socket import exchange_token, relay_argv
from space_smoke.drain_v2 import (
    DRAIN_HOLD_FIELD,
    DRAIN_V2_API_ENV_KEYS,
    DRAIN_V2_ENABLED_ENV,
    DRAIN_V2_ENV_KEYS,
    DRAIN_V2_HOOK_KEYS,
    DRAIN_VIEW_FIELD,
    PREVIEW_BUSY_REASON,
    PREVIEW_BUSY_RETRY_SECONDS,
    PREVIEW_BUSY_STATUS,
    RESTORE_SOURCE_PIN_ENV,
    RESTORE_SOURCE_PIN_PROCESSES,
    validate_drain_v2_api_keys,
    validate_drain_v2_api_overrides,
    validate_drain_v2_keys,
    validate_drain_v2_overrides,
    validate_fake_instance_id,
    validate_fake_provider_id,
    validate_restore_source_pin,
)
from space_smoke.environment_placement_gate import (
    GATE_ENV as ENVIRONMENT_PLACEMENT_GATE_ENV,
    POLICY_CACHE_SETTLE_SECONDS,
    POLICY_PATH as RUNTIME_ENVIRONMENTS_POLICY_PATH,
    RUNTIME_UPGRADE_AT_ACTIVATION_ENV,
    RUNTIME_UPGRADE_AT_ACTIVATION_KEY,
    activation_upgrade_left_behind,
)
from space_smoke.execution_environment import (
    ALLOWED_ENVIRONMENTS_ENV,
    BUILDER_ROLE,
    NODE_ROLES,
    WORKER_ROLE,
)
from space_smoke.leader_election import RECONCILER_TICK_ENV
from space_smoke.native import _NO_PROXY, _NoRedirect, _URL_OPEN
from space_smoke.reconcile_queue_gc import (
    GC_ENV_KEYS as RECONCILE_QUEUE_GC_ENV_KEYS,
    validate_marker,
    validate_node_name,
)
from space_smoke.orphaned_sandbox_lost import (
    RECONCILER_ENV_KEYS,
    validate_reconciler_keys,
    validate_reconciler_overrides,
)
from space_smoke.orphaned_restore_pod_gc import (
    GC_ENV_KEYS,
    GC_LOG_NEEDLE,
    PLANTED_ORPHAN_LABEL,
    build_planted_orphan,
    validate_gc_keys,
    validate_gc_overrides,
)
from space_smoke.stopped_replacement import (
    STOPPED_REPLACEMENT_ENV_KEYS,
    parse_doctor_lifecycle,
    validate_stopped_replacement_keys,
    validate_stopped_replacement_overrides,
)
from space_smoke.warm_pool_worker_readiness import (
    NODE_SERVICES_READY_LABEL,
    READINESS_ENV_KEYS as WARM_POOL_READINESS_ENV_KEYS,
    validate_readiness_keys as validate_warm_pool_readiness_keys,
    validate_readiness_overrides as validate_warm_pool_readiness_overrides,
)
from space_smoke.runtime import (
    background,
    CommandExecutor,
    CommandResult,
    REPO_ROOT,
    NoWarmPoolPod,
    ScenarioTimedOut,
    SmokeConfigurationError,
    InconclusiveSmoke,
    cleanup_seconds_left,
    run_concurrently,
)

_DEFAULT_URL_OPEN = _URL_OPEN
_KUBECTL_DEADLINE: contextvars.ContextVar[float | None] = contextvars.ContextVar(
    "space_smoke_kubectl_deadline", default=None
)


class _DeadlineSocketIO(socket.SocketIO):
    """`SocketIO` that refreshes the raw socket timeout from an absolute monotonic
    deadline before every `recv_into`, bounding status lines, headers, chunk-size
    lines, chunk payloads, trailers, and fixed-length bodies alike."""

    def __init__(self, sock: socket.socket, mode: str, deadline: float) -> None:
        super().__init__(sock, mode)
        self._deadline = deadline

    def readinto(self, b: Any) -> int | None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("HTTP response read exceeded deadline")
        sock = getattr(self, "_sock", None)
        if isinstance(sock, socket.socket):
            sock.settimeout(remaining)
        return super().readinto(b)


class _DeadlineSocket:
    """Thin socket wrapper that bounds request writes and hands `http.client` a
    `_DeadlineSocketIO`-backed buffered reader while preserving `_io_refs` so
    keep-alive responses stay open after `AbstractHTTPHandler.do_open` detaches
    `HTTPConnection.sock`."""

    def __init__(self, sock: socket.socket, deadline: float) -> None:
        self._sock = sock
        self._deadline = deadline

    def _refresh(self, phase: str) -> None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(phase)
        self._sock.settimeout(remaining)

    def sendall(self, data: Any, flags: int = 0) -> None:
        view = memoryview(data).cast("B")
        sent = 0
        while sent < len(view):
            self._refresh("HTTP request write exceeded deadline")
            written = self._sock.send(view[sent : sent + 65536], flags)
            if written <= 0:
                raise OSError("socket send returned 0 bytes")
            sent += written

    def makefile(
        self, mode: str = "r", buffering: int | None = None, **kwargs: Any
    ) -> Any:
        if mode == "rb":
            setattr(self._sock, "_io_refs", getattr(self._sock, "_io_refs", 0) + 1)
            bufsize = (
                io.DEFAULT_BUFFER_SIZE
                if buffering is None or buffering <= 0
                else buffering
            )
            return io.BufferedReader(
                _DeadlineSocketIO(self._sock, "rb", self._deadline), bufsize
            )
        return self._sock.makefile(mode, buffering, **kwargs)  # type: ignore[call-overload] # socket.makefile requires Literal mode strings, not forwarded str

    def close(self) -> None:
        self._sock.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sock, name)


class _DeadlineHTTPConnection(HTTPConnection):
    def __init__(self, *args: Any, deadline: float, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._deadline = deadline

    def connect(self) -> None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("HTTP connect exceeded deadline")
        self.timeout = remaining
        super().connect()
        self.sock = cast(Any, _DeadlineSocket(self.sock, self._deadline))


class _DeadlineHTTPSConnection(HTTPSConnection):
    def __init__(self, *args: Any, deadline: float, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._deadline = deadline

    def connect(self) -> None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("HTTPS connect exceeded deadline")
        self.timeout = remaining
        HTTPConnection.connect(self)
        raw_sock = self.sock
        try:
            remaining = self._deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("HTTPS handshake exceeded deadline")
            raw_sock.settimeout(remaining)
            tunnel_host: str | None = getattr(self, "_tunnel_host", None)
            server_hostname = tunnel_host if tunnel_host else self.host
            tls_sock = self._context.wrap_socket(
                raw_sock, server_hostname=server_hostname
            )
        except BaseException:
            raw_sock.close()
            self.sock = cast(Any, None)
            raise
        self.sock = cast(Any, _DeadlineSocket(tls_sock, self._deadline))


class _DeadlineHTTPHandler(HTTPHandler):
    def __init__(self, deadline: float) -> None:
        super().__init__()
        self._deadline = deadline

    def http_open(self, req: Request) -> Any:
        return self.do_open(
            cast(Any, partial(_DeadlineHTTPConnection, deadline=self._deadline)), req
        )


class _DeadlineHTTPSHandler(HTTPSHandler):
    def __init__(self, deadline: float) -> None:
        super().__init__()
        self._deadline = deadline

    def https_open(self, req: Request) -> Any:
        return self.do_open(
            cast(Any, partial(_DeadlineHTTPSConnection, deadline=self._deadline)),
            req,
            context=getattr(self, "_context", None),
        )


def _open_with_deadline(
    request: Request, *, timeout: float, deadline: float | None
) -> Any:
    """Open `request` with proxy bypass and redirect refusal, enforcing `deadline`
    across connect, TLS handshake, request write, framing, and body reads unless
    a unit test monkeypatched `_URL_OPEN`."""

    if deadline is None or _URL_OPEN is not _DEFAULT_URL_OPEN:
        return _URL_OPEN(request, timeout=timeout)
    call_deadline = min(time.monotonic() + timeout, deadline)
    remaining = call_deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("HTTP request exceeded deadline")
    opener = build_opener(
        _NO_PROXY,
        _NoRedirect(),
        _DeadlineHTTPHandler(call_deadline),
        _DeadlineHTTPSHandler(call_deadline),
    )
    return opener.open(request, timeout=remaining)

def _is_unscheduled_backlog_pod(item: Mapping[str, Any]) -> bool:
    """Mirror `crates/l40_api/substrate/kubernetes/src/unscheduled_pods.rs::is_unscheduled_backlog_pod`."""

    metadata = item.get("metadata")
    if isinstance(metadata, Mapping) and metadata.get("deletionTimestamp"):
        return False
    spec = item.get("spec")
    if isinstance(spec, Mapping) and (spec.get("nodeName") or spec.get("schedulingGates")):
        return False
    status = item.get("status")
    if isinstance(status, Mapping):
        if status.get("phase") in ("Succeeded", "Failed"):
            return False
        conditions = status.get("conditions")
        if isinstance(conditions, list) and any(
            isinstance(condition, Mapping)
            and condition.get("type") == "PodScheduled"
            and condition.get("status") == "False"
            and condition.get("reason") == "Unschedulable"
            for condition in conditions
        ):
            return False
    return True


KIND_NAMESPACE = "space"
# The API creates sandbox pods in their own namespace, apart from the control
# plane (`k8s.sandboxNamespace` in the Kind charts), where the
# space-sandbox-network-policy chart's NetworkPolicies confine them.
# Everything else the harness reads or mutates stays in KIND_NAMESPACE.
KIND_SANDBOX_NAMESPACE = "sandboxes"
KIND_BOOTSTRAP_POST_API_TIMEOUT_SECONDS = 2400
# Longer than the 30-minute scenario budget plus a full controller rollout.
# A crashed owner eventually expires, while a live scenario cannot be taken
# over before its body-level restore and release have had time to finish.
# A holder with a longer budget asks for a longer Lease.
RETENTION_MUTATION_LEASE_DURATION_SECONDS = 3600


def _serialize_network_config(
    network: NetworkConfig,
) -> dict[str, object]:
    """Return the shared SDK/raw-create network body."""

    network_options: dict[str, object] = {}
    if network.allow_public_traffic is not None:
        network_options["allow_public_traffic"] = network.allow_public_traffic
    if network.allow_out:
        network_options["allow_out"] = list(network.allow_out)
    if network.deny_out:
        network_options["deny_out"] = list(network.deny_out)
    return network_options


# A sandbox-manager snapshot name, as `space-sbxmgr snapshot` prints it.
_NODE_SNAPSHOT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")


def _preview_busy_retry_after(status: int, headers: Any, detail: str) -> float | None:
    """Seconds to wait before asking for a drain preview again, when the
    admin API's answer is the node busy with another drain call; None for
    any other answer. Classified by the answer's status and `reason`, never
    its message."""

    if status != PREVIEW_BUSY_STATUS:
        return None
    try:
        body = json.loads(detail)
    except ValueError:
        return None
    if not isinstance(body, dict) or body.get("reason") != PREVIEW_BUSY_REASON:
        return None
    value = None if headers is None else headers.get("Retry-After")
    try:
        return max(1.0, float(value)) if value is not None else 1.0
    except ValueError:
        return 1.0


def _call_answer(status: int, headers: Any, raw: bytes) -> CallAnswer:
    """An HTTP answer as `CallAnswer` carries it."""

    try:
        body = json.loads(raw) if raw else {}
    except ValueError:
        body = {"raw": raw[:2000].decode(errors="replace")}
    return CallAnswer(
        status=status,
        retry_after=None if headers is None else headers.get("Retry-After"),
        body=body if isinstance(body, dict) else {"value": body},
    )


def _require_ok(result: CommandResult, action: str) -> str:
    if result.returncode != 0:
        raise RuntimeError(
            f"{action} failed ({result.returncode}): {result.detail() or '<no output>'}"
        )
    return result.stdout


def _env_literals(
    entries: Any, keys: Sequence[str], *, owner: str, value_from_refusal: str
) -> dict[str, str | None]:
    """The literal each key holds in a container's `env` entries, None if unset.

    A `valueFrom` entry for a key is refused, naming `owner`, with the
    caller's reason.
    """

    standing: dict[str, str | None] = {key: None for key in keys}
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("name") not in standing:
            continue
        if "valueFrom" in entry:
            raise SmokeConfigurationError(
                f"{entry['name']} on {owner} is a valueFrom reference{value_from_refusal}"
            )
        value = entry.get("value")
        standing[entry["name"]] = value if isinstance(value, str) else ""
    return standing


def _truthy_default(value: str | None, default: bool) -> bool:
    """Match cluster-controller's accepted boolean environment vocabulary."""

    if value in {"1", "true", "True", "TRUE"}:
        return True
    if value in {"0", "false", "False", "FALSE"}:
        return False
    return default


def _kube_timestamp(value: datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _parse_kube_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise SmokeConfigurationError(
            "existing retention controller mutation Lease has no safe timestamp"
        )
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise SmokeConfigurationError(
            "existing retention controller mutation Lease has an invalid timestamp"
        ) from error
    if parsed.tzinfo is None:
        raise SmokeConfigurationError(
            "existing retention controller mutation Lease has a naive timestamp"
        )
    return parsed.astimezone(UTC)


def _lease_document(output: str) -> dict[str, object]:
    try:
        document = json.loads(output)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError(
            "retention controller mutation Lease returned invalid JSON"
        ) from error
    if not isinstance(document, dict):
        raise SmokeConfigurationError(
            "retention controller mutation Lease returned a non-object"
        )
    return document


def _lease_annotations(document: Mapping[str, object]) -> Mapping[str, object]:
    metadata = document.get("metadata")
    annotations = metadata.get("annotations") if isinstance(metadata, dict) else None
    return annotations if isinstance(annotations, dict) else {}


def _require_limiter_env_keys(values: Mapping[str, object]) -> None:
    from space_smoke.rate_limiters import LIMITER_ENV_KEYS

    unknown = sorted(set(values) - set(LIMITER_ENV_KEYS))
    if unknown:
        raise ValueError(f"refusing non-limiter public API env keys: {unknown}")


def _recorded_limiter_env(recorded: str) -> dict[str, str | None]:
    """The standing limiter env a Lease recorded, refused unless every entry is restorable."""

    try:
        standing = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded limiter env is not JSON") from error
    if not isinstance(standing, dict) or not all(
        value is None or (isinstance(value, str) and (not value or _LIMITER_ENV_VALUE.fullmatch(value)))
        for value in standing.values()
    ):
        raise SmokeConfigurationError("the recorded limiter env holds a value a restore cannot write")
    _require_limiter_env_keys(standing)
    return standing


def _recorded_paused_scheduler_nodes(recorded: str) -> list[str]:
    """The paused `kube-scheduler` node list a Lease recorded, deduplicated and DNS-validated."""

    try:
        parsed_nodes = json.loads(recorded)
    except ValueError as error:
        raise SmokeConfigurationError("the recorded paused scheduler node list is not JSON") from error
    if not isinstance(parsed_nodes, list) or not all(
        isinstance(item, str) and item for item in parsed_nodes
    ):
        raise SmokeConfigurationError(
            "the recorded paused scheduler node list is not a list of node names"
        )
    return list(dict.fromkeys(_kube_node_name(item) for item in parsed_nodes))


def _recorded_orphaned_run_metadata(recorded: str) -> list[dict[str, str]]:
    """The orphaned sandbox metadata list a Lease recorded, validated and deduplicated."""

    try:
        parsed = json.loads(recorded)
    except ValueError as error:
        raise SmokeConfigurationError("the recorded orphaned run metadata is not JSON") from error
    if not isinstance(parsed, list) or not parsed:
        raise SmokeConfigurationError(
            "the recorded orphaned run metadata is not a non-empty list"
        )
    deduped: list[dict[str, str]] = []
    seen: set[tuple[tuple[str, str], ...]] = set()
    for entry in parsed:
        if not isinstance(entry, dict) or not entry:
            raise SmokeConfigurationError(
                "the recorded orphaned run metadata holds a non-mapping entry"
            )
        normalized: dict[str, str] = {}
        for key, value in entry.items():
            if (
                not isinstance(key, str)
                or not key
                or len(key) > 128
                or not isinstance(value, str)
                or not value
                or len(value) > 128
            ):
                raise SmokeConfigurationError(
                    "the recorded orphaned run metadata holds an invalid key or value"
                )
            normalized[key] = value
        signature = tuple(sorted(normalized.items()))
        if signature not in seen:
            seen.add(signature)
            deduped.append(normalized)
    return deduped


def _recorded_environment_placement_gate(recorded: str) -> dict[str, str | None]:
    """The standing gate literals a Lease recorded, refused unless every entry is restorable."""

    try:
        standing = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded environment placement gate is not JSON") from error
    gate_keys = {f"{target}:{ENVIRONMENT_PLACEMENT_GATE_ENV}" for target in ("api", "admin-api", "controller")}
    allowed = gate_keys | {RUNTIME_UPGRADE_AT_ACTIVATION_KEY}

    def _entry_ok(key: str, value: object) -> bool:
        if key == RUNTIME_UPGRADE_AT_ACTIVATION_KEY:
            return value is None or (isinstance(value, str) and not activation_upgrade_left_behind(value))
        return value is None or (isinstance(value, str) and value.strip().lower() == "off")

    if (
        not isinstance(standing, dict)
        or not standing
        or not set(standing) <= allowed
        or not all(_entry_ok(key, value) for key, value in standing.items())
    ):
        raise SmokeConfigurationError(
            "the recorded environment placement gate holds an entry a restore cannot write"
        )
    return standing


def _check_firewall_rules_env(values: Mapping[str, str | None]) -> None:
    for key, value in values.items():
        accepts = FIREWALL_RULES_ENV_KEYS.get(key)
        if accepts is None:
            raise ValueError(f"refusing non-firewall-rules env key {key!r}")
        if value is not None and (not isinstance(value, str) or not accepts(value)):
            raise ValueError(f"refusing firewall rules env value {value!r} for {key}")


def _recorded_firewall_rules_env(recorded: str) -> dict[str, str | None]:
    """The standing firewall rules settings a Lease recorded, refused unless every entry is restorable."""

    try:
        standing = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded firewall rules settings are not JSON") from error
    if not isinstance(standing, dict) or not standing:
        raise SmokeConfigurationError("the recorded firewall rules settings are not a mapping")
    try:
        _check_firewall_rules_env(standing)
    except ValueError as error:
        raise SmokeConfigurationError(
            f"the recorded firewall rules settings hold an entry a restore cannot write: {error}"
        ) from error
    return standing


def _check_guarded_policy_writes_env(values: Mapping[str, str | None]) -> None:
    for key, value in values.items():
        if key not in GUARDED_POLICY_WRITES_ENV_KEYS:
            raise ValueError(f"refusing non-guarded-policy-writes env key {key!r}")
        if value is not None and (not isinstance(value, str) or value not in _GUARDED_POLICY_WRITES_VALUES):
            raise ValueError(f"refusing guarded policy writes env value {value!r} for {key}")


def _recorded_guarded_policy_writes_env(recorded: str) -> dict[str, str | None]:
    """The standing guarded policy write settings a Lease recorded, refused unless every entry is restorable."""

    try:
        standing = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded guarded policy write settings are not JSON") from error
    if not isinstance(standing, dict) or not standing:
        raise SmokeConfigurationError("the recorded guarded policy write settings are not a mapping")
    try:
        _check_guarded_policy_writes_env(standing)
    except ValueError as error:
        raise SmokeConfigurationError(
            f"the recorded guarded policy write settings hold an entry a restore cannot write: {error}"
        ) from error
    return standing


def _recorded_template_campaign_env(recorded: str) -> dict[str, str | None]:
    """The standing campaign settings a Lease recorded, refused unless every entry is restorable."""

    try:
        standing = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded template campaign settings are not JSON") from error
    if (
        not isinstance(standing, dict)
        or not standing
        or not set(standing) <= set(TEMPLATE_CAMPAIGN_ENV_KEYS)
        or not all(value is None or value in TEMPLATE_CAMPAIGN_ENV_VALUES for value in standing.values())
    ):
        raise SmokeConfigurationError("the recorded template campaign settings hold an entry a restore cannot write")
    return standing


_NETWORK_POOL_MAX_SLOTS_SYNTAX = re.compile(r"\+?[0-9]+")


def _network_pool_max_slots_count(value: object) -> int | None:
    """The count node-manager reads from the env literal, or None if it would refuse it.

    Mirrors `env_u32` in node-manager's `run.rs`: the value is trimmed, an
    empty one is unset (the default), and the rest is `u32` syntax, so `0300`
    and `+300` both read as 300. The literal itself is kept for the restore.
    """

    if value is None:
        return DEFAULT_NETWORK_POOL_MAX_SLOTS
    if not isinstance(value, str):
        return None
    trimmed = value.strip()
    if not trimmed:
        return DEFAULT_NETWORK_POOL_MAX_SLOTS
    if not _NETWORK_POOL_MAX_SLOTS_SYNTAX.fullmatch(trimmed):
        return None
    count = int(trimmed)
    return count if 1 <= count <= 16_383 else None


def _valid_network_pool_max_slots_literal(value: object) -> bool:
    return _network_pool_max_slots_count(value) is not None


def expected_worker_network_pool_capacity(value: str | None) -> int:
    """The per-worker network-slot capacity `node-manager` advertises for `value`."""

    count = _network_pool_max_slots_count(value)
    if count is None:
        raise SmokeConfigurationError(f"invalid worker network-slot literal {value!r}")
    return count


def _recorded_network_pool_max_slots(recorded: str) -> tuple[str | None, dict[str, int]]:
    """The standing worker slot-pool env and per-node counts a Lease recorded."""

    try:
        payload = json.loads(recorded)
    except json.JSONDecodeError as error:
        raise SmokeConfigurationError("the recorded worker network-slot setting is not JSON") from error
    if not isinstance(payload, dict) or set(payload) != {"env", "capacities"}:
        raise SmokeConfigurationError("the recorded worker network-slot setting is malformed")
    env = payload["env"]
    capacities = payload["capacities"]
    if (
        not _valid_network_pool_max_slots_literal(env)
        or not isinstance(capacities, dict)
        or not capacities
        or not all(
            isinstance(node, str)
            and bool(node)
            and isinstance(count, int)
            and not isinstance(count, bool)
            and count > 0
            for node, count in capacities.items()
        )
    ):
        raise SmokeConfigurationError("the recorded worker network-slot setting holds an invalid value")
    expected = expected_worker_network_pool_capacity(env)
    if any(count != expected for count in capacities.values()):
        raise SmokeConfigurationError(
            f"the recorded worker network-slot setting disagrees between env {env!r} "
            f"(produces {expected}) and capacities {capacities!r}"
        )
    return env, {str(node): int(count) for node, count in capacities.items()}


def _check_forward_rules_label_env(key: str, value: str | None) -> None:
    """Refuse a key or value the forward rules label scenario has no use for."""

    if key == FORWARD_RULES_PUBLISH_ENV:
        allowed = value in ("true", "false")
    elif key == FORWARD_RULES_SHIM_PATH_ENV:
        allowed = value in (FORWARD_RULES_INSTALLED_SHIM, FORWARD_RULES_SMOKE_SHIM_LINK)
    elif key == FORWARD_RULES_ASSUME_HOOK_ENV:
        allowed = value is None or bool(re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", value))
    else:
        raise ValueError(f"refusing worker node-ctl env key {key!r}")
    if not allowed:
        raise ValueError(f"refusing {key}={value!r} on the worker node-ctl DaemonSet")


def _node_ctl_poll_interval_seconds(args: Sequence[object]) -> int:
    """node-ctl's poll interval from its container command and args; the default when none is given."""

    given = [str(arg)[len(NODE_CTL_POLL_INTERVAL_ARG):] for arg in args if str(arg).startswith(NODE_CTL_POLL_INTERVAL_ARG)]
    if not given:
        return NODE_CTL_DEFAULT_POLL_INTERVAL_SECONDS
    if len(given) > 1 or not given[0].isdigit() or int(given[0]) < 1:
        raise SmokeConfigurationError(f"node-ctl has an unreadable poll interval: {given}")
    return int(given[0])


def _has_lease_holder_marker(document: Mapping[str, object], annotation_key: str) -> bool:
    # The marker carries the holder that stamped it, so a marker left behind
    # by a dead holder doesn't vouch for a later holder that kept it.
    marker = _lease_annotations(document).get(annotation_key)
    spec = document.get("spec")
    holder = spec.get("holderIdentity") if isinstance(spec, dict) else None
    return isinstance(marker, str) and bool(marker) and marker == holder


def _is_slot_pool_node_manager_lease(document: Mapping[str, object]) -> bool:
    return _has_lease_holder_marker(document, NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION)


def _is_warm_pool_readiness_controller_lease(document: Mapping[str, object]) -> bool:
    return _has_lease_holder_marker(document, CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION)


def _append_lease_annotation_ops(
    patch: list[dict[str, object]],
    metadata: Mapping[str, object],
    annotations: Mapping[str, str | None] | None,
) -> None:
    if not annotations:
        return
    existing = metadata.get("annotations")
    existing = existing if isinstance(existing, dict) else None
    for key, value in annotations.items():
        path = f"/metadata/annotations/{_json_pointer_token(key)}"
        if value is None:
            if existing is not None and key in existing:
                patch.append({"op": "remove", "path": path})
            continue
        if existing is None:
            patch.append({"op": "add", "path": "/metadata/annotations", "value": {}})
            existing = {}
        patch.append({"op": "add", "path": path, "value": value})


def _holder_process_gone(holder: object) -> bool:
    """True only for a holder that was a process of this user on this host and has exited.

    A smoke killed mid-fault leaves its Lease live for the full duration; a
    successor that can prove the holder dead need not wait that out. Any doubt
    (another host or user, a malformed identity, a live or reused pid) is
    treated as alive.
    """

    if not isinstance(holder, str):
        return False
    fields = dict(part.partition("=")[::2] for part in holder.split(";"))
    pid = fields.get("pid", "")
    if (
        fields.get("uid") != str(os.getuid())
        or fields.get("host") != socket.gethostname()
        or not pid.isdigit()
    ):
        return False
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


def _json_pointer_token(key: str) -> str:
    return key.replace("~", "~0").replace("/", "~1")


def _json_pointer_get(document: Mapping[str, Any], pointer: str) -> object | None:
    """The value at a JSON pointer of plain keys, None if any step is absent."""

    value: object = document
    for token in pointer.split("/")[1:]:
        if not isinstance(value, dict) or token not in value:
            return None
        value = value[token]
    return value


@dataclass(frozen=True)
class _RolloutPace:
    """A Deployment's identity and the pace fields it stood at before a fast rollout (None: unset)."""

    uid: str
    standing: Mapping[str, object | None]


_FAST_ROLLOUT_FIELDS = frozenset({"/spec/minReadySeconds", "/spec/strategy/rollingUpdate/maxSurge"})


def _fast_pace(deployment: Mapping[str, Any]) -> dict[str, object]:
    """The pace fields a fast rollout writes on this Deployment, and their values."""

    fast: dict[str, object] = {"/spec/minReadySeconds": 0}
    if (deployment["spec"].get("strategy") or {}).get("type") == "RollingUpdate":
        fast["/spec/strategy/rollingUpdate/maxSurge"] = FAST_ROLLOUT_MAX_SURGE
    return fast


def _holds_fast_value(deployment: Mapping[str, Any], pointer: str, fast: Mapping[str, object]) -> bool:
    if pointer not in fast:
        return False
    live = _json_pointer_get(deployment, pointer)
    # The apiserver omits a zero `minReadySeconds`.
    return live == fast[pointer] or (live is None and fast[pointer] == 0)


def _fast_rollout_record(text: str, owner: str) -> dict[str, object | None]:
    try:
        record = json.loads(text)
    except json.JSONDecodeError:
        record = None
    if not isinstance(record, dict) or not set(record) <= _FAST_ROLLOUT_FIELDS or not all(
        value is None
        or (isinstance(value, int) and not isinstance(value, bool) and value >= 0)
        or (isinstance(value, str) and re.fullmatch(r"\d+%?", value))
        for value in record.values()
    ):
        raise SmokeConfigurationError(
            f"{owner} carries an unreadable {FAST_ROLLOUT_STANDING_ANNOTATION} record: {text!r}"
        )
    return record


def _lease_parts(
    document: Mapping[str, object],
) -> tuple[dict[str, object], dict[str, object]]:
    metadata = document.get("metadata")
    spec = document.get("spec")
    if not isinstance(metadata, dict) or not isinstance(spec, dict):
        raise SmokeConfigurationError(
            "retention controller mutation Lease is missing metadata or spec"
        )
    if not isinstance(metadata.get("uid"), str) or not isinstance(
        metadata.get("resourceVersion"), str
    ):
        raise SmokeConfigurationError(
            "retention controller mutation Lease is missing its ownership fence"
        )
    return metadata, spec


# psql prints a DML command tag after the returned rows even under `-tA`.
# Anchored and case-sensitive: these are psql's own tags, and a returned
# *value* that happened to start with the word would be lower-case data.
_PSQL_COMMAND_TAG = re.compile(r"^(INSERT|UPDATE|DELETE|SELECT|MERGE)\b")


def _sql_uuid(value: str) -> str:
    """Refuse anything that is not a bare UUID before it reaches SQL."""

    import uuid as _uuid

    return str(_uuid.UUID(value))


def _sql_identifier_ish(value: str) -> str:
    """Refuse artifact kinds outside the closed lowercase vocabulary."""

    if not value or not all(ch.isalnum() or ch == "_" for ch in value):
        raise ValueError(f"unexpected artifact kind: {value!r}")
    return value


def _sql_uuid_list(values: Sequence[str]) -> str:
    if not values:
        raise ValueError("refusing an empty id list")
    return ", ".join(f"'{_sql_uuid(value)}'" for value in values)


# Two non-ready k8s nodes, each with a 25 h-old live ref; the live one also
# holds a 25 h-old dead letter and a 1 h-old one (`space_smoke.reconcile_queue_gc`).
RECONCILE_QUEUE_GC_SEED_SQL = """\
BEGIN;
INSERT INTO nodes (id, role, managed_by, state)
VALUES ('{live_id}', 'worker', 'k8s', 'registered'),
       ('{gone_id}', 'worker', 'k8s', 'registered');
INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid)
VALUES ('{live_id}', '{live_name}', '{marker}'),
       ('{gone_id}', '{gone_name}', '{marker}');
INSERT INTO node_reconcile_queue (node_id, facet, element, requested_at, updated_at, dead_at, dead_reason)
VALUES ('{live_id}', 'node-status', '', NOW() - INTERVAL '25 hours', NOW() - INTERVAL '25 hours', NULL, ''),
       ('{gone_id}', 'node-status', '', NOW() - INTERVAL '25 hours', NOW() - INTERVAL '25 hours', NULL, ''),
       ('{live_id}', 'sandbox-inventory', '', NOW() - INTERVAL '25 hours', NOW() - INTERVAL '25 hours',
        NOW() - INTERVAL '25 hours', '{marker}'),
       ('{live_id}', 'template-inventory', '', NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour',
        NOW() - INTERVAL '1 hour', '{marker}');
-- Read inside the transaction: once it commits, a GC tick may prune the rows
-- the scenario seeded for it to prune before a later read could count them.
SELECT node_id, facet, dead_at IS NOT NULL FROM node_reconcile_queue
 WHERE node_id IN ('{live_id}', '{gone_id}') ORDER BY 1, 2;
COMMIT;
"""



def _reconcile_queue_refs(out: str) -> list[ReconcileQueueRef]:
    """`node_id|facet|dead` rows from tuples-only psql output.

    Only three-field lines are rows; psql also prints each statement's command
    tag (`BEGIN`, `INSERT 0 2`, `COMMIT`) in a transaction.
    """

    refs = []
    for line in out.splitlines():
        fields = line.strip().split("|")
        if len(fields) == 3 and fields[0]:
            refs.append(ReconcileQueueRef(node_id=fields[0], facet=fields[1], dead=fields[2] == "t"))
    return refs

# Oldest-first so [0] is the pin target the retention scenario manufactures.
READY_FULL_SNAPSHOTS_SQL = """\
SELECT s.id,
       COALESCE(s.local_artifact_id::text, ''),
       COALESCE(s.artifact_kind, ''),
       COALESCE(location.storage_connection_string, ''),
       location.storage_location_count
  FROM snapshots s
  LEFT JOIN LATERAL (
       SELECT CASE WHEN COUNT(*) = 1
                   THEN MIN(storage_connection_string)
              END AS storage_connection_string,
              COUNT(*) AS storage_location_count
         FROM snapshot_storage_locations
        WHERE snapshot_id = s.id
  ) location ON TRUE
 WHERE s.sandbox_id = '{sandbox_id}'
   AND s.state = 'ready' AND s.type = 'full'
 ORDER BY s.timestamp ASC, s.id ASC;
"""

# Matches only a still-suspended row: the manufactured stale pin must never
# land on a sandbox that woke mid-scenario.
PIN_CURRENT_ARTIFACT_SQL = """\
UPDATE sandboxes
   SET current_local_artifact_id = '{artifact_id}',
       current_local_artifact_kind = '{artifact_kind}',
       current_local_artifact_origin = 'suspend'
 WHERE id = '{sandbox_id}' AND lifecycle = 'suspended'
 RETURNING id;
"""

SNAPSHOT_EXISTS_SQL = "SELECT 1 FROM snapshots WHERE id = '{snapshot_id}';"

# Fault injection for the claim-before-delete protocol: durably claim a row
# exactly the way `claim_prune` commits it, then vanish — the crashed-claimer
# state the sweeper must rediscover and finish forward. Guarded on
# state='ready' so a doubly-applied injection reads as "no row updated"
# rather than silently re-marking.
MARK_SNAPSHOT_DELETING_SQL = """\
UPDATE snapshots
   SET state = 'deleting'
 WHERE id = '{snapshot_id}' AND state = 'ready'
 RETURNING id;
"""

DELETING_SNAPSHOTS_SQL = """\
SELECT id FROM snapshots
 WHERE sandbox_id = '{sandbox_id}' AND state = 'deleting';
"""

KIND_CONTROLLER_SELECTOR = "app.kubernetes.io/name=space-cluster-controller"
# The cluster-controller's leadership Lease, container and readiness marker
# (crates/l40_api/cluster/controller/server/src/leader_election.rs and the
# space-cluster-controller-local chart).
CONTROLLER_LEASE_NAME = "cluster-controller"
CONTROLLER_CONTAINER = "cluster-controller"
CONTROLLER_READINESS_MARKER = "/tmp/space-cluster-controller-ready"
# The leader-election kill switch: on unless one of these values turns it off
# (truthy_default in crates/l40_api/cluster/controller/server/src/env_config.rs).
LEADER_ELECTION_ENV = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_ENABLED"
LEADER_ELECTION_FALSE_VALUES = frozenset({"0", "false", "False", "FALSE"})
# The liveness-budget and lease-TTL test hooks the brownout scenario scopes to
# its own run (LEASE_FAILURE_GRACE_TEST_ENV and LEASE_TTL_TEST_ENV in
# leader_election.rs), the two controller env keys the leader-election
# operations write, always together. Inert unless the `test-hooks` feature is
# compiled in.
LIVENESS_BUDGET_ENV = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_LEASE_FAILURE_GRACE_SECS"
LEASE_TTL_ENV = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_LEASE_TTL_SECS"
# The bound on each request the brownout scenario's cleanup makes; its time
# plan is in space_smoke/leader_election.py. The mutation Lease's release uses
# it for every caller: a release request that outlasts it has stalled.
CLEANUP_REQUEST_SECONDS = 8.0
# The bound on each admin request that mints, lists or revokes a run-scoped
# ECW key. The suite runner mints and revokes its key with them, so a stalled
# request fails the suite's start or end instead of holding it.
API_KEY_REQUEST_SECONDS = 30.0
# How long a revoke keeps looking for a key whose create got no reply or a
# server error. The server may still commit it after the client gave up, and a
# key nobody holds the secret of is still a live credential until it is
# revoked.
API_KEY_CREATE_SETTLE_SECONDS = 30.0
# The org and user a run-scoped ECW key acts as unless a scenario names its
# own: the seeded Local organization and its service user.
SMOKE_API_KEY_ORG_ID = "00000000-0000-0000-0000-000000000001"
SMOKE_API_KEY_USER_ID = "00000000-0000-0000-0000-000000000010"
# What `KindHarness.isolation_shortfall` reports.
REMOTE_API = "remote_api"
UNPINNED_CLUSTER = "unpinned_cluster"
_API_KEY_SECRET = re.compile(r"[0-9a-f]{64}")


def run_api_key_name(purpose: str) -> str:
    """A name for one run-scoped ECW key that no other run's key carries.

    Chosen before the key exists, so its revoke can be armed before the
    create is sent.
    """

    return f"space-smoke-{purpose}-{secrets.token_hex(8)}"


_LIVENESS_BUDGET_VALUE = re.compile(r"[1-9][0-9]{0,3}")
# A third contender: the controller's own pod template under the API's
# ServiceAccount, which carries the substrate's pod and node RBAC but no
# `leases` grant, so its substrate builds and every lease call is a 403. It
# gets its own `app.kubernetes.io/name`, so no selector of the healthy
# Deployment's, nor KIND_CONTROLLER_SELECTOR, overlaps it. It is a bare Pod
# bound to a healthy replica's node, and an init container holds it until the
# scenario opens a gate file through the node's CRI, so it is placed while the
# healthy replicas roll and released once one of them has renewed the Lease.
REFUSED_CONTENDER_NAME = "space-cluster-controller-refused"
BUDGET_CONTENDER_NAME = "space-cluster-controller-budget"
REFUSED_CONTENDER_SELECTOR = f"app.kubernetes.io/name={REFUSED_CONTENDER_NAME}"
REFUSED_CONTENDER_SERVICE_ACCOUNT = "space-api"
REFUSED_CONTENDER_GATE_CONTAINER = "space-smoke-gate"
REFUSED_CONTENDER_GATE_DIR = "/space-smoke-gate"
# The chain that cuts one controller pod off from the apiserver, in that pod's
# own network namespace: a REJECT with a TCP reset for the `kubernetes`
# Service's ClusterIP and for each of its endpoints, so the pod's apiserver
# calls fail as they do through a ClusterIP with no apiserver behind it.
# Removing it needs nothing but its name.
APISERVER_CUT_CHAIN = "SPACE-SMOKE-APISERVER-CUT"
# Node services run one DaemonSet per service per role, as production's do
# (infra/space/kind/lib/node-services.sh). Every pod carries its node role as
# `app.kubernetes.io/name` (space-worker or space-builder) and its service as
# `app.kubernetes.io/component`, and its container is named after the service
# (infra/space/kind/charts/space-node-service). Logs and environment are read
# from the service that owns them.
KIND_WORKER_ROLE = "space-worker"
KIND_BUILDER_ROLE = "space-builder"
NODE_SANDBOX_MANAGER = "sandbox-manager"
NODE_MANAGER = "node-manager"
# The OTLP metric export interval and the SDKs' default for it
# (docs/observability.md).
OTEL_METRIC_EXPORT_INTERVAL_ENV = "OTEL_METRIC_EXPORT_INTERVAL"
OTEL_METRIC_EXPORT_DEFAULT_SECONDS = 10.0
NODE_TEMPLATE_MANAGER = "template-manager"
NODE_VOLUME_MANAGER = "volume-manager"
NODE_CTL = "node-ctl"
NODE_API = "node-api"
# The worker node-ctl DaemonSet (release `space`) and the one env key the
# unanswered-template scenario may set on it, read once at start
# (`unanswered_template_evict_after` in node-ctl's facets/unanswered_templates.rs).
WORKER_NODE_CTL_DAEMONSET = f"space-{NODE_CTL}"
UNANSWERED_TEMPLATE_EVICT_AFTER_ENV = "SPACE_NODECTL_UNANSWERED_TEMPLATE_EVICT_AFTER_SECS"
UNANSWERED_TEMPLATE_EVICT_AFTER_BOUNDS = (10, 600)
# node-ctl's egress forward rules label settings on the worker node-ctl
# DaemonSet, each read once at start
# (crates/l40_api/node/ctl/server/src/egress_forward_rules_label.rs). The
# chart renders the first two; the third is a test hook naming one worker.
FORWARD_RULES_PUBLISH_ENV = "SPACE_NODECTL_PUBLISH_EGRESS_FORWARD_RULES_LABEL"
FORWARD_RULES_SHIM_PATH_ENV = "SPACE_NODECTL_SHIM_CAPABILITIES_PATH"
FORWARD_RULES_ASSUME_HOOK_ENV = "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED"
FORWARD_RULES_LABEL_ENV_KEYS = (FORWARD_RULES_PUBLISH_ENV, FORWARD_RULES_SHIM_PATH_ENV, FORWARD_RULES_ASSUME_HOOK_ENV)
# The shim install-shim.sh puts on each worker, and a smoke-owned link to it
# beside it, in the directory node-ctl mounts from the host.
FORWARD_RULES_INSTALLED_SHIM = "/usr/local/lib/space/containerd-shim-space-v2"
FORWARD_RULES_SMOKE_SHIM_LINK = "/usr/local/lib/space/space-smoke-forward-rules-shim"
# node-ctl's `--poll-interval-secs` and its default (`DEFAULT_NODE_CTL_POLL_INTERVAL`).
NODE_CTL_POLL_INTERVAL_ARG = "--poll-interval-secs="
NODE_CTL_DEFAULT_POLL_INTERVAL_SECONDS = 60
# The node-manager DaemonSets (worker and builder), on which the
# execution-environment admission may set `ALLOWED_ENVIRONMENTS_ENV`
# (`space_smoke/execution_environment.py`).
NODE_MANAGER_DAEMONSETS = (f"space-{NODE_MANAGER}", f"space-builder-{NODE_MANAGER}")
# Four hours: longer than the longest budget of a scenario that holds the
# admission (230 minutes, its cleanup included).
NODE_MANAGER_MUTATION_LEASE_DURATION_SECONDS = 4 * 3600
NODE_TEMPLATE_PRESENCE_PREFIX = "space.pplx.net/template-build-"
# The node services that read the object store, by DaemonSet and the
# container that does: each holds the store's static keys in
# `SPACE_KIND_STORAGE_CREDENTIALS=static` only, and exchanges its credentials
# through credential-manager otherwise.
STORAGE_CREDENTIAL_DAEMONSETS = (
    ("space-volume-manager", NODE_VOLUME_MANAGER, "worker volume-manager"),
    ("space-builder-volume-manager", NODE_VOLUME_MANAGER, "builder volume-manager"),
    ("space-builder-build-manager", "build-manager", "build-manager"),
)
OBJECT_STORE_STATIC_KEYS = (
    "SPACE_OBJECT_STORE_STATIC_ACCESS_KEY_ID",
    "SPACE_OBJECT_STORE_STATIC_SECRET_ACCESS_KEY",
)
# The Kind-only operator shell on every sandbox worker and builder
# (infra/space/kind/charts/space-node-debug): the stand-in for the node host's
# root shell, where the on-node CLIs, btrfs, dmsetup, cryptsetup and ctr run
# against the node's /space and containerd. No service container is given a
# tool, an identity or a privilege for the harness's sake.
KIND_NODE_SHELL_SELECTOR = "app.kubernetes.io/name=space-node-debug"
KIND_NODE_SHELL_CONTAINER = "shell"
OPERATOR_SSH_CA_SECRET = "space-operator-ssh-ca"
# $1: the CA's private key, base64. $2: the sandbox. Each login is a new
# connection, so the second one starts with spaced already stopped.
_OPERATOR_LOGIN_SCRIPT = r"""
set -eu
umask 077
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
printf %s "$1" | base64 -d > "$dir/ca"
ssh-keygen -q -t ed25519 -N '' -f "$dir/key"
for name in uncertified wrong-principal; do cp "$dir/key" "$dir/$name"; done
cp "$dir/key.pub" "$dir/wrong-principal.pub"
ssh-keygen -q -s "$dir/ca" -I space-smoke -n space-operator -V -1m:+5m "$dir/key.pub"
ssh-keygen -q -s "$dir/ca" -I space-smoke -n root -V -1m:+5m "$dir/wrong-principal.pub"
proxy="space-sbxmgr guest-vsock $2"
login() {
  timeout 30 ssh -F none -i "$dir/$1" -o BatchMode=yes -o LogLevel=ERROR \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
    -o ProxyCommand="$proxy" root@sandbox "$2"
}
# Known to the guest, a bare key is refused only if sshd ignores authorized_keys.
login key 'umask 077; mkdir -p .ssh; cat > .ssh/authorized_keys' < "$dir/key.pub"
for name in uncertified wrong-principal; do
  ! login "$name" true 2>/dev/null || echo "accepted $name"
done
login key 'rm .ssh/authorized_keys; id -un; systemctl stop spaced.service'
login key 'systemctl is-active spaced.service; systemctl start spaced.service; systemctl is-active spaced.service'
"""
# Two builder node-apis sit behind one Service on kind.
KIND_BUILDER_SERVICE = "space-builder-node-api"
BUILDER_ROUTING_LABEL = "space.pplx.net/routing-smoke"
OCI_BUILD_CACHE_DIR = "/space/cache/firecracker/builds/oci"
CONTAINERD_BUILDS_NAMESPACE = "space-builds"
# Comma-separated node names, optionally prefixed by capture-cleanup:v1:<run>.
# Keep the token FIRST: DNS-only readers reject it before any orphan uncordon
# and release the holder without clearing either annotation.
CORDONED_NODE_ANNOTATION = "space.pplx.net/smoke-cordoned-node"
CAPTURE_CLEANUP_ANNOTATION = "space.pplx.net/smoke-capture-cleanup"
CAPTURE_RETENTION_KEY = "SPACE_DRAIN_RETAIN_PAUSED_CAPTURE"
# The public-API mutation Lease records what the rate-limiter scenario is about
# to change before it changes it: the limiter env the public API Deployment
# held (JSON, null for unset) and the Redis replica count it scales down from.
# A record is cleared only once its restore succeeded. The next holder of the
# Lease puts back whatever is still recorded, and every Kind scenario run first
# makes sure nothing is (`repair_orphaned_limiter_faults`), so a run killed or
# failing mid-fault does not leave later scenarios on smoke-sized caps or
# without the limiters' store.
LIMITER_ENV_ANNOTATION = "space.pplx.net/smoke-limiter-env"
# The gate literals the environment placement gate found standing, recorded
# before it turns the gate on and cleared once they're back.
ENVIRONMENT_PLACEMENT_GATE_ANNOTATION = "space.pplx.net/smoke-environment-placement-gate"
# The source environment reference an activation-upgrade check moved the
# cluster default away from and blocked, put back to allowed + default on
# repair if the run was killed before its own restore phase ran.
ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION = "space.pplx.net/smoke-activation-upgrade-policy-source"
# The template campaign's controller settings a run recorded before writing
# them, put back by the next holder's repair as the gate's are.
TEMPLATE_CAMPAIGN_ENV_ANNOTATION = "space.pplx.net/smoke-template-campaign-env"
NETWORK_POOL_MAX_SLOTS_ANNOTATION = "space.pplx.net/smoke-network-pool-max-slots"
NETWORK_POOL_MAX_SLOTS_ENV = "SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS"
# Mirrors `DEFAULT_MAX_SLOTS` in `crates/l40_api/node/mgr/server/src/net.rs` for
# the Kind chart's default `networkPoolMaxSlots: null`.
DEFAULT_NETWORK_POOL_MAX_SLOTS = 300
_NODE_CTL_SLOT_RECONCILE_NUDGE_SECONDS = 5.0
NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION = "space.pplx.net/smoke-node-manager-slot-pool-holder"
CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION = (
    "space.pplx.net/smoke-controller-warm-pool-readiness-holder"
)
REDIS_REPLICAS_ANNOTATION = "space.pplx.net/smoke-redis-replicas"
# The floor of a strict Redis rollout budget held back for the Lease read and
# patch that clear the Redis record once the rollout is confirmed. Each takes
# tens of milliseconds on an idle Kind bench; the floor leaves room for a
# loaded API server without taking the rollout's time, and the clear also gets
# whatever the rollout leaves unused.
REDIS_RECORD_CLEAR_SECONDS = 2.0
PAUSED_SCHEDULER_ANNOTATION = "space.pplx.net/smoke-paused-scheduler-nodes"
ORPHANED_RUN_METADATA_ANNOTATION = "space.pplx.net/smoke-orphaned-run-metadata"
# A rollout a scenario starts only to apply or restore its env
# (`KindHarness._fast_rollout`) runs with every replacement surged at once and
# no `minReadySeconds`, and the Deployment carries the `minReadySeconds` and
# `maxSurge` it stood at (JSON, null for unset) until they are back. A run
# killed in between leaves the record, and every Kind scenario run first puts
# the recorded values back (`repair_orphaned_rollout_pace`).
FAST_ROLLOUT_STANDING_ANNOTATION = "space.pplx.net/smoke-fast-rollout-standing"
FAST_ROLLOUT_MAX_SURGE = "100%"
DRAIN_KEEP_ANNOTATION = "space.pplx.net/drain-keep"
NODE_GROUP_BOUNDARY_LABEL = "node-restriction.kubernetes.io/space-node-group"
NODE_GROUP_GATE_ENV = "SPACE_SANDBOX_NODE_GROUP_PLACEMENT"
NODE_GROUP_LABELER_ENV = "SPACE_NODE_GROUP_LABELER_ENABLED"
NODE_GROUP_MIRROR_ENV = "SPACE_NODE_GROUP_MIRROR_ENABLED"
# What a template runtime-upgrade campaign needs on the cluster-controller
# beside the environment placement gate, and no Kind chart sets
# (`space_smoke/runtime_upgrade_campaign.py`): the campaign loop, and plain
# `http://` object-store endpoints for the template driver.
RUNTIME_UPGRADE_RECONCILER_ENABLED_ENV = "SPACE_RUNTIME_UPGRADE_RECONCILER_ENABLED"
TEMPLATE_STORAGE_ALLOW_PLAINTEXT_ENDPOINTS_ENV = "SPACE_TEMPLATE_STORAGE_ALLOW_PLAINTEXT_ENDPOINTS"
TEMPLATE_CAMPAIGN_ENV_KEYS = (
    f"controller:{RUNTIME_UPGRADE_RECONCILER_ENABLED_ENV}",
    f"controller:{TEMPLATE_STORAGE_ALLOW_PLAINTEXT_ENDPOINTS_ENV}",
)
TEMPLATE_CAMPAIGN_ENV_VALUES = frozenset({"", "true", "false"})
# The firewall rules rollout path's switches, which no Kind chart turns on
# (`space_smoke/firewall_rules.py`), keyed `<workload>:<key>` in the order a
# run turns them on: the Internal API's enrollment and grants first, then
# node-manager's binding before node-ctl delivers (node-ctl doesn't resend a
# Sync node-manager refused), the controller, and the public APIs last.
FIREWALL_RULES_ENV_ANNOTATION = "space.pplx.net/smoke-firewall-rules-env"
# Stamped on the node-ctl Lease by the firewall rules writer, so a killed
# writer's Lease can be reclaimed, as the slot-pool writer's node-manager
# Lease can.
FIREWALL_RULES_NODE_CTL_HOLDER_ANNOTATION = "space.pplx.net/smoke-firewall-rules-node-ctl-holder"
FIREWALL_RULES_WORKLOADS = ("internal-api", "node-manager", "node-ctl", "controller", "api", "admin-api")
FIREWALL_RULES_DAEMONSETS: Mapping[str, tuple[str, str]] = {
    "node-manager": (f"space-{NODE_MANAGER}", NODE_MANAGER),
    "node-ctl": (f"space-{NODE_CTL}", NODE_CTL),
}
FIREWALL_RULES_ENROLLMENT_ENV = "SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED"
CLUSTER_API_ALLOWED_SERVICE_ACCOUNTS_ENV = "SPACE_CLUSTER_API_AUTH_ALLOWED_SERVICE_ACCOUNTS"
_FIREWALL_RULES_FLAG = frozenset({"", "true", "false"})
_FIREWALL_RULES_TIMING = re.compile(r"[1-9][0-9]{0,3}")
FIREWALL_RULES_ENV_KEYS: Mapping[str, Callable[[str], bool]] = {
    f"internal-api:{FIREWALL_RULES_ENROLLMENT_ENV}": _FIREWALL_RULES_FLAG.__contains__,
    "internal-api:SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_FETCH_SERVICE_ACCOUNTS": {"", "space-node-ctl"}.__contains__,
    "internal-api:SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_REPORT_SERVICE_ACCOUNTS": {"", "space-node-ctl"}.__contains__,
    "node-manager:SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED": _FIREWALL_RULES_FLAG.__contains__,
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_TARGET": {"0", "1"}.__contains__,
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_RETAIN_READY": {"0", "1"}.__contains__,
    "node-ctl:SPACE_NODECTL_FIREWALL_RULES_ENABLED": _FIREWALL_RULES_FLAG.__contains__,
    "node-ctl:SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS": {"", "0"}.__contains__,
    # A test hook naming the one worker whose reports node-ctl drops.
    "node-ctl:SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT": lambda v: bool(
        re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", v)
    ),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_ENABLED": _FIREWALL_RULES_FLAG.__contains__,
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_TICK_SECS": lambda v: bool(_FIREWALL_RULES_TIMING.fullmatch(v)),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_FIRST_CHECK_IN_SECS": lambda v: bool(_FIREWALL_RULES_TIMING.fullmatch(v)),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_REVISIT_IN_SECS": lambda v: bool(_FIREWALL_RULES_TIMING.fullmatch(v)),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_ATTEMPT_DEADLINE_SECS": lambda v: bool(_FIREWALL_RULES_TIMING.fullmatch(v)),
    f"api:{FIREWALL_RULES_ENROLLMENT_ENV}": _FIREWALL_RULES_FLAG.__contains__,
    f"admin-api:{FIREWALL_RULES_ENROLLMENT_ENV}": _FIREWALL_RULES_FLAG.__contains__,
}
# The guarded cluster policy write settings
# (`space_smoke/guarded_policy_writes.py`), keyed `<workload>:<key>` in the
# order a run turns them on: every sender emits references before Sandbox
# Manager requires them. The Kind charts render both off; Template Manager's
# require setting stays as the chart renders it.
GUARDED_POLICY_WRITES_ENV_ANNOTATION = "space.pplx.net/smoke-guarded-policy-writes-env"
EMIT_GUARDED_POLICY_WRITES_ENV = "SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES"
REQUIRE_GUARDED_POLICY_WRITES_ENV = "SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES"
GUARDED_POLICY_WRITES_WORKLOADS = ("internal-api", "controller", "api", NODE_SANDBOX_MANAGER)
GUARDED_POLICY_WRITES_ENV_KEYS = (
    f"internal-api:{EMIT_GUARDED_POLICY_WRITES_ENV}",
    f"controller:{EMIT_GUARDED_POLICY_WRITES_ENV}",
    f"api:{EMIT_GUARDED_POLICY_WRITES_ENV}",
    f"{NODE_SANDBOX_MANAGER}:{REQUIRE_GUARDED_POLICY_WRITES_ENV}",
)
_GUARDED_POLICY_WRITES_VALUES = frozenset({"", "true", "false"})
# The reference a sandbox Pod is built with (crates/l40_api/sandbox/pod/src/lib.rs).
EXPECTED_POLICY_REF_ANNOTATION = "space.pplx.net/expected-network-policy-ref"
# The test-owned destinations' interface in each worker's host network
# namespace, and the name their listeners run under.
FIREWALL_RULES_DESTINATION_LINK = "space-smoke-fw"
FIREWALL_RULES_LISTENER_NAME = "space-smoke-fw-listener"
# Outside every private range the guest's pre-TPROXY guardrails drop, and
# outside the sandbox namespace policy's exceptions.
FIREWALL_RULES_DESTINATION_NETWORK = ipaddress.IPv4Network("198.18.0.0/15")
# Where a worker's node-manager saves the firewall assignment it accepted.
FIREWALL_RULES_ASSIGNMENT_RECORD = "/space/run/node-manager/firewall-assignment.json"
# The bounded session that holds firewall assignment rows (`hold_firewall_rules_assignments`).
FIREWALL_RULES_HOLD_APPLICATION = "space-smoke-firewall-hold"
# How long the hold may wait for its rows before Postgres ends it.
FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS = 30
FIREWALL_RULES_NODE_ROUND_SQL = """\
SELECT coalesce((
    SELECT json_build_object(
        'pending_round', pending_round,
        'pending_round_issued_at', pending_round_issued_at,
        'accepted_round', accepted_round,
        'accepted_generation', (accepted_report->>'assignment_generation')::bigint)
    FROM firewall_rules_node_observations WHERE node_id = '{node_id}'), 'null'::json)
"""
FIREWALL_RULES_HOLD_HELD_SQL = f"""\
SELECT EXISTS (SELECT 1 FROM pg_stat_activity
               WHERE application_name = '{FIREWALL_RULES_HOLD_APPLICATION}' AND query LIKE 'SELECT pg_sleep%')
"""
FIREWALL_RULES_HOLD_BLOCKED_SQL = f"""\
SELECT coalesce(json_agg(json_build_object('pid', a.pid, 'state', a.state, 'query', left(a.query, 200))), '[]')
FROM pg_stat_activity a
WHERE EXISTS (SELECT 1 FROM pg_stat_activity h
              WHERE h.application_name = '{FIREWALL_RULES_HOLD_APPLICATION}' AND h.pid = ANY(pg_blocking_pids(a.pid)))
"""
FIREWALL_RULES_HOLD_END_SQL = f"""\
SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
WHERE application_name = '{FIREWALL_RULES_HOLD_APPLICATION}'
"""
SELECTOR_KEY_ENV = "SPACE_SANDBOX_NODE_SELECTOR_KEY"
SELECTOR_VALUE_ENV = "SPACE_SANDBOX_NODE_SELECTOR_VALUE"
SELECTOR_LABELS_ENV = "SPACE_SANDBOX_NODE_SELECTOR_LABELS"
ADMISSION_ENABLED_ENV = "SPACE_CLUSTER_ACTIVATION_ADMISSION_ENABLED"
# Non-pool sandbox pods: `build_pool_pod` stamps `pool-role`, a user create does not.
POOL_ROLE_LABEL = "space.pplx.net/pool-role"
KIND_SANDBOX_POD_SELECTOR = "app.kubernetes.io/name=space-sandbox,!space.pplx.net/pool-role"
CONTROL_PLANE_LABEL = "node-role.kubernetes.io/control-plane"
KIND_WORKER_NODE_SELECTOR = f"!{CONTROL_PLANE_LABEL}"
SANDBOX_RESIDENCY_SQL = """\
SELECT lifecycle, coalesce(active_node_id::text, '') FROM sandboxes WHERE id = '{sandbox_id}'::uuid;
"""
# Where kubeadm keeps the kubelet's flags on a Kind node, `--provider-id`
# among them.
KIND_KUBELET_FLAGS = "/var/lib/kubelet/kubeadm-flags.env"
# sandbox-manager's SQLite database on a node, and its WAL and shared-memory
# files (`pplx_space_host_layout::paths::SANDBOX_MANAGER_DB`).
SANDBOX_MANAGER_DB_FILES = tuple(
    "/space/run/sandbox-manager/sbx-manager.db" + suffix for suffix in ("", "-wal", "-shm")
)
SANDBOX_ROW_STATES_SQL = """\
SELECT id, lifecycle, placement, coalesce(active_node_id::text, ''),
       coalesce(target_node_id::text, ''), updated_at
  FROM sandboxes WHERE id = ANY('{{{sandbox_ids}}}'::uuid[]) ORDER BY id;
"""
STOPPED_RESIDENCY_SQL = """\
SELECT lifecycle, coalesce(active_node_id::text, ''), placement, coalesce(evacuation_restore_target, '')
FROM sandboxes WHERE id = '{sandbox_id}'::uuid;
"""
DISK_SNAPSHOT_IDS_SQL = """\
SELECT id FROM snapshots
 WHERE sandbox_id = '{sandbox_id}'::uuid AND type = 'disk'
 ORDER BY id;
"""
POD_CAP_QUOTA_NAME = "space-smoke-pod-cap"
# The sandbox-isolation smoke's pod that no allow rule selects: the sandbox
# pods' own image (k8s.sandboxPodImage), already on every sandbox node, run by
# the node's default runtime rather than the SPACE shim.
UNSELECTED_POD_LABEL = "space.pplx.net/smoke-unselected"
UNSELECTED_POD_IMAGE = "registry.k8s.io/pause:3.10"
UNSELECTED_POD_READY_SECONDS = 120
PUBLIC_API_DEPLOYMENT_SELECTOR = "app.kubernetes.io/name=space-api"
# The dedicated admin API (`admin.enabled` in the space-api-local chart).
ADMIN_API_DEPLOYMENT_SELECTOR = "app.kubernetes.io/name=space-admin-api"
# "true" runs the API on the Kubernetes substrate, "false" on the Direct one.
K8S_CONTROL_PLANE_ENV = "SPACE_K8S_CONTROL_PLANE"
KIND_REDIS_DEPLOYMENT = "space-redis"
KIND_OBJECT_STORE_DEPLOYMENT = "space-object-store"
KIND_OBJECT_STORE_POD_SELECTOR = "app.kubernetes.io/name=space-object-store"
KIND_NODE_API_PORT = 9800
# The node-local paths `block_node_traffic` cuts.
NODE_TRAFFIC_OBJECT_STORE = "object-store"
NODE_TRAFFIC_DELAY_RESTORE = "delay-restore"
NODE_TRAFFIC_NODE_API = "node-api"
# node-ctl's own calls to the Internal API, by its container's cgroup.
NODE_TRAFFIC_NODE_CTL_INTERNAL_API = "node-ctl-internal-api"
KIND_INTERNAL_API_SELECTOR = "app.kubernetes.io/name=space-internal-api"
PENDING_BACKUP_QUEUE_SQL = """\
SELECT artifact_id::text, artifact_kind FROM node_local_backup_pending
 WHERE sandbox_id = '{sandbox_id}'::uuid ORDER BY artifact_id;
"""
# The E2B route records the build under its template id, the lowercased alias,
# once a builder has accepted it (`record_accepted_build`).
TEMPLATE_BUILD_JOB_SQL = """\
SELECT coalesce(j.daemon_job_id, ''), coalesce(j.builder_node_id::text, ''),
       coalesce(nk.k8s_node_name, ''), j.build_id
  FROM template_build_jobs j LEFT JOIN node_k8s nk ON nk.node_id = j.builder_node_id
 WHERE j.template_id = '{template_id}' AND j.daemon_job_id IS NOT NULL
 ORDER BY j.created_at DESC LIMIT 1;
"""
SNAPSHOT_STATES_SQL = """\
SELECT state FROM snapshots WHERE sandbox_id = '{sandbox_id}'::uuid AND type = 'full' ORDER BY "timestamp";
"""
KIND_REDIS_POD_SELECTOR = "app.kubernetes.io/name=space-redis"
SANDBOX_ID_LABEL = "space.pplx.net/sandbox-id"
# The label the activating client's id is carried on, and the column it is
# recorded in. Both are read-only here: the smoke asserts what the API wrote,
# and writing either from the harness would be asserting its own value back.
ACTIVATION_CLIENT_LABEL = "space.pplx.net/client-id"
# The selector the API's own pod reflector watches. The live cap counts from
# that reflector, so a count taken here has to carry this label too: the
# client-id label alone would also match a pod the API does not manage, and the
# whole point of the count is to be the one the cap is working from.
SANDBOX_MANAGED_BY_SELECTOR = "space.pplx.net/managed-by=space-api"
# The extended resource every sandbox pod requests one of. Read with `-o json`
# and parsed here rather than through a jsonpath: the resource key carries dots
# and a slash, and kubectl answers a malformed jsonpath with empty output
# instead of an error -- which would read as "no capacity".
SANDBOX_NETWORK_SLOTS_RESOURCE = "space.pplx.net/network-slots"
# Whether the sandbox row can hold an activating client at all. Necessary for
# the capability, never sufficient for it: migrations land in their own change
# ahead of the code that reads them, so a tree can carry this column and none
# of the writer. The phase runs unconditionally and uses this only to report
# a missing column as a precondition rather than as an attribution failure.
ACTIVATION_ATTRIBUTION_COLUMN_SQL = """
SELECT count(*)
  FROM information_schema.columns
 WHERE table_schema = current_schema()
   AND table_name = 'sandboxes'
   AND column_name = 'activating_client_id';
"""
# The three references the node terminate check reads, as
# `node_unreferenced` (crates/l30_storage/sandbox/residency) spells them,
# for one sandbox and one node.
SANDBOX_NODE_HOLDS_SQL = """
SELECT EXISTS (SELECT 1 FROM sandboxes s
                WHERE s.id = '{sandbox_id}'::uuid AND s.active_node_id = '{node_id}'::uuid
                  AND s.lifecycle NOT IN ('failed', 'deleted'))
    || '|' || EXISTS (SELECT 1 FROM sandboxes s
                WHERE s.id = '{sandbox_id}'::uuid AND s.target_node_id = '{node_id}'::uuid
                  AND s.lifecycle NOT IN ('failed', 'deleted'))
    || '|' || EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                WHERE e.sandbox_id = '{sandbox_id}'::uuid AND e.active
                  AND e.k8s_node_name = '{node_name}');
"""
SANDBOX_OBSERVED_BY_SQL = """
SELECT 'row:' || node_id FROM sandbox_observed_states WHERE sandbox_id = '{sandbox_id}'::uuid;
"""
# The clocks the lost outcome's idle test reads (`lost_idle_sql` in
# crates/l30_storage/sandbox/store/src/orphan.rs); an unset one counts as
# idle.
SANDBOX_IDLE_AGE_SQL = """
SELECT 'age:' || EXTRACT(EPOCH FROM NOW() - GREATEST(
           s.lifecycle_changed_at,
           COALESCE(s.last_command_at, '-infinity'),
           COALESCE(s.last_access_at, '-infinity'),
           COALESCE(s.last_used_at, '-infinity'),
           COALESCE(e.updated_at, '-infinity')))::text
  FROM sandboxes s
  LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active
 WHERE s.id = '{sandbox_id}'::uuid;
"""
SANDBOX_LIFECYCLE_SQL = """
SELECT 'row:' || lifecycle
  FROM sandboxes
 WHERE id = '{sandbox_id}'::uuid;
"""
SANDBOX_ACTIVATING_CLIENT_SQL = """
SELECT 'row:' || coalesce(activating_client_id, '')
  FROM sandboxes
 WHERE id = '{sandbox_id}';
"""
CHECKPOINT_ANNOTATION = "space.pplx.net/checkpoint"
# The checkpoint value a stopped sandbox's materialization pod carries.
STOPPED_MATERIALIZATION_CHECKPOINT = "stopped-materialization"
RESTORE_SOURCE_NODE_ANNOTATION = "space.pplx.net/suspend-restore-source-node"
RESTORE_STORAGE_URI_ANNOTATION = "space.pplx.net/suspend-restore-storage-uri"
SANDBOX_EXECUTIONS_SQL = """\
SELECT generation, state, active, pod_name
  FROM sandbox_k8s_executions
 WHERE sandbox_id = '{sandbox_id}'
 ORDER BY generation ASC;
"""
# The main writes of a suspend's finalization, for an execution whose VM stayed
# paused with a ready suspend backup. The current artifact ends up unset.
RETIRE_PAUSED_SUSPEND_SQL = """\
WITH ready AS MATERIALIZED (
    SELECT s.id
      FROM sandboxes s
      JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id
     WHERE s.id = '{sandbox_id}'
       AND s.lifecycle IN ('started', 'suspending', 'paused')
       AND e.generation = {generation}
       AND e.pod_uid = '{pod_uid}'
       AND e.active
       AND EXISTS (
           SELECT 1
             FROM snapshots sn
             JOIN snapshot_storage_locations l ON l.snapshot_id = sn.id
            WHERE sn.sandbox_id = s.id
              AND sn.type = 'full'
              AND sn.state = 'ready'
              AND sn.artifact_origin = 'suspend'
              AND l.orphaned_at IS NULL)
       FOR UPDATE OF s, e
), execution AS (
    UPDATE sandbox_k8s_executions e
       SET active = FALSE, state = 'suspended', pod_ip = NULL,
           terminated_at = NOW(), updated_at = NOW()
      FROM ready
     WHERE e.sandbox_id = ready.id AND e.active
), slot AS (
    DELETE FROM kubernetes_pool_slots p
     USING ready
     WHERE p.reserved_sandbox_id = ready.id AND p.state IN ('bound', 'claimed')
)
UPDATE sandboxes s
   SET lifecycle = 'suspended',
       placement = 'unplaced',
       target_node_id = COALESCE(s.target_node_id, s.active_node_id),
       active_node_id = NULL,
       command_ready_pending = FALSE,
       current_local_artifact_id = NULL,
       current_local_artifact_kind = NULL,
       current_local_artifact_origin = NULL
  FROM ready
 WHERE s.id = ready.id
RETURNING 'target=' || COALESCE(s.target_node_id::text, '');
"""
EXECUTION_GENERATION_ANNOTATION = "space.pplx.net/execution-generation"
# template-manager's on-node cache layout and unix identities, as the node
# layer and the service's identity create them. The CLI the operator shell
# runs is root (an allowed operator peer), but the DAEMON runs as the tmplmgr
# user and is what stages, reads and removes the planted files — so the plant
# must be owned like a real build or register cannot touch it.
TEMPLATE_CACHE_ROOT = "/space/cache/firecracker/templates"
TEMPLATE_CACHE_OWNER = "space-tmplmgr"
TEMPLATE_CACHE_GROUP = "space-cache-rw"
KIND_SANDBOX_NODE_SELECTOR = "space.pplx.net/node-pool=sandbox"
# The query API of each local observability backend, on the localhost port
# the Tiltfile forwards to it in `otel` mode.
KIND_TELEMETRY_BACKENDS = {
    "prometheus": "http://127.0.0.1:19090",
    "tempo": "http://127.0.0.1:13200",
    "loki": "http://127.0.0.1:13101",
}
# Each Kind telemetry mode by the (SPACE_METRICS_SINK, SPACE_TRACE_EXPORTER) it
# gives space-api; MODES in infra/space/kind/scripts/telemetry_config.py sets them.
KIND_TELEMETRY_MODES = {
    ("datadog", "datadog"): "datadog",
    # datadog with SPACE_KIND_DATADOG_MODE=off, which deploys no trace Agent.
    ("datadog", "off"): "datadog",
    ("otlp", "otlp"): "otel",
    ("off", "off"): "off",
}
# A local row is dead only when neither the cluster row nor a warm-pool slot
# claims the id (a pool clone has a local row before any `sandboxes` row).
SANDBOX_LIVE_SQL = """\
SELECT 1 FROM sandboxes WHERE id = '{sandbox_id}'
UNION ALL
SELECT 1 FROM kubernetes_pool_slots WHERE reserved_sandbox_id = '{sandbox_id}'
LIMIT 1;
"""
# Separate budgets for the reclaim's two phases. Waiting for the cluster row
# and the pods can use most of the first on the path the reclaim exists for
# (the kubelet keeps retrying a failed restore pod), and must not starve the
# deletes. Both fit the 120 s cleanup window a 30-minute scenario gets.
LOCAL_SANDBOX_RECLAIM_WAIT_SECONDS = 60
LOCAL_SANDBOX_RECLAIM_DELETE_SECONDS = 45
# Each poll is itself a kubectl round trip; the sleeps only space them out.
LOCAL_SANDBOX_RECLAIM_POLL_SECONDS = 0.25
LOCAL_SANDBOX_RECLAIM_POD_POLL_SECONDS = 0.5
# Three delete refusals get their own handling. Two settle on their own and are
# retried within the delete budget: sbx-manager's quarantine recovery
# completing (`CleanupAdmissionError` in
# crates/l40_api/sbx/mgr/server/src/service/cleanup.rs), and node-manager's
# sandbox mutation claim held by another host mutation or reset past
# cleanup's bounded wait (`cleanup_sandbox_phases` in
# crates/l40_api/node/mgr/server/src/service/cleanup_inspect.rs), which the
# delete's durable cleanup passes through. A pending suspend
# publication cannot land once the cluster row is gone, so it is reported as
# such. Every other refusal, `RetainedFilesystemOnlyCopy` included, is reported
# with the daemon's own message.
_LOCAL_DELETE_RETRY_MARKERS = (
    "retry cleanup",
    "sandbox host mutation or reset is in progress",
)
_LOCAL_DELETE_STUCK_SUSPEND_MARKER = "suspend completion has not reached the cluster"
_TERMINAL_POD_PHASES = frozenset({"Succeeded", "Failed"})
SUSPEND_SNAPSHOT_TEMPLATE_HASH_SQL = """\
SELECT content_hash
  FROM snapshots
 WHERE sandbox_id = '{sandbox_id}' AND type = 'full' AND state = 'ready'
 ORDER BY "timestamp" DESC, id DESC
 LIMIT 1;
"""
_TEMPLATE_IN_USE_MARKER = "sandbox(es) were created from"
BTRFS_SEND_V1 = "btrfs-send-v1"
RETAINED_SOURCE_BUNDLE = "rootfs.btrfs-source"
ROOTFS_SEND_FILE = "rootfs.btrfs-send"
# node-manager's relay refuses a send stream whose framing breaks, as a kernel
# send restarted mid-pipe does, before forwarding it; volume-manager's failed
# attempt carries the status message
# (crates/l40_api/node/mgr/server/src/service/btrfs_send_transport.rs).
BTRFS_SEND_REJECTED_ERROR = "btrfs send stream rejected"
# node-manager stages each send lease here; a lease's `.send-*` wire clone
# exists only while its kernel send runs.
BTRFS_SEND_STAGING_ROOT = "/space/cache/.btrfs-send-staging"
# Runs in the node's operator shell. While a send is in flight, at most
# `max` times: stop volume-manager, so the send fills the pipe and blocks;
# stop and continue node-manager, which makes the blocked `pipe_write` return
# -ERESTARTSYS and the kernel restart the send ioctl; continue
# volume-manager. Both daemons are continued however the script ends.
_BTRFS_SEND_INTERRUPTER = r"""
set -u
stop={stop}; max={pulses}; deadline=$(( $(date +%s) + {window} )); n=0
pid_of() {{ for d in /proc/[0-9]*; do [ "$(cat "$d/comm" 2>/dev/null)" = "$1" ] && echo "${{d#/proc/}}"; done; }}
nm=$(pid_of space-nodemgr-s); vol=$(pid_of space-volmgr-sv)
case "$nm $vol" in
  *[!0-9\ ]* | " "* | *" ")
    echo "expected one node-manager and one volume-manager, found [$nm] [$vol]" >&2
    exit 3 ;;
esac
is() {{ [ "$(cat "/proc/$1/comm" 2>/dev/null)" = "$2" ]; }}
resume() {{ kill -CONT "$nm" "$vol" 2>/dev/null; rm -f "$stop"; echo "pulses $n"; }}
trap resume EXIT
trap 'exit 0' HUP INT TERM
while [ ! -e "$stop" ] && [ "$(date +%s)" -lt "$deadline" ]; do
  if ! is "$nm" space-nodemgr-s || ! is "$vol" space-volmgr-sv; then
    echo "node-manager or volume-manager restarted" >&2
    exit 4
  fi
  if [ "$n" -lt "$max" ] && [ -n "$(find {staging} -maxdepth 3 -type d -name '.send-*' -print -quit 2>/dev/null)" ]; then
    kill -STOP "$vol"; sleep 0.3
    kill -STOP "$nm"; sleep 0.1
    kill -CONT "$nm"; kill -CONT "$vol"
    n=$((n + 1)); echo "pulse $n"
  else
    sleep 0.01
  fi
done
"""
_BTRFS_SEND_INTERRUPT_END = r"""
stop={stop}
touch "$stop"
for _ in $(seq 50); do [ -e "$stop" ] || break; sleep 0.1; done
rm -f "$stop"
for d in /proc/[0-9]*; do
  case "$(cat "$d/comm" 2>/dev/null)" in
    space-nodemgr-s | space-volmgr-sv) kill -CONT "${{d#/proc/}}" ;;
  esac
done
true
"""
# The rootfs object each suspend codec publishes under the snapshot's storage
# prefix (`SnapshotArtifact` in crates/l20_domain/artifact/model/src/object_store.rs).
SUSPEND_ROOTFS_OBJECTS = {BTRFS_SEND_V1: ROOTFS_SEND_FILE, "full": "rootfs"}
# The AWS CLI's refusal when nothing listens on the endpoint.
_OBJECT_STORE_UNREACHABLE = "Could not connect to the endpoint URL"
RESTORE_FAILED_EVENT = "snapshot_restore_failed"
# `space-volmgr jobs` prints a comfy-table: `│ <id> ┆ <status> ┆ ...`.
_TRANSFER_JOB_ROW = re.compile(r"│\s*([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\s*┆")
# A storage URI's query can carry endpoint credentials; log evidence keeps the
# scheme and drops the rest.
_STORAGE_URI = re.compile(r"s3://[^\s\"',}\]]*")
# `SPACE_TEMPLATE_RECEIVED_UUID_NS` (crates/l20_domain/template/model/src/received_uuid.rs):
# a template installed from `(name, content_hash)` is stamped with
# `UUIDv5(NS, "name@content_hash")` so a btrfs-send stream produced against
# it on one node can be received against an independently installed copy
# on another. Pinned forever on the Rust side; mirrored here to check it.
TEMPLATE_RECEIVED_UUID_NAMESPACE = uuid.UUID("1f3a9c44-5e6b-47d8-b9c1-2a0f8e517d36")
SNAPSHOT_ROW_FACTS_SQL = """\
SELECT s.id,
       s.state,
       to_char(s."timestamp" AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
       COALESCE(s.size_bytes::text, ''),
       COALESCE((SELECT MIN(storage_connection_string)
                   FROM snapshot_storage_locations
                  WHERE snapshot_id = s.id), '')
  FROM snapshots s
 WHERE s.sandbox_id = '{sandbox_id}'
   AND s.type = 'full'
 ORDER BY s."timestamp" ASC, s.id ASC;
"""
RELEASE_STORAGE_SELECT_SQL = """\
SELECT ssl.id,
       ssl.template_release_id,
       COALESCE(ssl.org_id::text, ''),
       ssl.storage_connection_string,
       to_char(ssl.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
  FROM template_release_storage_locations ssl
  JOIN template_releases r ON r.id = ssl.template_release_id
 WHERE r.template_name = '{template}';
"""
# The encrypted-template sidecar cascades on delete and cannot be put back;
# a template with one is outside what this fault may touch.
RELEASE_STORAGE_SIDECAR_COUNT_SQL = """\
SELECT COUNT(*)
  FROM template_release_storage_location_encrypted_fields
 WHERE template_release_storage_location_id IN ({ids});
"""
RELEASE_STORAGE_DELETE_SQL = """\
DELETE FROM template_release_storage_locations
 WHERE template_release_id IN (
       SELECT id FROM template_releases WHERE template_name = '{template}');
"""
# Put the row back whole: same id (the sidecar keys on it), org_id and
# created_at (the API orders locations by it).
RELEASE_STORAGE_INSERT_SQL = """\
INSERT INTO template_release_storage_locations
       (id, template_release_id, org_id, storage_connection_string, created_at)
VALUES ('{row_id}', '{release_id}', {org_id}, '{uri}', '{created_at}')
ON CONFLICT (template_release_id, storage_connection_string) DO UPDATE
    SET org_id = COALESCE(template_release_storage_locations.org_id, EXCLUDED.org_id);
"""
# sandbox-manager's per-sandbox cache root (`SANDBOX_CACHE_DIR` in
# host-layout's paths); cold eviction removes `<root>/<sandbox uuid>`.
SANDBOX_CACHE_ROOT = "/space/cache/firecracker/sandboxes"
SANDBOX_MANAGER_DB = "/space/run/sandbox-manager/sbx-manager.db"
_COLD_EVICTION_DEFAULT_ENGAGE = 0.75
_COLD_EVICTION_DEFAULT_TARGET = 0.70
_COLD_EVICTION_DEFAULT_MIN_IDLE_SECONDS = 25 * 60 * 60
_COLD_EVICTION_DEFAULT_INTERVAL_SECONDS = 600
_REAPER_DEFAULT_ENGAGE = 0.50
_REAPER_DEFAULT_INTERVAL_SECONDS = 300
_REAPER_DEFAULT_GRACE_SECONDS = 1800
_REAPER_DEFAULT_IDLE_SECONDS = 86_400

# The reaper's own precondition, read from the control plane: a `ready`
# snapshot row for exactly this local artifact that has a live (not orphaned)
# storage location — the same predicate the fork store waits on.
BACKED_LOCAL_ARTIFACTS_SQL = """\
SELECT DISTINCT s.local_artifact_id
  FROM snapshots s
  JOIN snapshot_storage_locations l ON l.snapshot_id = s.id
 WHERE s.sandbox_id = '{sandbox_id}'::uuid
   AND s.local_artifact_id IS NOT NULL
   AND s.state = 'ready'
   AND l.orphaned_at IS NULL
 ORDER BY 1;
"""
ARTIFACT_BACKED_SQL = """\
SELECT EXISTS (
  SELECT 1
    FROM snapshots s
    JOIN snapshot_storage_locations l ON l.snapshot_id = s.id
   WHERE s.sandbox_id = '{sandbox_id}'::uuid
     AND s.local_artifact_id = '{local_artifact_id}'::uuid
     AND s.state = 'ready'
     AND l.orphaned_at IS NULL
);
"""
# How a NotFound from template-manager reaches us through the CLI: the CLI
# propagates the tonic `Status`, whose Display is `code: '<description>'`
# followed by the daemon's message. Match both the gRPC code text and the two
# daemon messages explicitly rather than a loose "not found" that would also
# swallow unrelated failures.
_TEMPLATE_NOT_FOUND_MARKERS = (
    "code: 'some requested entity was not found'",
    "no builds found for",
    "build not found:",
    "template not found",
)
_TEMPLATE_GC_DEFAULT_INTERVAL_SECONDS = 300
_TEMPLATE_GC_DEFAULT_GRACE_SECONDS = 1800
_TEMPLATE_GC_DEFAULT_HEADROOM = 0.9
_TEMPLATE_GC_DEFAULT_BUDGET_BYTES = 100 * 1024 * 1024 * 1024
_TEMPLATE_PREFETCH_DEFAULT_LATEST_N = 5

# The API's suspend-restore selector for a user restore (see
# `selected_suspend_restore_storage_uri` in
# crates/l40_api/api/.../store/restore_source.rs and the legacy suite's
# `wait_for_restore_affinity_portable`): a durable remote
# snapshot is selectable only when a `ready` full snapshot with a storage
# location is newer than the last placement change. Until then the planner
# has only a source node and pre-binds the pod with `spec.nodeName`, which
# bypasses kube-scheduler — and therefore any cordon.
RESTORE_PORTABLE_SQL = """\
SELECT EXISTS (
  SELECT 1
    FROM sandboxes s
   WHERE s.id = '{sandbox_id}'::uuid
     AND s.lifecycle IN ('suspended', 'restoring')
     AND EXISTS (
       SELECT 1
         FROM snapshots sn
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
        WHERE sn.sandbox_id = s.id
          AND sn.type = 'full'
          AND sn.state = 'ready'
          AND (s.placement_changed_at IS NULL OR sn.timestamp >= s.placement_changed_at)
     )
);
"""

# The only deployment env a retention scenario may touch, and the closed
# vocabulary its values come from. `set_retention_sweeper_env` refuses
# anything else before kubectl runs.
RETENTION_SWEEPER_ENV_KEYS: tuple[str, ...] = (
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_ENABLED",
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_DRY_RUN",
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_TICK_SECS",
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_MIN_AGE_SECS",
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_KEEP_N",
)
_RETENTION_BOOLEAN_ENV_KEYS = {
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_ENABLED",
    "SPACE_SNAPSHOT_RETENTION_SWEEPER_DRY_RUN",
}
_RETENTION_BOOLEAN_ENV_VALUES = {
    "0",
    "1",
    "false",
    "False",
    "FALSE",
    "true",
    "True",
    "TRUE",
}
_RETENTION_ENV_VALUE = re.compile(r"[a-z0-9]{1,16}")
# Limiter values: booleans, small numbers, a redis:// URL, a client id, and
# comma-separated lists — `SPACE_NATIVE_INLINE_KINDS`, and
# `SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS`, which is an allowlist by the
# limiter's own grammar, so any value naming more than one client needs the
# comma. One class covers every limiter key, so this admits a comma in the
# others too; that is safe rather than intended — `_apply_public_api_env`
# hands each value to `kubectl set env` as one `key=value` argv element, and
# kubectl splits that on the first `=` and never on a comma, with no shell in
# between. Everything this guard exists to refuse — whitespace, quotes, `$`,
# backticks, newlines — stays out.
LIMITER_ENV_VALUE_MAX = 64
LIMITER_ENV_VALUE = re.compile(rf"[A-Za-z0-9._:/@,-]{{1,{LIMITER_ENV_VALUE_MAX}}}")
_LIMITER_ENV_VALUE = LIMITER_ENV_VALUE
CLIENT_LABEL_VALUE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,61}[A-Za-z0-9])?")
_UNSIGNED_INTEGER = re.compile(r"\+?[0-9]+")


def _live_cap_counts_pod(pod: Mapping[str, Any]) -> bool:
    """Whether the live cap's index would count this pod (`client_live_pods.rs`).

    Neither terminal, nor being deleted, nor a stopped-materialization
    checkpoint pod.
    """

    metadata = pod.get("metadata") or {}
    if metadata.get("deletionTimestamp"):
        return False
    if (pod.get("status") or {}).get("phase") in ("Succeeded", "Failed"):
        return False
    annotations = metadata.get("annotations") or {}
    return annotations.get(CHECKPOINT_ANNOTATION) != STOPPED_MATERIALIZATION_CHECKPOINT


def _live_cap_sandbox_id(pod: Mapping[str, Any]) -> str | None:
    """The sandbox a qualifying pod counts for, read as the cap's index reads it.

    `annotation_or_label` takes the annotation whenever the key is present,
    even empty, and the index drops a value that doesn't parse as a
    `SandboxId` (a UUID), so a census that fell back to the label or kept an
    unparseable id would count a pod the cap doesn't.
    """

    metadata = pod.get("metadata") or {}
    annotations = metadata.get("annotations") or {}
    if SANDBOX_ID_LABEL in annotations:
        value = annotations[SANDBOX_ID_LABEL]
    else:
        value = (metadata.get("labels") or {}).get(SANDBOX_ID_LABEL)
    try:
        return str(uuid.UUID(str(value))) if value is not None else None
    except ValueError:
        return None


def _env_flag_default(value: str | None, default: bool) -> bool:
    """Match `env_flag`, the wider boolean vocabulary some controller knobs use."""

    normalized = (value or "").strip().lower()
    if value is not None and normalized in {"1", "true", "yes", "on", "enabled"}:
        return True
    if value is not None and normalized in {"0", "false", "no", "off", "disabled"}:
        return False
    return default


def _literal_retention_env(entries: list[Any], source: str) -> dict[str, str]:
    env: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
            continue
        name = entry["name"]
        value = entry.get("value")
        if name in RETENTION_SWEEPER_ENV_KEYS and (
            "valueFrom" in entry or not isinstance(value, str) or not value
        ):
            raise SmokeConfigurationError(
                f"cannot safely read nonliteral or empty {source} env {name}"
            )
        if isinstance(value, str):
            env[name] = value
    return env


def _retention_sweeper_config(env: Mapping[str, str]) -> RetentionSweeperConfig:
    """Parse as `ReconcilerConfig::from_environment` does, knob by knob."""

    min_age = env.get("SPACE_SNAPSHOT_RETENTION_SWEEPER_MIN_AGE_SECS")
    return RetentionSweeperConfig(
        enabled=_truthy_default(env.get("SPACE_SNAPSHOT_RETENTION_SWEEPER_ENABLED"), False),
        # A test hook read through `env_flag`; unset is live.
        dry_run=_env_flag_default(env.get("SPACE_SNAPSHOT_RETENTION_SWEEPER_DRY_RUN"), False),
        keep_n=_unsigned_default(
            env.get("SPACE_SNAPSHOT_RETENTION_SWEEPER_KEEP_N"),
            3,
            maximum=(1 << 32) - 1,
            allow_zero=False,
        ),
        tick_seconds=_unsigned_default(
            env.get("SPACE_SNAPSHOT_RETENTION_SWEEPER_TICK_SECS"),
            300,
            maximum=(1 << 64) - 1,
            allow_zero=False,
        ),
        # `snapshot_sweeper_grace_seconds` trims; zero disables the grace.
        min_age_seconds=_unsigned_default(
            min_age.strip() if min_age is not None else None,
            3600,
            maximum=(1 << 64) - 1,
            allow_zero=True,
        ),
    )


def _unsigned_default(
    raw: str | None,
    default: int,
    *,
    maximum: int,
    allow_zero: bool,
) -> int:
    if raw is None or _UNSIGNED_INTEGER.fullmatch(raw) is None:
        return default
    value = int(raw)
    if value > maximum or (not allow_zero and value == 0):
        return default
    return value


@dataclass(frozen=True)
class KindConfig:
    cluster: str = "space-local"
    api_url: str = "http://127.0.0.1:8080"
    data_plane_url: str = "http://127.0.0.1:8090"
    skip_bootstrap: bool = False
    bootstrap_timeout: int = 1800
    # Set in the scenarios the suite runner launches after its own bootstrap.
    suite_bootstrapped: bool = False

    @property
    def context(self) -> str:
        return f"kind-{self.cluster}"


NATIVE_OPERATION_AGE_ENV = "SPACE_PUBLIC_OPERATION_DISPATCHER_NATIVE_MAX_AGE_SECS"
NATIVE_OPERATION_READY_ENVS = (
    "SPACE_CREATE_DATA_PLANE_READY_TIMEOUT_SECS",
    "SPACE_CREATE_COMMAND_READY_TIMEOUT_SECS",
)


class AdminReapIncomplete(SmokeConfigurationError):
    """A run-metadata admin reap that raised, with the ids whose deletes it
    queued or left of unknown outcome, for the caller to keep polling."""

    def __init__(self, message: str, pending: Sequence[str]) -> None:
        super().__init__(message)
        self.pending = list(pending)


class NodeManagerWatch:
    """A running `stop_node_manager_when` watch."""

    def __init__(
        self, harness: KindHarness, node_name: str, process: subprocess.Popen[str], tag: str, timeout: float
    ) -> None:
        self._harness, self._node_name, self._process = harness, node_name, process
        self._tag, self._timeout, self._cancelled = tag, timeout, False

    def cancel(self) -> None:
        """End the watch on the node too: a killed `docker exec` leaves it running."""

        if self._process.poll() is None:
            self._cancelled = True
            self._harness._docker_exec(self._node_name, "pkill", "-f", self._tag)
            self._process.kill()
            self._process.wait(timeout=30)

    def wait(self) -> HeldProcesses | None:
        """The held processes, also after a cancel that came once it had stopped them."""

        try:
            out, err = self._process.communicate(timeout=self._timeout)
        except subprocess.TimeoutExpired:
            # The cancel undoes any stop it made; a watch that ended first left its report unread.
            self.cancel()
            if held := self._held(self._process.communicate(timeout=30)[0]):
                self._harness.continue_held(held)
            raise SmokeConfigurationError(
                f"the node-manager watch on {self._node_name} didn't end in {self._timeout} s"
            ) from None
        finally:
            self.cancel()
        held = self._held(out)
        if self._process.returncode not in (0, 2) and not self._cancelled:
            if held is not None:
                self._harness.continue_held(held)
            raise SmokeConfigurationError(f"the node-manager watch on {self._node_name} failed: {err!r:.300}")
        return held

    def _held(self, out: str | None) -> HeldProcesses | None:
        """The stop reported on the last line that parses, if any."""

        held = None
        for line in reversed([line for line in (out or "").splitlines() if line.startswith("{")]):
            try:
                report = json.loads(line)
            except ValueError:
                continue
            held = HeldProcesses(
                node_name=self._node_name,
                main=int(report["main"]),
                pids=tuple(int(pid) for pid in report["stopped"]),
                stopped_at=float(report["at"]),
                detail=report,
            )
            break
        return held


class KindHarness:
    def __init__(
        self,
        executor: CommandExecutor,
        config: KindConfig,
        *,
        environment: Mapping[str, str] | None = None,
    ) -> None:
        self.executor = executor
        self.config = config
        self.environment = dict(environment or os.environ)
        self._retention_lease_ownership: _LeaseOwnership | None = None
        self._held_readiness_workers: dict[str, str] = {}
        self._recorded_readiness_pool_id: str | None = None
        # The controller Deployment and container the liveness-budget override
        # was written to, so its restore needs no lookup.
        self._liveness_budget_target: tuple[str, str] | None = None
        self._cordon_lease_ownership: _LeaseOwnership | None = None
        self._paused_capture_cleanup: _PausedCaptureCleanup | None = None
        self._public_api_lease_ownership: _LeaseOwnership | None = None
        self._redis_fault_clear_ready: bool = False
        self._node_ctl_lease_ownership: _LeaseOwnership | None = None
        self._node_manager_lease_ownership: _LeaseOwnership | None = None
        # The public API autoscaler's bounds before `scale_public_api` pinned
        # them: (name, uid, minReplicas, maxReplicas).
        self._public_api_autoscaler_bounds: tuple[str, str, int, int] | None = None
        # The operator session the console scenarios' API reads and writes use.
        self._console_token: str | None = None
        # The late probe reap's force-delete per sandbox: the idempotency key
        # reserved before its first POST and the operation it was accepted
        # under, so no caller or retry queues a second (`admin_force_delete_sandbox`).
        self._late_reap_deletes: dict[str, dict[str, str]] = {}
        self._late_reap_lock = threading.Lock()
        # (org, name) of each ECW key whose create has not been answered below 500.
        self._unsettled_api_key_creates: set[tuple[str, str]] = set()

    def kubectl(
        self,
        *args: str,
        input_text: str | None = None,
        timeout: float | None = None,
        namespace: str = KIND_NAMESPACE,
        on_dispatch: Callable[[], None] | None = None,
    ) -> CommandResult:
        if namespace not in (KIND_NAMESPACE, KIND_SANDBOX_NAMESPACE):
            raise ValueError(f"refusing kubectl in namespace {namespace!r}")
        deadline = _KUBECTL_DEADLINE.get()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"timed out before kubectl {' '.join(args[:2])}")
            timeout = remaining if timeout is None else min(timeout, remaining)
        if on_dispatch is not None:
            on_dispatch()
        return self.executor.run(
            [
                "kubectl",
                "--context",
                self.config.context,
                "-n",
                namespace,
                *args,
            ],
            input_text=input_text,
            timeout=timeout,
        )

    def acquire_cold_create_setup(self) -> Callable[[], None]:
        # Share the existing Kind mutation Lease conservatively with retention
        # controls. It serializes cooperating smokes, not external administrators.
        return self.acquire_retention_sweeper_mutation()

    def admin_request(
        self,
        method: str,
        resource: str,
        body: dict[str, object] | None = None,
        *,
        expected: tuple[int, ...] = (200, 201, 202, 204),
        idempotency_key: str | None = None,
    ) -> Any:
        self._require_isolated_kind("admin smoke operations")
        token_file = self.environment.get("SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")
        if not token_file:
            raise SmokeConfigurationError("Kind admin operations require a token file")
        token = Path(token_file).read_text().strip()
        if not token:
            raise SmokeConfigurationError("Kind admin token is empty")
        request = Request(
            self.config.api_url.rstrip("/") + "/admin/api/v1/" + resource,
            method=method,
            headers={
                "Authorization": "Bearer " + token,
                "Content-Type": "application/json",
                "Idempotency-Key": idempotency_key or str(uuid.uuid4()),
            },
            data=json.dumps(body).encode() if body is not None else None,
        )
        try:
            try:
                response = _URL_OPEN(request, timeout=30)
            except HTTPError as error:
                response = error
            with response:
                if response.status not in expected:
                    raise SmokeConfigurationError(
                        f"Kind admin {method} {resource}: HTTP {response.status}"
                    )
                raw = response.read()
                return json.loads(raw) if raw else None
        except (OSError, ValueError, HTTPException):
            # Authentication and transport exceptions may contain secrets.
            raise SmokeConfigurationError(
                f"Kind admin {method} {resource} failed"
            ) from None

    def _owned_pool_setup(self) -> Any:
        from space_smoke.kind_cold_create import KindColdCreateSetup

        def assert_lease() -> None:
            if self._retention_lease_ownership is None:
                raise SmokeConfigurationError(
                    "cold setup requires the Kind mutation Lease"
                )
            self._assert_retention_lease_owned()

        assert_lease()
        self._require_isolated_kind("cold setup")
        token_file = self.environment.get("SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")
        receipts = self.environment.get("SPACE_SMOKE_KIND_COLD_RECEIPTS")
        if not token_file or not receipts:
            raise SmokeConfigurationError(
                "cold setup requires an admin token file and durable receipt directory"
            )
        namespace = json.loads(
            _require_ok(
                self.kubectl("get", "namespace", "kube-system", "-o", "json"),
                "identify Kind cluster",
            )
        )

        return KindColdCreateSetup(
            self.admin_request, Path(receipts), namespace["metadata"]["uid"], assert_lease
        )

    def prepare_cold_create(
        self, template: str, config: KindColdCreateConfig
    ) -> ColdCreateSelection:
        return self._owned_pool_setup().prepare(template, config)

    def prepare_warm_pool(
        self, template: str, config: KindWarmPoolConfig
    ) -> WarmPoolSelection:
        return self._owned_pool_setup().prepare_warm(template, config)

    def cold_create_pod(self, sandbox_id: str) -> ColdCreatePod:
        """Observe on-demand pod provenance without changing pool admission."""
        prefix = "space.pplx.net/"
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            f"{prefix}sandbox-id={sandbox_id}",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "observe cold-create pod")
        pods = json.loads(result.stdout).get("items", [])
        if len(pods) != 1:
            return ColdCreatePod(sandbox_id, "", "", False, ("ambiguous-pod",))
        pod = pods[0]
        metadata = pod.get("metadata", {})
        labels = metadata.get("labels", {})
        annotations = metadata.get("annotations", {})
        # The pooled renderer adds these markers; adoption retains the pod.
        # Restore renderers add source markers even when generation is one.
        excluded = (
            "pool-slot-id",
            "pool-config-id",
            "pool-role",
            "checkpoint",
            "suspend-restore-storage-uri",
            "suspend-restore-source-node",
            "fork-disk-restore",
        )
        rejected = tuple(
            key
            for key in excluded
            if prefix + key in labels or prefix + key in annotations
        )
        identity_matches = all(
            values.get(prefix + "sandbox-id") == sandbox_id
            and values.get(prefix + "execution-generation") == "1"
            for values in (labels, annotations)
        )
        name, uid = metadata.get("name", ""), metadata.get("uid", "")
        cold = bool(
            identity_matches
            and name
            and uid
            and not rejected
            and not metadata.get("deletionTimestamp")
            and pod.get("spec", {}).get("runtimeClassName") == "space"
        )
        return ColdCreatePod(sandbox_id, name, uid, cold, rejected)

    def _warm_pool_pod(self, selector: str, value: str) -> WarmPoolCandidate:
        prefix = "space.pplx.net/"
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            f"{prefix}{selector}={value},{prefix}pool-role=warm",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "observe warm-pool pod")
        pods = [
            pod
            for pod in json.loads(result.stdout).get("items", [])
            if not pod.get("metadata", {}).get("deletionTimestamp")
        ]
        if len(pods) != 1:
            error = NoWarmPoolPod if not pods else SmokeConfigurationError
            raise error("warm-pool proof requires exactly one matching live pod")
        pod = pods[0]
        metadata = pod.get("metadata", {})
        labels = metadata.get("labels", {})
        annotations = metadata.get("annotations", {})
        sandbox_id = labels.get(prefix + "sandbox-id", "")
        config_id = labels.get(prefix + "pool-config-id", "")
        slot_id = annotations.get(prefix + "pool-slot-id", "")
        pod_name = metadata.get("name", "")
        pod_uid = metadata.get("uid", "")
        node_name = pod.get("spec", {}).get("nodeName", "")
        if not all(
            (sandbox_id, config_id, slot_id, pod_name, pod_uid, node_name)
        ):
            raise SmokeConfigurationError("warm-pool pod identity is incomplete")
        doctor = self.kubectl(
            "exec",
            self._node_shell_pod(node_name),
            "-c",
            KIND_NODE_SHELL_CONTAINER,
            "--",
            "/space/bin/space-sbxmgr",
            "doctor",
            sandbox_id,
            timeout=30,
        )
        output = _require_ok(doctor, "observe warm-pool sandbox state")
        match = re.search(r"^Doctor: .* \(([^)]+)\)$", output, re.MULTILINE)
        if match is None:
            raise SmokeConfigurationError(
                "warm-pool sandbox state output was not recognized"
            )
        return WarmPoolCandidate(
            sandbox_id,
            pod_name,
            pod_uid,
            config_id,
            slot_id,
            node_name,
            match.group(1),
        )

    def warm_pool_candidate(self, config_id: str) -> WarmPoolCandidate:
        return self._warm_pool_pod("pool-config-id", config_id)

    def warm_pool_claim_pod(self, sandbox_id: str) -> WarmPoolCandidate:
        return self._warm_pool_pod("sandbox-id", sandbox_id)

    def bootstrap(self) -> bool:
        """Bootstrap the stack; whether its image provenance check ran and passed.

        A `SKIP_BOOTSTRAP=1` bootstrap skips that check while Tilt is still
        updating. A scenario the suite runner launched after its own
        bootstrap passed that check repeats none of it, as Native scenarios
        never have: what it checks changes only by provisioning the box,
        recreating the cluster, a Tilt build or another bring-up, none of
        which a scenario does. The cluster's own port mapping holds the API
        port for as long as the cluster runs. Kind's v1 drain scenarios set
        the `drain-keep` override, so their drains stop at `drained` and write
        no tombstone; the v2 drain scenarios assert that they write none.
        """

        if self.config.skip_bootstrap and self.config.suite_bootstrapped:
            return True
        script = REPO_ROOT / "scripts/tests/lib/bootstrap-kind-stack.sh"
        environment = dict(self.environment)
        environment.update(
            {
                "REPO_ROOT": str(REPO_ROOT),
                "API_URL": self.config.api_url,
                "DATA_PLANE_URL": self.config.data_plane_url,
                "KIND_CLUSTER": self.config.cluster,
                "SKIP_BOOTSTRAP": "1" if self.config.skip_bootstrap else "0",
                "BOOTSTRAP_TIMEOUT": str(self.config.bootstrap_timeout),
            }
        )
        entry = "bootstrap_kind_stack"
        with tempfile.TemporaryDirectory(prefix="space-smoke-bootstrap-") as scratch:
            passed = Path(scratch) / "provenance-passed"
            environment["KIND_STACK_PROVENANCE_PASSED_FILE"] = str(passed)
            result = self.executor.run(
                ["bash", "-c", f"source {shlex.quote(str(script))}; {entry}"],
                env=environment,
                # The shell helper has bounded waits after its configurable API
                # deadline. Keep an outer subprocess deadline around all of them.
                timeout=(
                    self.config.bootstrap_timeout + KIND_BOOTSTRAP_POST_API_TIMEOUT_SECONDS
                ),
            )
            _require_ok(result, "kind stack bootstrap")
            return passed.exists()

    @staticmethod
    def _returned_value(output: str) -> str:
        """The first row of a `RETURNING` result, or `""` if it returned none.

        `-t` suppresses the row-count footer for a SELECT but **not** the
        command tag of a DML statement, so `UPDATE … RETURNING id` writes two
        lines: the id, then `UPDATE 1`. A statement that matched **no** row
        emits the tag alone (`UPDATE 0`), so reading the output as a whole,
        or its first line, turns "matched nothing" into a value. A leading
        command tag therefore reads as no rows, which is what it means.
        """

        lines = [line.strip() for line in output.strip().splitlines() if line.strip()]
        if not lines or _PSQL_COMMAND_TAG.match(lines[0]):
            return ""
        return lines[0]

    def _psql(self, sql: str, *, action: str, timeout: float | None = None) -> str:
        """Run one statement on the stack's Postgres; tuples-only output."""

        result = self.kubectl(
            "exec",
            "-i",
            "space-postgres-0",
            "--",
            # Loopback TLS, as kind_stack_psql connects: the server refuses
            # unencrypted TCP.
            "env",
            "PGHOST=127.0.0.1",
            "PGSSLMODE=require",
            "psql",
            "-U",
            "spaceuser",
            "-d",
            "spacedb",
            "-v",
            "ON_ERROR_STOP=1",
            "-tA",
            input_text=sql,
            timeout=timeout,
        )
        _require_ok(result, action)
        return result.stdout.strip()

    # Named privileged operations for retention scenarios; the SQL templates
    # are module constants so tests can pin their shape without a cluster.
    def _controller_env(self) -> dict[str, str]:
        result = self.kubectl(
            "get",
            "deploy",
            "-l",
            KIND_CONTROLLER_SELECTOR,
            "-o",
            "jsonpath={.items[0].spec.template.spec.containers[0].env}",
        )
        _require_ok(result, "read cluster-controller deployment env")
        return _literal_retention_env(json.loads(result.stdout or "[]"), "deployment")

    def _running_controller_envs(self) -> list[dict[str, str]]:
        """The literal env of every running, not-terminating controller pod."""

        result = self.kubectl(
            "get", "pods", "-l", KIND_CONTROLLER_SELECTOR, "-o", "json", timeout=15
        )
        _require_ok(result, "read cluster-controller pods")
        envs = []
        for pod in json.loads(result.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            if (pod.get("status") or {}).get("phase") != "Running" or metadata.get(
                "deletionTimestamp"
            ):
                continue
            containers = (pod.get("spec") or {}).get("containers") or [{}]
            envs.append(_literal_retention_env(containers[0].get("env") or [], "pod"))
        return envs

    def _controller_deployment(self) -> str:
        result = self.kubectl(
            "get",
            "deploy",
            "-l",
            KIND_CONTROLLER_SELECTOR,
            "-o",
            "jsonpath={.items[0].metadata.name}",
            timeout=15,
        )
        name = _require_ok(result, "resolve cluster-controller deployment").strip()
        if not name:
            raise RuntimeError(
                "no deployment matched the cluster-controller kind selector"
            )
        return name

    def _internal_api_deployment(self) -> str:
        result = self.kubectl(
            "get", "deploy", "-l", KIND_INTERNAL_API_SELECTOR,
            "-o", "jsonpath={.items[0].metadata.name}",
        )
        name = _require_ok(result, "resolve internal-api deployment").strip()
        if not name:
            raise RuntimeError("no deployment matched the internal-api kind selector")
        return name

    def retention_sweeper_config(self) -> RetentionSweeperConfig:
        return _retention_sweeper_config(self._controller_env())

    def running_retention_sweeper_config(self) -> RetentionSweeperConfig | None:
        configs = {_retention_sweeper_config(env) for env in self._running_controller_envs()}
        return configs.pop() if len(configs) == 1 else None

    # ----- Cluster-visible mutation Leases --------------------------------------
    #
    # One Lease per (kind context, guarded resource). Retention guards the
    # cluster-controller deployment; the worker-cordon Lease guards node
    # schedulability. Cold-create shares retention's. The mechanics are shared
    # here so a new guarded resource is ~5 lines, not a copy of ~90.

    def _acquire_named_mutation_lease(
        self,
        name: str,
        subject: str,
        *,
        check_existing: Callable[[Mapping[str, object]], None] | None = None,
        repair: Callable[[Mapping[str, object], _LeaseOwnership], None] | None = None,
        reclaim_dead_holder: Callable[[Mapping[str, object]], bool] | None = None,
        annotations: Mapping[str, str | None] | None = None,
        holder_annotations: Sequence[str] = (),
        clear_on_release: Sequence[str] = (),
        duration_seconds: int = RETENTION_MUTATION_LEASE_DURATION_SECONDS,
    ) -> _LeaseOwnership:
        """Create or take over `name`; refuse while another live holder exists.

        `check_existing` may veto takeover from the observed metadata before
        any write. The patch tests that same resourceVersion.
        `repair` runs with the previous document and the new ownership on every
        acquisition of an existing Lease, released or expired, and only AFTER
        the resourceVersion-guarded patch has succeeded. A holder whose cleanup
        failed releases with its records still on the Lease, so a released
        Lease is no proof that nothing is left to undo. Two contenders can both
        read the same Lease; running repairs before the patch would let the
        loser undo a fault the winner has since started. The callback must
        fence its own writes on `ownership`. A Lease with a repair (or an
        explicit `reclaim_dead_holder` predicate) may also be taken over from a
        holder `_holder_process_gone` proves dead, since the repair undoes what
        that holder left. If the repair fails, the Lease is released with its
        records for the next holder to retry.
        """

        holder = (
            f"uid={os.getuid()};pid={os.getpid()};host={socket.gethostname()};"
            f"token={secrets.token_hex(16)}"
        )
        if holder_annotations:
            # Stamped with this acquisition's holder identity.
            annotations = {**(annotations or {}), **dict.fromkeys(holder_annotations, holder)}
        acquired_at = datetime.now(UTC)
        spec = {
            "holderIdentity": holder,
            "leaseDurationSeconds": duration_seconds,
            "acquireTime": _kube_timestamp(acquired_at),
            "renewTime": _kube_timestamp(acquired_at),
        }
        observed = self.kubectl("get", "lease", name, "-o", "json", timeout=15)
        if observed.returncode != 0:
            if "notfound" not in observed.detail().lower():
                raise SmokeConfigurationError(
                    f"could not inspect the {subject} Lease: "
                    f"{observed.detail() or '<no output>'}"
                )
            create_metadata: dict[str, object] = {"name": name, "namespace": KIND_NAMESPACE}
            initial_annotations = {
                key: value for key, value in (annotations or {}).items() if value is not None
            }
            if initial_annotations:
                create_metadata["annotations"] = initial_annotations
            document = {
                "apiVersion": "coordination.k8s.io/v1",
                "kind": "Lease",
                "metadata": create_metadata,
                "spec": spec,
            }
            created = self.kubectl(
                "create", "-f", "-", "-o", "json", input_text=json.dumps(document), timeout=15
            )
            if created.returncode != 0:
                detail = created.detail()
                if "alreadyexists" in detail.lower():
                    raise SmokeConfigurationError(
                        f"another smoke holds the {subject} Lease on this kind cluster"
                    )
                self._reconcile_ambiguous_lease_write(
                    name, holder, subject, restore_annotations=dict.fromkeys(initial_annotations, None)
                )
                raise SmokeConfigurationError(
                    f"could not create the {subject} Lease: {detail or '<no output>'}"
                )
            lease = _lease_document(created.stdout)
        else:
            lease = _lease_document(observed.stdout)
            metadata, current_spec = _lease_parts(lease)
            if check_existing is not None:
                check_existing(metadata)
            current_holder = current_spec.get("holderIdentity")
            if current_holder:
                duration = current_spec.get("leaseDurationSeconds")
                renewed = current_spec.get("renewTime") or current_spec.get(
                    "acquireTime"
                )
                if not isinstance(duration, int) or duration <= 0:
                    raise SmokeConfigurationError(
                        f"existing {subject} Lease has an unsafe duration"
                    )
                can_reclaim = (
                    reclaim_dead_holder(lease)
                    if reclaim_dead_holder is not None
                    else repair is not None
                )
                if acquired_at < _parse_kube_timestamp(renewed) + timedelta(
                    seconds=duration
                ) and not (can_reclaim and _holder_process_gone(current_holder)):
                    raise SmokeConfigurationError(
                        f"another smoke holds the {subject} Lease on this kind "
                        f"cluster (owner {current_holder})"
                    )
            previous = lease
            prev_ann = _lease_annotations(previous)
            try:
                lease = self._replace_lease_spec(
                    name, metadata, spec, subject=subject, annotations=annotations, timeout=15
                )
            except SmokeConfigurationError:
                self._reconcile_ambiguous_lease_write(
                    name, holder, subject, expected_uid=str(metadata["uid"]),
                    restore_annotations={k: prev_ann.get(k) for k in (annotations or {})},
                )
                raise

        metadata, _ = _lease_parts(lease)
        ownership = _LeaseOwnership(
            name=name,
            uid=metadata["uid"],
            holder=holder,
            subject=subject,
            clear_annotations=tuple(clear_on_release),
        )
        if observed.returncode == 0 and repair is not None:
            try:
                repair(previous, ownership)
            except BaseException:
                with contextlib.suppress(Exception):
                    self._release_lease(ownership)
                raise
        return ownership

    def _reconcile_ambiguous_lease_write(
        self, name: str, holder: str, subject: str, *,
        expected_uid: str | None = None, restore_annotations: Mapping[str, str | None] | None = None,
    ) -> None:
        tok = _KUBECTL_DEADLINE.set(None)
        try:
            with contextlib.suppress(Exception):
                check = self.kubectl("get", "lease", name, "-o", "json", timeout=CLEANUP_REQUEST_SECONDS)
                if check.returncode != 0:
                    return
                chk_meta, chk_spec = _lease_parts(_lease_document(check.stdout))
                if chk_spec.get("holderIdentity") == holder and (expected_uid is None or chk_meta["uid"] == expected_uid):
                    self._replace_lease_spec(
                        name, chk_meta, {**chk_spec, "holderIdentity": ""},
                        subject=subject, annotations=restore_annotations or None, timeout=CLEANUP_REQUEST_SECONDS,
                    )
        finally:
            _KUBECTL_DEADLINE.reset(tok)

    def _release_lease(self, ownership: _LeaseOwnership) -> None:
        # Bounded: it runs in scenario cleanup, after compensations that may
        # have spent most of its shared budget.
        current = self.kubectl(
            "get", "lease", ownership.name, "-o", "json", timeout=CLEANUP_REQUEST_SECONDS
        )
        if current.returncode != 0:
            raise RuntimeError(
                f"could not inspect the {ownership.subject} Lease during release: "
                f"{current.detail() or '<no output>'}"
            )
        metadata, spec = _lease_parts(_lease_document(current.stdout))
        if (
            metadata["uid"] != ownership.uid
            or spec.get("holderIdentity") != ownership.holder
        ):
            raise RuntimeError(
                f"refusing to release {ownership.subject} Lease owned by another caller"
            )
        released = dict(spec)
        released["holderIdentity"] = ""
        clear = dict.fromkeys(ownership.clear_annotations, None) or None
        self._replace_lease_spec(
            ownership.name,
            metadata,
            released,
            subject=ownership.subject,
            annotations=clear,
            timeout=CLEANUP_REQUEST_SECONDS,
        )

    def _assert_lease_owned(
        self, ownership: _LeaseOwnership, action: str, *, timeout: float | None = None
    ) -> tuple[dict[str, object], dict[str, object]]:
        current = self.kubectl("get", "lease", ownership.name, "-o", "json", timeout=timeout)
        if current.returncode != 0:
            raise SmokeConfigurationError(
                f"{ownership.subject} Lease cannot be verified before {action}: "
                f"{current.detail() or '<no output>'}"
            )
        metadata, spec = _lease_parts(_lease_document(current.stdout))
        duration = spec.get("leaseDurationSeconds")
        renewed = spec.get("renewTime") or spec.get("acquireTime")
        if (
            metadata["uid"] != ownership.uid
            or spec.get("holderIdentity") != ownership.holder
            or not isinstance(duration, int)
            or duration <= 0
            or datetime.now(UTC)
            >= _parse_kube_timestamp(renewed) + timedelta(seconds=duration)
        ):
            # Keep "live mutation Lease" contiguous: callers and their tests
            # match on that phrase regardless of which resource is guarded.
            raise SmokeConfigurationError(
                f"refusing {action} without the caller's live mutation Lease "
                f"({ownership.subject})"
            )
        if ownership is self._cordon_lease_ownership:
            _check_capture_marker(metadata, self._paused_capture_cleanup)
        return metadata, spec

    def _renew_lease(
        self,
        ownership: _LeaseOwnership,
        action: str,
        annotations: (
            Mapping[str, str | None] | Callable[[Mapping[str, object]], Mapping[str, str | None]] | None
        ) = None,
        *,
        deadline: float | None = None,
    ) -> None:
        """Renew our live Lease and set or clear `annotations` in one guarded patch.

        Callers renew right before each write a successor could own. A runner
        stopped past its Lease's expiry may resume after a successor took over
        and repaired its records; the patch tests uid, resourceVersion and
        holder, so that runner fails here instead of undoing the successor's
        fault or erasing its records, and a renewed Lease cannot expire under
        the write that follows. With `deadline` (a `time.monotonic()` value),
        the read and the patch each get only what is left of it.
        """

        def request_timeout() -> float:
            if deadline is None:
                return 15.0
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"{action} ran out of its budget before the Lease write")
            return min(15.0, remaining)

        metadata, _ = self._assert_lease_owned(ownership, action, timeout=request_timeout())
        if annotations is not None and not isinstance(annotations, Mapping):
            # Derive read-modify-write updates from the very version we fence.
            annotations = annotations(metadata)
        patch: list[dict[str, object]] = [
            {"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": metadata["resourceVersion"],
            },
            {"op": "test", "path": "/spec/holderIdentity", "value": ownership.holder},
            {
                "op": "add",
                "path": "/spec/renewTime",
                "value": _kube_timestamp(datetime.now(UTC)),
            },
        ]
        _append_lease_annotation_ops(patch, metadata, annotations)
        result = self.kubectl(
            "patch",
            "lease",
            ownership.name,
            "--type=json",
            "--patch",
            json.dumps(patch),
            timeout=request_timeout(),
        )
        if result.returncode != 0:
            raise SmokeConfigurationError(
                f"{ownership.subject} Lease changed under {action}; refusing to write: "
                f"{result.detail() or '<no output>'}"
            )

    def _annotate_lease(self, name: str, key: str, value: str | None, metadata: Mapping[str, object]) -> None:
        assignment = f"{key}-" if value is None else f"{key}={value}"
        version = f"--resource-version={metadata['resourceVersion']}"
        _require_ok(
            self.kubectl("annotate", "lease", name, assignment, "--overwrite", version),
            f"annotate Lease {name}",
        )

    def _replace_lease_spec(
        self,
        name: str,
        metadata: Mapping[str, object],
        spec: Mapping[str, object],
        *,
        subject: str,
        annotations: Mapping[str, str | None] | None = None,
        timeout: float | None = None,
    ) -> dict[str, object]:
        patch: list[dict[str, object]] = [
            {"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
            {"op": "replace", "path": "/spec", "value": dict(spec)},
        ]
        _append_lease_annotation_ops(patch, metadata, annotations)
        result = self.kubectl(
            "patch",
            "lease",
            name,
            "--type=json",
            "--patch",
            json.dumps(patch),
            "-o",
            "json",
            timeout=timeout,
        )
        if result.returncode != 0:
            raise SmokeConfigurationError(
                f"{subject} Lease changed concurrently; refusing unsafe ownership: "
                f"{result.detail() or '<no output>'}"
            )
        return _lease_document(result.stdout)

    # ----- Retention: thin wrappers over the generic Lease -----------------------

    def _acquire_controller_mutation_lease(
        self,
        *,
        holder_annotations: Sequence[str] = (),
        clear_on_release: Sequence[str] = (),
    ) -> Callable[[], None]:
        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]

        def repair_orphaned_controller_mutations(
            previous: Mapping[str, object], ownership: _LeaseOwnership
        ) -> None:
            prev_ann = _lease_annotations(previous)
            self._undo_recorded_warm_pool_readiness_writes(ownership, prev_ann)
            if not holder_annotations and prev_ann.get(CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION) is not None:
                self._renew_lease(
                    ownership,
                    "clearing the warm-pool readiness holder marker",
                    {CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION: None},
                )

        ownership = self._acquire_named_mutation_lease(
            f"space-smoke-retention-{context_hash}",
            "retention controller mutation",
            repair=repair_orphaned_controller_mutations,
            reclaim_dead_holder=_is_warm_pool_readiness_controller_lease,
            holder_annotations=holder_annotations,
            clear_on_release=clear_on_release,
        )
        self._retention_lease_ownership = ownership
        self._held_readiness_workers = {}
        self._recorded_readiness_pool_id = None

        def release() -> None:
            try:
                self._release_lease(ownership)
            finally:
                if self._retention_lease_ownership is ownership:
                    self._retention_lease_ownership = None
                    self._held_readiness_workers = {}
                    self._recorded_readiness_pool_id = None

        return release

    def acquire_retention_sweeper_mutation(self) -> Callable[[], None]:
        return self._acquire_controller_mutation_lease()

    def acquire_warm_pool_readiness_mutation(self) -> Callable[[], None]:
        return self._acquire_controller_mutation_lease(
            holder_annotations=(CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION,),
            clear_on_release=(CONTROLLER_WARM_POOL_READINESS_HOLDER_ANNOTATION,),
        )

    def _assert_retention_lease_owned(self) -> None:
        ownership = self._retention_lease_ownership
        if ownership is None:
            return
        self._assert_lease_owned(ownership, "a retention controller deployment write")

    def retention_sweeper_env(self) -> dict[str, str | None]:
        env = self._controller_env()
        return {key: env.get(key) for key in RETENTION_SWEEPER_ENV_KEYS}

    def set_retention_sweeper_env(self, overrides: Mapping[str, str | None]) -> None:
        unknown = sorted(set(overrides) - set(RETENTION_SWEEPER_ENV_KEYS))
        if unknown:
            raise ValueError(f"refusing non-sweeper env keys: {unknown}")
        for key, value in overrides.items():
            if value is None:
                continue
            valid_value = (
                value in _RETENTION_BOOLEAN_ENV_VALUES
                if key in _RETENTION_BOOLEAN_ENV_KEYS
                else _RETENTION_ENV_VALUE.fullmatch(value) is not None
            )
            if not valid_value:
                raise ValueError(f"refusing sweeper env value {value!r} for {key}")
        self._apply_retention_sweeper_env(overrides)

    def restore_retention_sweeper_env(self, standing: Mapping[str, str | None]) -> None:
        """Restore the literal values captured from the deployment.

        The controller treats unrecognized boolean strings as defaults, so
        restoration must preserve an existing value such as ``yes`` rather
        than applying the stricter vocabulary used for smoke overrides.
        """

        unknown = sorted(set(standing) - set(RETENTION_SWEEPER_ENV_KEYS))
        if unknown:
            raise ValueError(f"refusing non-sweeper env keys: {unknown}")
        self._apply_retention_sweeper_env(standing)

    def _apply_retention_sweeper_env(self, values: Mapping[str, str | None]) -> None:
        assignments = [
            f"{key}-" if values[key] is None else f"{key}={values[key]}"
            for key in RETENTION_SWEEPER_ENV_KEYS
            if key in values
        ]
        if not assignments:
            return
        self._assert_retention_lease_owned()
        deployment = self._controller_deployment()
        # At the charts' pace, not `_fast_rollout`'s: the sweeper runs on the
        # Lease holder, and surging every replica retires the old holder only
        # as the rollout ends, so the new knobs took hold later (on the kind
        # bench the Lease reached a new pod ~9 s after the write, against
        # ~6.5 s) even though this wait, which does not drain, returned sooner.
        _require_ok(
            self.kubectl("set", "env", f"deploy/{deployment}", *assignments),
            "set retention sweeper env",
        )
        _require_ok(
            self.kubectl(
                "rollout",
                "status",
                f"deploy/{deployment}",
                "--timeout=180s",
                timeout=200,
            ),
            "await cluster-controller rollout",
        )

    def ready_full_snapshots(self, sandbox_id: str) -> list[SnapshotRecord]:
        rows = self._psql(
            READY_FULL_SNAPSHOTS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list ready full snapshots",
        )
        records = []
        for line in rows.splitlines():
            snapshot_id, artifact_id, artifact_kind, storage_uri, location_count = (
                line.split("|", 4)
            )
            records.append(
                SnapshotRecord(
                    snapshot_id=snapshot_id,
                    artifact_id=artifact_id,
                    artifact_kind=artifact_kind,
                    storage_uri=storage_uri,
                    storage_location_count=int(location_count),
                )
            )
        return records

    def pin_current_artifact(self, sandbox_id: str, record: SnapshotRecord) -> bool:
        updated = self._psql(
            PIN_CURRENT_ARTIFACT_SQL.format(
                sandbox_id=_sql_uuid(sandbox_id),
                artifact_id=_sql_uuid(record.artifact_id),
                artifact_kind=_sql_identifier_ish(record.artifact_kind),
            ),
            action="pin current artifact marker",
        )
        return bool(self._returned_value(updated))

    def snapshot_exists(self, snapshot_id: str) -> bool:
        return bool(
            self._psql(
                SNAPSHOT_EXISTS_SQL.format(snapshot_id=_sql_uuid(snapshot_id)),
                action="probe snapshot row",
            )
        )

    def snapshot_storage_exists(
        self, record: SnapshotRecord, *, timeout: float
    ) -> bool:
        """Whether the selected storage prefix still contains an object."""

        bucket, prefix, endpoint, environment = self._snapshot_storage_target(record)
        result = self.executor.run(
            [
                "aws",
                "--no-cli-pager",
                "--endpoint-url",
                endpoint,
                "s3api",
                "list-objects-v2",
                "--bucket",
                bucket,
                "--prefix",
                prefix,
                "--max-keys",
                "1",
                "--output",
                "json",
            ],
            env=environment,
            timeout=timeout,
        )
        output = _require_ok(result, "probe snapshot storage prefix")
        try:
            return int(json.loads(output).get("KeyCount", 0)) > 0
        except (AttributeError, TypeError, ValueError, json.JSONDecodeError) as error:
            raise RuntimeError(
                "object-store prefix probe returned an invalid listing: "
                f"snapshot_id={record.snapshot_id}"
            ) from error

    def delete_snapshot_storage(self, record: SnapshotRecord) -> None:
        """Delete one scenario snapshot prefix to inject a post-reap crash."""

        bucket, prefix, endpoint, environment = self._snapshot_storage_target(record)
        validate_loopback_environment(
            endpoint,
            self.environment.get("SPACE_SMOKE_ALLOW_REMOTE_S3_DELETE", "0") == "1",
            scenario_id="local.retention_claim_finish_forward",
            endpoint_name="S3_ENDPOINT",
            remote_override_name="SPACE_SMOKE_ALLOW_REMOTE_S3_DELETE",
        )
        result = self.executor.run(
            [
                "aws",
                "--no-cli-pager",
                "--endpoint-url",
                endpoint,
                "s3",
                "rm",
                f"s3://{bucket}/{prefix}",
                "--recursive",
            ],
            env=environment,
            timeout=30,
        )
        _require_ok(result, "inject a crash after snapshot byte deletion")

    def _snapshot_storage_target(
        self, record: SnapshotRecord | SnapshotRowFacts
    ) -> tuple[str, str, str, dict[str, str | None]]:
        parsed = urlsplit(record.storage_uri)
        raw_prefix = parsed.path.lstrip("/").rstrip("/")
        if parsed.scheme != "s3" or not parsed.netloc or not raw_prefix:
            raise SmokeConfigurationError(
                "snapshot storage URI is not a scoped s3 prefix: "
                f"snapshot_id={record.snapshot_id}"
            )
        prefix = f"{raw_prefix}/"
        region = parse_qs(parsed.query).get("region", ["us-east-1"])[0]
        endpoint = self.environment.get("S3_ENDPOINT", "http://127.0.0.1:8333")
        environment = {
            "AWS_SESSION_TOKEN": None,
            "AWS_SECURITY_TOKEN": None,
            "AWS_PROFILE": None,
            "AWS_DEFAULT_PROFILE": None,
            "AWS_WEB_IDENTITY_TOKEN_FILE": None,
            "AWS_ROLE_ARN": None,
            "AWS_ROLE_SESSION_NAME": None,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_ACCESS_KEY_ID": self.environment.get(
                "SPACE_SMOKE_S3_ACCESS_KEY_ID", "localadmin"
            ),
            "AWS_SECRET_ACCESS_KEY": self.environment.get(
                "SPACE_SMOKE_S3_SECRET_ACCESS_KEY", "localadmin-dev-secret"
            ),
            "AWS_REGION": region,
            "AWS_DEFAULT_REGION": region,
            "AWS_EC2_METADATA_DISABLED": "true",
        }
        return parsed.netloc, prefix, endpoint, environment

    def mark_snapshot_deleting(self, snapshot_id: str) -> bool:
        updated = self._psql(
            MARK_SNAPSHOT_DELETING_SQL.format(snapshot_id=_sql_uuid(snapshot_id)),
            action="inject a crash-orphaned prune claim",
        )
        return bool(self._returned_value(updated))

    def deleting_snapshots(self, sandbox_id: str) -> list[str]:
        rows = self._psql(
            DELETING_SNAPSHOTS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list parked prune claims",
        )
        return [line for line in rows.splitlines() if line]

    def mint_api_key(
        self,
        name: str,
        *,
        org_id: str = SMOKE_API_KEY_ORG_ID,
        user_id: str = SMOKE_API_KEY_USER_ID,
    ) -> str:
        """Create an ECW key named `name` through the admin API; its secret.

        The server mints the secret and answers it once, so it is read off the
        create response or not at all. `name` must be unique to the run: it is
        how `revoke_api_key` finds the key, including one whose create
        committed though its reply was lost or was a server error. Until a
        reply below 500 arrives the name is recorded as unsettled, which makes
        that revoke wait for it.
        """

        org = _sql_uuid(org_id)
        unsettled = (org, name)
        self._unsettled_api_key_creates.add(unsettled)
        try:
            status, _, raw = self._admin_request(
                "POST",
                f"orgs/{org}/api-keys",
                body={"name": name, "allowed_surfaces": ["ecw"], "user_id": _sql_uuid(user_id)},
                timeout=API_KEY_REQUEST_SECONDS,
            )
        except SmokeConfigurationError:
            # Never sent: `_admin_request` raises this type only from the
            # isolation guard and the admin login, both before it builds the
            # request; a failure once the request is out is a RuntimeError,
            # which leaves the name unsettled.
            self._unsettled_api_key_creates.discard(unsettled)
            raise
        # A 201 names the key. Every 4xx this route answers is produced before
        # its INSERT or by an INSERT that failed, so it stored nothing. A 5xx
        # does not settle it: the handler answers 500 for a database error after
        # the INSERT was sent, and the admin audit layer answers 500 for a
        # committed 201 whose audit write failed.
        if status < 500:
            self._unsettled_api_key_creates.discard(unsettled)
        if status != 201:
            raise SmokeConfigurationError(f"admin create of ECW API key {name}: HTTP {status}")
        try:
            created = json.loads(raw)
        except ValueError:
            raise SmokeConfigurationError(f"admin create of ECW API key {name}: body was not JSON") from None
        key = created.get("api_key") if isinstance(created, dict) else None
        secret = created.get("secret") if isinstance(created, dict) else None
        if (
            not isinstance(key, dict)
            or key.get("name") != name
            or key.get("org_id") != org
            or key.get("allowed_surfaces") != ["ecw"]
            or not isinstance(secret, str)
            or not _API_KEY_SECRET.fullmatch(secret)
        ):
            # The secret is never quoted: the key may have been stored, and the
            # caller's revoke finds it by name.
            raise SmokeConfigurationError(
                f"admin create of ECW API key {name} answered an unexpected shape"
            )
        return secret

    def revoke_api_key(self, name: str, *, org_id: str = SMOKE_API_KEY_ORG_ID) -> None:
        """Revoke every live key of the org named `name`; idempotent.

        Revocation keeps the row, with `revoked_at` set and its hash replaced:
        later database-backed lookups of the key reject the secret, while a
        data-plane route already cached for it stays usable until that cache
        entry expires (the data plane's `--route-cache-ttl-ms`).

        A create still unsettled is searched for: list requests stop being
        issued `API_KEY_CREATE_SETTLE_SECONDS` after the revoke starts, and
        each list request and each pause between them is capped by the time
        left. The isolation check, and without a token file the admin login,
        that run before each request keep their own limits. Finding nothing
        by then is a failure, since whether a live key was left cannot be
        told, and so is a list that fails or answers anything but 200: the
        revoke ends there.

        Run as a compensation of the scenario's own scope, whose cleanup has
        a deadline, every request also stays within that step's remaining
        time. A caller that sees no cleanup deadline gets the 30 s bounds
        alone: the suite runner, and a compensation of a `ResourceScope`
        closed without a timeout, as the private template build's is.

        Every failure names the key, never its secret or a token.
        """

        org = _sql_uuid(org_id)
        unsettled = (org, name)
        started = time.monotonic()
        cleanup_left = cleanup_seconds_left()
        budget_end = None if cleanup_left is None else started + cleanup_left
        settle_end = started + API_KEY_CREATE_SETTLE_SECONDS
        if budget_end is not None:
            settle_end = min(settle_end, budget_end)

        def unsettled_failure() -> SmokeConfigurationError:
            return SmokeConfigurationError(
                f"the create of ECW API key {name} got no reply or a server error, and no "
                "key by that name was listed within the settle time; inspect the "
                "organization's keys by that name"
            )

        def request_timeout(end: float | None, pending: bool) -> float:
            if end is None:
                return API_KEY_REQUEST_SECONDS
            left = end - time.monotonic()
            if left <= 0:
                if pending:
                    raise unsettled_failure()
                raise SmokeConfigurationError(f"revoking ECW API key {name} ran out of cleanup time")
            return min(API_KEY_REQUEST_SECONDS, left)

        def admin(method: str, resource: str, timeout: float) -> tuple[int, bytes]:
            # The errors `_admin_request` raises name the route, never the
            # bearer, so they can be carried with the key's name. A scenario or
            # cleanup timeout is a RuntimeError too, raised by the alarm in
            # whatever runs, and leaves as it came: the runner and the scope
            # report a timeout by its type.
            try:
                status, _, raw = self._admin_request(method, resource, timeout=timeout)
            except ScenarioTimedOut:
                raise
            except (RuntimeError, SmokeConfigurationError) as error:
                raise SmokeConfigurationError(
                    f"revoking ECW API key {name}: {error}"
                ) from None
            return status, raw

        while True:
            pending = unsettled in self._unsettled_api_key_creates
            end = settle_end if pending else budget_end
            try:
                status, raw = admin("GET", f"orgs/{org}/api-keys", request_timeout(end, pending))
            except SmokeConfigurationError:
                # A list cut off at the settle deadline ends the search there.
                if pending and time.monotonic() >= settle_end:
                    raise unsettled_failure() from None
                raise
            if status != 200:
                raise SmokeConfigurationError(
                    f"revoking ECW API key {name}: the admin list of the organization's keys "
                    f"answered HTTP {status}"
                )
            try:
                listing = json.loads(raw)
            except ValueError:
                listing = None
            if not isinstance(listing, list):
                raise SmokeConfigurationError(
                    f"revoking ECW API key {name}: the admin list of the organization's keys "
                    "was not a JSON array"
                )
            ids = [
                _sql_uuid(str(item.get("id")))
                for item in listing
                if isinstance(item, dict) and item.get("name") == name
            ]
            if ids or not pending:
                break
            left = settle_end - time.monotonic()
            if left <= 0:
                raise unsettled_failure()
            time.sleep(min(1.0, left))
        for key_id in ids:
            status, _ = admin(
                "DELETE", f"orgs/{org}/api-keys/{key_id}", request_timeout(budget_end, False)
            )
            if status not in (204, 404):
                raise SmokeConfigurationError(f"admin revoke of ECW API key {name}: HTTP {status}")
        self._unsettled_api_key_creates.discard(unsettled)

    # ----- NodeFaultControl / RestoreStateRead / RestorePodRead -----------------
    #
    # The cross-node durable-restore scenario forces a restore off the node
    # that holds the suspended bytes. Kubernetes offers no per-sandbox "restore
    # elsewhere" hint — cordon and drain are the only placement levers — so on
    # a disposable kind cluster the scenario cordons the source worker for the
    # restore window. Nothing here is reachable from the deployed backend.

    def acquire_worker_cordon_mutation(self) -> Callable[[], None]:
        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]
        name = f"space-smoke-cordon-{context_hash}"

        def repair_orphaned_cordon(
            previous: Mapping[str, object], ownership: _LeaseOwnership
        ) -> None:
            # A previous holder that died, or whose uncordon failed, left the
            # node it cordoned recorded; nothing in SPACE ever uncordons, so
            # undo it. This runs only after we own the Lease, and re-checks
            # that ownership right before the write, so a contender that lost
            # the takeover can never uncordon the winner's fault.
            recorded = _cordon_entries(previous.get("metadata"))
            for node in recorded:
                metadata, _ = self._assert_lease_owned(ownership, "an orphaned-cordon repair")
                _check_capture_marker(metadata)
                _require_ok(
                    self.kubectl("uncordon", _kube_node_name(node), timeout=30),
                    f"uncordon kube node {node} orphaned by an expired smoke Lease",
                )
            if recorded:
                metadata, _ = self._assert_lease_owned(ownership, "clearing repaired cordons")
                _check_capture_marker(metadata)
                self._annotate_lease(name, CORDONED_NODE_ANNOTATION, None, metadata)

        ownership = self._acquire_named_mutation_lease(
            name, "worker cordon mutation", check_existing=_check_capture_marker, repair=repair_orphaned_cordon
        )
        self._cordon_lease_ownership = ownership

        def release() -> None:
            # ResourceScope runs this even when an earlier compensation failed.
            capture = self._paused_capture_cleanup
            if capture is not None:
                if capture.owner is not ownership:
                    raise SmokeConfigurationError("the capture drain holds another worker-cordon Lease")
                raise RuntimeError(f"worker cordon Lease release withheld: {capture.remaining}")
            self._assert_lease_owned(ownership, "releasing the worker-cordon Lease", timeout=CLEANUP_REQUEST_SECONDS)
            self._release_lease(ownership)
            if self._cordon_lease_ownership is ownership:
                self._cordon_lease_ownership = None
                self._paused_capture_cleanup = None

        return release

    def cordon_kube_node(self, node_name: str) -> None:
        ownership = self._cordon_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                "refusing a worker cordon without the caller's live mutation Lease"
            )
        node = _kube_node_name(node_name)
        metadata, _ = self._assert_lease_owned(ownership, f"cordoning {node}")
        # Record first: if we die between here and the patch, the next holder
        # over-cleans (uncordon is idempotent) rather than leaving a node stuck.
        recorded = _cordon_entries(metadata)
        self._annotate_lease(
            ownership.name, CORDONED_NODE_ANNOTATION, ",".join(dict.fromkeys([*recorded, node])), metadata
        )
        _require_ok(self.kubectl("cordon", node, timeout=30), f"cordon kube node {node}")

    def uncordon_kube_node(self, node_name: str) -> None:
        node = _kube_node_name(node_name)
        ownership = self._cordon_lease_ownership
        # Placement cleanup is armed before the capture override reads its standing value.
        if self._paused_capture_cleanup is not None and self._paused_capture_cleanup.owner is not ownership:
            raise SmokeConfigurationError("the capture drain lost its worker-cordon Lease")
        if ownership is not None:
            self._renew_lease(ownership, f"uncordoning {node}")
        _require_ok(
            self.kubectl("uncordon", node, timeout=30), f"uncordon kube node {node}"
        )
        if ownership is not None:
            # Never clear a successor's record if ownership changed during the uncordon.
            metadata, spec = self._assert_lease_owned(ownership, f"clearing the cordon of {node}", timeout=15)
            recorded = _cordon_entries(metadata)
            if node not in recorded:
                return
            left = [n for n in recorded if n != node]
            self._replace_lease_spec(
                ownership.name, metadata, spec, subject=ownership.subject,
                annotations={CORDONED_NODE_ANNOTATION: ",".join(left) or None}, timeout=15,
            )

    def sandbox_pod_placement(self, sandbox_id: str) -> SandboxPodPlacement | None:
        """Read the sandbox pod's bound kube node and execution generation."""

        result = self.kubectl(
            "get",
            "pods",
            "-l",
            f"space.pplx.net/sandbox-id={_sql_uuid(sandbox_id)}",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "observe sandbox pod placement")
        pods = [
            pod
            for pod in json.loads(result.stdout or "{}").get("items", [])
            if pod.get("spec", {}).get("nodeName")
        ]
        if len(pods) != 1:
            return None
        pod = pods[0]
        metadata = pod.get("metadata", {})
        annotations = metadata.get("annotations", {}) or {}
        return SandboxPodPlacement(
            sandbox_id=sandbox_id,
            pod_name=str(metadata.get("name", "")),
            pod_uid=str(metadata.get("uid", "")),
            node_name=str(pod["spec"]["nodeName"]),
            execution_generation=str(
                annotations.get(EXECUTION_GENERATION_ANNOTATION, "")
            ),
        )

    def restore_portable(self, sandbox_id: str) -> bool:
        """The API's own suspend-restore selection predicate, read directly."""

        value = self._psql(
            RESTORE_PORTABLE_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="check restore portability",
        ).strip()
        if value not in ("t", "f"):
            raise SmokeConfigurationError(
                f"unexpected restore portability query result: {value!r}"
            )
        return value == "t"

    def _worker_sandbox_lines(
        self,
        canonical_sandbox_id: str,
        *,
        node_names: Collection[str] | None,
        since_time: str | None,
    ) -> list[tuple[str, str]]:
        """(node, line) for every worker sandbox-manager log line naming the sandbox.

        `since_time` bounds the read so a long-lived bench does not scan history.
        """

        listing = self.kubectl(
            "get", "pods", "-l", _node_service_selector(NODE_SANDBOX_MANAGER),
            "-o", "json", timeout=15,
        )
        _require_ok(listing, "list worker sandbox-manager pods")
        wanted = set(node_names) if node_names is not None else None
        lines: list[tuple[str, str]] = []
        for pod in json.loads(listing.stdout or "{}").get("items", []):
            pod_name = pod.get("metadata", {}).get("name", "")
            node_name = pod.get("spec", {}).get("nodeName", "")
            if not pod_name or (wanted is not None and node_name not in wanted):
                continue
            args = ["logs", pod_name, "-c", NODE_SANDBOX_MANAGER]
            args += ["--since-time", since_time] if since_time else ["--tail=50000"]
            logs = self.kubectl(*args, timeout=60)
            _require_ok(logs, f"read sandbox-manager logs on {node_name or pod_name}")
            lines += [
                (node_name, line)
                for line in logs.stdout.splitlines()
                if canonical_sandbox_id in line
            ]
        return lines

    def _sandbox_events(
        self,
        canonical_sandbox_id: str,
        event_type: str,
        *,
        node_names: Collection[str] | None,
        since_time: str | None,
    ) -> list[tuple[str, dict[str, Any]]]:
        """(node, event) for every structured sandbox event of one type.

        Sandbox events are a documented contract (`crates/l20_domain/events/README.md`);
        callers poll for one and judge its fields, never its absence or count.
        """

        needle = f'"{event_type}"'
        events: list[tuple[str, dict[str, Any]]] = []
        for node_name, line in self._worker_sandbox_lines(
            canonical_sandbox_id, node_names=node_names, since_time=since_time
        ):
            if needle not in line:
                continue
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if (
                isinstance(event, dict)
                and event.get("event_type") == event_type
                and event.get("sandbox_id") == canonical_sandbox_id
            ):
                events.append((node_name, event))
        return events

    def sandbox_manager_log(
        self,
        sandbox_id: str,
        *,
        node_names: Collection[str] | None = None,
        since_time: str,
    ) -> list[str]:
        """The worker sandbox-managers' lines naming the sandbox, for failure evidence."""

        lines = self._worker_sandbox_lines(
            _sql_uuid(sandbox_id), node_names=node_names, since_time=since_time
        )
        return [f"{node}: {_redact_storage_uris(line)[:400]}" for node, line in lines][-40:]

    def restore_activations(
        self,
        sandbox_id: str,
        *,
        node_names: Collection[str] | None = None,
        since_time: str | None = None,
    ) -> list[RestoreActivation]:
        """Parse `runtime_activated` sandbox events from worker sandbox-manager logs."""

        canonical = _sql_uuid(sandbox_id)
        return [
            RestoreActivation(
                sandbox_id=canonical,
                node_name=node_name,
                boot_type=str(event.get("boot_type", "")),
                restore_provenance=str(event.get("restore_provenance", "")),
                restore_storage_uri_present=bool(
                    event.get("restore_storage_uri_present", False)
                ),
                execution_generation=str(event.get("execution_generation", "")),
            )
            for node_name, event in self._sandbox_events(
                canonical, "runtime_activated", node_names=node_names, since_time=since_time
            )
        ]

    def restore_failures(self, sandbox_id: str, *, since_time: str) -> list[RestoreFailure]:
        canonical = _sql_uuid(sandbox_id)
        return [
            RestoreFailure(
                node_name=node,
                operation=str(event.get("operation", "")),
                reason=str(event.get("reason", "")),
                error_kind=str(event.get("error_kind", "")),
                error=_redact_storage_uris(str(event.get("error", ""))),
                restore_codec=str(event.get("restore_codec", "")),
            )
            for node, event in self._sandbox_events(
                canonical, RESTORE_FAILED_EVENT, node_names=None, since_time=since_time
            )
        ]

    # ----- Template cache eviction: named on-node operations ------------------
    # Each of these acts on one worker node: the operator shell runs the
    # commands, and the owning service's pod supplies the logs and the knobs.
    # The eviction knobs are read once at daemon start, so nothing here
    # mutates them: the scenario reads what the DaemonSet rendered and plants a
    # build the loop must reclaim.

    def _node_service_pod(
        self, node_name: str, component: str, *, role: str = KIND_WORKER_ROLE
    ) -> str:
        """The one pod of a node service on a node."""

        result = self.kubectl(
            "get",
            "pods",
            "-l",
            _node_service_selector(component, role=role),
            "--field-selector",
            f"spec.nodeName={_kube_node_name(node_name)}",
            "-o",
            "jsonpath={.items[*].metadata.name}",
            timeout=15,
        )
        names = _require_ok(result, f"find the {component} pod on {node_name}").split()
        if len(names) != 1:
            raise SmokeConfigurationError(
                f"expected one {component} pod on {node_name}, found {names}"
            )
        return names[0]

    def ready_node_service_pod(
        self, node_name: str, component: str, *, role: str = KIND_WORKER_ROLE
    ) -> str | None:
        """The node service's pod on a node, if exactly one is Ready."""

        result = self.kubectl(
            "get",
            "pods",
            "-l",
            _node_service_selector(component, role=role),
            "--field-selector",
            f"spec.nodeName={_kube_node_name(node_name)}",
            "-o",
            "json",
            timeout=15,
        )
        ready = _ready_pod_names(
            _require_ok(result, f"list {component} pods on {node_name}"), excluding=""
        )
        return ready[0] if len(ready) == 1 else None

    def _node_shell_pod(self, node_name: str) -> str:
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            KIND_NODE_SHELL_SELECTOR,
            "--field-selector",
            f"spec.nodeName={_kube_node_name(node_name)}",
            "-o",
            "jsonpath={.items[*].metadata.name}",
            timeout=15,
        )
        names = _require_ok(result, f"find the operator shell on {node_name}").split()
        if len(names) != 1:
            raise SmokeConfigurationError(
                f"expected one space-node-debug pod on {node_name}, found {names}"
            )
        return names[0]

    def _node_service_logs(
        self,
        node_name: str,
        component: str,
        *,
        role: str = KIND_WORKER_ROLE,
        since_time: str | None = None,
        tail: int | None = None,
    ) -> str:
        pod = self._node_service_pod(node_name, component, role=role)
        args = ["logs", pod, "-c", component]
        if since_time:
            args += ["--since-time", since_time]
        if tail is not None:
            args.append(f"--tail={int(tail)}")
        logs = self.kubectl(*args, timeout=60)
        return _require_ok(logs, f"read {component} logs on {node_name}")

    def _node_service_env(self, node_name: str, component: str, *literal_keys: str) -> dict[str, str | None]:
        """Literal env of a node service's container on one running pod.

        The pod, not the DaemonSet spec: daemons read their knobs once at
        start, and mid-rollout the spec describes a pod that does not exist
        yet on this node.
        """

        pod = self._node_service_pod(node_name, component)
        result = self.kubectl("get", "pod", pod, "-o", "json", timeout=15)
        _require_ok(result, f"read {component} pod {pod}")
        containers = json.loads(result.stdout or "{}").get("spec", {}).get(
            "containers", []
        )
        entries = [
            entry
            for container in containers
            if container.get("name") == component
            for entry in container.get("env", [])
            if isinstance(entry, dict) and isinstance(entry.get("name"), str)
        ]
        if not literal_keys:
            return {entry["name"]: entry.get("value") for entry in entries}
        # Kubernetes omits the value of an empty literal. Match the DaemonSet
        # for explicit readbacks without rejecting unrelated valueFrom entries.
        return _env_literals(
            entries,
            literal_keys,
            owner=f"{component} pod {pod}",
            value_from_refusal="; expected a literal worker setting",
        )

    def metric_export_interval_seconds(self, node_name: str, component: str) -> float:
        """The OTLP metric export interval a node service's pod on `node_name` runs with.

        `OTEL_METRIC_EXPORT_INTERVAL` in milliseconds; unset, the SDKs' 10 s.
        """

        raw = self._node_service_env(node_name, component).get(OTEL_METRIC_EXPORT_INTERVAL_ENV)
        return _metric_export_interval_seconds(raw, owner=f"{component} on {node_name}")

    def template_cache_gc_config(self, node_name: str) -> TemplateCacheGcConfig:
        return _template_cache_gc_config_from_env(
            self._node_service_env(node_name, NODE_TEMPLATE_MANAGER)
        )

    def cold_eviction_config(self, node_name: str) -> ColdEvictionConfig:
        return _cold_eviction_config_from_env(
            self._node_service_env(node_name, NODE_SANDBOX_MANAGER)
        )

    def cluster_deleted_quiescence_seconds(self, node_name: str) -> int:
        # `cluster_deleted_eviction_quiescence`: an unset, unparsable or zero
        # value keeps the 600 s default.
        raw = str(
            self._node_service_env(node_name, NODE_SANDBOX_MANAGER).get(
                "SPACE_SBX_CLUSTER_DELETED_QUIESCENCE_SECS"
            )
            or ""
        )
        return int(raw) if raw.isdigit() and int(raw) > 0 else 600

    def sandbox_cache_dir_present(self, node_name: str, sandbox_id: str) -> bool:
        path = f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}"
        # `test -e` exits 1 for "absent" and 0 for "present"; anything else is
        # the exec itself failing and must not read as "gone".
        result = self._node_shell_exec(
            node_name, f"test -e {path}; echo $?", timeout=30
        )
        if result.returncode != 0 or result.stdout.strip() not in ("0", "1"):
            raise RuntimeError(
                f"could not probe {path} on {node_name} ({result.returncode}): "
                f"{result.detail() or '<no output>'}"
            )
        return result.stdout.strip() == "0"

    def snapshot_reaper_config(self, node_name: str) -> SnapshotReaperConfig:
        return _snapshot_reaper_config_from_env(
            self._node_service_env(node_name, NODE_SANDBOX_MANAGER)
        )

    def sandbox_canonical_snapshot_entries(self, node_name: str, sandbox_id: str) -> tuple[str, ...]:
        """Entries of the sandbox's canonical suspend snapshot directory, dotfiles included."""

        path = f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/snapshot"
        result = self._node_shell_exec(
            node_name,
            f"if [ ! -e {path} ]; then exit 0; fi; ls -1A {path}",
            timeout=30,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"could not list {path} on {node_name} ({result.returncode}): "
                f"{result.detail() or '<no output>'}"
            )
        return tuple(line.strip() for line in result.stdout.splitlines() if line.strip())

    def transfer_jobs(self, node_name: str, sandbox_id: str) -> list[TransferJobView]:
        subject = shlex.quote(f"sandbox:{_sql_uuid(sandbox_id)}")
        listing = _require_ok(
            self._node_shell_exec(node_name, f"space-volmgr jobs --subject {subject}", timeout=30),
            f"list volume-manager transfer jobs on {node_name}",
        )
        # A row's first cell is the job id; the header and borders hold none.
        job_ids = [
            match.group(1)
            for match in (_TRANSFER_JOB_ROW.match(line.strip()) for line in listing.splitlines())
            if match
        ]
        jobs: list[TransferJobView] = []
        for job_id in job_ids:
            shown = _require_ok(
                self._node_shell_exec(node_name, f"space-volmgr job {shlex.quote(job_id)}", timeout=30),
                f"show volume-manager transfer job {job_id} on {node_name}",
            )
            fields = {
                key.strip(): value.strip()
                for key, _, value in (line.partition(":") for line in shown.splitlines())
            }
            jobs.append(
                TransferJobView(
                    job_id=fields.get("id", job_id),
                    kind=fields.get("kind", ""),
                    status=fields.get("status", ""),
                    local_path=fields.get("local_path", ""),
                    error=fields.get("error", ""),
                    attempts=int(fields.get("attempts") or 0),
                )
            )
        return jobs

    def transfer_job_log(self, node_name: str, *, since_time: str) -> list[str]:
        logs = self._node_service_logs(node_name, NODE_VOLUME_MANAGER, since_time=since_time)
        return [
            _redact_storage_uris(line)[:600] for line in logs.splitlines() if "transfer job" in line
        ][-40:]

    def interrupt_btrfs_send(
        self, node_name: str, *, token: str, pulses: int, window_seconds: int
    ) -> list[str]:
        if pulses < 1 or not 0 < window_seconds <= 3600:
            raise ValueError(f"refusing {pulses} pulses over {window_seconds} s")
        script = _BTRFS_SEND_INTERRUPTER.format(
            stop=shlex.quote(_btrfs_send_interrupt_stop_file(token)),
            pulses=int(pulses),
            window=int(window_seconds),
            staging=shlex.quote(BTRFS_SEND_STAGING_ROOT),
        )
        result = self._node_shell_exec(node_name, script, timeout=window_seconds + 60)
        output = _require_ok(result, f"interrupt btrfs sends on {node_name}")
        return [line.strip() for line in output.splitlines() if line.strip()]

    def end_btrfs_send_interrupt(self, node_name: str, *, token: str) -> None:
        script = _BTRFS_SEND_INTERRUPT_END.format(
            stop=shlex.quote(_btrfs_send_interrupt_stop_file(token))
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=60),
            f"end the btrfs-send interrupter on {node_name}",
        )

    def interrupt_streamed_restore(
        self, node_name: str, sandbox_id: str, *, token: str, window_seconds: int
    ) -> Mapping[str, Any]:
        if not re.fullmatch(r"[0-9a-f]{16}", token) or not 0 < window_seconds <= 3600:
            raise ValueError(f"refusing restore interrupt {token!r} over {window_seconds} s")
        self._require_isolated_kind("on-node process faults")
        result = self._docker_exec(
            node_name, "python3", "-c", _INTERRUPT_STREAMED_RESTORE_SCRIPT,
            f"space-smoke-restore-interrupt-{token}", _sql_uuid(sandbox_id), str(window_seconds),
            SANDBOX_CACHE_ROOT, SANDBOX_MANAGER_DB,
            timeout=window_seconds + 60,
        )
        output = _require_ok(result, f"interrupt the streamed restore on {node_name}")
        return json.loads(output.strip().splitlines()[-1])

    def end_streamed_restore_interrupt(self, node_name: str, *, token: str) -> None:
        self._require_isolated_kind("on-node process faults")
        # pkill exits 1 when no interrupter runs: it already ended, or its
        # exec hasn't started it yet, which is why the caller repeats this.
        result = self._docker_exec(node_name, "pkill", "-TERM", "-f", f"space-smoke-restore-interrupt-{token}")
        if result.returncode not in (0, 1):
            _require_ok(result, f"end the restore interrupter on {node_name}")

    def sandbox_manager_answers(self, node_name: str) -> bool:
        return self._node_shell_exec(node_name, "/space/bin/space-sbxmgr list > /dev/null", timeout=15).returncode == 0

    def restore_remnants(self, node_name: str, sandbox_id: str) -> list[str]:
        self._require_isolated_kind("on-node operations")
        result = self._docker_exec(
            node_name, "python3", "-c", _RESTORE_REMNANTS_SCRIPT,
            _sql_uuid(sandbox_id), SANDBOX_CACHE_ROOT, SANDBOX_MANAGER_DB,
        )
        return json.loads(_require_ok(result, f"read restore remnants on {node_name}"))

    def sandbox_snapshot_dirs(self, node_name: str, sandbox_id: str) -> tuple[str, ...]:
        path = f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/snapshots"
        # A snapshots dir that does not exist is a legitimate "none". Any
        # other `ls` failure (it exits 2 for unreadable paths too) or an exec
        # failure must propagate rather than read as "reaped".
        # Recheck absence after a failed listing: cleanup can remove the
        # directory between the probe and ls. Existing-path failures propagate.
        # `-A`: GC staging, `.gc-pending-<id>`, is a dot entry.
        result = self._node_shell_exec(
            node_name,
            f"if [ ! -e {path} ]; then exit 0; fi; "
            f"if ls -1A {path}; then exit 0; else status=$?; fi; "
            f'if [ ! -e {path} ]; then exit 0; fi; exit "$status"',
            timeout=30,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"could not list {path} on {node_name} ({result.returncode}): "
                f"{result.detail() or '<no output>'}"
            )
        return tuple(line.strip() for line in result.stdout.splitlines() if line.strip())

    def artifact_backed(self, sandbox_id: str, local_artifact_id: str) -> bool:
        value = self._psql(
            ARTIFACT_BACKED_SQL.format(
                sandbox_id=_sql_uuid(sandbox_id),
                local_artifact_id=_sql_uuid(local_artifact_id),
            ),
            action="check the reaped artifact's remote backup",
        ).strip()
        if value not in ("t", "f"):
            raise SmokeConfigurationError(f"unexpected artifact backup query result: {value!r}")
        return value == "t"

    def backed_local_artifacts(self, sandbox_id: str) -> tuple[str, ...]:
        rows = self._psql(
            BACKED_LOCAL_ARTIFACTS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list the sandbox's backed local artifacts",
        )
        return tuple(line.strip() for line in rows.splitlines() if line.strip())

    def reaper_loop_log(self, node_name: str, *, since_time: str) -> list[str]:
        logs = self._node_service_logs(
            node_name, NODE_SANDBOX_MANAGER, since_time=since_time
        )
        return [
            _redact_storage_uris(line)[:400] for line in logs.splitlines() if "snapshot reaper" in line
        ][-40:]

    def eviction_loop_log(self, node_name: str, *, since_time: str) -> list[str]:
        logs = self._node_service_logs(
            node_name, NODE_SANDBOX_MANAGER, since_time=since_time
        )
        return [
            _redact_storage_uris(line)[:400]
            for line in logs.splitlines()
            if "sandbox eviction" in line and "tick complete" not in line
        ][-40:]

    def template_gc_log(self, node_name: str, *, since_time: str) -> list[str]:
        logs = self._node_service_logs(
            node_name, NODE_TEMPLATE_MANAGER, since_time=since_time
        )
        return [
            _redact_storage_uris(line)[:400] for line in logs.splitlines() if "template GC" in line
        ][-40:]

    def require_encrypted_volume_support(self) -> None:
        """Reject missing host targets before creating an owned BYOK identity."""
        self._require_isolated_kind("encrypted volume preflight")
        for node in self.sandbox_pool_nodes():
            result = self.kubectl(
                "exec", self._node_shell_pod(node), "-c", KIND_NODE_SHELL_CONTAINER,
                "--", "dmsetup", "targets", timeout=15,
            )
            targets = {
                line.split()[0] for line in
                _require_ok(result, "inspect encrypted volume targets").splitlines()
                if line.split()
            }
            missing = {"crypt", "snapshot"} - targets
            if missing:
                raise SmokeConfigurationError(
                    f"Kind worker {node} lacks device-mapper targets "
                    + ", ".join(sorted(missing))
                    + "; load the host's dm_crypt and dm_snapshot modules before BYOK smoke"
                    " (`source scripts/lib/space-smoke-prereqs.sh && space_smoke_prepare_encrypted_targets`"
                    " on a host that has them; Devbox nodes do not load them)"
                )

    def encrypted_snapshot_observation(
        self, sandbox_id: str, node_name: str
    ) -> EncryptedSnapshotObservation:
        """Read one sealed BYOK snapshot volume without opening or mutating it."""

        self._require_isolated_kind("encrypted snapshot observation")
        canonical = _sql_uuid(sandbox_id)
        pod = self._node_shell_pod(node_name)
        path = f"/space/cache/firecracker/sandboxes/{canonical}/instance/snapshot.luks"
        luks_uuid = _require_ok(
            self.kubectl(
                "exec",
                pod,
                "-c",
                KIND_NODE_SHELL_CONTAINER,
                "--",
                "cryptsetup",
                "luksUUID",
                path,
                timeout=30,
            ),
            "read encrypted snapshot LUKS identity",
        ).strip()
        try:
            normalized_uuid = str(uuid.UUID(luks_uuid))
        except ValueError as error:
            raise SmokeConfigurationError(
                f"encrypted snapshot returned an invalid LUKS UUID: {luks_uuid!r}"
            ) from error

        encoded_size = _require_ok(
            self.kubectl(
                "exec",
                pod,
                "-c",
                KIND_NODE_SHELL_CONTAINER,
                "--",
                "stat",
                "-c",
                "%s %b",
                path,
                timeout=30,
            ),
            "read encrypted snapshot allocation",
        ).strip()
        fields = encoded_size.split()
        if len(fields) != 2:
            raise SmokeConfigurationError(
                f"encrypted snapshot stat returned an invalid shape: {encoded_size!r}"
            )
        try:
            logical_bytes, allocated_blocks = (int(field) for field in fields)
        except ValueError as error:
            raise SmokeConfigurationError(
                f"encrypted snapshot stat returned non-integer fields: {encoded_size!r}"
            ) from error
        if logical_bytes <= 0 or allocated_blocks <= 0:
            raise SmokeConfigurationError(
                f"encrypted snapshot stat returned unusable sizes: {encoded_size!r}"
            )
        return EncryptedSnapshotObservation(
            node_name=node_name,
            luks_uuid=normalized_uuid,
            logical_bytes=logical_bytes,
            allocated_bytes=allocated_blocks * 512,
        )

    def isolation_shortfall(self) -> str | None:
        """What this harness's configuration alone shows `_require_isolated_kind`
        would refuse: `REMOTE_API`, `UNPINNED_CLUSTER`, or None. Reads nothing
        from the cluster, so a run can refuse before it creates anything."""

        if urlsplit(self.config.api_url).hostname not in {"localhost", "127.0.0.1"}:
            return REMOTE_API
        if self.config.context == "kind-space-local":
            return None
        # Named development benches must be explicitly pinned to their current
        # cluster identity before node-local mutations or admin fixture setup.
        expected_uid = self.environment.get("SPACE_SMOKE_KIND_CLUSTER_UID")
        if not expected_uid or not re.fullmatch(
            r"kind-(?:space-local-[a-z0-9]+(?:-[a-z0-9]+)*|space-oss-[0-9a-f]{10})",
            self.config.context,
        ):
            return UNPINNED_CLUSTER
        return None

    def _require_isolated_kind(self, action: str) -> None:
        if self.isolation_shortfall() is not None:
            raise SmokeConfigurationError(f"{action} require the isolated local Kind API")
        if self.config.context == "kind-space-local":
            return
        expected_uid = self.environment.get("SPACE_SMOKE_KIND_CLUSTER_UID")
        result = self.kubectl(
            "get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}", timeout=15,
        )
        _require_ok(result, "verify isolated Kind cluster identity")
        if result.stdout.strip() != expected_uid:
            raise SmokeConfigurationError(f"{action} refused a changed Kind cluster identity")

    def _node_shell_exec(
        self, node_name: str, script: str, *args: str, timeout: float = 120
    ) -> CommandResult:
        """Run a script in the node's operator shell, as root on the node."""

        self._require_isolated_kind("on-node operations")
        shell_args = ("space-smoke-node-shell", *args) if args else ()
        return self.kubectl(
            "exec",
            self._node_shell_pod(node_name),
            "-c",
            KIND_NODE_SHELL_CONTAINER,
            "--",
            "bash",
            "-c",
            script,
            *shell_args,
            timeout=timeout,
        )

    def publish_node_ctl_facet(self, node_name: str, facet: str) -> str | None:
        """Have node-ctl on `node_name` publish an outbound facet now (`space-nodectl facet publish`).

        Marks the whole facet dirty through node-ctl's own `MarkFacetDirty`, so
        its next outbound sync is the same publication its poll would make:
        `sandbox-inventory` a Full census, `template-inventory` with the node's
        Kubernetes object reconciles.

        Returns None once node-ctl has the request, or why it does not: a
        failed exec or RPC (node-ctl restarting, a kubectl blip) is the
        caller's to record and retry, since node-ctl's poll still publishes the
        facet. A bench that is not an isolated Kind stack, or a node without
        exactly one operator shell, still raises `SmokeConfigurationError`.
        """

        try:
            result = self._node_shell_exec(
                node_name, f"space-nodectl facet publish {shlex.quote(facet)}", timeout=30
            )
        except SmokeConfigurationError:
            raise
        except RuntimeError as error:
            return f"publish node-ctl facet {facet} on {node_name}: {error}"
        if result.returncode != 0:
            return (
                f"publish node-ctl facet {facet} on {node_name} failed "
                f"({result.returncode}): {result.detail() or '<no output>'}"
            )
        return None

    def template_rootfs_allocated_bytes(
        self, node_name: str, template: str, content_hash: str
    ) -> int:
        name = _template_name(template)
        digest = _template_digest(content_hash)
        rootfs = shlex.quote(f"{TEMPLATE_CACHE_ROOT}/{name}/{digest}/rootfs.ext4")
        output = _require_ok(
            self._node_shell_exec(node_name, f"stat -c %b {rootfs}", timeout=30),
            f"read allocated rootfs bytes for {name}@{digest}",
        ).strip()
        if not output.isdigit():
            raise RuntimeError("rootfs allocation did not return a nonnegative block count")
        return int(output) * 512

    def register_unpinned_template(
        self, node_name: str, template: str, size_bytes: int
    ) -> None:
        name = _smoke_template_name(template)
        if size_bytes <= 0 or size_bytes > 8 * 1024**3:
            raise ValueError(f"refusing template size {size_bytes}")
        directory = f"{TEMPLATE_CACHE_ROOT}/{name}"
        rootfs = shlex.quote(f"{directory}/rootfs.ext4")
        # The flat layout `register` scans: `<name>/rootfs.ext4`. The daemon
        # copies it into a digest directory (plus a `rootfs.ext4.zst` it
        # writes for publishing), hashes it, and removes the flat source
        # itself. `register` ignores its `--tag`; nothing pins the result
        # because pins come only from `SPACE_TEMPLATE_PREFETCH_TAGS`, which
        # names seed and code-runtime.
        script = " && ".join(
            [
                "set -eu",
                f"install -d -m 2770 -o {TEMPLATE_CACHE_OWNER} -g {TEMPLATE_CACHE_GROUP} "
                f"{shlex.quote(directory)}",
                f"head -c {size_bytes} /dev/urandom > {rootfs}",
                f"chown {TEMPLATE_CACHE_OWNER}:{TEMPLATE_CACHE_GROUP} {rootfs}",
                f"chmod 0660 {rootfs}",
                f"space-tmplmgr register --template {name}",
                # The RPC's manifest comes from the committed build row.
                # Seeing its compressed descriptor proves the compressor's
                # final upsert, unlike the disk manifest written before it.
                # This cached-only read still touches LRU and may initialize
                # missing settings. It is setup only: callers establish their
                # eviction grace or corrupt the plant after the final lookup.
                f"d=$(ls -d {shlex.quote(directory)}/*:* | head -n1)",
                "for _ in $(seq 1 360); do "
                f'if space-tmplmgr get --template {name} --content-hash "${{d##*/}}" --manifest '
                '| grep -q rootfs.ext4.zst; then exit 0; fi; '
                "sleep 0.5; done",
                "echo 'register did not settle: committed manifest never listed rootfs.ext4.zst' >&2",
                "exit 1",
            ]
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=900),
            f"register throwaway template {name} on {node_name}",
        )

    def delete_template(self, node_name: str, template: str) -> None:
        name = _smoke_template_name(template)
        directory = shlex.quote(f"{TEMPLATE_CACHE_ROOT}/{name}")
        stash = shlex.quote(_template_stash_dir(name))
        # `delete-template` is the daemon's own removal (rows, files and the
        # `template_settings` row eviction leaves behind); once eviction has
        # removed the name dir it answers NotFound (`template not found`, via
        # the tonic code text), which is fine. Either way the name directory
        # the plant created is removed so no residue outlives the scenario.
        script = (
            f"out=$(space-tmplmgr delete-template --template {name} 2>&1); rc=$?; "
            'if [ "$rc" -ne 0 ] && ! printf %s "$out" | grep -qiF '
            '-e "some requested entity was not found" -e "template not found"; then '
            'printf %s "$out" >&2; exit "$rc"; fi; '
            f"rm -rf {directory} {stash}"
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=120),
            f"delete throwaway template {name} on {node_name}",
        )

    def protected_template_builds(
        self, node_name: str, sandbox_id: str, template_selector: str
    ) -> tuple[str, ...]:
        """The active sandbox build and selected release, resolved before planting."""
        name_and_tag, separator, digest = template_selector.partition("@")
        name, tagged, tag = name_and_tag.partition(":")
        name = _template_name(name)
        if separator:
            selector_arg = f"--content-hash {shlex.quote(_template_digest(digest))}"
        else:
            tag = tag if tagged else "latest"
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", tag):
                raise ValueError(f"refusing template tag {tag!r}")
            selector_arg = f"--tag {shlex.quote(tag)}"
        pods = self.kubectl(
            "get", "pods", "-l",
            f"space.pplx.net/sandbox-id={_sql_uuid(sandbox_id)}", "-o", "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        document = json.loads(_require_ok(pods, "read active sandbox template build"))
        bound = [p for p in document.get("items", []) if p.get("spec", {}).get("nodeName")]
        if len(bound) != 1:
            raise RuntimeError("expected one bound sandbox pod for template protection")
        annotations = bound[0].get("metadata", {}).get("annotations", {}) or {}
        if annotations.get("space.pplx.net/template") != name:
            raise RuntimeError("sandbox pod template does not match the selected template")
        active = _template_digest(str(annotations.get("space.pplx.net/content-hash", "")))
        resolved = self._node_shell_exec(
            node_name, f"space-tmplmgr get --template {name} {selector_arg}", timeout=60
        )
        output = _require_ok(resolved, "resolve the selected protected template before planting")
        hashes = re.findall(r"^content_hash:\s*((?:sha256|blake3):[0-9a-f]{64})\s*$", output, re.MULTILINE)
        if len(hashes) != 1:
            raise RuntimeError("template resolve did not return one full content hash")
        return tuple(sorted({active, hashes[0]}))

    def template_build_state(
        self, node_name: str, template: str, content_hash: str
    ) -> str | None:
        # By exact content hash. A bare name always resolves through the
        # cluster (a tenant must authorize even a cache hit), which has no
        # release for a build registered only on this node; an exact hash
        # with no caller organization resolves from this node's cache. Either
        # way a successful resolution touches the build's LRU clock.
        name = _template_name(template)
        result = self._node_shell_exec(
            node_name,
            f"space-tmplmgr get --template {name} --content-hash {shlex.quote(content_hash)}",
            timeout=60,
        )
        if result.returncode != 0:
            detail = result.detail().lower()
            if any(marker in detail for marker in _TEMPLATE_NOT_FOUND_MARKERS):
                return None
            raise RuntimeError(
                f"space-tmplmgr get {name} failed ({result.returncode}): "
                f"{result.detail() or '<no output>'}"
            )
        for line in result.stdout.splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "state":
                return value.strip() or None
        raise RuntimeError(f"space-tmplmgr get {name} printed no state line")

    def template_digest_dirs(self, node_name: str, template: str) -> tuple[str, ...]:
        name = _template_name(template)
        # `ls -d` exits 2 with no match, which is a legitimate "none"; anything
        # else (no shell, pod gone, exec refused) must not read as "gone".
        result = self._node_shell_exec(
            node_name,
            f"out=$(ls -d {TEMPLATE_CACHE_ROOT}/{name}/*:* 2>/dev/null); "
            'rc=$?; if [ "$rc" -ne 0 ] && [ "$rc" -ne 2 ]; then exit "$rc"; fi; '
            'printf "%s\n" "$out"',
            timeout=30,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"could not list digest directories for {name} on {node_name} "
                f"({result.returncode}): {result.detail() or '<no output>'}"
            )
        return tuple(
            line.rsplit("/", 1)[-1] for line in result.stdout.splitlines() if line.strip()
        )

    # --- btrfs-send codec failure matrix ---------------------------------

    def suspend_snapshot_template_hash(self, sandbox_id: str) -> str:
        digest = self._psql(
            SUSPEND_SNAPSHOT_TEMPLATE_HASH_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read the suspend snapshot's parent template digest",
        ).strip()
        if not digest:
            raise RuntimeError(f"sandbox {sandbox_id} has no ready full snapshot row")
        return _template_digest(digest)

    def evict_template_from_worker(self, node_name: str, template: str) -> list[str]:
        name = _template_name(template)
        # The daemon's own removal: rows, files (subvolume-aware) and
        # settings. Prefetch will re-pull a pinned template on its next tick,
        # which is why callers act within the same breath. The daemon refuses
        # while any local sandbox row was created from the template — that
        # includes a `restoring` row a failed cross-node restore retained.
        result = self._node_shell_exec(
            node_name, f"space-tmplmgr delete-template --template {name}", timeout=300
        )
        if result.returncode != 0 and _TEMPLATE_IN_USE_MARKER in result.detail():
            ids = _UUID_RE.findall(result.detail())
            if not ids:
                raise RuntimeError(
                    f"template-manager refused to remove {name} on {node_name} for in-use "
                    f"sandboxes but named none: {result.detail()[:400]}"
                )
            return ids
        if result.returncode != 0 and any(
            marker in result.detail().lower() for marker in _TEMPLATE_NOT_FOUND_MARKERS
        ):
            # Already absent: an earlier scenario removed it from this worker
            # and prefetch has not re-pulled it yet. The caller wants it gone,
            # and proves that from the worker's filesystem afterwards.
            return []
        _require_ok(result, f"remove template {name} from {node_name}")
        return []

    def reclaim_cluster_deleted_local_sandbox(self, node_name: str, sandbox_id: str) -> None:
        canonical = _sql_uuid(sandbox_id)
        if self._psql(
            SANDBOX_LIVE_SQL.format(sandbox_id=canonical), action="probe sandbox liveness"
        ).strip():
            raise SmokeConfigurationError(
                f"sandbox {canonical} still exists on the cluster or is a reserved pool "
                f"slot; its local row on {node_name} is live state, not residue"
            )
        # An unknown id is a no-op exit 0 ("No sandboxes deleted."), so a
        # row that vanished between the refusal and here is harmless.
        _require_ok(
            self._node_shell_exec(node_name, f"space-sbxmgr delete {canonical}", timeout=180),
            f"reclaim cluster-deleted local sandbox {canonical} on {node_name}",
        )

    def reclaim_local_sandbox_everywhere(
        self,
        sandbox_id: str,
        *,
        wait_timeout: float = LOCAL_SANDBOX_RECLAIM_WAIT_SECONDS,
        delete_timeout: float = LOCAL_SANDBOX_RECLAIM_DELETE_SECONDS,
    ) -> None:
        canonical = _sql_uuid(sandbox_id)
        deadline = time.monotonic() + wait_timeout
        while self._psql(
            SANDBOX_LIVE_SQL.format(sandbox_id=canonical), action="probe sandbox liveness"
        ).strip():
            if time.monotonic() >= deadline:
                raise SmokeConfigurationError(
                    f"sandbox {canonical} still exists on the cluster {wait_timeout:g}s after "
                    "its delete; its local rows are live state, not residue"
                )
            time.sleep(LOCAL_SANDBOX_RECLAIM_POLL_SECONDS)
        # While a pod of the sandbox has not finished, the kubelet keeps
        # retrying its sandbox creation, and each retry of a restore pod
        # re-materializes a local row from the pod's own annotations. Rows are
        # only final once no such pod remains. A pod that reached `Succeeded`
        # or `Failed` is never retried, so it cannot re-create a row; such a
        # pod left behind with no cluster rows is a separate leak this cleanup
        # does not own, and waiting on it would only fail the scenario.
        while pods := [
            p for p in self.sandbox_pods(canonical) if p.phase not in _TERMINAL_POD_PHASES
        ]:
            if time.monotonic() >= deadline:
                raise SmokeConfigurationError(
                    f"sandbox {canonical} still has unfinished pods {wait_timeout:g}s after "
                    "its delete: "
                    + ", ".join(f"{p.pod_name} ({p.phase}, node {p.node_name})" for p in pods)
                )
            time.sleep(LOCAL_SANDBOX_RECLAIM_POD_POLL_SECONDS)
        # Every worker is attempted, all at once, before anything is raised:
        # one worker's refusal must not leave another worker's rows behind for
        # the next scenario.
        deadline = time.monotonic() + delete_timeout
        nodes = self.sandbox_pool_nodes()
        outcomes = run_concurrently(
            [
                partial(self._reclaim_local_sandbox_on, node, canonical, deadline)
                for node in nodes
            ]
        )
        failures = [
            f"on {node}: {type(outcome).__name__}: {outcome}"
            if isinstance(outcome, BaseException)
            else outcome
            for node, outcome in zip(nodes, outcomes)
            if outcome
        ]
        if failures:
            raise RuntimeError(f"reclaim local sandbox {canonical}: " + "; ".join(failures))

    def _reclaim_local_sandbox_on(self, node: str, canonical: str, deadline: float) -> str | None:
        while True:
            remaining = deadline - time.monotonic()
            # A scenario may have just restarted this worker's sandbox-manager.
            if self.ready_node_service_pod(node, NODE_SANDBOX_MANAGER) is None:
                if remaining <= 0:
                    return f"no ready sandbox-manager pod on {node}"
                time.sleep(min(2.0, remaining))
                continue
            # An unknown id is a no-op exit 0, as above; `--blocking` returns
            # once the row is gone rather than once it is admitted. The exec is
            # bounded by what is left of the delete budget.
            result = self._node_shell_exec(
                node, f"space-sbxmgr delete --blocking {canonical}", timeout=max(5.0, remaining)
            )
            if result.returncode == 0:
                return None
            detail = result.detail()
            if _LOCAL_DELETE_STUCK_SUSPEND_MARKER in detail:
                return (
                    f"sbx-manager on {node} refuses to delete its row because the row's "
                    "suspend publication is pending, and with the cluster row gone it can "
                    f"never land: {detail[:400]}"
                )
            if (
                any(marker in detail for marker in _LOCAL_DELETE_RETRY_MARKERS)
                and time.monotonic() < deadline
            ):
                time.sleep(2)
                continue
            return f"the delete on {node} failed: {detail[:400]}"

    def sandbox_pool_nodes(self) -> list[str]:
        result = self.kubectl(
            "get",
            "nodes",
            "-l",
            KIND_SANDBOX_NODE_SELECTOR,
            "-o",
            "jsonpath={.items[*].metadata.name}",
            timeout=15,
        )
        nodes = sorted(_require_ok(result, "list sandbox-pool nodes").split())
        if not nodes:
            raise SmokeConfigurationError("the bench has no sandbox-pool nodes")
        return nodes

    def template_subvolume_received_uuid(
        self, node_name: str, template: str, digest: str
    ) -> str | None:
        path = shlex.quote(
            f"{TEMPLATE_CACHE_ROOT}/{_template_name(template)}/{_template_digest(digest)}"
        )
        # 0: subvolume (output parsed); 3: a plain directory; 4: absent.
        result = self._node_shell_exec(
            node_name,
            f"if [ ! -e {path} ]; then exit 4; fi; "
            f"if btrfs subvolume show {path} 2>/dev/null; then exit 0; fi; exit 3",
            timeout=60,
        )
        if result.returncode == 3:
            return None
        if result.returncode == 4:
            raise RuntimeError(f"no digest dir {digest} for {template} on {node_name}")
        stdout = _require_ok(result, f"inspect template subvolume on {node_name}")
        for line in stdout.splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "Received UUID":
                value = value.strip()
                return "" if value == "-" else value
        raise RuntimeError("btrfs subvolume show printed no Received UUID line")

    def sandbox_instance_entries(self, node_name: str, sandbox_id: str) -> tuple[str, ...]:
        root = shlex.quote(f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}")
        result = self._node_shell_exec(
            node_name, f"if [ ! -e {root} ]; then exit 0; fi; ls -1 {root}", timeout=30
        )
        stdout = _require_ok(result, f"list sandbox cache dir on {node_name}")
        return tuple(
            e.strip() for e in stdout.splitlines() if e.strip().startswith("instance")
        )

    def exercise_restore_deadline(self) -> bool:
        return self.environment.get("SPACE_SMOKE_RESTORE_DEADLINE") == "1"

    def require_legacy_restore_bench(self, source: str, destination: str) -> None:
        self._require_isolated_kind("testing first route publication")
        key = "SPACE_SBXMGR_REUSE_RESTORE_PREPARATION"
        if set(self.sandbox_pool_nodes()) != {source, destination} or (
            self._node_service_env(destination, NODE_SANDBOX_MANAGER, key).get(key) != "true"
        ):
            raise SmokeConfigurationError("legacy restore needs two workers and preparation reuse on the destination")

    def withhold_restore_route(self, sandbox_id: str, snapshot: SnapshotRowFacts) -> tuple[str, str] | None:
        """Model a pre-publication execution, never a route lost after admission."""
        self._require_isolated_kind("withholding a restore route")
        action = "withholding a restore route"
        record, _ = self._assert_lease_owned(self._held_public_api_lease(action), action)
        annotations = record.get("annotations")
        paused = annotations.get(PAUSED_SCHEDULER_ANNOTATION) if isinstance(annotations, dict) else None
        nodes = _recorded_paused_scheduler_nodes(paused) if isinstance(paused, str) else []
        if not nodes or set(nodes) != set(self.control_plane_nodes()):
            raise SmokeConfigurationError("the run must hold the scheduler pause")
        pod = self._sandbox_pod_json(sandbox_id)
        if not pod:
            return None
        metadata = pod["metadata"]
        annotations = metadata.get("annotations") or {}
        if annotations.get(RESTORE_STORAGE_URI_ANNOTATION) != snapshot.storage_uri:
            return None
        if pod["spec"].get("nodeName"):
            raise RuntimeError("restore was already scheduled; refusing to clear its route")
        uid = _sql_uuid(metadata["uid"])
        attempt = _sql_uuid(annotations["space.pplx.net/activation-attempt-id"])
        generation = int(annotations[EXECUTION_GENERATION_ANNOTATION])
        changed = self._returned_value(self._psql(
            f"""UPDATE sandbox_k8s_executions SET route_activation_id = NULL
                WHERE sandbox_id = '{_sql_uuid(sandbox_id)}' AND generation = {generation}
                  AND active AND pod_uid = '{uid}' AND pod_ip IS NULL AND state = 'created'
                  AND activation_attempt_id = '{attempt}' AND route_activation_id = activation_attempt_id
                RETURNING activation_attempt_id""",
            action="withhold only the unscheduled restore pod's first route",
        ))
        return (uid, changed) if changed else None

    def published_restore_route(self, pod: SandboxPodPlacement) -> str:
        return self._psql(
            f"""SELECT route_activation_id FROM sandbox_k8s_executions
                WHERE sandbox_id = '{_sql_uuid(pod.sandbox_id)}' AND active
                  AND generation = {int(pod.execution_generation)} AND pod_uid = '{_sql_uuid(pod.pod_uid)}'""",
            action="read the route published for the acknowledged restore",
        ).strip()

    def restore_start_timed_out(self, pod: SandboxPodPlacement) -> bool:
        events = self.kubectl(
            "get", "events", "--field-selector",
            f"involvedObject.uid={pod.pod_uid},reason=FailedCreatePodSandBox",
            "-o", "json", namespace=KIND_SANDBOX_NAMESPACE, timeout=10,
        )
        return any(
            "DeadlineExceeded" in event["message"]
            for event in json.loads(_require_ok(events, "read restore pod events"))["items"]
        )

    def restored_instance_id(self, node_name: str, sandbox_id: str) -> str | None:
        path = shlex.quote(f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/instance")
        result = self._node_shell_exec(
            node_name,
            f"test -f {path}/rootfs.ext4 || exit 4; "
            f"btrfs subvolume show {path} >/dev/null || exit 3; "
            f"btrfs inspect-internal rootid {path}",
            timeout=10,
        )
        if result.returncode == 4:
            return None
        return _require_ok(result, "identify restored instance subvolume").strip()

    def sandbox_instance_is_subvolume(self, node_name: str, sandbox_id: str) -> bool:
        path = shlex.quote(f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/instance")
        result = self._node_shell_exec(
            node_name,
            f"if [ ! -e {path} ]; then exit 4; fi; "
            f"btrfs subvolume show {path} >/dev/null 2>&1 && echo yes || echo no",
            timeout=60,
        )
        if result.returncode == 4:
            raise RuntimeError(f"sandbox {sandbox_id} has no instance on {node_name}")
        return _require_ok(result, f"inspect instance on {node_name}").strip() == "yes"

    def snapshot_object_names(self, snapshot: SnapshotRowFacts) -> tuple[str, ...]:
        bucket, prefix, endpoint, environment = self._snapshot_storage_target(snapshot)
        # The localhost forward to the object store exits on the first request
        # after its pod was replaced (a scenario that scaled the store down)
        # and its supervisor reconnects within seconds; only that refusal is
        # retried.
        deadline = time.monotonic() + 30
        while True:
            result = self.executor.run(
                [
                    "aws", "--no-cli-pager", "--endpoint-url", endpoint,
                    "s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix,
                    "--delimiter", "/", "--output", "json",
                ],
                env=environment,
                timeout=30,
            )
            if (
                result.returncode == 0
                or _OBJECT_STORE_UNREACHABLE not in result.detail()
                or time.monotonic() >= deadline
            ):
                break
            time.sleep(2)
        output = _require_ok(result, "list the snapshot's objects")
        try:
            contents = (json.loads(output or "{}") or {}).get("Contents") or []
            return tuple(sorted(str(item["Key"])[len(prefix):] for item in contents))
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise RuntimeError(
                f"object-store listing returned an invalid document: snapshot_id={snapshot.snapshot_id}"
            ) from error

    def snapshot_row_facts(self, sandbox_id: str) -> list[SnapshotRowFacts]:
        rows = self._psql(
            SNAPSHOT_ROW_FACTS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list snapshot rows",
        )
        facts: list[SnapshotRowFacts] = []
        for line in rows.splitlines():
            if not line.strip():
                continue
            snapshot_id, state, timestamp, size_bytes, storage_uri = line.split("|", 4)
            facts.append(
                SnapshotRowFacts(
                    snapshot_id=snapshot_id,
                    state=state,
                    timestamp=timestamp,
                    size_bytes=int(size_bytes) if size_bytes.strip().isdigit() else None,
                    storage_uri=storage_uri,
                )
            )
        return facts

    def withhold_template_release_storage(self, template: str) -> list[ReleaseStorageRow]:
        self._require_isolated_kind("cluster release-storage mutation")
        name = _template_name(template)
        listing = self._psql(
            RELEASE_STORAGE_SELECT_SQL.format(template=name),
            action=f"list release storage rows for {name}",
        )
        rows: list[ReleaseStorageRow] = []
        for line in listing.splitlines():
            if not line.strip():
                continue
            row_id, release_id, org_id, uri, created_at = line.split("|", 4)
            rows.append(
                ReleaseStorageRow(
                    row_id=_sql_uuid(row_id),
                    release_id=_sql_uuid(release_id),
                    org_id=_sql_uuid(org_id) if org_id.strip() else "",
                    storage_uri=_storage_uri(uri),
                    created_at=_sql_timestamp(created_at),
                )
            )
        if not rows:
            raise SmokeConfigurationError(
                f"template {name} has no release storage rows on this cluster; "
                "an on-demand pull could never have succeeded"
            )
        sidecars = self._psql(
            RELEASE_STORAGE_SIDECAR_COUNT_SQL.format(
                ids=", ".join(f"'{r.row_id}'" for r in rows)
            ),
            action="count encrypted-template sidecar rows",
        ).strip()
        if sidecars != "0":
            raise SmokeConfigurationError(
                f"template {name} has {sidecars} encrypted storage sidecar row(s), which a "
                "delete would cascade away and nothing could restore; this fault is for "
                "plain templates only"
            )
        self._psql(
            RELEASE_STORAGE_DELETE_SQL.format(template=name),
            action=f"withhold release storage rows for {name}",
        )
        return rows

    def restore_template_release_storage(self, rows: list[ReleaseStorageRow]) -> None:
        for row in rows:
            self._psql(
                RELEASE_STORAGE_INSERT_SQL.format(
                    row_id=_sql_uuid(row.row_id),
                    release_id=_sql_uuid(row.release_id),
                    org_id=f"'{_sql_uuid(row.org_id)}'" if row.org_id else "NULL",
                    uri=_storage_uri(row.storage_uri),
                    created_at=_sql_timestamp(row.created_at),
                ),
                action="restore a release storage row",
            )

    def corrupt_snapshot_object(
        self, record: SnapshotRecord, *, object_name: str, offset: int
    ) -> None:
        bucket, prefix, endpoint, environment = self._snapshot_storage_target(record)
        validate_loopback_environment(
            endpoint,
            self.environment.get("SPACE_SMOKE_ALLOW_REMOTE_S3_DELETE", "0") == "1",
            scenario_id="local.btrfs_send_restore_failures_fail_closed",
            endpoint_name="S3_ENDPOINT",
            remote_override_name="SPACE_SMOKE_ALLOW_REMOTE_S3_DELETE",
        )
        name = _object_name(object_name)
        if offset < 0:
            raise ValueError("offset must be non-negative")
        key = f"s3://{bucket}/{prefix}{name}"
        with tempfile.TemporaryDirectory(prefix="space-smoke-corrupt-") as tmp:
            local = os.path.join(tmp, name)
            _require_ok(
                self.executor.run(
                    ["aws", "--no-cli-pager", "--endpoint-url", endpoint, "s3", "cp", key, local],
                    env=environment,
                    timeout=120,
                ),
                f"download {name} for corruption",
            )
            size = os.path.getsize(local)
            if offset >= size:
                raise RuntimeError(f"{name} is {size} bytes; cannot flip byte {offset}")
            with open(local, "r+b") as handle:
                handle.seek(offset)
                original = handle.read(1)
                handle.seek(offset)
                handle.write(bytes([original[0] ^ 0xFF]))
            _require_ok(
                self.executor.run(
                    ["aws", "--no-cli-pager", "--endpoint-url", endpoint, "s3", "cp", local, key],
                    env=environment,
                    timeout=120,
                ),
                f"upload corrupted {name}",
            )

    # --- concurrent restore contention -------------------------------------

    def _public_api_deployment(self, *, timeout: float = 15) -> str:
        result = self.kubectl(
            "get", "deploy", "-l", PUBLIC_API_DEPLOYMENT_SELECTOR,
            "-o", "jsonpath={.items[*].metadata.name}", timeout=timeout,
        )
        names = _require_ok(result, "find the public API Deployment").split()
        if len(names) != 1:
            raise SmokeConfigurationError(
                f"expected one public API Deployment ({PUBLIC_API_DEPLOYMENT_SELECTOR}), found {names}"
            )
        return names[0]

    def public_api_replicas(self) -> int:
        return self._public_api_replicas(self._public_api_deployment())

    def _public_api_replicas(self, name: str) -> int:
        replicas = _require_ok(
            self.kubectl("get", "deploy", name, "-o", "jsonpath={.spec.replicas}", timeout=15),
            f"read replicas of {name}",
        ).strip()
        return int(replicas) if replicas.isdigit() else 1

    def scale_public_api(self, replicas: int) -> int:
        self._require_isolated_kind("public API scaling")
        if replicas < 1 or replicas > 5:
            raise ValueError(f"refusing to scale the public API to {replicas} replicas")
        name = self._public_api_deployment()
        previous = self._public_api_replicas(name)
        autoscaler = self._public_api_autoscaler(name)
        if autoscaler is not None:
            # An autoscaler owns the replica count and reconciles a manual
            # scale away once its scale-down window passes, so the count is
            # set through its bounds; `restore_public_api_autoscaler` puts the
            # captured bounds back.
            metadata, spec = autoscaler["metadata"], autoscaler["spec"]
            if self._public_api_autoscaler_bounds is None:
                self._public_api_autoscaler_bounds = (
                    str(metadata["name"]), str(metadata["uid"]),
                    int(spec.get("minReplicas", 1)), int(spec["maxReplicas"]),
                )
            self._patch_public_api_autoscaler(replicas, replicas)
        _require_ok(
            self.kubectl("scale", f"deploy/{name}", f"--replicas={replicas}", timeout=30),
            f"scale {name} to {replicas}",
        )
        return previous

    def restore_public_api_autoscaler(self) -> None:
        if self._public_api_autoscaler_bounds is None:
            return
        _, _, minimum, maximum = self._public_api_autoscaler_bounds
        self._patch_public_api_autoscaler(minimum, maximum)
        self._public_api_autoscaler_bounds = None

    def _public_api_autoscaler(self, deployment: str) -> dict[str, Any] | None:
        listing = json.loads(
            _require_ok(self.kubectl("get", "hpa", "-o", "json", timeout=15), "list autoscalers")
            or "{}"
        )
        matches = [
            item
            for item in listing.get("items", [])
            if (item.get("spec") or {}).get("scaleTargetRef", {}).get("kind") == "Deployment"
            and item["spec"]["scaleTargetRef"].get("name") == deployment
        ]
        if len(matches) > 1:
            raise SmokeConfigurationError(f"more than one autoscaler targets {deployment}")
        return matches[0] if matches else None

    def _patch_public_api_autoscaler(self, minimum: int, maximum: int) -> None:
        assert self._public_api_autoscaler_bounds is not None
        name, uid, _, _ = self._public_api_autoscaler_bounds
        current = json.loads(
            _require_ok(self.kubectl("get", "hpa", name, "-o", "json", timeout=15), f"read {name}")
            or "{}"
        )
        if current.get("metadata", {}).get("uid") != uid:
            raise SmokeConfigurationError(f"refusing replaced autoscaler {name}")
        patch = [
            {"op": "test", "path": "/metadata/uid", "value": uid},
            {"op": "replace", "path": "/spec/minReplicas", "value": minimum},
            {"op": "replace", "path": "/spec/maxReplicas", "value": maximum},
        ]
        _require_ok(
            self.kubectl("patch", "hpa", name, "--type=json", "--patch", json.dumps(patch), timeout=15),
            f"set {name} bounds to {minimum}..{maximum}",
        )

    def wait_public_api_rollout(
        self, *, timeout: float, shared_deadline: bool = False
    ) -> None:
        if not shared_deadline:
            name = self._public_api_deployment()
            rollout_seconds = max(1, math.ceil(timeout))
            grace_seconds = min(30.0, max(5.0, timeout * 0.25))
            _require_ok(
                self.kubectl(
                    "rollout",
                    "status",
                    f"deploy/{name}",
                    f"--timeout={rollout_seconds}s",
                    timeout=rollout_seconds + grace_seconds,
                ),
                f"await rollout of {name}",
            )
            self._wait_deployment_pods_drained(name, timeout=timeout)
            return

        deadline = time.monotonic() + timeout
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(f"public API rollout budget ({timeout:g}s) is already exhausted")
        name = self._public_api_deployment(timeout=min(15.0, remaining))
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"await rollout of {name} exhausted its {timeout:g}s budget during Deployment lookup"
            )
        # kubectl's own `--timeout` takes whole seconds (and 0 means "wait
        # forever"), so it rounds up; the process timeout is the remaining
        # budget itself, so no call outlives the shared deadline.
        _require_ok(
            self.kubectl(
                "rollout",
                "status",
                f"deploy/{name}",
                f"--timeout={max(1, math.ceil(remaining))}s",
                timeout=remaining,
            ),
            f"await rollout of {name}",
        )
        self._wait_deployment_pods_drained(name, timeout=timeout, deadline=deadline)

    def wait_public_api_pods_drained(self, *, timeout: float) -> None:
        """Block until only the Deployment's desired API pods exist, none Terminating."""

        self._wait_deployment_pods_drained(self._public_api_deployment(), timeout=timeout)

    def _wait_deployment_pods_drained(
        self, name: str, *, timeout: float, deadline: float | None = None
    ) -> None:
        """Block until only the Deployment's desired pods exist, none Terminating.

        `kubectl rollout status` completes a rolling update, or a scale-down,
        once the available count matches the spec, while the replaced pods are
        still shutting down. A client that holds a pooled connection to one of
        them (the load-balanced entry hands each connection to one replica)
        has it reset when that pod exits, so a caller about to reuse its
        client waits for the old pods to be gone, which closes those
        connections first.
        """

        strict_deadline = deadline is not None
        effective_deadline = time.monotonic() + timeout if deadline is None else deadline

        def _read_timeout() -> float:
            remaining = effective_deadline - time.monotonic()
            if not strict_deadline:
                return min(15.0, max(5.0, remaining + 5.0))
            if remaining <= 0:
                raise RuntimeError(
                    f"{name} pods did not drain within {timeout:g}s"
                )
            return min(15.0, remaining)

        while True:
            # Re-read each poll: an autoscaler may move the desired count.
            deployment = json.loads(
                _require_ok(
                    self.kubectl(
                        "get", "deploy", name, "-o", "json", timeout=_read_timeout()
                    ),
                    f"read {name}",
                )
            )
            desired = int(deployment["spec"].get("replicas", 1))
            match_labels = deployment["spec"]["selector"].get("matchLabels") or {}
            if not match_labels:
                raise SmokeConfigurationError(f"{name} has no matchLabels selector to list its pods by")
            selector = ",".join(f"{key}={value}" for key, value in sorted(match_labels.items()))
            pods = json.loads(
                _require_ok(
                    self.kubectl(
                        "get", "pods", "-l", selector, "-o", "json", timeout=_read_timeout()
                    ),
                    f"list {name} pods",
                )
            ).get("items", [])
            terminating = [
                pod["metadata"]["name"] for pod in pods if pod["metadata"].get("deletionTimestamp")
            ]
            status_detail = f"(present={len(pods)}, terminating={terminating})"
            if strict_deadline and time.monotonic() >= effective_deadline:
                raise RuntimeError(
                    f"{name} pods did not drain to {desired} within {timeout:g}s {status_detail}"
                )
            if not terminating and len(pods) == desired:
                return
            remaining = effective_deadline - time.monotonic()
            if remaining < 0 or (strict_deadline and remaining <= 0):
                raise RuntimeError(
                    f"{name} pods did not drain to {desired} within {timeout:g}s {status_detail}"
                )
            time.sleep(min(1.0, remaining) if strict_deadline else 1)

    # --- node groups ----------------------------------------------------------

    def set_native_operation_probe_budgets(self, expected: list[dict], desired: list[dict], *, expected_uid: str, remove: bool = False) -> None:
        """Change only the three native invalid-create probe budget literals."""
        self._patch_owned_deployment_env(
            "space-cluster-controller",
            {NATIVE_OPERATION_AGE_ENV, *NATIVE_OPERATION_READY_ENVS},
            expected,
            desired,
            expected_uid=expected_uid,
            remove=remove,
            what="controller budget",
        )

    def _patch_owned_deployment_env(
        self,
        name: str,
        allowed: set[str],
        expected: list[dict],
        desired: list[dict],
        *,
        expected_uid: str,
        remove: bool,
        what: str,
    ) -> None:
        """Move `name`'s first container env from `expected` to `desired`, touching only `allowed` names.

        Only on owned local Kind control, and only while the Deployment and its
        env are still the ones the caller read: a replaced Deployment or a
        concurrent env change is refused rather than overwritten.
        """
        if (
            self._retention_lease_ownership is None
            or not self.config.context.startswith("kind-")
            or urlsplit(self.config.api_url).hostname not in {"localhost", "127.0.0.1", "::1"}
        ):
            raise SmokeConfigurationError(f"the {what} env requires owned local Kind control")
        self._assert_retention_lease_owned()
        observed = self.kubectl("get", "deployment", name, "-o", "json", timeout=15)
        if observed.returncode:
            raise SmokeConfigurationError(f"could not inspect {name}")
        deployment = json.loads(observed.stdout)
        if deployment["metadata"]["uid"] != expected_uid:
            raise SmokeConfigurationError(f"refusing replaced {name}")
        containers = deployment["spec"]["template"]["spec"]["containers"]
        if len(containers) != 1 or containers[0].get("env", []) != expected:
            raise SmokeConfigurationError(f"{name} environment changed concurrently; refusing overwrite")
        path = "/spec/template/spec/containers/0/env"
        patch = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": deployment["metadata"]["resourceVersion"]},
        ]
        if remove:
            if desired or any(entry.get("name") not in allowed for entry in expected):
                raise SmokeConfigurationError(f"refusing to remove unrelated {name} environment")
            patch.append({"op": "remove", "path": path})
        else:
            if "env" not in containers[0]:
                patch.append({"op": "add", "path": path, "value": []})
            for index in range(min(len(expected), len(desired))):
                if expected[index] == desired[index]:
                    continue
                if (expected[index].get("name") not in allowed
                        or desired[index].get("name") != expected[index].get("name")):
                    raise SmokeConfigurationError(f"refusing unrelated {name} environment changes")
                patch.append({"op": "replace", "path": f"{path}/{index}", "value": desired[index]})
            for index in range(len(expected) - 1, len(desired) - 1, -1):
                if expected[index].get("name") not in allowed:
                    raise SmokeConfigurationError(f"refusing to remove unrelated {name} environment")
                patch.append({"op": "remove", "path": f"{path}/{index}"})
            for entry in desired[len(expected):]:
                if entry.get("name") not in allowed:
                    raise SmokeConfigurationError(f"refusing to add unrelated {name} environment")
                patch.append({"op": "add", "path": f"{path}/-", "value": entry})
        result = self.kubectl(
            "patch", "deployment", name, "--type=json", "--patch", json.dumps(patch), timeout=15
        )
        if result.returncode:
            raise SmokeConfigurationError(f"{what} patch failed; concurrent changes were not overwritten")

    def _deployment_env_literals(self, name: str, keys: Sequence[str]) -> dict[str, str | None]:
        result = self.kubectl(
            "get", "deploy", name, "-o",
            "jsonpath={.spec.template.spec.containers[0].env}", timeout=15,
        )
        _require_ok(result, f"read env of {name}")
        return _env_literals(
            json.loads(result.stdout or "[]"), keys, owner=name,
            value_from_refusal="; refusing to override what a literal restore could not put back",
        )

    def _set_deployment_env(self, name: str, values: Mapping[str, str | None], *, timeout: float) -> None:
        if self._set_deployment_env_only(name, values):
            self._await_deployment_rollout(name, timeout=timeout)

    def _set_deployment_env_only(self, name: str, values: Mapping[str, str | None]) -> bool:
        """`kubectl set env` without waiting; True when anything was set."""

        assignments = [f"{k}-" if v is None else f"{k}={v}" for k, v in values.items()]
        if not assignments:
            return False
        container = self._public_api_container(name)
        _require_ok(
            self.kubectl("set", "env", f"deploy/{name}", "-c", container, *assignments, timeout=30),
            f"set env on {name}",
        )
        return True

    def _await_deployment_rollout(self, name: str, *, timeout: float) -> None:
        deadline = _KUBECTL_DEADLINE.get()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"await rollout of {name} exhausted its {timeout:g}s budget")
            _require_ok(
                self.kubectl(
                    "rollout", "status", f"deploy/{name}",
                    f"--timeout={max(1, math.ceil(remaining))}s", timeout=remaining,
                ),
                f"await rollout of {name}",
            )
            self._wait_deployment_pods_drained(name, timeout=timeout, deadline=deadline)
            return
        _require_ok(
            self.kubectl("rollout", "status", f"deploy/{name}", f"--timeout={int(timeout)}s", timeout=timeout + 30),
            f"await rollout of {name}",
        )
        self._wait_deployment_pods_drained(name, timeout=timeout)

    @contextlib.contextmanager
    def _fast_rollout(self, name: str, ownership: _LeaseOwnership | None = None) -> Iterator[None]:
        """Roll `name` fast while the body runs, then put its standing pace back, even if the body fails.

        Only for a rollout that is a scenario's setup or restore, never its
        subject: a scenario about rollouts, drains, restarts or disruption
        keeps the chart's pace. Every replacement surges at once and counts as
        available once Ready, so a two-replica Deployment rolls in one wave
        without `minReadySeconds`, not in two waves with it. `maxUnavailable`
        is untouched, so no old replica stops before its replacement is Ready.
        Neither field is in the pod template, so neither patch rolls a pod.
        Callers write the env and await the rollout inside the body. A
        leader-elected Deployment hands its Lease over only once every old
        replica has gone, after the rollout rather than during it, so a caller
        waiting on the new leader gains little.

        Only under the public-API mutation Lease, the caller's or `ownership`
        (a repair running inside the acquisition), which is the guard
        `repair_orphaned_rollout_pace` takes before it restores a pace a run
        left behind.
        """

        ownership = ownership or self._held_public_api_lease(f"a fast rollout of {name}")
        self._assert_lease_owned(ownership, f"a fast rollout of {name}", timeout=15)

        # Armed before the first patch is sent: a patch whose reply is lost,
        # or that a deadline interrupts, may still have committed, and the
        # restore is a no-op on a Deployment that carries no record.
        armed: list[_RolloutPace] = []
        try:
            self._speed_up_rollout(name, armed.append)
            yield
        except BaseException as error:
            if armed and isinstance(error, ScenarioTimedOut):
                error.add_note(
                    f"skipping rollout pace restore of {name} after deadline; "
                    "the next scenario's preflight repair restores it from the Deployment's record"
                )
            elif armed:
                try:
                    self._restore_rollout_pace(name, armed[-1])
                except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                    note = (
                        f"restoring the rollout pace of {name} also failed: {restore_error!r}; "
                        "the next scenario's preflight repair restores it from the Deployment's record"
                    )
                    error.add_note(note)
                    # A verdict reports only the body's error, not its notes.
                    print(f"PACE RESTORE FAILED: {note}", file=sys.stderr, flush=True)
            raise
        if armed:
            self._restore_rollout_pace(name, armed[-1])

    def _speed_up_rollout(self, name: str, arm: Callable[[_RolloutPace], None]) -> None:
        def fast_patch(deployment: Mapping[str, Any]) -> list[dict[str, object]]:
            metadata = deployment["metadata"]
            fast = _fast_pace(deployment)
            recorded = (metadata.get("annotations") or {}).get(FAST_ROLLOUT_STANDING_ANNOTATION)
            # An earlier run that died mid-rollout left its fast values live,
            # and what it recorded is what the Deployment stood at. A record
            # beside values something else has since written is stale.
            previous = _fast_rollout_record(recorded, name) if recorded is not None else {}
            if not all(_holds_fast_value(deployment, pointer, fast) for pointer in previous):
                previous = {}
            standing = {
                pointer: previous[pointer] if pointer in previous else _json_pointer_get(deployment, pointer)
                for pointer in fast
            }
            arm(_RolloutPace(uid=str(metadata["uid"]), standing=standing))
            patch: list[dict[str, object]] = []
            if not metadata.get("annotations"):
                patch.append({"op": "add", "path": "/metadata/annotations", "value": {}})
            patch.append({
                "op": "add",
                "path": f"/metadata/annotations/{_json_pointer_token(FAST_ROLLOUT_STANDING_ANNOTATION)}",
                "value": json.dumps(standing, sort_keys=True),
            })
            patch.extend({"op": "add", "path": pointer, "value": value} for pointer, value in fast.items())
            return patch

        self._patch_deployment_guarded(name, fast_patch, f"speed up the rollout of {name}")

    def _restore_rollout_pace(self, name: str, pace: _RolloutPace | None) -> None:
        """Put back the pace `pace` recorded, or with None the one the Deployment's record names.

        Only while every recorded field still holds its fast value, the rule
        `_speed_up_rollout` trusts a record by: otherwise something else (a
        chart re-apply) has written the pace since, and only the record goes.
        """

        def restore_patch(deployment: Mapping[str, Any]) -> list[dict[str, object]]:
            metadata = deployment["metadata"]
            if pace is not None and metadata["uid"] != pace.uid:
                raise SmokeConfigurationError(f"refusing to restore the rollout pace of a replaced {name}")
            recorded = (metadata.get("annotations") or {}).get(FAST_ROLLOUT_STANDING_ANNOTATION)
            if recorded is None:
                # Never sped up, or a cooperating run's restore already ran.
                return []
            standing = pace.standing if pace is not None else _fast_rollout_record(recorded, name)
            fast = _fast_pace(deployment)
            patch: list[dict[str, object]] = []
            still_fast = all(_holds_fast_value(deployment, pointer, fast) for pointer in standing)
            for pointer, value in standing.items() if still_fast else ():
                if value is not None:
                    patch.append({"op": "add", "path": pointer, "value": value})
                elif _json_pointer_get(deployment, pointer) is not None:
                    patch.append({"op": "remove", "path": pointer})
            patch.append({
                "op": "remove",
                "path": f"/metadata/annotations/{_json_pointer_token(FAST_ROLLOUT_STANDING_ANNOTATION)}",
            })
            return patch

        self._patch_deployment_guarded(name, restore_patch, f"restore the rollout pace of {name}")

    def _patch_deployment_guarded(
        self,
        name: str,
        build: Callable[[Mapping[str, Any]], list[dict[str, object]]],
        action: str,
    ) -> None:
        """JSON-patch the Deployment as last read; re-read and retry when a concurrent write lands first.

        The Deployment controller writes status throughout a rollout, so a
        patch guarded by the resourceVersion it read can lose that race.
        """

        detail = ""
        for _ in range(5):
            deployment = json.loads(
                _require_ok(self.kubectl("get", "deploy", name, "-o", "json", timeout=15), f"read {name}")
            )
            patch = build(deployment)
            if not patch:
                return
            metadata = deployment["metadata"]
            result = self.kubectl(
                "patch", "deploy", name, "--type=json", "--patch",
                json.dumps([
                    {"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
                    {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
                    *patch,
                ]),
                timeout=15,
            )
            if result.returncode == 0:
                return
            detail = result.detail()
            time.sleep(0.5)
        raise SmokeConfigurationError(f"could not {action}: {detail or '<no output>'}")

    def node_group_env(self) -> dict[str, str | None]:
        """`api:<key>` / `controller:<key>` literals for the gate, labeler, and membership mirror."""

        api = self._deployment_env_literals(self._public_api_deployment(), (NODE_GROUP_GATE_ENV,))
        controller = self._deployment_env_literals(
            self._controller_deployment(),
            (NODE_GROUP_GATE_ENV, NODE_GROUP_LABELER_ENV, NODE_GROUP_MIRROR_ENV),
        )
        return {
            **{f"api:{k}": v for k, v in api.items()},
            **{f"controller:{k}": v for k, v in controller.items()},
        }

    def _apply_node_group_env(
        self,
        values: Mapping[str, str | None],
        *,
        controller_first: bool,
        check_values: bool = True,
    ) -> None:
        # `set_node_group_env` enforces canonical boolean literals (`check_values=True`).
        # `restore_node_group_env` passes `check_values=False` because it replays verbatim
        # literals captured from the live Deployments by `node_group_env()` during teardown:
        # rejecting a pre-existing non-canonical truthy literal (such as `"TRUE"` or `"yes"`)
        # would abort cleanup mid-unwind and strand mutated cluster flags. Allowlist key
        # validation and `_require_isolated_kind` in `_apply_renderer_env` still apply on both paths.
        allowed = {
            f"api:{NODE_GROUP_GATE_ENV}",
            f"controller:{NODE_GROUP_GATE_ENV}",
            f"controller:{NODE_GROUP_LABELER_ENV}",
            f"controller:{NODE_GROUP_MIRROR_ENV}",
        }
        if check_values:
            for value in values.values():
                if value is not None and value not in {"", "true", "false", "1", "0"}:
                    raise ValueError(f"refusing node-group env value {value!r}")
        self._apply_renderer_env(values, allowed=allowed, controller_first=controller_first, what="node-group")

    def _apply_renderer_env(
        self,
        values: Mapping[str, str | None],
        *,
        allowed: Collection[str],
        controller_first: bool,
        what: str,
        ownership: _LeaseOwnership | None = None,
    ) -> None:
        """Write allowlisted renderer env literals and await every affected rollout.

        `ownership` is the public API Lease of a repair running inside its
        acquisition; otherwise the caller's held Lease guards the rollouts.
        """

        self._require_isolated_kind(f"{what} env override")
        unknown = sorted(set(values) - set(allowed))
        if unknown:
            raise ValueError(f"refusing non-{what} env keys: {unknown}")
        api = {k.split(":", 1)[1]: v for k, v in values.items() if k.startswith("api:")}
        controller = {k.split(":", 1)[1]: v for k, v in values.items() if k.startswith("controller:")}
        # Enable: controller first, so the labeler is seeding the default
        # group and labelling workers while the API rolls with the gate on.
        # Restore: API first, so the gate is off before the labeler stops and
        # a stray group cannot affect a create in between. The *writes* keep
        # that order; the rollouts are then awaited together, since neither
        # depends on the other having finished (the scenario's create waits for
        # the default group and the labels anyway). Each runs at the fast pace
        # and ends once the replaced pods are gone; the slowest, the API's,
        # is about 15 s on kind, against about 38 s at the chart's pace.
        # The dedicated admin API serves no creates, so it rolls beside the public one.
        admin = {k.split(":", 1)[1]: v for k, v in values.items() if k.startswith("admin-api:")}
        apis = [("api", api), ("admin-api", admin)]
        order = [("controller", controller), *apis] if controller_first else [*apis, ("controller", controller)]
        order.append(("internal-api", {k.split(":", 1)[1]: v for k, v in values.items() if k.startswith("internal-api:")}))
        deployments = {
            "api": self._public_api_deployment,
            "admin-api": self._required_admin_api_deployment,
            "controller": self._controller_deployment,
            "internal-api": self._internal_api_deployment,
        }
        rolling: list[str] = []
        with contextlib.ExitStack() as paces:
            for target, assignments in order:
                if not assignments:
                    continue
                name = deployments[target]()
                paces.enter_context(self._fast_rollout(name, ownership))
                if self._set_deployment_env_only(name, assignments):
                    rolling.append(name)
            waits = [
                background(
                    f"rollout of {name}",
                    partial(self._await_deployment_rollout, name, timeout=300),
                )
                for name in rolling
            ]
            for wait in waits:
                wait.join(timeout=330)

    def set_node_group_env(self, *, gate: bool, labeler: bool, mirror: bool) -> None:
        self._apply_node_group_env(
            {
                f"controller:{NODE_GROUP_LABELER_ENV}": "true" if labeler else "false",
                f"controller:{NODE_GROUP_MIRROR_ENV}": "true" if mirror else "false",
                f"controller:{NODE_GROUP_GATE_ENV}": "true" if gate else "false",
                f"api:{NODE_GROUP_GATE_ENV}": "true" if gate else "false",
            },
            controller_first=True,
        )

    def restore_node_group_env(self, standing: Mapping[str, str | None]) -> None:
        self._apply_node_group_env(standing, controller_first=False, check_values=False)

    # --- environment placement gate -----------------------------------------
    #
    # `SPACE_ENVIRONMENT_PLACEMENT_GATE` on the Deployments whose substrate
    # reads it (`space_smoke/environment_placement_gate.py`). The captured
    # literals go back verbatim.

    def _admin_api_deployment(self) -> str | None:
        """The dedicated admin API Deployment, None on a bench that doesn't run one."""

        result = self.kubectl(
            "get", "deploy", "-l", ADMIN_API_DEPLOYMENT_SELECTOR,
            "-o", "jsonpath={.items[*].metadata.name}", timeout=15,
        )
        names = _require_ok(result, "find the admin API Deployment").split()
        if len(names) > 1:
            raise SmokeConfigurationError(
                f"expected at most one admin API Deployment ({ADMIN_API_DEPLOYMENT_SELECTOR}), found {names}"
            )
        return names[0] if names else None

    def _required_admin_api_deployment(self) -> str:
        name = self._admin_api_deployment()
        if name is None:
            raise SmokeConfigurationError("refusing an admin API env write on a bench that runs no admin API")
        return name

    def environment_placement_env(self, *, include_activation_upgrade: bool = False) -> dict[str, str | None]:
        keys = (ENVIRONMENT_PLACEMENT_GATE_ENV,)
        api_name = self._public_api_deployment()
        deployments: dict[str, str | None] = {
            "api": api_name,
            "admin-api": self._admin_api_deployment(),
            "controller": self._controller_deployment(),
        }
        env: dict[str, str | None] = {}
        for target, name in deployments.items():
            if name is None:
                continue
            for key, value in self._deployment_env_literals(name, keys).items():
                env[f"{target}:{key}"] = value
        if include_activation_upgrade:
            env[RUNTIME_UPGRADE_AT_ACTIVATION_KEY] = self._deployment_env_literals(
                api_name, (RUNTIME_UPGRADE_AT_ACTIVATION_ENV,)
            )[RUNTIME_UPGRADE_AT_ACTIVATION_ENV]
        return env

    def set_environment_placement_gate(
        self,
        values: Mapping[str, str | None],
        *,
        api_first: bool,
        record: Mapping[str, str | None] | None = None,
    ) -> None:
        for key, value in values.items():
            if key == RUNTIME_UPGRADE_AT_ACTIVATION_KEY:
                if value is not None and not isinstance(value, str):
                    raise ValueError(f"refusing activation runtime-upgrade value {value!r}")
                continue
            if value is not None and value.strip().lower() not in {"off", "shadow", "on"}:
                raise ValueError(f"refusing environment placement gate value {value!r}")
        action = "an environment placement gate write"
        ownership = self._held_public_api_lease(action)
        # Recorded, in the same guarded patch as the renewal, before the
        # write: a run killed with the gate on leaves the standing literals on
        # the Lease, and the next holder's repair puts them back.
        annotations = (
            {ENVIRONMENT_PLACEMENT_GATE_ANNOTATION: json.dumps(dict(record), sort_keys=True)}
            if record is not None
            else None
        )
        self._renew_lease(ownership, action, annotations)
        self._write_environment_placement_gate(values, api_first=api_first, ownership=ownership)

    def clear_environment_placement_gate_record(self) -> None:
        action = "clearing the environment placement gate record"
        self._renew_lease(
            self._held_public_api_lease(action), action, {ENVIRONMENT_PLACEMENT_GATE_ANNOTATION: None}
        )

    def record_activation_upgrade_policy_source(self, source_ref: str) -> None:
        action = "recording the activation-upgrade source environment policy"
        self._renew_lease(
            self._held_public_api_lease(action),
            action,
            {ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION: source_ref},
        )

    def clear_activation_upgrade_policy_source(self) -> None:
        action = "clearing the activation-upgrade source environment policy record"
        self._renew_lease(
            self._held_public_api_lease(action),
            action,
            {ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION: None},
        )

    def _write_environment_placement_gate(
        self, values: Mapping[str, str | None], *, api_first: bool, ownership: _LeaseOwnership
    ) -> None:
        gate_keys = {
            f"{target}:{ENVIRONMENT_PLACEMENT_GATE_ENV}" for target in ("api", "admin-api", "controller")
        }
        self._apply_renderer_env(
            values,
            allowed=gate_keys | {RUNTIME_UPGRADE_AT_ACTIVATION_KEY},
            controller_first=not api_first,
            what="environment placement gate",
            ownership=ownership,
        )

    # --- template campaign settings -----------------------------------------

    def template_campaign_env(self) -> dict[str, str | None]:
        """`controller:<key>` literals of the settings a template campaign needs."""

        controller = self._deployment_env_literals(
            self._controller_deployment(),
            (RUNTIME_UPGRADE_RECONCILER_ENABLED_ENV, TEMPLATE_STORAGE_ALLOW_PLAINTEXT_ENDPOINTS_ENV),
        )
        return {f"controller:{k}": v for k, v in controller.items()}

    def set_template_campaign_env(
        self, values: Mapping[str, str | None], *, record: Mapping[str, str | None] | None = None
    ) -> None:
        """Write the allowlisted campaign settings and await the controller's rollout.

        Only under the public API mutation Lease, which the environment
        placement gate holds while it's on. `record`, written to the Lease in
        the same guarded patch as its renewal before the write, is what the
        next holder's repair puts back if this run is killed.
        """

        for value in values.values():
            if value is not None and value not in TEMPLATE_CAMPAIGN_ENV_VALUES:
                raise ValueError(f"refusing template campaign env value {value!r}")
        action = "a template campaign settings write"
        ownership = self._held_public_api_lease(action)
        annotations = (
            {TEMPLATE_CAMPAIGN_ENV_ANNOTATION: json.dumps(dict(record), sort_keys=True)}
            if record is not None
            else None
        )
        self._renew_lease(ownership, action, annotations)
        self._write_template_campaign_env(values, ownership=ownership)

    def clear_template_campaign_env_record(self) -> None:
        action = "clearing the template campaign settings record"
        self._renew_lease(
            self._held_public_api_lease(action), action, {TEMPLATE_CAMPAIGN_ENV_ANNOTATION: None}
        )

    def _write_template_campaign_env(
        self, values: Mapping[str, str | None], *, ownership: _LeaseOwnership
    ) -> None:
        self._apply_renderer_env(
            values,
            allowed=TEMPLATE_CAMPAIGN_ENV_KEYS,
            controller_first=True,
            what="template campaign",
            ownership=ownership,
        )

    # --- firewall rules settings -----------------------------------------------

    def _firewall_rules_deployment(self, workload: str) -> str | None:
        if workload == "admin-api":
            return self._admin_api_deployment()
        return {
            "internal-api": self._internal_api_deployment,
            "controller": self._controller_deployment,
            "api": self._public_api_deployment,
        }[workload]()

    def firewall_rules_env(self) -> dict[str, str | None]:
        """`<workload>:<key>` literals of the firewall rules settings; no admin-api keys on a bench without one."""

        env: dict[str, str | None] = {}
        for workload in FIREWALL_RULES_WORKLOADS:
            keys = [key.split(":", 1)[1] for key in FIREWALL_RULES_ENV_KEYS if key.startswith(f"{workload}:")]
            if workload in FIREWALL_RULES_DAEMONSETS:
                daemonset, container = FIREWALL_RULES_DAEMONSETS[workload]
                literals = {key: self._daemonset_env_literal(daemonset, container, key) for key in keys}
            else:
                name = self._firewall_rules_deployment(workload)
                if name is None:
                    continue
                literals = self._deployment_env_literals(name, keys)
            env.update({f"{workload}:{key}": value for key, value in literals.items()})
        return env

    def cluster_api_allowed_service_accounts(self) -> str | None:
        """The literal ClusterApi caller allowlist on the Internal API."""

        return self._deployment_env_literals(
            self._internal_api_deployment(), (CLUSTER_API_ALLOWED_SERVICE_ACCOUNTS_ENV,)
        )[CLUSTER_API_ALLOWED_SERVICE_ACCOUNTS_ENV]

    def set_firewall_rules_env(
        self,
        values: Mapping[str, str | None],
        *,
        restore: bool,
        record: Mapping[str, str | None] | None = None,
    ) -> None:
        """Write the allowlisted firewall rules settings, awaiting each workload before the next.

        Forward order to turn them on, reverse to `restore`. Only under the
        public API mutation Lease; `record`, written to the Lease in the same
        guarded patch as its renewal before the write, is what the next
        holder's repair puts back if this run is killed.
        """

        _check_firewall_rules_env(values)
        action = "a firewall rules settings write"
        ownership = self._held_public_api_lease(action)
        annotations = (
            {FIREWALL_RULES_ENV_ANNOTATION: json.dumps(dict(record), sort_keys=True)}
            if record is not None
            else None
        )
        self._renew_lease(ownership, action, annotations)
        self._write_firewall_rules_env(values, ownership=ownership, restore=restore)

    def clear_firewall_rules_env_record(self) -> None:
        action = "clearing the firewall rules settings record"
        self._renew_lease(
            self._held_public_api_lease(action), action, {FIREWALL_RULES_ENV_ANNOTATION: None}
        )

    def _write_firewall_rules_env(
        self, values: Mapping[str, str | None], *, ownership: _LeaseOwnership, restore: bool
    ) -> None:
        self._require_isolated_kind("firewall rules env override")
        order = reversed(FIREWALL_RULES_WORKLOADS) if restore else iter(FIREWALL_RULES_WORKLOADS)
        for workload in order:
            assignments = {
                key.split(":", 1)[1]: value for key, value in values.items() if key.startswith(f"{workload}:")
            }
            if not assignments:
                continue
            self._renew_lease(ownership, f"a firewall rules write on {workload}")
            if workload in FIREWALL_RULES_DAEMONSETS:
                self._write_firewall_rules_daemonset(workload, assignments)
                continue
            name = self._firewall_rules_deployment(workload)
            if name is None:
                raise SmokeConfigurationError(f"refusing a {workload} env write on a bench that runs none")
            with self._fast_rollout(name, ownership):
                if self._set_deployment_env_only(name, assignments):
                    self._await_deployment_rollout(name, timeout=300)
            if workload in ("api", "admin-api"):
                self.wait_public_api_ready(timeout=300)

    def _write_firewall_rules_daemonset(self, workload: str, assignments: Mapping[str, str | None]) -> None:
        """One write and rollout under that DaemonSet's own Lease, held only for it.

        Each is stamped with its holder, as the network-slot writer's
        node-manager Lease is, so a killed holder's Lease can be reclaimed.
        """

        daemonset, container = FIREWALL_RULES_DAEMONSETS[workload]
        if workload == "node-manager":
            release = self.acquire_worker_network_slots_mutation()
            ownership = self._node_manager_lease_ownership
        else:
            release = self.acquire_node_ctl_mutation(stamped=True)
            ownership = self._node_ctl_lease_ownership
        try:
            if ownership is None:
                raise SmokeConfigurationError(f"refusing a {daemonset} write without its mutation Lease")
            self._renew_lease(ownership, f"a firewall rules write on {daemonset}")
            _require_ok(
                self.kubectl(
                    "set", "env", f"daemonset/{daemonset}", "-c", container,
                    *[f"{k}-" if v is None else f"{k}={v}" for k, v in assignments.items()],
                    timeout=30,
                ),
                f"set env on {daemonset}",
            )
            self._await_daemonset_rollout(daemonset, timeout=600)
        finally:
            release()

    # --- guarded cluster policy writes --------------------------------------------

    def guarded_policy_writes_env(self) -> dict[str, str | None]:
        """`<workload>:<key>` literals of the guarded policy write settings, None where unset."""

        env: dict[str, str | None] = {}
        for key in GUARDED_POLICY_WRITES_ENV_KEYS:
            workload, name = key.split(":", 1)
            if workload == NODE_SANDBOX_MANAGER:
                env[key] = self._daemonset_env_literal(
                    f"space-{NODE_SANDBOX_MANAGER}", NODE_SANDBOX_MANAGER, name
                )
            else:
                deployment = self._firewall_rules_deployment(workload)
                if deployment is None:
                    raise SmokeConfigurationError(f"the bench runs no {workload} Deployment")
                env[key] = self._deployment_env_literals(deployment, (name,))[name]
        return env

    def set_guarded_policy_writes_env(
        self,
        values: Mapping[str, str | None],
        *,
        restore: bool,
        record: Mapping[str, str | None] | None = None,
    ) -> None:
        """Write the guarded policy write settings, awaiting each workload before the next.

        Forward order to turn them on, reverse to `restore`. Only under the
        public API mutation Lease; `record`, written to the Lease in the same
        guarded patch as its renewal before the write, is what the next
        holder's repair puts back if this run is killed. The worker Sandbox
        Manager DaemonSet is written under the worker-cordon Lease, held only
        for that write.
        """

        _check_guarded_policy_writes_env(values)
        action = "a guarded policy write settings write"
        ownership = self._held_public_api_lease(action)
        annotations = (
            {GUARDED_POLICY_WRITES_ENV_ANNOTATION: json.dumps(dict(record), sort_keys=True)}
            if record is not None
            else None
        )
        self._renew_lease(ownership, action, annotations)
        self._write_guarded_policy_writes_env(values, ownership=ownership, restore=restore)

    def clear_guarded_policy_writes_env_record(self) -> None:
        action = "clearing the guarded policy write settings record"
        self._renew_lease(
            self._held_public_api_lease(action), action, {GUARDED_POLICY_WRITES_ENV_ANNOTATION: None}
        )

    def running_guarded_policy_writes_require(self, node_name: str) -> str | None:
        """The require literal on the Sandbox Manager pod running on that worker."""

        return self._node_service_env(node_name, NODE_SANDBOX_MANAGER, REQUIRE_GUARDED_POLICY_WRITES_ENV).get(
            REQUIRE_GUARDED_POLICY_WRITES_ENV
        )

    def _write_guarded_policy_writes_env(
        self, values: Mapping[str, str | None], *, ownership: _LeaseOwnership, restore: bool
    ) -> None:
        self._require_isolated_kind("guarded policy writes env override")
        order = reversed(GUARDED_POLICY_WRITES_WORKLOADS) if restore else iter(GUARDED_POLICY_WRITES_WORKLOADS)
        for workload in order:
            assignments = {
                key.split(":", 1)[1]: value for key, value in values.items() if key.startswith(f"{workload}:")
            }
            if not assignments:
                continue
            self._renew_lease(ownership, f"a guarded policy writes write on {workload}")
            if workload == NODE_SANDBOX_MANAGER:
                self._write_guarded_policy_writes_sandbox_manager(
                    assignments[REQUIRE_GUARDED_POLICY_WRITES_ENV], public_api=ownership
                )
                continue
            name = self._firewall_rules_deployment(workload)
            if name is None:
                raise SmokeConfigurationError(f"refusing a {workload} env write on a bench that runs none")
            with self._fast_rollout(name, ownership):
                self._renew_lease(ownership, f"a guarded policy writes write on {workload}")
                if self._set_deployment_env_only(name, assignments):
                    self._await_deployment_rollout(name, timeout=300)
            if workload == "api":
                self.wait_public_api_ready(timeout=300)

    def _write_guarded_policy_writes_sandbox_manager(
        self, value: str | None, *, public_api: _LeaseOwnership
    ) -> None:
        """One write and rollout of the worker Sandbox Manager DaemonSet under the worker-cordon Lease.

        The caller's `public_api` Lease is renewed once the cordon Lease is
        held, right before the write. Returns once every sandbox worker's Sandbox Manager pod runs with the value.
        """

        release = self.acquire_worker_cordon_mutation()
        try:
            self._renew_lease(public_api, "a guarded policy writes write on the worker sandbox-manager")
            self._set_daemonset_env(
                {f"space-{NODE_SANDBOX_MANAGER}": value},
                NODE_SANDBOX_MANAGER,
                REQUIRE_GUARDED_POLICY_WRITES_ENV,
                ownership=self._cordon_lease_ownership,
                what="worker sandbox-manager",
                rollout_timeout=600,
            )
            running = {node: self.running_guarded_policy_writes_require(node) for node in self.sandbox_pool_nodes()}
            if any(found != value for found in running.values()):
                raise SmokeConfigurationError(
                    f"worker sandbox-manager pods run {running}, not {REQUIRE_GUARDED_POLICY_WRITES_ENV}={value!r}"
                )
        finally:
            release()

    def sandbox_pod_policy_refs(self, sandbox_id: str) -> list[dict[str, Any]]:
        """Each of the sandbox's Pods: name, uid, node, phase, deletion and the reference it was built with."""

        result = self.kubectl(
            "get", "pods", "-l", f"{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}",
            "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "list sandbox pods")
        pods = []
        for pod in json.loads(result.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            pods.append({
                "pod_name": metadata.get("name"),
                "uid": metadata.get("uid"),
                "deleting": bool(metadata.get("deletionTimestamp")),
                "phase": (pod.get("status") or {}).get("phase"),
                "node_name": (pod.get("spec") or {}).get("nodeName"),
                "expected_policy_ref": (metadata.get("annotations") or {}).get(EXPECTED_POLICY_REF_ANNOTATION),
            })
        return sorted(pods, key=lambda pod: str(pod["pod_name"]))

    def sandbox_network_policy_document(self, sandbox_id: str) -> tuple[bytes, str]:
        """The native `GET /v1/sandboxes/{id}/network-policy` body, as sent, and its ETag."""

        resource = f"sandboxes/sbx_{quote(_sql_uuid(sandbox_id), safe='')}/network-policy"
        request = Request(
            self.config.api_url.rstrip("/") + "/v1/" + resource,
            method="GET",
            headers={"Authorization": "Bearer " + self._admin_token()},
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                return response.read(), str(response.headers.get("ETag") or "")
        except HTTPError as error:
            raise RuntimeError(f"native GET /v1/{resource} returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError(f"native GET /v1/{resource} failed") from None

    def sandbox_network_policy_generation(self, sandbox_id: str) -> int | None:
        """The sandbox's `network_policy_generation` from the admin sandbox read."""

        sandbox = self._admin(
            "GET", f"sandboxes/sbx_{quote(_sql_uuid(sandbox_id), safe='')}", expect=(200,)
        )
        generation = sandbox.get("network_policy_generation") if isinstance(sandbox, dict) else None
        return generation if isinstance(generation, int) and not isinstance(generation, bool) else None

    def set_sandbox_network_policy(self, sandbox_id: str, policy: Mapping[str, object]) -> str:
        """Queue the admin update that sets the sandbox's policy override; returns its operation id."""

        status, _, body = self._admin_request(
            "PATCH",
            f"sandboxes/sbx_{quote(_sql_uuid(sandbox_id), safe='')}",
            body={"network_policy": {"mode": "set", "policy": dict(policy)}},
            idempotency_key=f"space-smoke-{uuid.uuid4()}",
        )
        if status != 202:
            raise RuntimeError(f"the admin sandbox update returned HTTP {status}: {body[:500]!r}")
        operation_id = json.loads(body).get("operation_id")
        if not isinstance(operation_id, str) or not operation_id:
            raise RuntimeError("the admin sandbox update named no operation")
        return operation_id

    def sandbox_route_pod_uid(self, sandbox_id: str) -> str | None:
        """The Pod UID `space-sbxmgr health` names on the sandbox's node, None when it names none."""

        node = self.sandbox_node_name(sandbox_id)
        if node is None:
            raise RuntimeError("the sandbox has no active node")
        result = self._node_shell_exec(
            node,
            f"timeout 10s space-sbxmgr health {shlex.quote(_sql_uuid(sandbox_id))}",
            timeout=15,
        )
        _require_ok(result, f"read space-sbxmgr health on {node}")
        uids = [
            value.strip()
            for line in result.stdout.splitlines()
            for key, separator, value in [line.partition(":")]
            if separator and key.strip() == "Pod UID"
        ]
        if len(uids) > 1:
            raise RuntimeError(f"space-sbxmgr health named {len(uids)} Pod UIDs")
        return uids[0] if uids else None

    # --- firewall rules on the node --------------------------------------------

    def node_service_container(
        self, node_name: str, component: str, *, pod: str | None = None
    ) -> NodeServiceContainer:
        """The worker node service's pod and container; `pod` names it, else the node's one pod."""

        pod = pod or self._node_service_pod(node_name, component)
        document = json.loads(
            _require_ok(self.kubectl("get", "pod", pod, "-o", "json", timeout=15), f"read {pod}") or "{}"
        )
        statuses = [
            status for status in (document.get("status") or {}).get("containerStatuses") or ()
            if status.get("name") == component
        ]
        specs = [
            spec for spec in (document.get("spec") or {}).get("containers") or () if spec.get("name") == component
        ]
        if len(statuses) != 1 or len(specs) != 1 or not (document.get("metadata") or {}).get("uid"):
            raise SmokeConfigurationError(f"{pod} reports no single {component} container status")
        status = statuses[0]
        last = (status.get("lastState") or {}).get("terminated") or {}
        probe = specs[0].get("livenessProbe") or {}
        return NodeServiceContainer(
            pod=pod,
            pod_uid=str(document["metadata"]["uid"]),
            container_id=str(status.get("containerID") or "").partition("://")[2],
            restart_count=int(status.get("restartCount") or 0),
            ready=bool(status.get("ready")),
            last_container_id=str(last["containerID"]).partition("://")[2] if last.get("containerID") else None,
            last_exit_code=last.get("exitCode"),
            last_reason=last.get("reason"),
            liveness_period_seconds=probe.get("periodSeconds", 10) if probe else None,
            liveness_failure_threshold=probe.get("failureThreshold", 3) if probe else None,
        )

    def stop_node_manager_when(
        self, node_name: str, mode: str, *, netns: Sequence[str] = (), marker: str = "-", timeout: float = 60
    ) -> NodeManagerWatch:
        """Arm a watch that SIGSTOPs the worker's node-manager at a moment of its firewall pass.

        Returns once the watch runs; its `wait` gives the held processes, or
        None if the moment never came, and `cancel` ends it. `mid-pass`: its nft
        child enters a second of the `netns` slots (the child is stopped
        too). `trial`: its nft child runs in a namespace no slot or the host
        has. `settled`: every `netns` slot's table holds `marker`.
        """

        if mode not in ("mid-pass", "trial", "settled") or not all(re.fullmatch(r"sns-[A-Za-z0-9-]+", n) for n in netns):
            raise ValueError(f"refusing node-manager stop {mode} {list(netns)}")
        if not re.fullmatch(r"[A-Za-z0-9:_-]+", marker):
            raise ValueError(f"refusing marker {marker!r}")
        self._require_isolated_kind("on-node process faults")
        tag = f"space-smoke-watch-{uuid.uuid4().hex}"
        process = subprocess.Popen(
            ["docker", "exec", self._kind_node_container(node_name), "python3", "-c", _STOP_NODE_MANAGER_SCRIPT,
             mode, str(timeout), marker, tag, *netns],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        assert process.stdout is not None
        if process.stdout.readline().strip() != "armed":
            process.kill()
            raise SmokeConfigurationError(f"the node-manager watch on {node_name} didn't start: {process.communicate()[1]!r:.300}")

        return NodeManagerWatch(self, node_name, process, tag, timeout + 30)

    def stop_processes(self, node_name: str, pids: Sequence[int], main: int) -> HeldProcesses:
        """SIGSTOP `pids` on a Kind node in one exec."""

        self._require_isolated_kind("on-node process faults")
        if not pids or main not in pids:
            raise ValueError(f"refusing to stop {list(pids)} without {main}")
        result = self._docker_exec(node_name, "python3", "-c", _SIGNAL_PROCESSES_SCRIPT, "STOP", *map(str, pids))
        report = json.loads(_require_ok(result, f"stop {list(pids)} on {node_name}").strip().splitlines()[-1])
        return HeldProcesses(node_name=node_name, main=main, pids=tuple(pids), stopped_at=float(report["at"]), detail=report)

    def kill_held(self, held: HeldProcesses, container_id: str) -> float:
        """SIGKILL every held pid, only while each is still stopped and `main` is in `container_id`; the node clock after they're reaped."""

        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            raise SmokeConfigurationError(f"refusing to kill without a container id, got {container_id!r}")
        self._require_isolated_kind("on-node process faults")
        result = self._docker_exec(
            held.node_name, "python3", "-c", _KILL_HELD_SCRIPT, container_id, str(held.main), *map(str, held.pids)
        )
        report = json.loads((result.stdout or "{}").strip().splitlines()[-1] if result.stdout.strip() else "{}")
        if result.returncode == 3:
            raise InconclusiveSmoke(f"the held processes on {held.node_name} moved on before the kill: {report}")
        _require_ok(result, f"kill {list(held.pids)} on {held.node_name}")
        return float(report["at"])

    def continue_held(self, held: HeldProcesses) -> None:
        self._require_isolated_kind("on-node process faults")
        _require_ok(
            self._docker_exec(held.node_name, "python3", "-c", _SIGNAL_PROCESSES_SCRIPT, "CONT", *map(str, held.pids)),
            f"continue {list(held.pids)} on {held.node_name}",
        )

    def controller_containers(self) -> list[tuple[ControllerPod, str, int]]:
        """Each controller pod, its container id and main pid on its Kind node."""

        found = []
        for pod in self.controller_pods():
            document = json.loads(
                _require_ok(self.kubectl("get", "pod", pod.name, "-o", "json", timeout=15), f"read {pod.name}") or "{}"
            )
            container_id = next(
                (str(entry.get("containerID") or "").partition("://")[2]
                 for entry in (document.get("status") or {}).get("containerStatuses") or ()
                 if entry.get("name") == CONTROLLER_CONTAINER),
                "",
            )
            inspected = json.loads(
                _require_ok(self._docker_exec(pod.node, "crictl", "inspect", container_id), f"inspect {pod.name}")
            )
            found.append((pod, container_id, int(inspected["info"]["pid"])))
        return found

    def firewall_rules_node_round(self, node_id: str) -> dict[str, object] | None:
        """The node's firewall verification round row: pending and accepted rounds, None without one."""

        output = self._psql(
            FIREWALL_RULES_NODE_ROUND_SQL.format(node_id=_sql_uuid(node_id)),
            action=f"read node {node_id}'s firewall round",
            timeout=30,
        )
        return json.loads(output) if output and output != "null" else None

    def hold_firewall_rules_assignments(self, node_ids: Sequence[str], *, seconds: int) -> Callable[[], None]:
        """Hold the nodes' firewall assignment rows FOR SHARE in a session bounded by `seconds`; the release.

        Issuance's upsert waits behind it. Postgres ends the session if a
        row takes longer than FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS to lock,
        and its transaction at that wait plus `seconds`, however many row
        locks it waited on; it ends itself at the bound, and with its connection.
        """

        self._require_isolated_kind("a firewall assignment row hold")
        # The transaction's deadline covers its lock waits too; 10 s of the 300 are left for connecting.
        if not node_ids or not 0 < seconds <= 300 - 10 - FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS:
            raise ValueError(f"refusing a firewall assignment hold of {list(node_ids)} for {seconds} s")
        ids = _sql_uuid_list(node_ids)
        rows = self._psql(
            f"SELECT count(*) FROM firewall_rules_node_assignments WHERE node_id IN ({ids})",
            action="count the firewall assignment rows to hold", timeout=30,
        )
        if rows != str(len(node_ids)):
            raise SmokeConfigurationError(f"{rows} firewall assignment rows to hold for {len(node_ids)} nodes")
        command = [
            "kubectl", "--context", self.config.context, "-n", KIND_NAMESPACE, "exec", "-i", "space-postgres-0", "--",
            "env", "PGHOST=127.0.0.1", "PGSSLMODE=require", f"PGAPPNAME={FIREWALL_RULES_HOLD_APPLICATION}",
            "psql", "-U", "spaceuser", "-d", "spacedb", "-v", "ON_ERROR_STOP=1", "-tA",
        ]
        process = subprocess.Popen(
            command, env=self._subprocess_env(), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, text=True,
        )
        assert process.stdin is not None
        process.stdin.write(
            f"BEGIN;\nSET LOCAL transaction_timeout = '{FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS + seconds}s';\n"
            f"SET LOCAL lock_timeout = '{FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS}s';\n"
            f"SELECT count(*) FROM (SELECT 1 FROM firewall_rules_node_assignments WHERE node_id IN ({ids}) FOR SHARE) held;\n"
            f"SELECT pg_sleep({seconds});\nROLLBACK;\n"
        )
        process.stdin.close()

        def release() -> None:
            self._psql(FIREWALL_RULES_HOLD_END_SQL, action="end the firewall assignment hold", timeout=30)
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=30)
            # A terminated backend leaves pg_stat_activity shortly after.
            for _ in range(20):
                if self._psql(FIREWALL_RULES_HOLD_HELD_SQL, action="read the firewall assignment hold", timeout=30) == "f":
                    return
                time.sleep(0.5)
            raise SmokeConfigurationError("the firewall assignment hold outlived its end")

        deadline = time.monotonic() + FIREWALL_RULES_HOLD_LOCK_WAIT_SECONDS
        try:
            while self._psql(FIREWALL_RULES_HOLD_HELD_SQL, action="read the firewall assignment hold", timeout=30) != "t":
                if process.poll() is not None or time.monotonic() > deadline:
                    raise SmokeConfigurationError("the firewall assignment hold never took its rows")
                time.sleep(0.5)
        except BaseException:
            release()
            raise
        return release

    def firewall_rules_hold_blocked(self) -> list[dict[str, object]]:
        """Backends waiting behind the firewall assignment hold: pid, state and query."""

        output = self._psql(FIREWALL_RULES_HOLD_BLOCKED_SQL, action="read who waits on the firewall hold", timeout=30)
        return json.loads(output or "[]")

    def backends_alive(self, pids: Sequence[int]) -> list[int]:
        if not pids:
            return []
        output = self._psql(
            f"SELECT pid FROM pg_stat_activity WHERE pid IN ({', '.join(str(int(pid)) for pid in pids)})",
            action="read backends", timeout=30,
        )
        return [int(line) for line in output.split()]

    def worker_network_slots(self, node_name: str) -> list[dict[str, object]]:
        """The worker's node-manager `network_slots` rows but `missing` ones: slot id, state, health and sandbox."""

        self._require_isolated_kind("on-node operations")
        result = self._docker_exec(node_name, "python3", "-c", _READ_NETWORK_SLOTS_SCRIPT, timeout=30)
        rows = json.loads(_require_ok(result, f"read {node_name}'s network slots") or "[]")
        return [dict(zip(("slot_id", "state", "health", "sandbox_id"), row)) for row in rows]

    def drop_firewall_rules_table(self, node_name: str, netns: str) -> None:
        """Delete table ip space_firewall_rules in one slot namespace on the worker."""

        if not re.fullmatch(r"sns-[A-Za-z0-9-]+", netns):
            raise ValueError(f"refusing namespace {netns!r}")
        self._require_isolated_kind("on-node netfilter faults")
        _require_ok(
            self._docker_exec(
                node_name, "nsenter", f"--net=/var/run/netns/{netns}", "nft", "delete", "table", "ip", "space_firewall_rules"
            ),
            f"drop the firewall rules table in {netns} on {node_name}",
        )

    def firecracker_pid(self, node_name: str, sandbox_id: str) -> int | None:
        uuid_text = str(uuid.UUID(sandbox_id.removeprefix("sbx_")))
        result = self._docker_exec(node_name, "pgrep", "-f", f"^/firecracker --id {uuid_text}( |$)")
        pids = result.stdout.split()
        return int(pids[0]) if len(pids) == 1 else None

    def firewall_rules_recorded_generation(self, node_name: str) -> int | None:
        """The generation node-manager's saved firewall assignment record holds, None without one."""

        result = self._docker_exec(node_name, "cat", FIREWALL_RULES_ASSIGNMENT_RECORD)
        if result.returncode != 0 and "No such file" in result.detail():
            return None
        return int(json.loads(_require_ok(result, f"read {node_name}'s firewall record"))["generation"])

    def start_firewall_rules_destinations(self, node_name: str, address: str, ports: Sequence[int]) -> None:
        """HTTP listeners on `address` in the worker's host network namespace, which its guests reach.

        The address goes on a dummy interface of its own; listeners are
        replaced if a run left them.
        """

        ip = ipaddress.IPv4Address(address)
        if ip not in FIREWALL_RULES_DESTINATION_NETWORK or not ports:
            raise ValueError(f"refusing firewall rules destination {address}:{list(ports)}")
        for port in ports:
            if isinstance(port, bool) or not isinstance(port, int) or not 1024 < port < 65536:
                raise ValueError(f"refusing firewall rules destination port {port!r}")
        # Answers any request with 200 once its headers end.
        server = (
            f'$0="{FIREWALL_RULES_LISTENER_NAME}"; '
            "my $s=IO::Socket::INET->new(LocalAddr=>$ARGV[0],LocalPort=>$ARGV[1],Listen=>64,ReuseAddr=>1) "
            'or die "listen: $!"; '
            "while (my $c=$s->accept) { while (defined(my $l=<$c>)) { last if $l =~ /^\\r?\\n$/ } "
            'print $c "HTTP/1.1 200 OK\\r\\nContent-Length: 3\\r\\nConnection: close\\r\\n\\r\\nok\\n"; close $c }'
        )
        lines = [
            "set -eu",
            f"pkill -f '^{FIREWALL_RULES_LISTENER_NAME}' || true",
            # A run's leftovers must let go of the ports before the binds.
            f"for _ in $(seq 50); do pgrep -f '^{FIREWALL_RULES_LISTENER_NAME}' >/dev/null || break; sleep 0.1; done",
            f"nsenter -t 1 -n -- ip link add {FIREWALL_RULES_DESTINATION_LINK} type dummy 2>/dev/null || true",
            f"nsenter -t 1 -n -- ip link set {FIREWALL_RULES_DESTINATION_LINK} up",
            f"nsenter -t 1 -n -- ip addr replace {ip}/32 dev {FIREWALL_RULES_DESTINATION_LINK}",
        ]
        for port in ports:
            lines.append(
                f"nsenter -t 1 -n -- setsid perl -MIO::Socket::INET -e {shlex.quote(server)} {ip} {port} "
                "</dev/null >/dev/null 2>&1 &"
            )
        # perl names itself before it binds: wait on the listening sockets.
        lines += [
            "for _ in $(seq 100); do",
            f"  n=$(nsenter -t 1 -n -- ss -Hltn src {ip} | wc -l)",
            f'  [ "$n" -ge {len(ports)} ] && break',
            "  sleep 0.1",
            "done",
            'echo "$n"',
        ]
        output = _require_ok(
            self._node_shell_exec(node_name, "\n".join(lines) + "\n", timeout=60),
            f"start the firewall rules destinations on {node_name}",
        )
        if output.strip().splitlines()[-1:] != [str(len(ports))]:
            raise SmokeConfigurationError(f"{node_name} has {output.strip()!r} listening sockets, not {len(ports)}")

    def stop_firewall_rules_destinations(self, node_name: str) -> None:
        script = (
            f"pkill -f '^{FIREWALL_RULES_LISTENER_NAME}' || true\n"
            f"nsenter -t 1 -n -- ip link del {FIREWALL_RULES_DESTINATION_LINK} 2>/dev/null || true\n"
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=60),
            f"stop the firewall rules destinations on {node_name}",
        )

    def firewall_rules_readbacks(self, node_name: str, sandbox_id: str | None) -> list[FirewallRulesReadback]:
        """`nft -j list table ip space_firewall_rules` in slot network namespaces, found on the node.

        With `sandbox_id`, the namespace the node names for its Firecracker
        process; without, each slot namespace (one with a guest tap) no VM
        runs in.
        """

        if sandbox_id is not None:
            uuid_text = str(uuid.UUID(sandbox_id.removeprefix("sbx_")))
            select = [
                f"pid=$(pgrep -f '^/firecracker --id {uuid_text}( |$)' | head -n1)",
                'names=""; [ -n "$pid" ] && names=$(ip netns identify "$pid")',
            ]
        else:
            select = [
                'busy=" "',
                "for pid in $(pgrep -f '^/firecracker --id '); do busy=\"$busy$(ip netns identify \"$pid\") \"; done",
                'names=""',
                "for name in $(ip netns list | awk '{print $1}'); do",
                '  case "$busy" in *" $name "*) continue;; esac',
                '  nsenter --net="/var/run/netns/$name" ip link show tap0 >/dev/null 2>&1 && names="$names $name"',
                "done",
            ]
        script = "\n".join(
            [
                "set -u",
                *select,
                "err=$(mktemp)",
                "for name in $names; do",
                '  out=$(nsenter --net="/var/run/netns/$name" nft -j list table ip space_firewall_rules 2>"$err")',
                '  echo "READBACK $name $? $(printf %s "$out" | base64 -w0) $(head -c 400 "$err" | base64 -w0)"',
                "done",
                'rm -f "$err"',
            ]
        )
        output = _require_ok(
            self._node_shell_exec(node_name, script + "\n", timeout=60), f"read back firewall rules on {node_name}"
        )
        readbacks: list[FirewallRulesReadback] = []
        for line in output.splitlines():
            parts = line.split(" ")
            if len(parts) < 3 or parts[0] != "READBACK":
                continue
            decoded = [base64.b64decode(part).decode(errors="replace") for part in parts[3:5]]
            readbacks.append(
                FirewallRulesReadback(
                    node_name=node_name,
                    netns=parts[1],
                    exit_code=int(parts[2]),
                    stdout=decoded[0] if decoded else "",
                    stderr=decoded[1] if len(decoded) > 1 else "",
                )
            )
        return readbacks

    def firewall_rules_assignment_recorded(self, node_name: str) -> bool:
        """Whether the worker's node-manager has a saved firewall assignment record."""

        output = _require_ok(
            self._node_shell_exec(
                node_name, f"if test -e {FIREWALL_RULES_ASSIGNMENT_RECORD}; then echo yes; else echo no; fi\n", timeout=60
            ),
            f"look for the firewall assignment record on {node_name}",
        )
        return output.strip() == "yes"

    # --- node-ctl admission fence -------------------------------------------

    @property
    def namespace(self) -> str:
        return KIND_NAMESPACE

    def node_ctl_identity_for_sandbox(self, sandbox_id: str) -> NodeCtlIdentity:
        placement = self.sandbox_pod_placement(sandbox_id)
        if placement is None:
            raise SmokeConfigurationError(f"sandbox {sandbox_id} has no execution pod; cannot pick its worker")
        pod = self._node_service_pod(placement.node_name, NODE_CTL)
        result = self.kubectl("get", "pod", _kube_pod_name(pod), "-o", "json", timeout=15)
        document = json.loads(_require_ok(result, f"read node-ctl pod {pod}") or "{}")
        metadata, spec = document.get("metadata") or {}, document.get("spec") or {}
        uid, sa = str(metadata.get("uid", "")), str(spec.get("serviceAccountName", ""))
        if not uid or not sa:
            raise SmokeConfigurationError(f"node-ctl pod {pod} has no uid or serviceAccountName")
        return NodeCtlIdentity(pod, uid, _kube_node_name(placement.node_name), sa)

    def kube_node_names(self) -> list[str]:
        result = self.kubectl("get", "nodes", "-o", "jsonpath={.items[*].metadata.name}", timeout=15)
        return sorted(_require_ok(result, "list nodes").split())

    def fence_policy_for(self, service_account: str) -> FencePolicy | None:
        user = f"system:serviceaccount:{KIND_NAMESPACE}:{service_account}"
        policies = json.loads(
            _require_ok(self.kubectl("get", "validatingadmissionpolicies", "-o", "json", timeout=15), "list admission policies") or "{}"
        )
        match = None
        for item in policies.get("items") or []:
            conditions = (item.get("spec") or {}).get("matchConditions") or []
            if any(user in str(c.get("expression", "")) for c in conditions):
                match = item
                break
        if match is None:
            return None
        name = str((match.get("metadata") or {}).get("name", ""))
        warnings = len((((match.get("status") or {}).get("typeChecking") or {}).get("expressionWarnings")) or [])
        bindings = json.loads(
            _require_ok(self.kubectl("get", "validatingadmissionpolicybindings", "-o", "json", timeout=15), "list policy bindings") or "{}"
        )
        actions: list[str] = []
        for item in bindings.get("items") or []:
            spec = item.get("spec") or {}
            if spec.get("policyName") == name:
                actions = [str(a) for a in spec.get("validationActions") or []]
        return FencePolicy(name, actions, warnings)

    def _node_ctl_exec(self, pod_name: str, script: str) -> CommandResult:
        # Inside node-ctl's own container: the token under test is the one
        # kubelet projects there, and only there.
        self._require_isolated_kind("node-ctl credential reads")
        return self.kubectl(
            "exec", _kube_pod_name(pod_name), "-c", NODE_CTL, "--", "sh", "-c", script,
            timeout=30,
        )

    def pod_file_readable(self, pod_name: str, path: str) -> bool:
        return self._node_ctl_exec(pod_name, f"test -r {shlex.quote(_pod_path(path))}").returncode == 0

    def pod_file(self, pod_name: str, path: str) -> str:
        result = self._node_ctl_exec(pod_name, f"cat {shlex.quote(_pod_path(path))}")
        return _require_ok(result, f"read {path} from {pod_name}")

    def bound_token(self, identity: NodeCtlIdentity) -> str:
        result = self.kubectl(
            "create", "token", identity.service_account, "--bound-object-kind", "Pod",
            "--bound-object-name", _kube_pod_name(identity.pod_name), "--bound-object-uid", identity.pod_uid,
            "--duration=1800s", timeout=30,
        )
        return _require_ok(result, "mint a pod-bound token").strip()

    def kubeconfig_with_token(self, token: str) -> str:
        self._require_isolated_kind("ServiceAccount kubeconfig")
        raw = _require_ok(self.kubectl("config", "view", "--raw", "--minify", "-o", "json", timeout=15), "read the kubeconfig")
        document = json.loads(raw)
        users = document.get("users") or []
        if not users:
            raise SmokeConfigurationError("the minified kubeconfig has no user entry to replace")
        users[0]["user"] = {"token": token}
        handle = tempfile.NamedTemporaryFile("w", prefix="space-smoke-sa-", suffix=".kubeconfig", delete=False)
        with handle:
            json.dump(document, handle)
        os.chmod(handle.name, 0o600)
        return handle.name

    def _as_sa(self, kubeconfig: str, *args: str, input_text: str | None = None, timeout: float = 60) -> CommandResult:
        return self.executor.run(
            ["kubectl", "--kubeconfig", kubeconfig, "--context", self.config.context, f"--request-timeout={int(timeout)}s", *args],
            input_text=input_text,
            timeout=timeout + 15,
        )

    def whoami(self, kubeconfig: str) -> WhoAmI:
        result = self._as_sa(kubeconfig, "auth", "whoami", "-o", "json")
        payload = json.loads(_require_ok(result, "auth whoami as the ServiceAccount") or "{}")
        info = (payload.get("status") or {}).get("userInfo") or {}
        claims = (info.get("extra") or {}).get("authentication.kubernetes.io/node-name") or []
        return WhoAmI(str(info.get("username", "")), str(claims[0]) if claims else None)

    def can_i_patch_nodes(self, kubeconfig: str) -> bool:
        result = self._as_sa(kubeconfig, "auth", "can-i", "patch", "nodes")
        return result.stdout.strip() == "yes"

    def node_json(self, node_name: str) -> dict[str, Any]:
        result = self.kubectl("get", "node", _kube_node_name(node_name), "-o", "json", timeout=15)
        return json.loads(_require_ok(result, f"read node {node_name}") or "{}")

    def node_label(self, node_name: str, key: str) -> str | None:
        value = ((self.node_json(node_name).get("metadata") or {}).get("labels") or {}).get(_label_key(key))
        return str(value) if value is not None else None

    def node_capacity(self, node_name: str, resource: str) -> str | None:
        result = self.kubectl("get", "node", _kube_node_name(node_name), "-o", "json", timeout=15)
        if result.returncode != 0:
            return None
        value = (((json.loads(result.stdout or "{}").get("status") or {}).get("capacity")) or {}).get(resource)
        return str(value) if value else None

    def patch_node_as(
        self, kubeconfig: str, node_name: str, patch: Mapping[str, object], *, subresource: str | None = None
    ) -> SaWriteOutcome:
        args = ["patch", "node", _kube_node_name(node_name), "--type=merge", "-p", json.dumps(dict(patch))]
        if subresource:
            args.insert(3, f"--subresource={_subresource(subresource)}")
        result = self._as_sa(kubeconfig, *args)
        return SaWriteOutcome(result.returncode, (result.stdout + result.stderr).strip())

    def apply_as(
        self, kubeconfig: str, manifest: str, *, field_manager: str, subresource: str | None = None
    ) -> SaWriteOutcome:
        args = _server_side_apply_args(field_manager, subresource)
        result = self._as_sa(kubeconfig, *args, input_text=manifest)
        return SaWriteOutcome(result.returncode, (result.stdout + result.stderr).strip())

    def apply_as_json(self, kubeconfig: str, manifest: str, *, field_manager: str) -> SaWriteOutcome:
        result = self._as_sa(kubeconfig, *_server_side_apply_args(field_manager), "-o", "json", input_text=manifest)
        if result.returncode != 0:
            return SaWriteOutcome(result.returncode, (result.stdout + result.stderr).strip())
        applied = json.loads(result.stdout or "{}")
        return SaWriteOutcome(0, result.stderr.strip(), applied if isinstance(applied, dict) else None)

    def admin_label_node(self, node_name: str, key: str, value: str | None) -> None:
        self._require_isolated_kind("admin node label")
        assignment = f"{_label_key(key)}-" if value is None else f"{_label_key(key)}={_label_value(value)}"
        result = self.kubectl("label", "node", _kube_node_name(node_name), assignment, "--overwrite", timeout=30)
        if result.returncode != 0 and not (value is None and "not found" in result.stderr):
            raise RuntimeError(f"label node {node_name} {assignment}: {result.detail()}")

    def admin_annotate_node(self, node_name: str, key: str, value: str | None) -> None:
        self._require_isolated_kind("admin node annotate")
        assignment = f"{_label_key(key)}-" if value is None else f"{_label_key(key)}={value}"
        result = self.kubectl("annotate", "node", _kube_node_name(node_name), assignment, "--overwrite", timeout=30)
        if result.returncode != 0 and not (value is None and "not found" in result.stderr):
            raise RuntimeError(f"annotate node {node_name} {assignment}: {result.detail()}")

    def admin_apply_node(self, node_name: str, manifest: str, *, field_manager: str) -> None:
        self._require_isolated_kind("admin node apply")
        _require_ok(
            self.kubectl(*_server_side_apply_args(field_manager), input_text=manifest, timeout=30),
            f"apply node {node_name} as {field_manager}",
        )

    def admin_patch_node(self, node_name: str, patch: Mapping[str, object], *, subresource: str | None = None) -> None:
        self._require_isolated_kind("admin node patch")
        args = ["patch", "node", _kube_node_name(node_name), "--type=merge", "-p", json.dumps(dict(patch))]
        if subresource:
            args.insert(3, f"--subresource={_subresource(subresource)}")
        _require_ok(self.kubectl(*args, timeout=30), f"patch node {node_name}")

    def admin_remove_capacity(self, node_name: str, resource: str) -> None:
        self._require_isolated_kind("admin capacity strip")
        path = "/status/capacity/" + resource.replace("~", "~0").replace("/", "~1")
        _require_ok(
            self.kubectl(
                "patch", "node", _kube_node_name(node_name), "--subresource=status", "--type=json",
                "-p", json.dumps([{"op": "remove", "path": path}]), timeout=30,
            ),
            f"strip {resource} from {node_name}",
        )

    def revert_node_from_snapshot(self, node_name: str, snapshot: Mapping[str, object]) -> list[str]:
        """The shell suite's `revert_one_node`, keyed on markers so a REPAIR means a probe got through."""

        from space_smoke import node_fence as nf

        self._require_isolated_kind("node probe revert")
        node = _kube_node_name(node_name)
        live = self.node_json(node)
        repairs: list[str] = []
        snap_spec, live_spec = snapshot.get("spec") or {}, live.get("spec") or {}
        want = {"taints": snap_spec.get("taints") or [], "unschedulable": bool(snap_spec.get("unschedulable", False))}  # type: ignore[union-attr]
        have = {"taints": live_spec.get("taints") or [], "unschedulable": bool(live_spec.get("unschedulable", False))}  # type: ignore[union-attr]
        if want != have:
            repairs.append("restoring .spec taints/unschedulable")
            self.admin_patch_node(node, {"spec": want})
        snap_labels = (snapshot.get("metadata") or {}).get("labels") or {}  # type: ignore[union-attr]
        for key in (nf.BOUNDARY_LABEL, nf.CRED_AUTHORITY_POOL_LABEL, nf.OWNED_LABEL, nf.BLOCKED_LABEL):
            self.admin_label_node(node, key, snap_labels.get(key))
        live_meta = live.get("metadata") or {}
        # Keyed on the probe value, not on drift, and applied under node-ctl's
        # field manager: a `kubectl label` would take the key away from that
        # manager, and node-ctl's unknown-CPU apply could then no longer
        # remove it.
        if (live_meta.get("labels") or {}).get(nf.HOST_CPU_LABEL) == nf.PROBE_HOST_CPU:  # type: ignore[union-attr]
            repairs.append("restoring the host-cpu label")
            self.admin_apply_node(
                node,
                nf.host_cpu_manifest(node, snap_labels.get(nf.HOST_CPU_LABEL)),
                field_manager=nf.HOST_CPU_FIELD_MANAGER,
            )
        for key in sorted(set(live_meta.get("labels") or {}) | set(live_meta.get("annotations") or {})):
            if nf.PROBE_KEY_MARKER in key:
                repairs.append(f"removing probe key {key}")
                self.admin_label_node(node, key, None)
                self.admin_annotate_node(node, key, None)
        finalizers = list(live_meta.get("finalizers") or [])
        if nf.PROBE_FINALIZER in finalizers:
            repairs.append("removing probe finalizer")
            keep = [f for f in finalizers if f != nf.PROBE_FINALIZER]
            _require_ok(
                self.kubectl(
                    "patch", "node", node, "--type=json", "-p",
                    json.dumps([{"op": "replace", "path": "/metadata/finalizers", "value": keep}]), timeout=30,
                ),
                f"remove the probe finalizer from {node}",
            )
        live_status = live.get("status") or {}
        if any(c.get("reason") == nf.PROBE_CONDITION_REASON for c in (live_status.get("conditions") or [])):  # type: ignore[union-attr]
            repairs.append("restoring status.conditions")
            self.admin_patch_node(node, {"status": {"conditions": (snapshot.get("status") or {}).get("conditions") or []}}, subresource="status")  # type: ignore[union-attr]
        for map_name in ("capacity", "allocatable"):
            want_value = ((snapshot.get("status") or {}).get(map_name) or {}).get(nf.FOREIGN_CAPACITY_RESOURCE)  # type: ignore[union-attr]
            live_value = (live_status.get(map_name) or {}).get(nf.FOREIGN_CAPACITY_RESOURCE)  # type: ignore[union-attr]
            if live_value == want_value:
                continue
            if want_value:
                repairs.append(f"restoring status.{map_name}[{nf.FOREIGN_CAPACITY_RESOURCE}]")
                self.admin_patch_node(node, {"status": {map_name: {nf.FOREIGN_CAPACITY_RESOURCE: want_value}}}, subresource="status")
            else:
                repairs.append(f"removing forged status.{map_name}[{nf.FOREIGN_CAPACITY_RESOURCE}]")
                path = f"/status/{map_name}/" + nf.FOREIGN_CAPACITY_RESOURCE.replace("~", "~0").replace("/", "~1")
                self.kubectl("patch", "node", node, "--subresource=status", "--type=json", "-p", json.dumps([{"op": "remove", "path": path}]), timeout=30)
        return repairs

    def node_ctl_log_tail(self, pod_name: str, lines: int) -> list[str]:
        result = self.kubectl("logs", _kube_pod_name(pod_name), "-c", NODE_CTL, f"--tail={int(lines)}", timeout=30)
        if result.returncode != 0:
            return []
        return [line for line in result.stdout.splitlines() if any(w in line.lower() for w in ("denied", "forbidden", "ssd", "network", "capacity"))]

    # --- nodeSelector extras ------------------------------------------------

    _RENDERER_ENV_KEYS: tuple[str, ...] = (
        f"api:{SELECTOR_KEY_ENV}",
        f"api:{SELECTOR_VALUE_ENV}",
        f"api:{SELECTOR_LABELS_ENV}",
        f"api:{ADMISSION_ENABLED_ENV}",
        f"controller:{SELECTOR_LABELS_ENV}",
        f"internal-api:{SELECTOR_LABELS_ENV}",
    )

    def renderer_env(self) -> dict[str, str | None]:
        api = self._deployment_env_literals(
            self._public_api_deployment(), (SELECTOR_LABELS_ENV, SELECTOR_KEY_ENV, SELECTOR_VALUE_ENV, ADMISSION_ENABLED_ENV)
        )
        controller = self._deployment_env_literals(self._controller_deployment(), (SELECTOR_LABELS_ENV,))
        internal_api = self._deployment_env_literals(self._internal_api_deployment(), (SELECTOR_LABELS_ENV,))
        return {
            **{f"api:{k}": v for k, v in api.items()},
            **{f"controller:{k}": v for k, v in controller.items()},
            **{f"internal-api:{k}": v for k, v in internal_api.items()},
        }

    def set_renderer_env(self, values: Mapping[str, str | None]) -> None:
        for key, value in values.items():
            if value is None:
                continue
            if key.endswith(ADMISSION_ENABLED_ENV) and value not in {"", "true", "false", "1", "0"}:
                raise ValueError(f"refusing admission env value {value!r}")
            if key.endswith(SELECTOR_LABELS_ENV) and not _SELECTOR_EXTRAS_VALUE.fullmatch(value):
                raise ValueError(f"refusing selector extras value {value!r}")
        self._apply_renderer_env(
            values,
            allowed=[k for k in self._RENDERER_ENV_KEYS if not k.endswith((SELECTOR_KEY_ENV, SELECTOR_VALUE_ENV))],
            controller_first=True,
            what="selector-extras",
        )

    def restore_renderer_env(self, standing: Mapping[str, str | None]) -> None:
        self._apply_renderer_env(
            standing,
            allowed=[k for k in self._RENDERER_ENV_KEYS if not k.endswith((SELECTOR_KEY_ENV, SELECTOR_VALUE_ENV))],
            controller_first=False,
            what="selector-extras",
        )

    def nodes_snapshot(self) -> list[NodeSnapshot]:
        result = self.kubectl("get", "nodes", "-o", "json", timeout=15)
        _require_ok(result, "list the cluster's nodes")
        return _parse_nodes(result.stdout)

    def nodes_carrying_label(self, key: str, value: str | None = None) -> list[str]:
        if value is not None and not re.fullmatch(r"[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?", value):
            raise ValueError(f"refusing label value {value!r}")
        selector = _label_key(key) if value is None else f"{_label_key(key)}={value}"
        result = self.kubectl("get", "nodes", "-l", selector, "-o", "name", timeout=15)
        _require_ok(result, f"list nodes carrying {key}")
        return sorted(_kube_node_name(line.split("/", 1)[-1]) for line in result.stdout.split() if line)

    def node_labels(self, node_name: str) -> dict[str, str]:
        result = self.kubectl("get", "node", _kube_node_name(node_name), "-o", "json", timeout=15)
        _require_ok(result, f"read labels of {node_name}")
        labels = (json.loads(result.stdout or "{}").get("metadata") or {}).get("labels") or {}
        return {str(k): str(v) for k, v in labels.items()}

    def sandbox_pod_render(self, sandbox_id: str) -> SandboxPodRender | None:
        result = self.kubectl(
            "get", "pods", "-l", f"space.pplx.net/sandbox-id={_sql_uuid(sandbox_id)}", "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "read the sandbox pod")
        return _newest_pod_render(result.stdout)

    def live_sandbox_pods(self) -> tuple[str, ...]:
        result = self.kubectl(
            "get", "pods", "-l", KIND_SANDBOX_POD_SELECTOR, "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "list live sandbox pods")
        items = json.loads(result.stdout or "{}").get("items", [])
        identities = [
            f"{metadata.get('name', '')}:{metadata.get('uid', '')}"
            for item in items
            if isinstance(item, dict)
            and not (metadata := (item.get("metadata") or {})).get("deletionTimestamp")
        ]
        return tuple(sorted(identities))

    def sandbox_pod_count(self) -> int:
        return len(self.live_sandbox_pods())

    def native_create_sandbox(self, *, template: str, metadata: Mapping[str, str]) -> str:
        self._require_isolated_kind("native create")
        body = json.dumps(
            {"template": template, "runtime": "fc", "env": {}, "metadata": dict(metadata), "resources": None}
        ).encode()
        request = Request(
            self.config.api_url.rstrip("/") + "/v1/sandboxes",
            method="POST",
            headers={
                "Authorization": "Bearer " + self._admin_token(),
                "Content-Type": "application/json",
                "Idempotency-Key": f"space-smoke-create-{secrets.token_hex(8)}",
            },
            data=body,
        )
        try:
            with _URL_OPEN(request, timeout=30) as response:
                payload = json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"native create returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError("native create failed") from None
        operation_id = payload.get("operation_id") if isinstance(payload, dict) else None
        raw_id = payload.get("sandbox_id") if isinstance(payload, dict) else None
        if not isinstance(operation_id, str) or not operation_id or not isinstance(raw_id, str) or not raw_id:
            raise RuntimeError("native create returned no operation_id or sandbox_id")
        deadline = time.monotonic() + 180
        while True:
            state = self.operation_state(operation_id)
            if state == "succeeded":
                break
            if state in ("failed", "canceled", "expired") or time.monotonic() >= deadline:
                raise RuntimeError(f"native create operation {operation_id} ended {state or 'pending'}")
            time.sleep(1)
        # The native route answers `sbx_<uuid>`; the pod label and the ECW route
        # speak the bare uuid (`ids::sandbox_label_or_id` strips the prefix).
        return _sql_uuid(raw_id.removeprefix("sbx_"))

    def node_groups(self) -> list[AdminNodeGroupView]:
        listing = self._admin("GET", "node-groups", expect=(200,))
        items = listing.get("data") if isinstance(listing, dict) else listing
        if not isinstance(items, list):
            raise RuntimeError("admin node-groups listing was not an array")
        groups = []
        for item in items:
            if not isinstance(item, dict):
                continue
            org = item.get("org_id")
            count = item.get("nodes_count")
            groups.append(
                AdminNodeGroupView(
                    id=str(item.get("id", "")),
                    name=str(item.get("name", "")),
                    org_id=str(org) if isinstance(org, str) and org else None,
                    is_default=bool(item.get("is_default")),
                    nodes_count=count if isinstance(count, int) else 0,
                )
            )
        return groups

    def try_create_node_group(self, *, name: str, org_id: str | None) -> tuple[int, str]:
        self._require_isolated_kind("admin node-group creation")
        if not re.fullmatch(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", name):
            raise ValueError(f"refusing node group name {name!r}")
        body: dict[str, object] = {"name": name, "template_policy": "default"}
        if org_id is not None:
            body["org_id"] = _sql_uuid(org_id)
        url = self.config.api_url.rstrip("/") + "/admin/api/v1/node-groups"
        if urlsplit(url).scheme not in {"http", "https"}:
            raise ValueError(f"refusing non-HTTP admin URL {url!r}")
        request = Request(
            url,
            method="POST",
            headers={"Authorization": "Bearer " + self._admin_token(), "Content-Type": "application/json"},
            data=json.dumps(body).encode(),
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                return int(response.status), response.read().decode(errors="replace")[:2_000]
        except HTTPError as error:
            return error.code, error.read(2_000).decode(errors="replace")
        except (URLError, OSError):
            raise RuntimeError("admin POST node-groups failed") from None

    def try_delete_node_group(self, node_group_id: str) -> tuple[int, str]:
        self._require_isolated_kind("admin node-group deletion")
        gid = _sql_uuid(node_group_id)
        url = self.config.api_url.rstrip("/") + f"/admin/api/v1/node-groups/{gid}"
        if urlsplit(url).scheme not in {"http", "https"}:
            raise ValueError(f"refusing non-HTTP admin URL {url!r}")
        request = Request(
            url,
            method="DELETE",
            headers={"Authorization": "Bearer " + self._admin_token()},
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                return int(response.status), response.read().decode(errors="replace")[:2_000]
        except HTTPError as error:
            return error.code, error.read(2_000).decode(errors="replace")
        except (URLError, OSError):
            raise RuntimeError("admin DELETE node-groups failed") from None

    def _worker_node_label_values(self, label_key: str) -> dict[str, str | None]:
        result = self.kubectl(
            "get", "nodes", "-l", KIND_WORKER_NODE_SELECTOR, "-o", "json", timeout=15,
        )
        _require_ok(result, "list worker node labels")
        labels: dict[str, str | None] = {}
        for item in json.loads(result.stdout or "{}").get("items", []):
            metadata = item.get("metadata", {})
            name = _kube_node_name(str(metadata.get("name", "")))
            value = (metadata.get("labels") or {}).get(label_key)
            labels[name] = value if isinstance(value, str) else None
        return labels

    def worker_boundary_labels(self) -> dict[str, str | None]:
        return self._worker_node_label_values(NODE_GROUP_BOUNDARY_LABEL)

    def worker_service_readiness_labels(self) -> dict[str, str | None]:
        return self._worker_node_label_values(NODE_SERVICES_READY_LABEL)

    def set_worker_boundary_label(self, node_name: str, group_name: str | None) -> None:
        self._require_isolated_kind("worker boundary label mutation")
        node = _kube_node_name(node_name)
        if group_name is not None and not re.fullmatch(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", group_name):
            raise ValueError(f"refusing node group name {group_name!r}")
        assignment = (
            f"{NODE_GROUP_BOUNDARY_LABEL}-"
            if group_name is None
            else f"{NODE_GROUP_BOUNDARY_LABEL}={group_name}"
        )
        _require_ok(
            self.kubectl("label", "node", node, assignment, "--overwrite", timeout=30),
            f"set the boundary label on {node}",
        )

    def restore_worker_boundary_labels(self, snapshot: Mapping[str, str | None]) -> None:
        self._require_isolated_kind("worker label restore")
        errors: list[str] = []
        for node_name, value in snapshot.items():
            node = _kube_node_name(node_name)
            if value is not None and value != "" and not re.fullmatch(
                r"[A-Za-z0-9]([-._A-Za-z0-9]{0,61}[A-Za-z0-9])?", value
            ):
                errors.append(f"{node}: refusing label value {value!r}")
                continue
            assignment = (
                f"{NODE_GROUP_BOUNDARY_LABEL}-"
                if value is None
                else f"{NODE_GROUP_BOUNDARY_LABEL}={value}"
            )
            result = self.kubectl("label", "node", node, assignment, "--overwrite", timeout=30)
            if result.returncode != 0:
                errors.append(f"{node}: {result.detail() or '<no output>'}")
        if errors:
            raise SmokeConfigurationError("could not restore worker boundary labels: " + "; ".join(errors))

    def worker_dedicated_taints(self) -> dict[str, str | None]:
        result = self.kubectl(
            "get", "nodes", "-l", KIND_WORKER_NODE_SELECTOR, "-o", "json", timeout=15,
        )
        _require_ok(result, "list worker dedicated-org taints")
        taints: dict[str, str | None] = {}
        for item in json.loads(result.stdout or "{}").get("items", []):
            metadata = item.get("metadata") or {}
            name = _kube_node_name(str(metadata.get("name", "")))
            value: str | None = None
            for taint in ((item.get("spec") or {}).get("taints") or []):
                if isinstance(taint, dict) and taint.get("key") == DEDICATED_NODE_TAINT_KEY:
                    raw_value = taint.get("value")
                    value = raw_value if isinstance(raw_value, str) else ""
                    break
            taints[name] = value
        return taints

    def set_worker_dedicated_taint(self, node_name: str, org_id: str | None) -> None:
        self._require_isolated_kind("worker dedicated-org taint mutation")
        node = _kube_node_name(node_name)
        if org_id is None:
            result = self.kubectl(
                "taint", "node", node, f"{DEDICATED_NODE_TAINT_KEY}-", timeout=30,
            )
            if result.returncode != 0 and "not found" in (result.stderr + result.stdout).lower():
                return
            _require_ok(result, f"clear the dedicated-org taint on {node}")
            return
        oid = _sql_uuid(org_id)
        _require_ok(
            self.kubectl(
                "taint",
                "node",
                node,
                f"{DEDICATED_NODE_TAINT_KEY}={oid}:NoSchedule",
                "--overwrite",
                timeout=30,
            ),
            f"set the dedicated-org taint on {node}",
        )

    def _sandbox_pod_json(self, sandbox_id: str) -> dict[str, Any] | None:
        result = self.kubectl(
            "get", "pods", "-l", f"space.pplx.net/sandbox-id={_sql_uuid(sandbox_id)}", "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "read the sandbox pod")
        return _newest_live_pod_item(result.stdout)

    def sandbox_pod_boundary(self, sandbox_id: str) -> SandboxPodBoundaryRender | None:
        pod = self._sandbox_pod_json(sandbox_id)
        return None if pod is None else _parse_pod_boundary_render(pod)

    def admin_org_id(self) -> str:
        """The managing org of the kind admin, read from the admin's own listing route."""

        listing = self._admin("GET", "node-groups", expect=(200,))
        # The node-groups listing carries no org; the users row does, and the
        # session response does not. Read it through psql like the retention
        # reads do, scoped to the seeded admin.
        value = self._psql(
            "SELECT org_id FROM users WHERE email = 'root@local' LIMIT 1;", action="read the admin org"
        ).strip()
        del listing
        if not value:
            raise SmokeConfigurationError("the kind admin has no org_id")
        return value

    # --- pending-backup census ------------------------------------------------

    def object_store_replicas(self) -> int:
        previous = _require_ok(
            self.kubectl(
                "get", "deploy", KIND_OBJECT_STORE_DEPLOYMENT, "-o", "jsonpath={.spec.replicas}", timeout=15
            ),
            "read object-store replicas",
        ).strip()
        return int(previous) if previous.isdigit() else 1

    def scale_object_store(self, replicas: int) -> int:
        self._require_isolated_kind("object-store scaling")
        if replicas < 0 or replicas > 1:
            raise ValueError(f"refusing to scale the object store to {replicas} replicas")
        previous = self.object_store_replicas()
        _require_ok(
            self.kubectl(
                "scale", f"deploy/{KIND_OBJECT_STORE_DEPLOYMENT}", f"--replicas={replicas}", timeout=30
            ),
            f"scale the object store to {replicas}",
        )
        return previous

    def wait_object_store_gone(self, *, timeout: float) -> None:
        result = self.kubectl(
            "wait", "--for=delete", "pod", "-l", KIND_OBJECT_STORE_POD_SELECTOR,
            f"--timeout={int(timeout)}s", timeout=timeout + 15,
        )
        # A selector that matches no pod means the gateway pod is already gone.
        # Current kubectl exits 0 for it; older releases fail with this message.
        if result.returncode != 0 and "no matching resources found" in result.detail():
            return
        _require_ok(result, "await the object-store pod deletion")

    def wait_object_store_rollout(self, *, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        _require_ok(
            self.kubectl(
                "rollout", "status", f"deploy/{KIND_OBJECT_STORE_DEPLOYMENT}",
                f"--timeout={int(timeout)}s", timeout=timeout + 30,
            ),
            "await the object-store rollout",
        )
        # The Deployment can report Ready before kube-proxy has the new
        # endpoint. Don't release the bench until the host S3 route works.
        endpoint = self.environment.get("S3_ENDPOINT", "http://127.0.0.1:8333")
        self._wait_http_ready(f"{endpoint.rstrip('/')}/healthz", deadline)

    # --- node-local traffic faults (drain v2) -----------------------------------
    #
    # A REJECT or DROP rule in one Kind node's own netfilter, tagged so the
    # unblock removes exactly what the block added: the node's pods and host
    # processes lose the path, every other node keeps it.

    def block_node_traffic(self, node_name: str, path: str) -> None:
        self._require_isolated_kind("node traffic faults")
        for rule in self._node_traffic_rules(node_name, path):
            if self._docker_exec(node_name, "iptables", "-C", *rule).returncode != 0:
                _require_ok(
                    self._docker_exec(node_name, "iptables", "-I", *rule),
                    f"block {path} on {node_name}",
                )

    def unblock_node_traffic(self, node_name: str, path: str) -> None:
        self._require_isolated_kind("node traffic faults")
        if path in (NODE_TRAFFIC_NODE_CTL_INTERNAL_API, NODE_TRAFFIC_OBJECT_STORE, NODE_TRAFFIC_DELAY_RESTORE):
            # By tag: node-ctl's cgroup or the pods' addresses may have changed.
            for line in self.smoke_traffic_rules(node_name):
                parts = shlex.split(line)
                if parts[:1] == ["-A"] and f"space-smoke-{path}" in parts:
                    _require_ok(
                        self._docker_exec(node_name, "iptables", "-D", *parts[1:]), f"unblock {path} on {node_name}"
                    )
            return
        for rule in self._node_traffic_rules(node_name, path):
            while self._docker_exec(node_name, "iptables", "-C", *rule).returncode == 0:
                _require_ok(
                    self._docker_exec(node_name, "iptables", "-D", *rule),
                    f"unblock {path} on {node_name}",
                )

    def stopped_node_services(self, node_name: str) -> list[str]:
        """node-manager or node-ctl processes on the Kind node left stopped (State T)."""

        result = self._docker_exec(
            node_name, "sh", "-c",
            "for d in /proc/[0-9]*; do c=$(cat $d/comm 2>/dev/null); case $c in space-nodemgr-s|space-nodectl-s) "
            "grep -q '^State:.T' $d/status 2>/dev/null && echo \"${d#/proc/} $c\";; esac; done; true",
        )
        output = _require_ok(result, f"look for stopped node services on {node_name}")
        return output.splitlines()

    def smoke_traffic_rules(self, node_name: str) -> list[str]:
        """Every smoke-tagged netfilter rule left on the Kind node."""

        listing = _require_ok(self._docker_exec(node_name, "iptables", "-S"), f"list rules on {node_name}")
        return [line for line in listing.splitlines() if "space-smoke-" in line]

    def _node_traffic_rules(self, node_name: str, path: str) -> list[tuple[str, ...]]:
        tag = ("-m", "comment", "--comment", f"space-smoke-{path}")
        if path in (NODE_TRAFFIC_OBJECT_STORE, NODE_TRAFFIC_DELAY_RESTORE):
            # The object store's pod, as the node's pods (FORWARD) and host
            # processes (OUTPUT) reach it once its Service is translated.
            listing = self.kubectl(
                "get", "pods", "-l", KIND_OBJECT_STORE_POD_SELECTOR, "-o", "json", timeout=15
            )
            ips = [
                str((item.get("status") or {}).get("podIP"))
                for item in json.loads(_require_ok(listing, "list object-store pods") or "{}").get(
                    "items", []
                )
                if (item.get("status") or {}).get("podIP")
            ]
            if not ips:
                raise RuntimeError("the object store has no pod IP to block")
            # Hold the original request rather than spending its retries on
            # immediate connection refusals when testing a caller deadline.
            action = ("DROP",) if path == NODE_TRAFFIC_DELAY_RESTORE else ("REJECT", "--reject-with", "tcp-reset")
            return [
                (chain, "-d", ip, "-p", "tcp", *tag, "-j", *action)
                for ip in ips
                for chain in ("FORWARD", "OUTPUT")
            ]
        if path == NODE_TRAFFIC_NODE_API:
            # node-api's host port, unanswered rather than refused: a node
            # that is up but unreachable.
            return [("INPUT", "-p", "tcp", "--dport", str(KIND_NODE_API_PORT), *tag, "-j", "DROP")]
        if path == NODE_TRAFFIC_NODE_CTL_INTERNAL_API:
            listing = self.kubectl("get", "pods", "-l", KIND_INTERNAL_API_SELECTOR, "-o", "json", timeout=15)
            ips = [
                str((item.get("status") or {}).get("podIP"))
                for item in json.loads(_require_ok(listing, "list internal-api pods") or "{}").get("items", [])
                if (item.get("status") or {}).get("podIP")
            ]
            container_id = self.node_service_container(node_name, NODE_CTL).container_id
            pid = _require_ok(
                self._docker_exec(node_name, "pgrep", "-x", "space-nodectl-s"), f"find node-ctl on {node_name}"
            ).split()
            cgroup = _require_ok(
                self._docker_exec(node_name, "cat", f"/proc/{pid[0]}/cgroup"), f"read node-ctl's cgroup on {node_name}"
            ).strip().partition("::")[2] if len(pid) == 1 else ""
            if not ips or not container_id or container_id not in cgroup:
                raise SmokeConfigurationError(f"no node-ctl cgroup {cgroup!r} or internal-api pod {ips} to block")
            # Refused at once, so a call in flight fails rather than waits.
            return [
                ("OUTPUT", "-d", ip, "-p", "tcp", "-m", "cgroup", "--path", cgroup, *tag,
                 "-j", "REJECT", "--reject-with", "tcp-reset")
                for ip in ips
            ]
        raise ValueError(f"refusing unknown node traffic path {path!r}")

    def scale_controller(self, replicas: int, *, timeout: float) -> int:
        """Scale the cluster-controller Deployment and await it; the replicas it had."""

        self._require_isolated_kind("cluster-controller scaling")
        if not 0 <= replicas <= 2:
            raise ValueError(f"refusing to scale the cluster-controller to {replicas} replicas")
        ownership = self._retention_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                "refusing a cluster-controller scale without the caller's live mutation Lease"
            )
        self._assert_lease_owned(ownership, "a cluster-controller scale")
        previous = self.controller_replicas()
        name = self._controller_deployment()
        _require_ok(
            self.kubectl("scale", f"deploy/{name}", f"--replicas={replicas}", timeout=30),
            f"scale the cluster-controller to {replicas}",
        )
        if replicas == 0:
            deadline = time.monotonic() + timeout
            while self.controller_pods():
                if time.monotonic() > deadline:
                    raise RuntimeError(f"the cluster-controller pods outlived {timeout:.0f}s")
                time.sleep(2)
        else:
            self._await_deployment_rollout(name, timeout=timeout)
        return previous

    def restart_controller(self, *, timeout: float) -> list[str]:
        """Kill every cluster-controller pod at once and await its replacements; the killed pods' names."""

        self._require_isolated_kind("cluster-controller restarts")
        killed = [pod.name for pod in self.controller_pods() if not pod.deleting]
        _require_ok(
            self.kubectl(
                "delete", "pod", "-l", KIND_CONTROLLER_SELECTOR, "--grace-period=1", "--wait=false",
                timeout=60,
            ),
            "delete the cluster-controller pods",
        )
        replicas = self.controller_replicas()
        deadline = time.monotonic() + timeout
        while True:
            pods = [pod for pod in self.controller_pods() if not pod.deleting]
            fresh = [pod for pod in pods if pod.name not in killed and pod.ready]
            if len(fresh) >= replicas and all(pod.name not in killed for pod in pods):
                return killed
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"the cluster-controller did not come back within {timeout:.0f}s "
                    f"(killed {killed}, now {[(pod.name, pod.ready) for pod in pods]})"
                )
            time.sleep(2)

    def log_since_time(self) -> str:
        return (datetime.now(UTC) - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def suspend_without_waiting(self, sandbox_id: str) -> str:
        self._require_isolated_kind("native suspend")
        public_id = f"sbx_{_sql_uuid(sandbox_id)}"
        request = Request(
            self.config.api_url.rstrip("/") + f"/v1/sandboxes/{quote(public_id, safe='')}:suspend",
            method="POST",
            headers={
                "Authorization": "Bearer " + self._admin_token(),
                "Content-Type": "application/json",
                "Idempotency-Key": f"space-smoke-suspend-{secrets.token_hex(8)}",
            },
            data=b"{}",
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                payload = json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"native :suspend returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError("native :suspend failed") from None
        operation_id = payload.get("operation_id") if isinstance(payload, dict) else None
        if not isinstance(operation_id, str) or not operation_id:
            raise RuntimeError("native :suspend returned no operation_id")
        return operation_id

    def operation_state(self, operation_id: str) -> str:
        payload = self._admin_v1("GET", f"operations/{quote(operation_id, safe='')}")
        state = payload.get("state") if isinstance(payload, dict) else None
        return str(state) if isinstance(state, str) else ""

    def _admin_v1(self, method: str, resource: str) -> Any:
        """A native `/v1` read as the kind admin (operations, sandboxes)."""

        request = Request(
            self.config.api_url.rstrip("/") + "/v1/" + resource,
            method=method,
            headers={"Authorization": "Bearer " + self._admin_token()},
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                return json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"native {method} /v1/{resource} returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError(f"native {method} /v1/{resource} failed") from None

    def snapshot_states(self, sandbox_id: str) -> list[str]:
        out = self._psql(
            SNAPSHOT_STATES_SQL.format(sandbox_id=_sql_uuid(sandbox_id)), action="read snapshot states"
        )
        return [line.strip() for line in out.splitlines() if line.strip()]

    def pending_backup_queue(self, sandbox_id: str) -> list[PendingBackupRow]:
        out = self._psql(
            PENDING_BACKUP_QUEUE_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read the pending-backup queue",
        )
        rows = []
        for line in out.splitlines():
            artifact, _, kind = line.strip().partition("|")
            if artifact:
                rows.append(PendingBackupRow(artifact_id=artifact, artifact_kind=kind.strip()))
        return rows

    def census_publications(self, *, since_time: str) -> list[CensusPublication]:
        """Full-census publications space-internal-api logged since `since_time`."""

        result = self.kubectl(
            "logs", "-l", KIND_INTERNAL_API_SELECTOR, "--since-time", since_time,
            "--tail=-1", "--prefix=false", timeout=60,
        )
        _require_ok(result, "read space-internal-api logs")
        publications = []
        for line in result.stdout.splitlines():
            if "node state snapshot published" not in line:
                continue
            fields = _tracing_fields(line)
            if fields is None or not _truthy_default(str(fields.get("sandbox_inventory_complete", "")), False):
                continue
            reported = fields.get("pending_local_backups_reported")
            publications.append(
                CensusPublication(
                    node_id=str(fields.get("node_id", "")),
                    outcome=str(fields.get("local_backup_queue_outcome", "")),
                    reported=int(reported) if isinstance(reported, int) or str(reported).isdigit() else 0,
                )
            )
        return publications

    # --- template build (builders) ------------------------------------------

    def builder_nodes(self) -> list[str]:
        result = self.kubectl(
            "get", "pods", "-l", _node_service_selector(NODE_API, role=KIND_BUILDER_ROLE),
            "-o", "json", timeout=15,
        )
        document = json.loads(_require_ok(result, "list builder node-api pods") or "{}")
        ready = set(_ready_pod_names(result.stdout, excluding=""))
        return sorted(
            str(item.get("spec", {}).get("nodeName", ""))
            for item in document.get("items", [])
            if item.get("metadata", {}).get("name") in ready
        )

    def route_builder_service(self, route: str, node_name: str, *, timeout: float = 30) -> None:
        self._require_isolated_kind("builder Service routing")
        route = _routing_value(route)
        pod = self._node_service_pod(node_name, NODE_API, role=KIND_BUILDER_ROLE)
        _require_ok(
            self.kubectl(
                "label", "pod", pod, f"{BUILDER_ROUTING_LABEL}={route}", "--overwrite", timeout=30
            ),
            f"label {pod} for the {route} route",
        )
        patch = json.dumps({"spec": {"selector": {BUILDER_ROUTING_LABEL: route}}})
        _require_ok(
            self.kubectl(
                "patch", "service", KIND_BUILDER_SERVICE, "--type", "merge", "-p", patch, timeout=30
            ),
            f"route {KIND_BUILDER_SERVICE} to {route}",
        )
        deadline = time.monotonic() + timeout
        while True:
            endpoints = self._builder_service_endpoints()
            if endpoints == [pod]:
                return
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"{KIND_BUILDER_SERVICE} did not route exclusively to {pod}: endpoints {endpoints}"
                )
            time.sleep(0.2)

    def clear_builder_service_route(self) -> None:
        self._require_isolated_kind("builder Service routing")
        patch = json.dumps({"spec": {"selector": {BUILDER_ROUTING_LABEL: None}}})
        _require_ok(
            self.kubectl(
                "patch", "service", KIND_BUILDER_SERVICE, "--type", "merge", "-p", patch, timeout=30
            ),
            f"clear the {KIND_BUILDER_SERVICE} route",
        )
        _require_ok(
            self.kubectl(
                "label", "pods", "-l", _node_service_selector(NODE_API, role=KIND_BUILDER_ROLE),
                f"{BUILDER_ROUTING_LABEL}-", timeout=30,
            ),
            "remove the routing label from the builders",
        )

    def _builder_service_endpoints(self) -> list[str]:
        result = self.kubectl("get", "endpoints", KIND_BUILDER_SERVICE, "-o", "json", timeout=15)
        if result.returncode != 0:
            return []
        return _endpoint_target_pods(result.stdout)

    def template_build_job(self, alias: str) -> TemplateBuildJob | None:
        row = self._psql(
            TEMPLATE_BUILD_JOB_SQL.format(template_id=_template_alias(alias)),
            action=f"read the build job of {alias}",
        )
        if not row:
            return None
        job_id, node_id, node, build_id = (row.split("|") + ["", "", ""])[:4]
        return TemplateBuildJob(
            daemon_job_id=job_id.strip(),
            builder_node_id=node_id.strip() or None,
            builder_node=node.strip() or None,
            build_id=build_id.strip(),
        )

    def prepared_rootfs_handoff(self, node_name: str, *, window_seconds: int = 60) -> str | None:
        if window_seconds <= 0:
            raise ValueError(f"refusing handoff window {window_seconds!r}")
        script = _PREPARED_ROOTFS_HANDOFF_SCRIPT.replace("__WINDOW_SECONDS__", str(int(window_seconds)))
        result = self._node_shell_exec(node_name, script, timeout=window_seconds + 60)
        return None if result.returncode == 0 else (result.detail() or f"exit {result.returncode}")

    def build_sandbox_started(self, node_name: str) -> bool:
        result = self._node_shell_exec(node_name, _BUILD_SANDBOX_STARTED_SCRIPT, timeout=60)
        if result.returncode not in (0, 3):
            raise RuntimeError(
                f"could not list the build sandbox on {node_name} ({result.returncode}): "
                f"{result.detail() or '<no output>'}"
            )
        return result.returncode == 0

    def published_guest_metadata(self, node_name: str, alias: str) -> GuestMetadata:
        template_dir = shlex.quote(f"{TEMPLATE_CACHE_ROOT}/{_template_alias(alias)}")
        result = self._node_shell_exec(
            node_name, _GUEST_METADATA_SCRIPT.replace("__TEMPLATE_DIR__", template_dir), timeout=120
        )
        _require_ok(result, f"read the published guest metadata of {alias} on {node_name}")
        lines = (result.stdout.splitlines() + ["", "", ""])[:3]
        return GuestMetadata(
            bundle_version=lines[0].strip(),
            spaced_version=lines[1].strip(),
            compatibility_family=lines[2].strip(),
        )

    def containerd_residue(self, node_name: str, image: str) -> list[str]:
        result = self._node_shell_exec(
            node_name, _CONTAINERD_RESIDUE_SCRIPT.replace("__IMAGE__", shlex.quote(image)), timeout=120
        )
        # A failed listing is an inspection failure, not a clean result.
        _require_ok(result, f"inspect containerd build residue on {node_name}")
        return [line for line in result.stdout.splitlines() if line.strip()]

    def operator_login_without_spaced(self, sandbox_id: str) -> str:
        node = self.sandbox_node_name(sandbox_id)
        if node is None:
            raise RuntimeError(f"sandbox {sandbox_id} is on no node")
        secret = _require_ok(
            self.kubectl("get", "secret", OPERATOR_SSH_CA_SECRET, "-o", "jsonpath={.data.ca}"),
            "read the local operator SSH CA",
        )
        return _require_ok(
            self._node_shell_exec(
                node, _OPERATOR_LOGIN_SCRIPT, secret.strip(), _sql_uuid(sandbox_id)
            ),
            f"log in to sandbox {sandbox_id} as an operator",
        )

    def delete_template_as_admin(self, alias: str) -> str | None:
        self._require_isolated_kind("admin template delete")
        request = Request(
            self.config.api_url.rstrip("/")
            + "/admin/api/v1/templates/"
            + quote(_template_alias(alias), safe=""),
            method="DELETE",
            headers={
                "Authorization": "Bearer " + self._admin_token(),
                "Idempotency-Key": f"space-smoke-template-delete-{secrets.token_hex(8)}",
            },
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                payload = json.load(response)
        except HTTPError as error:
            if error.code == 404:
                return None
            raise RuntimeError(f"admin DELETE templates/{alias} returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError(f"admin DELETE templates/{alias} failed") from None
        operation_id = payload.get("operation_id") if isinstance(payload, dict) else None
        if not isinstance(operation_id, str) or not operation_id:
            raise RuntimeError(f"admin DELETE templates/{alias} returned no operation_id")
        return operation_id

    # --- rate limiters -----------------------------------------------------

    def _public_api_lease_name(self) -> str:
        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]
        return f"space-smoke-public-api-{context_hash}"

    def acquire_public_api_mutation(
        self, *, duration_seconds: int = RETENTION_MUTATION_LEASE_DURATION_SECONDS
    ) -> Callable[[], None]:
        ownership = self._acquire_named_mutation_lease(
            self._public_api_lease_name(),
            "public API deployment mutation",
            repair=self._repair_recorded_limiter_faults,
            duration_seconds=duration_seconds,
        )
        self._public_api_lease_ownership = ownership
        self._redis_fault_clear_ready = False

        def release() -> None:
            try:
                self._release_lease(ownership)
            finally:
                if self._public_api_lease_ownership is ownership:
                    self._public_api_lease_ownership = None
                    self._redis_fault_clear_ready = False

        return release

    def _repair_recorded_limiter_faults(
        self, previous: Mapping[str, object], ownership: _LeaseOwnership
    ) -> None:
        # A previous holder recorded what it changed before changing it, and
        # clears a record only after the restore succeeded. Every write here
        # renews the Lease first, so a contender that lost the acquisition
        # never undoes the winner's fault.
        annotations = _lease_annotations(previous)
        deferred_scheduler_error: Exception | None = None
        recorded_paused_schedulers = annotations.get(PAUSED_SCHEDULER_ANNOTATION)
        if isinstance(recorded_paused_schedulers, str) and recorded_paused_schedulers:
            try:
                validated_nodes = _recorded_paused_scheduler_nodes(recorded_paused_schedulers)
                self._require_isolated_kind("orphaned paused kube-scheduler repairs")
                self._renew_lease(ownership, "an orphaned paused kube-scheduler repair")
                resumed, resume_errors = self._resume_kube_scheduler_processes(validated_nodes)
                remaining = [node for node in validated_nodes if node not in set(resumed)]
                updated_value = json.dumps(remaining) if remaining else None
                if updated_value != recorded_paused_schedulers:
                    self._renew_lease(
                        ownership,
                        "updating the paused kube-scheduler record",
                        {PAUSED_SCHEDULER_ANNOTATION: updated_value},
                    )
                if resume_errors:
                    deferred_scheduler_error = resume_errors[0]
            except ScenarioTimedOut:
                raise
            except Exception as error:
                deferred_scheduler_error = error
        recorded_replicas = annotations.get(REDIS_REPLICAS_ANNOTATION)
        if isinstance(recorded_replicas, str) and recorded_replicas:
            if not recorded_replicas.isdigit():
                raise SmokeConfigurationError("the recorded Redis replica count is not a count")
            self._renew_lease(ownership, "an orphaned Redis scale-down repair")
            self._scale_redis_deployment(max(int(recorded_replicas), 1))
            self.wait_redis_rollout(timeout=120)
            self._renew_lease(
                ownership, "clearing the Redis record", {REDIS_REPLICAS_ANNOTATION: None}
            )
        # The limiter env before the worker slot count, as a scenario's own
        # unwind does: a worker repair that fails still leaves the API's slot
        # check restored, and its record keeps later runs refusing to start.
        recorded_env = annotations.get(LIMITER_ENV_ANNOTATION)
        if isinstance(recorded_env, str) and recorded_env:
            try:
                standing = _recorded_limiter_env(recorded_env)
            except ValueError as error:
                # A record a newer runner wrote, naming limiter keys this
                # checkout doesn't know. The exact recovery goes in the error:
                # a runner that knows the keys repairs it (restoring the env and
                # clearing the record); clearing it by hand only unblocks this
                # one and leaves the env as the aborted run set it.
                raise ValueError(
                    f"{error}. The limiter env record on Lease {ownership.name} was written "
                    "by a newer smoke runner. Run any Kind scenario from a checkout that "
                    "knows these keys to restore the env and clear the record, or clear "
                    "the record by hand (the limiter env then stays as that run left it): "
                    f"kubectl annotate lease {ownership.name} {LIMITER_ENV_ANNOTATION}- "
                    f"-n {KIND_NAMESPACE} --context {self.config.context}"
                ) from error
            self._renew_lease(ownership, "an orphaned limiter env repair")
            self._apply_public_api_env(
                standing, "restore the limiter env a previous smoke Lease holder left", ownership
            )
            self._renew_lease(
                ownership, "clearing the limiter env record", {LIMITER_ENV_ANNOTATION: None}
            )
        recorded_slots = annotations.get(NETWORK_POOL_MAX_SLOTS_ANNOTATION)
        if isinstance(recorded_slots, str) and recorded_slots:
            standing_slots_env, standing_capacities = _recorded_network_pool_max_slots(recorded_slots)
            self._renew_lease(ownership, "an orphaned worker network-slot setting repair")
            try:
                release_nm = self.acquire_worker_network_slots_mutation()
                try:
                    self._set_daemonset_env(
                        {NODE_MANAGER_DAEMONSETS[0]: standing_slots_env},
                        NODE_MANAGER,
                        NETWORK_POOL_MAX_SLOTS_ENV,
                        ownership=self._node_manager_lease_ownership,
                        what="worker node-manager",
                    )
                    self._await_repaired_worker_network_slots(
                        standing_slots_env, standing_capacities, timeout=120
                    )
                finally:
                    release_nm()
            except SmokeConfigurationError as error:
                raise SmokeConfigurationError(
                    f"could not put back the worker network-slot setting {standing_slots_env!r} an earlier run "
                    f"recorded: {error}; the record stays on the Lease, so the next preflight retries the repair"
                ) from error
            after_slots_env = self.worker_network_pool_max_slots_env()
            if after_slots_env != standing_slots_env:
                raise SmokeConfigurationError(
                    f"worker {NETWORK_POOL_MAX_SLOTS_ENV} reads {after_slots_env!r} after its repair, not the "
                    f"recorded {standing_slots_env!r}"
                )
            self._renew_lease(
                ownership,
                "clearing the worker network-slot setting record",
                {NETWORK_POOL_MAX_SLOTS_ANNOTATION: None},
            )
        recorded_firewall = annotations.get(FIREWALL_RULES_ENV_ANNOTATION)
        if isinstance(recorded_firewall, str) and recorded_firewall:
            standing_firewall = _recorded_firewall_rules_env(recorded_firewall)
            if self._admin_api_deployment() is None:
                # A Deployment that's gone carries nothing to put back.
                standing_firewall = {
                    key: value for key, value in standing_firewall.items() if not key.startswith("admin-api:")
                }
            self._renew_lease(ownership, "an orphaned firewall rules settings repair")
            try:
                self._write_firewall_rules_env(standing_firewall, ownership=ownership, restore=True)
            except SmokeConfigurationError as error:
                raise SmokeConfigurationError(
                    f"could not put back the firewall rules settings {standing_firewall} an earlier run "
                    f"recorded: {error}; the record stays on the Lease, so the next preflight retries the repair"
                ) from error
            after_firewall = {
                key: value for key, value in self.firewall_rules_env().items() if key in standing_firewall
            }
            if after_firewall != standing_firewall:
                raise SmokeConfigurationError(
                    f"the firewall rules settings read {after_firewall} after their repair, not the "
                    f"recorded {standing_firewall}"
                )
            self._renew_lease(
                ownership,
                "clearing the firewall rules settings record",
                {FIREWALL_RULES_ENV_ANNOTATION: None},
            )
        recorded_guarded = annotations.get(GUARDED_POLICY_WRITES_ENV_ANNOTATION)
        if isinstance(recorded_guarded, str) and recorded_guarded:
            standing_guarded = _recorded_guarded_policy_writes_env(recorded_guarded)
            self._renew_lease(ownership, "an orphaned guarded policy write settings repair")
            try:
                self._write_guarded_policy_writes_env(standing_guarded, ownership=ownership, restore=True)
            except SmokeConfigurationError as error:
                raise SmokeConfigurationError(
                    f"could not put back the guarded policy write settings {standing_guarded} an earlier run "
                    f"recorded: {error}; the record stays on the Lease, so the next preflight retries the repair"
                ) from error
            after_guarded = {
                key: value for key, value in self.guarded_policy_writes_env().items() if key in standing_guarded
            }
            if after_guarded != standing_guarded:
                raise SmokeConfigurationError(
                    f"the guarded policy write settings read {after_guarded} after their repair, not the "
                    f"recorded {standing_guarded}"
                )
            self._renew_lease(
                ownership,
                "clearing the guarded policy write settings record",
                {GUARDED_POLICY_WRITES_ENV_ANNOTATION: None},
            )
        # Before the gate: a run turns the gate on first and these second.
        recorded_campaign = annotations.get(TEMPLATE_CAMPAIGN_ENV_ANNOTATION)
        if isinstance(recorded_campaign, str) and recorded_campaign:
            standing_campaign = _recorded_template_campaign_env(recorded_campaign)
            self._renew_lease(ownership, "an orphaned template campaign settings repair")
            try:
                self._write_template_campaign_env(standing_campaign, ownership=ownership)
            except SmokeConfigurationError as error:
                raise SmokeConfigurationError(
                    f"could not put back the template campaign settings {standing_campaign} an earlier run "
                    f"recorded: {error}; the record stays on the Lease, so the next preflight retries the repair"
                ) from error
            after_campaign = self.template_campaign_env()
            if after_campaign != standing_campaign:
                raise SmokeConfigurationError(
                    f"the template campaign settings read {after_campaign} after their repair, not the "
                    f"recorded {standing_campaign}"
                )
            self._renew_lease(
                ownership,
                "clearing the template campaign settings record",
                {TEMPLATE_CAMPAIGN_ENV_ANNOTATION: None},
            )
        recorded_policy_source = annotations.get(ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION)
        if isinstance(recorded_policy_source, str) and recorded_policy_source:
            self._renew_lease(ownership, "an orphaned activation-upgrade runtime policy repair")
            self.wait_public_api_ready(timeout=300)
            policy_read = self.console_api("GET", RUNTIME_ENVIRONMENTS_POLICY_PATH)
            if policy_read.status != 200 or not isinstance(policy_read.body, dict):
                raise SmokeConfigurationError(
                    f"could not read runtime environment policy to repair {recorded_policy_source} "
                    f"({policy_read.status}); the record stays on the Lease"
                )
            encoded_source = quote(recorded_policy_source, safe="")
            allow_resp = self.console_api(
                "PUT",
                f"{RUNTIME_ENVIRONMENTS_POLICY_PATH}/{encoded_source}/state",
                {
                    "state": "allowed",
                    "reason": "space_smoke: repair orphaned activation-upgrade source state",
                },
                if_match=int(policy_read.body["generation"]),
            )
            if allow_resp.status != 200 or not isinstance(allow_resp.body, dict):
                raise SmokeConfigurationError(
                    f"could not restore {recorded_policy_source} to allowed ({allow_resp.status}): "
                    f"{allow_resp.body}; the record stays on the Lease"
                )
            default_resp = self.console_api(
                "PUT",
                f"{RUNTIME_ENVIRONMENTS_POLICY_PATH}/default",
                {
                    "environment_ref": recorded_policy_source,
                    "reason": "space_smoke: repair orphaned activation-upgrade default environment",
                    "strand": True,
                },
                if_match=int(allow_resp.body["generation"]),
            )
            if default_resp.status != 200:
                raise SmokeConfigurationError(
                    f"could not restore default environment to {recorded_policy_source} "
                    f"({default_resp.status}): {default_resp.body}; the record stays on the Lease"
                )
            self._renew_lease(
                ownership,
                "clearing the activation-upgrade runtime policy record",
                {ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION: None},
            )
            time.sleep(POLICY_CACHE_SETTLE_SECONDS)
        recorded_gate = annotations.get(ENVIRONMENT_PLACEMENT_GATE_ANNOTATION)
        if isinstance(recorded_gate, str) and recorded_gate:
            standing_gate = _recorded_environment_placement_gate(recorded_gate)
            if self._admin_api_deployment() is None:
                # A Deployment that's gone carries no gate to put back; the
                # targets that remain are still restored before the record goes.
                standing_gate = {
                    key: value for key, value in standing_gate.items() if not key.startswith("admin-api:")
                }
            self._renew_lease(ownership, "an orphaned environment placement gate repair")
            try:
                self._write_environment_placement_gate(standing_gate, api_first=True, ownership=ownership)
            except SmokeConfigurationError as error:
                raise SmokeConfigurationError(
                    f"could not put back the environment placement gate {standing_gate} an earlier run "
                    f"recorded: {error}; the record stays on the Lease, so the next preflight retries the repair"
                ) from error
            self.wait_public_api_ready(timeout=300)
            after = {
                key: value
                for key, value in self.environment_placement_env(
                    include_activation_upgrade=RUNTIME_UPGRADE_AT_ACTIVATION_KEY in standing_gate
                ).items()
                if key in standing_gate
            }
            if after != standing_gate:
                raise SmokeConfigurationError(
                    f"the environment placement gate reads {after} after its repair, not the recorded {standing_gate}"
                )
            self._renew_lease(
                ownership,
                "clearing the environment placement gate record",
                {ENVIRONMENT_PLACEMENT_GATE_ANNOTATION: None},
            )
        recorded_run_metadata = annotations.get(ORPHANED_RUN_METADATA_ANNOTATION)
        if isinstance(recorded_run_metadata, str) and recorded_run_metadata:
            entries = _recorded_orphaned_run_metadata(recorded_run_metadata)
            self._require_isolated_kind("orphaned smoke sandbox metadata repairs")
            self._renew_lease(ownership, "an orphaned smoke sandbox metadata repair")
            self.wait_public_api_ready(timeout=180)
            last_renew = time.monotonic()
            remaining_entries: list[dict[str, str]] = []
            repair_error: Exception | None = None
            for entry in entries:
                entry_deadline = time.monotonic() + 60.0
                known_pending: set[str] = set()
                converged = False
                while time.monotonic() < entry_deadline:
                    if time.monotonic() - last_renew >= 20.0:
                        self._renew_lease(
                            ownership, "continuing orphaned smoke sandbox metadata repair"
                        )
                        last_renew = time.monotonic()
                    budget = entry_deadline - time.monotonic()
                    if budget <= 0:
                        break
                    scan_ok = False
                    try:
                        matched = self.admin_force_delete_matching(entry, timeout=budget)
                        known_pending.update(matched)
                        scan_ok = True
                    except ScenarioTimedOut:
                        raise
                    except Exception as error:  # noqa: BLE001 - retry until entry_deadline
                        repair_error = error
                        pending_from_err = getattr(error, "pending", None)
                        if isinstance(pending_from_err, (list, tuple, set)):
                            known_pending.update(
                                sid for sid in pending_from_err if isinstance(sid, str) and sid
                            )
                    still_pending: set[str] = set()
                    for sid in list(known_pending):
                        budget = entry_deadline - time.monotonic()
                        if budget <= 0:
                            still_pending.add(sid)
                            continue
                        try:
                            if not self.admin_force_delete_sandbox(sid, timeout=budget):
                                still_pending.add(sid)
                        except ScenarioTimedOut:
                            raise
                        except Exception as error:  # noqa: BLE001 - retry until entry_deadline
                            repair_error = error
                            still_pending.add(sid)
                    known_pending = still_pending
                    if scan_ok and not known_pending:
                        converged = True
                        break
                    sleep_for = min(1.0, max(0.0, entry_deadline - time.monotonic()))
                    if sleep_for > 0:
                        time.sleep(sleep_for)
                if not converged:
                    remaining_entries.append(entry)
            updated_metadata = json.dumps(remaining_entries) if remaining_entries else None
            if updated_metadata != recorded_run_metadata:
                self._renew_lease(
                    ownership,
                    "updating the orphaned smoke sandbox metadata record",
                    {ORPHANED_RUN_METADATA_ANNOTATION: updated_metadata},
                )
            if remaining_entries:
                detail = f": {repair_error}" if repair_error is not None else ""
                raise SmokeConfigurationError(
                    "could not confirm force-delete of every orphaned smoke sandbox "
                    f"recorded on Lease {ownership.name}{detail}; the record stays on "
                    "the Lease so the next preflight retries"
                )
        if deferred_scheduler_error is not None:
            raise deferred_scheduler_error

    def repair_orphaned_limiter_faults(self) -> bool:
        """Undo a limiter fault or gate an earlier run left recorded, or refuse to proceed.

        Every Kind scenario runs this first: a run killed while Redis was down,
        the caps were shrunk or the environment placement gate was on leaves
        its records on the public-API mutation Lease, and only the scenarios
        that take that Lease would repair them. One Lease read when nothing is recorded. A recorded fault is
        repaired by acquiring the Lease, which is possible once it is released,
        expired or held by a holder proven dead; a live holder is a smoke
        mid-fault, and the caller must not run against it. True if a repair ran.
        """

        if self._kind_context_missing():
            return False
        observed = self.kubectl("get", "lease", self._public_api_lease_name(), "-o", "json", timeout=15)
        if observed.returncode != 0:
            if "notfound" in observed.detail().lower():
                return False
            raise SmokeConfigurationError(
                "could not inspect the public API mutation Lease for an orphaned limiter fault: "
                f"{observed.detail() or '<no output>'}"
            )
        document = _lease_document(observed.stdout)
        annotations = _lease_annotations(document)
        recorded_keys = (
            LIMITER_ENV_ANNOTATION,
            REDIS_REPLICAS_ANNOTATION,
            PAUSED_SCHEDULER_ANNOTATION,
            ORPHANED_RUN_METADATA_ANNOTATION,
            ENVIRONMENT_PLACEMENT_GATE_ANNOTATION,
            ACTIVATION_UPGRADE_POLICY_SOURCE_ANNOTATION,
            TEMPLATE_CAMPAIGN_ENV_ANNOTATION,
            NETWORK_POOL_MAX_SLOTS_ANNOTATION,
            FIREWALL_RULES_ENV_ANNOTATION,
            GUARDED_POLICY_WRITES_ENV_ANNOTATION,
        )
        if not any(annotations.get(key) for key in recorded_keys):
            return False
        try:
            release = self.acquire_public_api_mutation()
        except SmokeConfigurationError as error:
            _, spec = _lease_parts(document)
            raise SmokeConfigurationError(
                "refusing to run while the public API mutation Lease records a limiter fault, "
                "worker network-slot setting, environment placement gate, activation-upgrade runtime policy, "
                "template campaign, firewall rules or guarded policy write settings "
                f"(holder {spec.get('holderIdentity') or '<none>'}): {error}"
            ) from error
        release()
        return True

    def repair_orphaned_rollout_pace(self) -> bool:
        """Put back a rollout pace an earlier run left recorded on a Deployment, or refuse to proceed.

        Every Kind scenario runs this first, beside the limiter repair: a run
        killed, or out of cleanup time, between `_fast_rollout`'s speed-up and
        its restore leaves a Deployment surging every replica without
        `minReadySeconds`, and a later scenario whose subject is that pace
        (an API restart, the leader-election brownout) would run without it.
        One Deployment listing when nothing is recorded. Fast rollouts run
        only under the public-API mutation Lease, so the repair acquires it:
        a live holder may be mid-rollout, and the caller must not run against
        it. True if a repair ran.
        """

        if self._kind_context_missing():
            return False
        listing = json.loads(
            _require_ok(
                self.kubectl("get", "deploy", "-o", "json", timeout=15),
                "list Deployments for a fast-rollout pace an earlier run left",
            )
            or "{}"
        )
        recorded = sorted(
            item["metadata"]["name"]
            for item in listing.get("items", [])
            if FAST_ROLLOUT_STANDING_ANNOTATION in (item["metadata"].get("annotations") or {})
        )
        if not recorded:
            return False
        self._require_isolated_kind("orphaned rollout-pace repair")
        try:
            release = self.acquire_public_api_mutation()
        except SmokeConfigurationError as error:
            raise SmokeConfigurationError(
                f"refusing to run while another smoke may still own the fast-rollout pace "
                f"recorded on {', '.join(recorded)}: {error}"
            ) from error
        try:
            ownership = self._held_public_api_lease("an orphaned rollout-pace repair")
            for name in recorded:
                self._assert_lease_owned(ownership, f"restoring the rollout pace of {name}")
                self._restore_rollout_pace(name, None)
        finally:
            release()
        return True

    def _kind_context_missing(self) -> bool:
        """No such kubectl context yet: the run bootstraps a fresh cluster, which has no faults."""

        contexts = self.executor.run(["kubectl", "config", "get-contexts", "-o", "name"], timeout=15)
        return contexts.returncode == 0 and self.config.context not in contexts.stdout.split()

    def _held_public_api_lease(self, action: str) -> _LeaseOwnership:
        ownership = self._public_api_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                f"refusing {action} without the caller's live mutation Lease"
            )
        return ownership

    def _lease_annotation(self, ownership: _LeaseOwnership, key: str) -> str | None:
        current = self.kubectl("get", "lease", ownership.name, "-o", "json", timeout=15)
        _require_ok(current, f"read the {ownership.subject} Lease")
        value = _lease_annotations(_lease_document(current.stdout)).get(key)
        return value if isinstance(value, str) and value else None

    def _public_api_container(self, name: str) -> str:
        container = _require_ok(
            self.kubectl(
                "get", "deploy", name, "-o",
                "jsonpath={.spec.template.spec.containers[0].name}", timeout=15,
            ),
            f"read the container name of {name}",
        ).strip()
        if not container:
            raise SmokeConfigurationError(f"{name} has no first container")
        return container

    def public_api_env(self, keys: Sequence[str]) -> dict[str, str | None]:
        """The literal value each key holds on the public API Deployment, None if unset.

        A `valueFrom` entry is refused: `set env NAME=literal` would replace the
        reference and the restore could not put it back.
        """

        return self._deployment_env_literals(self._public_api_deployment(), keys)

    def public_api_has_env_from(self) -> bool:
        result = self.kubectl(
            "get", "deploy", self._public_api_deployment(), "-o",
            "jsonpath={.spec.template.spec.containers[0].envFrom}", timeout=15,
        )
        return bool(json.loads(_require_ok(result, "read the public API envFrom") or "[]"))

    def _apply_public_api_env(
        self,
        values: Mapping[str, str | None],
        action: str,
        ownership: _LeaseOwnership | None = None,
        *,
        rollout_timeout: float = 240,
        shared_deadline: bool = False,
    ) -> None:
        _require_limiter_env_keys(values)
        self._require_isolated_kind("public API env override")
        assignments = [
            f"{key}-" if value is None else f"{key}={value}" for key, value in values.items()
        ]
        if not assignments:
            return
        name = self._public_api_deployment()
        container = self._public_api_container(name)
        with self._fast_rollout(name, ownership):
            _require_ok(
                self.kubectl("set", "env", f"deploy/{name}", "-c", container, *assignments, timeout=30),
                action,
            )
            self.wait_public_api_rollout(
                timeout=rollout_timeout, shared_deadline=shared_deadline
            )

    def set_public_api_env(self, overrides: Mapping[str, str]) -> None:
        from space_smoke.rate_limiters import LIMITER_ENV_KEYS

        for key, value in overrides.items():
            if not _LIMITER_ENV_VALUE.fullmatch(value):
                raise ValueError(f"refusing limiter env value {value!r} for {key}")
        _require_limiter_env_keys(overrides)
        action = "a public API limiter override"
        ownership = self._held_public_api_lease(action)
        # Record first, and only the first time: a run that dies between here
        # and the write leaves a record of values still standing, which the
        # next holder restores to no effect, and a second override in the same
        # run must not record the first one's values as standing.
        record: dict[str, str | None] = {}
        if self._lease_annotation(ownership, LIMITER_ENV_ANNOTATION) is None:
            standing = self.public_api_env(LIMITER_ENV_KEYS)
            recorded = json.dumps(standing, sort_keys=True)
            # Refused here, before anything is written, if the orphan repair
            # couldn't restore it: a run that died after the override would
            # otherwise leave a record the next run refuses, and the
            # overrides in place.
            _recorded_limiter_env(recorded)
            record[LIMITER_ENV_ANNOTATION] = recorded
        self._renew_lease(ownership, action, record)
        self._apply_public_api_env(overrides, "set the public API limiter env")

    def restore_public_api_env(
        self,
        standing: Mapping[str, str | None],
        *,
        rollout_timeout: float = 240,
        shared_deadline: bool = False,
    ) -> None:
        """Put the standing env back, then clear its record; both only while the Lease is ours.

        A runner that lost its Lease refuses: the successor that took it over
        has already restored the record, and may have a fault of its own up.
        A failed restore keeps the record for the next holder.
        """

        action = "restoring the public API limiter env"
        ownership = self._held_public_api_lease(action)
        self._renew_lease(ownership, action)
        self._apply_public_api_env(
            standing,
            "restore the public API limiter env",
            rollout_timeout=rollout_timeout,
            shared_deadline=shared_deadline,
        )
        self._renew_lease(
            ownership, "clearing the limiter env record", {LIMITER_ENV_ANNOTATION: None}
        )

    def wait_public_api_ready(self, *, timeout: float) -> None:
        """`/readyz`, not `/healthz`: readiness gates the Service on the reflector's initial LIST."""

        self._wait_http_ready(f"{self.config.api_url.rstrip('/')}/readyz", time.monotonic() + timeout)

    @staticmethod
    def _wait_http_ready(url: str, deadline: float) -> None:
        while True:
            try:
                with urlopen(Request(url), timeout=5) as response:
                    if response.status == 200:
                        return
            except (HTTPError, URLError, OSError, HTTPException):
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"{url} did not return HTTP 200 before the readiness deadline")
            time.sleep(1)

    def activation_attribution_available(self) -> bool:
        """Whether this build records the activating client on the sandbox row.

        Reads `information_schema`, so it answers for the schema the running
        API is actually against rather than for the source tree the bench was
        built from -- the two can differ when a rollout is stale.
        """

        count = self._psql(
            ACTIVATION_ATTRIBUTION_COLUMN_SQL,
            action="probe for the activating-client column",
        )
        return count.strip() == "1"

    def sandbox_activating_client(self, sandbox_id: str) -> str | None:
        """The activating client recorded on the sandbox row, empty when unset.

        `None` when there's no row, which an unset column must not read as.
        """

        value = self._psql(
            SANDBOX_ACTIVATING_CLIENT_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read the sandbox's activating client",
        ).strip()
        return value.removeprefix("row:") if value.startswith("row:") else None

    def sandbox_lifecycle(self, sandbox_id: str) -> str | None:
        """The lifecycle stored on the sandbox row, `None` when there's no row."""

        value = self._psql(
            SANDBOX_LIFECYCLE_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read the sandbox's lifecycle",
        ).strip()
        return value.removeprefix("row:") if value.startswith("row:") else None

    def sandbox_pod_client_ids(self, sandbox_id: str) -> list[str]:
        """The activating-client label of each of the sandbox's live pods.

        Live as the live cap counts them: terminal, deleting and
        stopped-materialization pods are dropped, so an empty list can mean
        the sandbox has only dead pods.

        A pod carrying no such label contributes an empty string rather than
        being dropped, so a caller can tell "no pod" from "a pod the API never
        labelled" -- the second is the defect, and silently filtering it out
        would make the verdict pass by having nothing to judge.
        """

        return [
            str(((pod.get("metadata") or {}).get("labels") or {}).get(ACTIVATION_CLIENT_LABEL, ""))
            for pod in self._live_sandbox_pods(sandbox_id)
        ]

    def sandbox_live_pod_phases(self, sandbox_id: str) -> list[str]:
        """The phase of each of the sandbox's live pods, filtered as above."""

        return [
            str((pod.get("status") or {}).get("phase") or "")
            for pod in self._live_sandbox_pods(sandbox_id)
        ]

    def _live_sandbox_pods(self, sandbox_id: str) -> list[Mapping[str, Any]]:
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            f"{SANDBOX_MANAGED_BY_SELECTOR},{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "read the sandbox's live pods")
        # Only the pods the live cap would count: a prior execution's pod that
        # is terminating or terminal can predate the activation being judged,
        # and its label or phase would misjudge a build that worked.
        return [
            pod
            for pod in json.loads(result.stdout or "{}").get("items", [])
            if _live_cap_counts_pod(pod)
        ]

    def live_client_sandboxes(self, client_id: str) -> list[str]:
        """The client's live *sandboxes*, as the live cap counts them.

        Not pod names, and not every pod: the cap's index maps a client-id
        label to "the sandboxes that have at least one qualifying pod
        carrying it: a sandbox or restore pod that's neither terminal nor
        being deleted" (`client_live_pods.rs`). Two things follow, and both
        are easy to get wrong in the direction that breaks a verdict:

        * **Deduplicate by sandbox.** A wake is exactly the case that has a
          restore pod and a sandbox pod at once, so counting pods would read
          one capped sandbox as two and red a working cap.
        * **Drop deleting pods.** The cap excludes them deliberately -- one
          stuck terminating on a lost node must not hold its client's slot --
          so counting them lets a leftover satisfy a verdict that is supposed
          to prove something was placed. Terminal pods and stopped-
          materialization checkpoint pods are dropped for the same reason.
        """

        if not CLIENT_LABEL_VALUE.fullmatch(client_id):
            raise ValueError(
                f"refusing invalid client_id label value {client_id!r}"
            )
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            f"{SANDBOX_MANAGED_BY_SELECTOR},{ACTIVATION_CLIENT_LABEL}={client_id}",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "count the client's live sandboxes")
        sandboxes: set[str] = set()
        for pod in json.loads(result.stdout or "{}").get("items", []):
            if not _live_cap_counts_pod(pod):
                continue
            sandbox_id = _live_cap_sandbox_id(pod)
            if sandbox_id:
                sandboxes.add(sandbox_id)
        return sorted(sandboxes)

    def sandbox_node_slots(self) -> dict[str, SandboxNodeSlots]:
        """Per sandbox-pool node: advertised and allocatable network slots and bound sandbox pods.

        Reads every node in `space.pplx.net/node-pool=sandbox` without copying
        the API's start-eligibility filters: the scenario judges fullness from
        the API's own slot-shortage 503 and checks that admitted sandboxes match
        `status.allocatable`. `allocatable` never falls back to `capacity`, so a
        kubelet status lag stays visible instead of reading as schedulable.

        `used` counts non-terminating sandbox pods bound to the node, and
        `terminating` counts deleting ones whose slot request kube-scheduler
        still charges until the pod is gone.
        """

        nodes = self.kubectl(
            "get", "nodes", "-l", KIND_SANDBOX_NODE_SELECTOR, "-o", "json", timeout=15
        )
        _require_ok(nodes, "read the sandbox nodes' network-slot capacity")
        capacities: dict[str, tuple[int, int]] = {}
        used_by_node: dict[str, int] = {}
        terminating_by_node: dict[str, int] = {}
        for node in json.loads(nodes.stdout or "{}").get("items", []):
            name = (node.get("metadata") or {}).get("name") or ""
            if not name:
                continue
            status = node.get("status") or {}
            raw_capacity = str((status.get("capacity") or {}).get(SANDBOX_NETWORK_SLOTS_RESOURCE, "0"))
            raw_allocatable = str((status.get("allocatable") or {}).get(SANDBOX_NETWORK_SLOTS_RESOURCE, "0"))
            capacity = int(raw_capacity) if raw_capacity.isdigit() else 0
            allocatable = int(raw_allocatable) if raw_allocatable.isdigit() else 0
            capacities[name] = (capacity, allocatable)
            used_by_node[name] = 0
            terminating_by_node[name] = 0
        pods = self.kubectl(
            "get",
            "pods",
            "-l",
            SANDBOX_MANAGED_BY_SELECTOR,
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(pods, "count the sandbox pods holding network slots")
        for pod in json.loads(pods.stdout or "{}").get("items", []):
            node_name = (pod.get("spec") or {}).get("nodeName") or ""
            if node_name not in capacities:
                continue
            phase = (pod.get("status") or {}).get("phase")
            if phase in ("Succeeded", "Failed"):
                continue
            requested = sum(
                int(raw)
                for container in (pod.get("spec") or {}).get("containers") or []
                if (
                    raw := str(
                        ((container.get("resources") or {}).get("requests") or {}).get(
                            SANDBOX_NETWORK_SLOTS_RESOURCE, "0"
                        )
                    )
                ).isdigit()
            )
            if requested <= 0:
                continue
            if (pod.get("metadata") or {}).get("deletionTimestamp"):
                terminating_by_node[node_name] += requested
            else:
                used_by_node[node_name] += requested
        return {
            name: SandboxNodeSlots(
                capacity=capacity,
                allocatable=allocatable,
                used=used_by_node[name],
                terminating=terminating_by_node[name],
            )
            for name, (capacity, allocatable) in capacities.items()
        }

    def unbound_sandbox_pods(self) -> list[str]:
        """User sandbox pods no node has been bound to, deleting ones included.

        `sandbox_node_slots` only counts pods bound to a node, so a pod still
        waiting for a slot is invisible to it -- and that pod takes the next
        slot to come free. Pool pods are left out: they're the warm pool's,
        not a create's, and a pool kept short of slots stays unbound.
        """

        pods = self.kubectl(
            "get",
            "pods",
            "-l",
            f"{SANDBOX_MANAGED_BY_SELECTOR},!{POOL_ROLE_LABEL}",
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(pods, "list the unbound sandbox pods")
        return sorted(
            (pod.get("metadata") or {}).get("name") or ""
            for pod in json.loads(pods.stdout or "{}").get("items", [])
            if not (pod.get("spec") or {}).get("nodeName")
            and (pod.get("status") or {}).get("phase") not in ("Succeeded", "Failed")
        )

    def redis_replicas(self) -> int:
        previous = _require_ok(
            self.kubectl(
                "get", "deploy", KIND_REDIS_DEPLOYMENT, "-o", "jsonpath={.spec.replicas}", timeout=15
            ),
            "read Redis replicas",
        ).strip()
        return int(previous) if previous.isdigit() else 1

    def scale_redis(self, replicas: int) -> int:
        """Scale the limiters' store, only while the public-API Lease is ours.

        Every Kind API, admin API and cluster-controller replica runs its
        limiters against this store, so scaling it to zero is recorded on the
        Lease first, and the record is cleared only once `wait_redis_rollout`
        confirms the store is back, leaving it for the next holder if this run
        does not finish recovery. A runner that lost its Lease refuses either
        way, so it cannot undo or erase a successor's fault.
        """

        self._require_isolated_kind("Redis scaling")
        if replicas < 0 or replicas > 1:
            raise ValueError(f"refusing to scale Redis to {replicas} replicas")
        action = f"scaling Redis to {replicas}"
        ownership = self._held_public_api_lease(action)
        previous = self.redis_replicas()
        if replicas == 0:
            self._redis_fault_clear_ready = False
            record: dict[str, str | None] = {}
            if self._lease_annotation(ownership, REDIS_REPLICAS_ANNOTATION) is None:
                record[REDIS_REPLICAS_ANNOTATION] = str(previous)
            self._renew_lease(ownership, action, record)
            self._scale_redis_deployment(0)
        else:
            self._renew_lease(ownership, action)
            self._scale_redis_deployment(replicas)
            self._redis_fault_clear_ready = True
        return previous

    def _scale_redis_deployment(self, replicas: int) -> None:
        _require_ok(
            self.kubectl(
                "scale", f"deploy/{KIND_REDIS_DEPLOYMENT}", f"--replicas={replicas}", timeout=30
            ),
            f"scale Redis to {replicas}",
        )

    def wait_redis_unreachable(self, *, timeout: float) -> None:
        """No Redis pod object left, then endpoints empty.

        The API removes a deleted pod's object only once the kubelet reports
        its containers stopped: as soon as Redis exits on SIGTERM, at the
        latest when the grace period ends. Endpoints empty as soon as it is
        NotReady, while it may still serve. With the object gone no
        Redis process is left to answer, so a pooled connection can only error
        or hit the limiters' 500 ms store timeout, and both fail open.
        """

        deadline = time.monotonic() + timeout
        while True:
            pods = _require_ok(
                self.kubectl("get", "pods", "-l", KIND_REDIS_POD_SELECTOR, "-o", "name", timeout=15),
                "list Redis pods",
            ).split()
            if not pods:
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f"Redis pods {pods} still exist {timeout:g}s after the scale to zero")
            time.sleep(0.5)
        deadline = time.monotonic() + 30
        while True:
            result = self.kubectl(
                "get", "endpoints", KIND_REDIS_DEPLOYMENT, "-o",
                "jsonpath={.subsets[*].addresses[*].ip}", timeout=15,
            )
            if result.returncode == 0 and not result.stdout.strip():
                break
            if time.monotonic() > deadline:
                raise RuntimeError("Redis endpoints did not drain after the pod left")
            time.sleep(1)

    def wait_redis_rollout(self, *, timeout: float, shared_deadline: bool = False) -> None:
        """Await the Redis rollout, then clear the Lease's Redis record if it was armed.

        `shared_deadline=True` makes `timeout` a hard bound on the rollout and
        the record clear together, for a caller whose own budget ends with it:
        the rollout gets `timeout` less `REDIS_RECORD_CLEAR_SECONDS` when a
        clear will follow, and the Lease read and patch get what is left. A
        clear that runs out fails and leaves the record for the orphan repair.
        Otherwise kubectl gets a grace period past its own `--timeout`, and
        the clear its usual per-request timeouts.
        """

        if timeout <= 0:
            raise RuntimeError(f"Redis rollout budget ({timeout:g}s) is already exhausted")
        clearing = self._redis_fault_clear_ready and self._public_api_lease_ownership is not None
        deadline: float | None = None
        if shared_deadline:
            deadline = time.monotonic() + timeout
            process_timeout = timeout - (REDIS_RECORD_CLEAR_SECONDS if clearing else 0.0)
            if process_timeout <= 0:
                raise RuntimeError(
                    f"Redis rollout budget ({timeout:g}s) leaves nothing past the record "
                    f"clear's {REDIS_RECORD_CLEAR_SECONDS:g}s; the record stays for the repair"
                )
            rollout_seconds = max(1, math.ceil(process_timeout))
        else:
            rollout_seconds = max(1, math.ceil(timeout))
            process_timeout = rollout_seconds + min(30.0, max(5.0, timeout * 0.25))
        _require_ok(
            self.kubectl(
                "rollout",
                "status",
                f"deploy/{KIND_REDIS_DEPLOYMENT}",
                f"--timeout={rollout_seconds}s",
                timeout=process_timeout,
            ),
            "await the Redis rollout",
        )
        if clearing:
            ownership = self._held_public_api_lease("clearing the Redis record")
            self._renew_lease(
                ownership,
                "clearing the Redis record",
                {REDIS_REPLICAS_ANNOTATION: None},
                deadline=deadline,
            )
            self._redis_fault_clear_ready = False

    def control_plane_nodes(self) -> list[str]:
        result = self.kubectl("get", "nodes", "-l", CONTROL_PLANE_LABEL, "-o", "name", timeout=15)
        _require_ok(result, "list control-plane nodes")
        return sorted(_kube_node_name(line.split("/", 1)[-1]) for line in result.stdout.split() if line)

    def public_api_pod_names(self) -> list[str]:
        return self._ready_deployment_pod_names(self._public_api_deployment())

    def _ready_deployment_pod_names(self, name: str) -> list[str]:
        """The Deployment's Running, Ready, not-terminating pods, sorted."""

        deployment = json.loads(
            _require_ok(
                self.kubectl("get", "deploy", name, "-o", "json", timeout=15),
                f"read {name}",
            )
            or "{}"
        )
        match_labels = ((deployment.get("spec") or {}).get("selector") or {}).get("matchLabels") or {}
        if not match_labels:
            raise SmokeConfigurationError(f"{name} has no matchLabels selector to list its pods by")
        selector = ",".join(f"{key}={value}" for key, value in sorted(match_labels.items()))
        pods = json.loads(
            _require_ok(
                self.kubectl("get", "pods", "-l", selector, "-o", "json", timeout=15),
                f"list {name} pods",
            )
            or "{}"
        ).get("items", [])
        names: list[str] = []
        for pod in pods:
            metadata = pod.get("metadata") or {}
            if metadata.get("deletionTimestamp"):
                continue
            status = pod.get("status") or {}
            if status.get("phase") != "Running":
                continue
            conditions = status.get("conditions") or []
            if not any(
                isinstance(condition, Mapping)
                and condition.get("type") == "Ready"
                and condition.get("status") == "True"
                for condition in conditions
            ):
                continue
            pod_name = metadata.get("name")
            if isinstance(pod_name, str) and pod_name:
                names.append(_kube_node_name(pod_name))
        return sorted(names)

    def _subprocess_env(self) -> dict[str, str] | None:
        base_env = getattr(self.executor, "base_env", None)
        if isinstance(base_env, Mapping) and base_env:
            return dict(base_env)
        if self.environment:
            return dict(self.environment)
        return None

    def open_public_api_pod_forward(self, pod_name: str) -> tuple[str, Callable[[], None]]:
        self._require_isolated_kind("public API pod port-forward")
        validated_pod = _kube_node_name(pod_name)
        command = [
            "kubectl",
            "port-forward",
            "--address=127.0.0.1",
            f"pod/{validated_pod}",
            "0:8080",
            "-n",
            KIND_NAMESPACE,
            "--context",
            self.config.context,
        ]
        process: subprocess.Popen[str] | None = None
        port_box: list[int | None] = [None]
        output_lines: list[str] = []
        ready = threading.Event()
        reader: threading.Thread | None = None
        closed = False
        close_lock = threading.Lock()

        def close() -> None:
            nonlocal closed
            with close_lock:
                if closed:
                    return
                closed = True
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            if reader is not None and reader.is_alive():
                reader.join(timeout=5)
            if process is not None and process.stdout is not None:
                process.stdout.close()

        def drain_output() -> None:
            assert process is not None and process.stdout is not None
            for line in process.stdout:
                if len(output_lines) < 20:
                    output_lines.append(line.rstrip())
                if port_box[0] is None:
                    match = re.search(r"Forwarding from 127\.0\.0\.1:(\d+)\s*->", line)
                    if match is not None:
                        port_box[0] = int(match.group(1))
                        ready.set()
            ready.set()

        try:
            process = subprocess.Popen(
                command,
                env=self._subprocess_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            reader = threading.Thread(
                target=drain_output,
                name=f"port-forward-{validated_pod}",
                daemon=True,
            )
            reader.start()
            if not ready.wait(timeout=15) or port_box[0] is None:
                detail = "; ".join(output_lines) or "<no output>"
                raise RuntimeError(
                    f"kubectl port-forward to {validated_pod} did not bind within 15s: {detail}"
                )
        except BaseException:
            close()
            raise
        return f"http://127.0.0.1:{port_box[0]}", close

    def pause_kube_scheduler(self, nodes: Sequence[str]) -> None:
        self._require_isolated_kind("kube-scheduler pause")
        validated = [
            self._kind_node_container(node)
            for node in dict.fromkeys(_kube_node_name(node) for node in nodes)
        ]
        if not validated:
            raise ValueError("refusing to pause kube-scheduler on an empty node list")
        action = "pausing kube-scheduler"
        ownership = self._held_public_api_lease(action)
        existing_raw = self._lease_annotation(ownership, PAUSED_SCHEDULER_ANNOTATION)
        existing = (
            _recorded_paused_scheduler_nodes(existing_raw) if existing_raw is not None else []
        )
        merged = [
            self._kind_node_container(node)
            for node in dict.fromkeys([*existing, *validated])
        ]
        record: dict[str, str | None] = {}
        if merged != existing:
            record[PAUSED_SCHEDULER_ANNOTATION] = json.dumps(merged)
        self._renew_lease(ownership, action, record)
        for node in validated:
            _require_ok(
                self._docker_exec(node, "pkill", "-STOP", "-x", "kube-scheduler", timeout=15),
                f"pause kube-scheduler on {node}",
            )

    def resume_kube_scheduler(self, nodes: Sequence[str]) -> None:
        self._require_isolated_kind("kube-scheduler resume")
        validated = list(dict.fromkeys(_kube_node_name(node) for node in nodes))
        action = "resuming kube-scheduler"
        ownership = self._held_public_api_lease(action)
        existing_raw = self._lease_annotation(ownership, PAUSED_SCHEDULER_ANNOTATION)
        existing = (
            _recorded_paused_scheduler_nodes(existing_raw) if existing_raw is not None else []
        )
        self._renew_lease(ownership, action)
        resumed, resume_errors = self._resume_kube_scheduler_processes(validated)
        resumed_set = set(resumed)
        remaining = [node for node in existing if node not in resumed_set]
        updated_value = json.dumps(remaining) if remaining else None
        if updated_value != existing_raw:
            self._renew_lease(
                ownership,
                "updating the paused kube-scheduler record",
                {PAUSED_SCHEDULER_ANNOTATION: updated_value},
            )
        if resume_errors:
            raise resume_errors[0]

    def record_orphaned_run_metadata(self, metadata: Mapping[str, str]) -> None:
        self._require_isolated_kind("orphaned smoke sandbox metadata tracking")
        normalized = _recorded_orphaned_run_metadata(json.dumps([dict(metadata)]))[0]
        action = "recording orphaned smoke sandbox metadata"
        ownership = self._held_public_api_lease(action)
        existing_raw = self._lease_annotation(ownership, ORPHANED_RUN_METADATA_ANNOTATION)
        existing = (
            _recorded_orphaned_run_metadata(existing_raw)
            if existing_raw is not None
            else []
        )
        merged = _recorded_orphaned_run_metadata(json.dumps([*existing, normalized]))
        record: dict[str, str | None] = {}
        if merged != existing:
            record[ORPHANED_RUN_METADATA_ANNOTATION] = json.dumps(merged)
        self._renew_lease(ownership, action, record)

    def clear_orphaned_run_metadata(self, metadata: Mapping[str, str]) -> None:
        self._require_isolated_kind("orphaned smoke sandbox metadata tracking")
        normalized = _recorded_orphaned_run_metadata(json.dumps([dict(metadata)]))[0]
        target_sig = tuple(sorted(normalized.items()))
        action = "clearing orphaned smoke sandbox metadata"
        ownership = self._held_public_api_lease(action)
        existing_raw = self._lease_annotation(ownership, ORPHANED_RUN_METADATA_ANNOTATION)
        existing = (
            _recorded_orphaned_run_metadata(existing_raw)
            if existing_raw is not None
            else []
        )
        remaining = [
            entry for entry in existing if tuple(sorted(entry.items())) != target_sig
        ]
        updated_value = json.dumps(remaining) if remaining else None
        if updated_value != existing_raw:
            self._renew_lease(
                ownership,
                action,
                {ORPHANED_RUN_METADATA_ANNOTATION: updated_value},
            )

    def _resume_kube_scheduler_processes(
        self, nodes: Sequence[str]
    ) -> tuple[list[str], list[Exception]]:
        self._require_isolated_kind("kube-scheduler resume")
        resumed: list[str] = []
        errors: list[Exception] = []
        for node in nodes:
            try:
                container = self._kind_node_container(node)
                result = self._docker_exec(
                    node, "pkill", "-CONT", "-x", "kube-scheduler", timeout=15
                )
                if result.returncode == 0:
                    resumed.append(node)
                    continue
                if result.returncode != 1:
                    _require_ok(result, f"resume kube-scheduler on {node}")
                    resumed.append(node)
                    continue
                # `docker exec` also exits 1 on a paused/stopped container or
                # daemon error, not only when `pkill` matched zero processes
                # (kubelet restarting the static pod). Confirm the node
                # container is running and unpaused, then check `pgrep`'s exact
                # exit status so error statuses (`2`, `127`) never masquerade as
                # "absent" and clear `PAUSED_SCHEDULER_ANNOTATION`.
                inspect = self.executor.run(
                    [
                        "docker",
                        "inspect",
                        "-f",
                        "{{.State.Running}} {{.State.Paused}}",
                        container,
                    ],
                    timeout=15,
                )
                state = _require_ok(
                    inspect, f"inspect Kind node container {container}"
                ).strip()
                if state != "true false":
                    raise RuntimeError(
                        f"cannot confirm kube-scheduler resumed on {node}: "
                        f"container state is {state!r} "
                        f"(pkill detail: {result.detail() or '<no output>'})"
                    )
                probe = self._docker_exec(
                    node,
                    "sh",
                    "-c",
                    'pgrep -x kube-scheduler >/dev/null; printf "rc=%d" "$?"',
                    timeout=15,
                )
                probe_status = _require_ok(
                    probe, f"check kube-scheduler process presence on {node}"
                ).strip()
                if probe_status == "rc=1":
                    resumed.append(node)
                    continue
                if probe_status == "rc=0":
                    _require_ok(
                        self._docker_exec(
                            node, "pkill", "-CONT", "-x", "kube-scheduler", timeout=15
                        ),
                        f"resume restarted kube-scheduler on {node}",
                    )
                    resumed.append(node)
                    continue
                raise RuntimeError(
                    f"kube-scheduler presence check failed on {node} ({probe_status!r}): "
                    f"{probe.detail() or '<no output>'}"
                )
            except (ScenarioTimedOut, SmokeConfigurationError):
                raise
            except Exception as error:  # noqa: BLE001 - try every node before reporting
                errors.append(error)
        return resumed, errors

    def unscheduled_sandbox_pods(self) -> dict[str, str]:
        result = self.kubectl(
            "get",
            "pods",
            "-l",
            SANDBOX_MANAGED_BY_SELECTOR,
            "-o",
            "json",
            timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "list sandbox pods for unscheduled backlog")
        items = json.loads(result.stdout or "{}").get("items", [])
        pods: dict[str, str] = {}
        for item in items:
            if not isinstance(item, Mapping) or not _is_unscheduled_backlog_pod(item):
                continue
            metadata = item.get("metadata") or {}
            name = metadata.get("name")
            if isinstance(name, str) and name:
                labels = metadata.get("labels") or {}
                sandbox_id = labels.get(SANDBOX_ID_LABEL)
                pods[name] = sandbox_id if isinstance(sandbox_id, str) else ""
        return dict(sorted(pods.items()))

    def watch_managed_sandbox_pods(self) -> KubectlPodWatch:
        selector = quote(SANDBOX_MANAGED_BY_SELECTOR, safe="")
        path = f"/api/v1/namespaces/{KIND_SANDBOX_NAMESPACE}/pods?labelSelector={selector}"
        listed = json.loads(
            _require_ok(
                self.kubectl("get", "--raw", path, timeout=15, namespace=KIND_SANDBOX_NAMESPACE),
                "list managed sandbox pods to watch from",
            )
            or "{}"
        )
        resource_version = str((listed.get("metadata") or {}).get("resourceVersion") or "")
        if not resource_version:
            raise RuntimeError("the managed sandbox pod list carried no resourceVersion to watch from")
        return KubectlPodWatch(
            [
                "kubectl",
                "get",
                "--raw",
                f"{path}&watch=true&allowWatchBookmarks=true&resourceVersion={resource_version}&timeoutSeconds=3600",
                "--context",
                self.config.context,
            ],
            initial=[pod for pod in listed.get("items") or [] if isinstance(pod, dict)],
            initial_resource_version=resource_version,
            env=self._subprocess_env(),
        )

    def fence_managed_sandbox_pod_watch(self, pod_name: str) -> int:
        self._require_isolated_kind("managed sandbox pod watch fence")
        pod = _kube_pod_name(pod_name)
        if not pod.startswith("space-sbx-"):
            raise ValueError(f"refusing to annotate a pod that is not a sandbox execution pod: {pod}")
        nonce = secrets.token_hex(8)
        patched = json.loads(
            _require_ok(
                self.kubectl(
                    "annotate",
                    "pod",
                    pod,
                    f"space.pplx.net/smoke-watch-fence={nonce}",
                    "--overwrite",
                    "-o",
                    "json",
                    timeout=15,
                    namespace=KIND_SANDBOX_NAMESPACE,
                ),
                f"annotate {pod} to fence managed sandbox pod watch",
            )
            or "{}"
        )
        rv_raw = str((patched.get("metadata") or {}).get("resourceVersion") or "")
        if not rv_raw.isdigit():
            raise RuntimeError(
                f"annotating {pod} returned non-integer resourceVersion {rv_raw!r}"
            )
        return int(rv_raw)

    # --- admin console ---------------------------------------------------------
    #
    # The admin console scenarios (`space_smoke.console`) read and write
    # through the API the bench's console proxies, as its seeded operator.

    def console_service_get(self, path: str) -> ConsoleServiceResponse:
        self._require_isolated_kind("console service checks")
        if path not in ("/", "/healthz") and not path.startswith("/assets/"):
            raise ValueError("expected a public console path")
        # Use the UI image's own HTTP client so this traverses Service DNS,
        # not a host port-forward. Keep the bundle itself out of test output.
        client = """
const path = process.argv[1];
const response = await fetch('http://space-ui:3000' + path, {
  redirect: 'manual', signal: AbortSignal.timeout(10000),
});
const body = Buffer.from(await response.arrayBuffer());
console.log(JSON.stringify({
  status: response.status, content_type: response.headers.get('content-type') || '',
  size: body.length, text: path.startsWith('/assets/') ? '' : body.toString(),
}));
"""
        result = self.kubectl(
            "exec", "deployment/space-ui", "--", "node", "--input-type=module", "-e", client, path,
            timeout=20,
        )
        return ConsoleServiceResponse(**json.loads(_require_ok(result, f"read console Service {path}")))

    def console_url(self) -> str:
        self._require_isolated_kind("admin console scenarios")
        url = self.environment.get("SPACE_SMOKE_CONSOLE_URL") or "http://127.0.0.1:3000"
        if urlsplit(url).hostname not in {"localhost", "127.0.0.1"}:
            raise SmokeConfigurationError("the admin console scenarios drive only the bench's own console")
        return url

    def console_operator_login(self) -> tuple[str, str]:
        return "root@local", self.environment.get("SPACE_CONSOLE_PASSWORD") or "password"

    def console_sandbox(self, sandbox_id: str) -> DurableLifecycleSandbox:
        from space_smoke.native import NativeConfig, NativeSandboxFactory

        self._require_isolated_kind("console sandbox execution")
        factory = NativeSandboxFactory(NativeConfig(
            api_url=self.config.api_url,
            data_plane_url=self.environment.get("ECW_DATA_PLANE_BASE_URL", self.config.data_plane_url),
            token=self._admin_token(),
            template="seed",
        ))
        return factory.connect(sandbox_id)

    def console_runtime_version(self, sandbox_id: str) -> str:
        self._require_isolated_kind("console runtime inspection")
        sandbox_id = _sql_uuid(sandbox_id.removeprefix("sbx_"))
        live_pods = [
            pod for pod in self.sandbox_pods(sandbox_id)
            if not pod.deleting and pod.phase == "Running" and pod.node_name
        ]
        node_name = live_pods[0].node_name if len(live_pods) == 1 else None
        response = self.console_api("GET", f"/admin/api/v1/sandboxes/{sandbox_id}")
        pid = response.body.get("pid") if isinstance(response.body, dict) else None
        if node_name is None or not isinstance(pid, int) or pid <= 0:
            raise SmokeConfigurationError("the console sandbox has no running runtime identity")
        result = self._node_shell_exec(
            node_name, f"/proc/{pid}/exe --version", timeout=15
        )
        return _require_ok(
            result, "inspect the running sandbox runtime executable"
        ).split("\n", 1)[0].strip()

    def console_api(
        self,
        method: str,
        path: str,
        body: Mapping[str, object] | None = None,
        *,
        idempotency_key: str | None = None,
        if_match: int | None = None,
        timeout: float | None = None,
    ) -> ConsoleApiResponse:
        self._require_isolated_kind("admin console scenarios")
        if not path.startswith(("/admin/api/v1/", "/auth/v1/")):
            raise ValueError(f"the console API is /admin/api/v1 and /auth/v1, not {path}")
        deadline = None if timeout is None else time.monotonic() + timeout
        token = self._console_token
        if token is None:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SmokeConfigurationError(f"console API {method} {path.split('?', 1)[0]} timed out")
                token = self._admin_token(timeout=remaining)
            else:
                token = self._admin_token()
            self._console_token = token
        headers = {"Authorization": "Bearer " + token}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        if if_match is not None:
            headers["If-Match"] = str(int(if_match))
        request = Request(
            self.config.api_url.rstrip("/") + path,
            method=method,
            headers=headers,
            data=None if body is None else json.dumps(body).encode(),
        )
        request_timeout = 30.0
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SmokeConfigurationError(f"console API {method} {path.split('?', 1)[0]} timed out")
            request_timeout = min(request_timeout, remaining)
        try:
            try:
                response = _open_with_deadline(
                    request, timeout=request_timeout, deadline=deadline
                )
            except HTTPError as error:
                response = error
            with response:
                status = int(response.code if isinstance(response, HTTPError) else response.status)
                raw = cast(bytes, response.read())
        except (OSError, HTTPException):
            # Authentication and transport exceptions may contain the token.
            raise SmokeConfigurationError(f"console API {method} {path.split('?', 1)[0]} failed") from None
        try:
            parsed: Any = json.loads(raw) if raw else None
        except ValueError:
            parsed = raw.decode(errors="replace")[:500]
        return ConsoleApiResponse(status, parsed)

    # --- late probe cleanup ---------------------------------------------------
    #
    # A limiter probe's create can answer after the sweep moved past it, and
    # after teardown deleted the run's ECW key, so the late reap goes through
    # the admin API with the bench's admin bearer instead.

    def admin_force_delete_sandbox(
        self, sandbox_id: str, *, timeout: float | None = None
    ) -> bool:
        """Drive the admin `:force-delete` of one sandbox; whether it's done.

        Done is a sandbox already gone or a delete operation that succeeded;
        a queued or running one answers `False` for the caller to poll again.
        The admin route queues another delete for each new idempotency key:
        unlike the ECW DELETE it doesn't join one already active. So one key
        per sandbox is reserved before the first POST and shared by every
        caller and by a retry whose reply was lost, which the route answers
        with the operation already queued under it. Only an operation that
        ended failed, canceled or expired gets a fresh key and a new delete.
        """

        deadline = None if timeout is None else time.monotonic() + timeout

        def call_console(
            method: str, path: str, *, idempotency_key: str | None = None
        ) -> ConsoleApiResponse:
            if deadline is None:
                return self.console_api(method, path, idempotency_key=idempotency_key)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SmokeConfigurationError(f"admin force-delete timed out on {method} {path}")
            return self.console_api(
                method, path, idempotency_key=idempotency_key, timeout=remaining
            )

        target = _sql_uuid(sandbox_id.removeprefix("sbx_"))
        with self._late_reap_lock:
            entry = self._late_reap_deletes.setdefault(
                target, {"key": str(uuid.uuid4()), "operation": ""}
            )
            operation = entry["operation"]
        if operation:
            answer = call_console(
                "GET", f"/admin/api/v1/operations/{quote(operation, safe='')}"
            )
            state = answer.body.get("state") if isinstance(answer.body, dict) else None
            terminal_error_code = (
                answer.body.get("terminal_error_code")
                if isinstance(answer.body, dict)
                else None
            )
            if answer.status == 200 and (
                state == "succeeded"
                or (state == "failed" and terminal_error_code == "not_found")
            ):
                # Kept: a later call answers done from it instead of reserving
                # a fresh key and queueing a delete the row may not reflect yet;
                # `:force-delete` on an already-deleted row queues an operation
                # that fails with `terminal_error_code == "not_found"`.
                return True
            if answer.status == 200 and state in ("queued", "running"):
                return False
            if answer.status == 200 and state in ("failed", "canceled", "expired"):
                with self._late_reap_lock:
                    if self._late_reap_deletes.get(target) is entry:
                        entry = {"key": str(uuid.uuid4()), "operation": ""}
                        self._late_reap_deletes[target] = entry
                    else:
                        entry = self._late_reap_deletes.setdefault(
                            target, {"key": str(uuid.uuid4()), "operation": ""}
                        )
            elif answer.status != 404:
                raise SmokeConfigurationError(
                    f"admin operation read answered HTTP {answer.status}"
                )
        answer = call_console(
            "POST",
            f"/admin/api/v1/sandboxes/{target}:force-delete",
            idempotency_key=entry["key"],
        )
        if answer.status == 404:
            with self._late_reap_lock:
                self._late_reap_deletes.pop(target, None)
            return True
        if answer.status not in (200, 202):
            raise SmokeConfigurationError(f"admin force-delete answered HTTP {answer.status}")
        operation_id = answer.body.get("operation_id") if isinstance(answer.body, dict) else None
        if isinstance(operation_id, str) and operation_id:
            with self._late_reap_lock:
                entry["operation"] = operation_id
        return False

    def admin_force_delete_matching(
        self,
        metadata: Mapping[str, str],
        *,
        max_pages: int = 20,
        timeout: float | None = None,
    ) -> list[str]:
        """Force-delete every live sandbox whose metadata holds each pair, and
        return those whose delete is queued but not yet confirmed done.

        The admin list has no metadata filter, so each page is matched here, as
        the ECW list's JSONB containment would: every given key, string-equal.
        Every match is attempted, including those found before a page failed;
        an incomplete scan, else the first delete failure, is raised after as
        `AdminReapIncomplete`, carrying the ids still pending.
        """

        deadline = None if timeout is None else time.monotonic() + timeout
        matched: list[str] = []
        scan_error: SmokeConfigurationError | None = None
        cursor = ""
        try:
            for _ in range(max_pages):
                query = urlencode({"cursor": cursor, "limit": 1000})
                if deadline is None:
                    answer = self.console_api("GET", f"/admin/api/v1/sandboxes?{query}")
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise SmokeConfigurationError("admin sandbox list timed out")
                    answer = self.console_api(
                        "GET", f"/admin/api/v1/sandboxes?{query}", timeout=remaining
                    )
                if answer.status != 200 or not isinstance(answer.body, dict):
                    raise SmokeConfigurationError(
                        f"admin sandbox list answered HTTP {answer.status}"
                    )
                for row in answer.body.get("sandboxes") or []:
                    if not isinstance(row, dict) or row.get("status") == "deleted":
                        continue
                    stored = row.get("metadata")
                    if isinstance(stored, dict) and all(
                        stored.get(key) == value for key, value in metadata.items()
                    ):
                        matched.append(str(row["id"]))
                next_cursor = answer.body.get("next_cursor")
                if not isinstance(next_cursor, str) or not next_cursor:
                    break
                cursor = next_cursor
            else:
                raise SmokeConfigurationError(
                    f"admin sandbox list ran past {max_pages} pages while matching run metadata"
                )
        except SmokeConfigurationError as error:
            # The pages already read still name sandboxes of this run: delete
            # those before reporting, or a page that keeps failing would keep
            # them alive across every rescan.
            scan_error = error
        # Every match is attempted before a failure is reported: one sandbox
        # whose delete keeps failing must not keep the rest alive. A row whose
        # delete went through stops matching once it reads deleted, so a
        # rescan retries only what is still live.
        first_error: Exception | None = None
        pending: list[str] = []
        for index, sandbox_id in enumerate(matched):
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    pending.extend(matched[index:])
                    first_error = first_error or SmokeConfigurationError(
                        "admin matched force-delete timed out"
                    )
                    break
            try:
                done = (
                    self.admin_force_delete_sandbox(sandbox_id)
                    if deadline is None
                    else self.admin_force_delete_sandbox(sandbox_id, timeout=remaining)
                )
                if not done:
                    pending.append(sandbox_id)
            except Exception as error:  # noqa: BLE001 - finish the other deletes first
                # Its outcome is unknown, and its reserved key makes a retry safe.
                pending.append(sandbox_id)
                first_error = first_error or error
        # Either failure carries what is still pending, so the caller polls the
        # deletes this call queued even though it raised.
        if scan_error is not None:
            raise AdminReapIncomplete(
                f"run-metadata scan incomplete after {len(matched)} match(es): {scan_error}",
                pending,
            ) from scan_error
        if first_error is not None:
            raise AdminReapIncomplete(f"a matched delete failed: {first_error}", pending) from first_error
        return pending

    # --- node drain ----------------------------------------------------------

    def _admin_token(self, *, timeout: float | None = None) -> str:
        """The kind admin bearer: the CI token file, else the seeded root@local login."""

        token_file = self.environment.get("SPACE_SMOKE_KIND_ADMIN_TOKEN_FILE")
        if token_file:
            token = Path(token_file).read_text().strip()
            if token:
                return token
        self._require_isolated_kind("admin login")
        request = Request(
            self.config.api_url.rstrip("/") + "/auth/v1/sessions",
            data=json.dumps(
                {
                    "email": "root@local",
                    "password": self.environment.get("SPACE_CONSOLE_PASSWORD") or "password",
                }
            ).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        if timeout is not None and timeout <= 0:
            raise SmokeConfigurationError("kind admin login timed out")
        login_timeout = 15.0 if timeout is None else min(15.0, timeout)
        login_deadline = None if timeout is None else time.monotonic() + login_timeout
        try:
            with _open_with_deadline(
                request, timeout=login_timeout, deadline=login_deadline
            ) as response:
                raw = cast(bytes, response.read())
            payload = json.loads(raw)
        except (HTTPError, URLError, OSError, HTTPException, ValueError):
            raise SmokeConfigurationError("kind admin login failed") from None
        token = payload.get("token") if isinstance(payload, dict) else None
        if not isinstance(token, str) or not token:
            raise SmokeConfigurationError("kind admin login returned no token")
        return token

    def _admin_request(
        self,
        method: str,
        resource: str,
        *,
        body: Any = None,
        idempotency_key: str | None = None,
        timeout: float = 20,
    ) -> tuple[int, Any, bytes]:
        """`method /admin/api/v1/<resource>` on the isolated Kind API: its
        status, headers and body, whatever the status. The opener bypasses
        proxies and refuses redirects, so the admin bearer goes only to the
        loopback API; a redirect is answered as its 3xx. A failed transport
        raises."""

        self._require_isolated_kind("admin API calls")
        headers = {"Authorization": "Bearer " + self._admin_token()}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        request = Request(
            self.config.api_url.rstrip("/") + "/admin/api/v1/" + resource,
            method=method,
            headers=headers,
            data=None if body is None else json.dumps(body).encode(),
        )
        try:
            with _URL_OPEN(request, timeout=timeout) as response:
                return int(response.status), response.headers, response.read()
        except HTTPError as error:
            with error:
                return int(error.code), error.headers, error.read()
        except (URLError, OSError):
            raise RuntimeError(f"admin {method} {resource} failed") from None

    def _admin_answer(
        self,
        method: str,
        resource: str,
        *,
        body: Any = None,
        idempotency_key: str | None = None,
        timeout: float = 20,
    ) -> CallAnswer:
        """An admin call answered as it came, for a caller that judges it."""

        return _call_answer(
            *self._admin_request(
                method, resource, body=body, idempotency_key=idempotency_key, timeout=timeout
            )
        )

    def _admin(
        self, method: str, resource: str, *, expect: Collection[int], body: Any = None, timeout: float = 20
    ) -> Any:
        status, _, raw = self._admin_request(method, resource, body=body, timeout=timeout)
        if status not in expect:
            raise RuntimeError(f"admin {method} {resource} returned HTTP {status}")
        return json.loads(raw) if raw else None

    def admin_nodes(self) -> list[AdminNodeView]:
        listing = self._admin("GET", "nodes", expect=(200,))
        if not isinstance(listing, list):
            raise RuntimeError("admin nodes listing was not an array")
        nodes = []
        for item in listing:
            if not isinstance(item, dict):
                continue
            active = item.get("sandboxes_active")
            phase = item.get("drain_phase")
            mode = item.get("drain_mode")
            engine = item.get("drain_engine")
            group_id = item.get("node_group_id")
            nodes.append(
                AdminNodeView(
                    id=str(item.get("id", "")),
                    k8s_node_name=str(item.get("k8s_node_name") or ""),
                    drain_phase=phase if isinstance(phase, str) else None,
                    drain_mode=mode if isinstance(mode, str) else None,
                    sandboxes_active=active if isinstance(active, int) else None,
                    drain_last_error=(
                        item["drain_last_error"]
                        if isinstance(item.get("drain_last_error"), str)
                        else None
                    ),
                    drain_engine=engine if isinstance(engine, str) else None,
                    node_group_id=group_id if isinstance(group_id, str) and group_id else None,
                )
            )
        return nodes

    def drain_node_default_mode(self, node_id: str) -> None:
        self._admin("POST", f"nodes/{quote(_sql_uuid(node_id), safe='')}:drain", expect=(200, 202))

    def drain_node_forced(self, node_id: str) -> None:
        self._admin(
            "POST",
            f"nodes/{quote(_sql_uuid(node_id), safe='')}:drain",
            expect=(200, 202),
            body={"mode": "forced"},
        )

    def undrain_node(self, node_id: str) -> None:
        self._admin("POST", f"nodes/{quote(_sql_uuid(node_id), safe='')}:undrain", expect=(200, 202))

    def drain_node_v2(self, node_id: str, *, hold_seconds: int) -> None:
        if not 0 <= hold_seconds <= 86400:
            raise ValueError(f"refusing a drain hold of {hold_seconds}s")
        self._admin(
            "POST",
            f"nodes/{quote(_sql_uuid(node_id), safe='')}:drain",
            expect=(200, 202),
            body={"engine": "v2", DRAIN_HOLD_FIELD: hold_seconds},
        )

    def drain_node_answer(self, node_id: str, body: Mapping[str, object]) -> CallAnswer:
        return self._admin_answer(
            "POST", f"nodes/{quote(_sql_uuid(node_id), safe='')}:drain", body=dict(body)
        )

    def force_upload_answer(self, node_id: str) -> CallAnswer:
        return self._admin_answer(
            "POST", f"nodes/{quote(_sql_uuid(node_id), safe='')}:force-upload-local-snapshots"
        )

    _ADMIN_SANDBOX_ACTIONS = frozenset({"stop", "kill"})

    def admin_sandbox_action_answer(self, sandbox_id: str, action: str) -> CallAnswer:
        if action not in self._ADMIN_SANDBOX_ACTIONS:
            raise ValueError(f"unsupported admin sandbox action {action!r}")
        return self._admin_answer(
            "POST",
            f"sandboxes/sbx_{_sql_uuid(sandbox_id.removeprefix('sbx_'))}:force-{action}",
            idempotency_key=f"space-smoke-force-{action}-{secrets.token_hex(8)}",
        )

    def admin_operation(self, operation_id: str) -> dict[str, Any]:
        payload = self._admin("GET", f"operations/{quote(operation_id, safe='')}", expect=(200,))
        if not isinstance(payload, dict):
            raise RuntimeError("the admin operation response was not an object")
        return payload

    def admin_node_drain(self, node_id: str) -> dict[str, Any] | None:
        node = self._admin("GET", f"nodes/{quote(_sql_uuid(node_id), safe='')}", expect=(200,))
        if not isinstance(node, dict):
            raise RuntimeError("the admin node response was not an object")
        view = node.get(DRAIN_VIEW_FIELD)
        return view if isinstance(view, dict) else None

    def drain_started_at(self, node_id: str) -> int | None:
        out = self._psql(
            "SELECT COALESCE(floor(extract(epoch FROM drain_started_at))::bigint::text, '')"
            f" FROM nodes WHERE id = '{_sql_uuid(node_id)}';",
            action="read the node's drain_started_at",
        ).strip()
        return int(out) if out else None

    def drain_v2_status(self, node_id: str) -> DrainV2Status | None:
        row = self._psql(
            "SELECT COALESCE(drain_engine, ''), COALESCE(drain_status::TEXT, '') "
            f"FROM nodes WHERE id = '{_sql_uuid(node_id)}'",
            action="read the node's v2 drain columns",
        )
        if not row:
            return None
        engine, _, status = row.partition("|")
        return DrainV2Status(
            engine=engine.strip() or None,
            status=json.loads(status) if status.strip() else None,
        )

    def terminate_node(self, node_id: str) -> int:
        return self._admin_answer(
            "POST", f"nodes/{quote(_sql_uuid(node_id), safe='')}:terminate"
        ).status

    def drain_v2_preview(self, node_id: str) -> dict[str, Any]:
        resource = f"nodes/{quote(_sql_uuid(node_id), safe='')}/drain-v2-preview"
        # The API bounds a preview at 60 s once it has authorized the caller,
        # its reads and the node call together; wait longer, so its own
        # answer arrives first. A node busy with another drain call is
        # contention, not an answer: ask again after its `Retry-After`.
        give_up_at = time.monotonic() + PREVIEW_BUSY_RETRY_SECONDS
        while True:
            status, headers, raw = self._admin_request("GET", resource, timeout=75)
            if status < 300:
                try:
                    body = json.loads(raw or b"null")
                except ValueError:
                    body = None
                if not isinstance(body, dict):
                    raise RuntimeError("the admin drain preview was not an object")
                return body
            detail = raw[:2000].decode(errors="replace")
            retry_after = _preview_busy_retry_after(status, headers, detail)
            if retry_after is not None and time.monotonic() + retry_after < give_up_at:
                time.sleep(retry_after)
                continue
            try:
                reason = json.loads(raw or b"null").get("reason")
            except (ValueError, AttributeError):
                reason = None
            raise DrainPreviewRefused(status, reason if isinstance(reason, str) else None, detail)

    def plant_orphan_cache_dir(self, node_name: str, sandbox_id: str) -> str:
        path = f"{SANDBOX_CACHE_ROOT}/{uuid.UUID(sandbox_id)}"
        _require_ok(
            self._docker_exec(node_name, "mkdir", path),
            f"plant an orphan cache directory on {node_name}",
        )
        return path

    def remove_orphan_cache_dir(self, node_name: str, sandbox_id: str) -> None:
        canonical = str(uuid.UUID(sandbox_id))
        # sandbox-manager's inventory makes a quarantined row of a cache
        # directory no row owns; that row is the plant's as well. Refused for
        # an id the cluster knows, which no planted one is.
        if self.node_sandbox_state(node_name, canonical) is not None:
            if self._psql(
                SANDBOX_LIVE_SQL.format(sandbox_id=canonical), action="probe sandbox liveness"
            ).strip():
                raise SmokeConfigurationError(
                    f"sandbox {canonical} exists on the cluster; its row on {node_name} is not a plant's"
                )
            _require_ok(
                self._node_shell_exec(
                    node_name, f"space-sbxmgr delete --blocking {canonical}", timeout=180
                ),
                f"delete the planted sandbox's quarantined row on {node_name}",
            )
        path = shlex.quote(f"{SANDBOX_CACHE_ROOT}/{canonical}")
        # `rmdir`: only the empty directory the plant made, never a real one.
        _require_ok(
            self._docker_exec(node_name, "sh", "-c", f"test ! -e {path} || rmdir {path}"),
            f"remove the planted cache directory on {node_name}",
        )

    def node_tombstoned(self, node_id: str) -> bool:
        out = self._psql(
            "SELECT count(*) FROM node_k8s_tombstones"
            f" WHERE node_id = '{_sql_uuid(node_id)}';",
            action="read the node's tombstone",
        )
        return out.strip() != "0"

    def set_drain_keep(self, node_name: str, value: str) -> None:
        self._require_isolated_kind("drain-keep override")
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,63}", value):
            raise ValueError(f"refusing drain-keep value {value!r}")
        node = _kube_node_name(node_name)
        _require_ok(
            self.kubectl(
                "annotate", "node", node, f"{DRAIN_KEEP_ANNOTATION}={value}", "--overwrite", timeout=30
            ),
            f"set the drain-keep override on {node}",
        )

    def clear_drain_keep(self, node_name: str) -> None:
        node = _kube_node_name(node_name)
        _require_ok(
            self.kubectl("annotate", "node", node, f"{DRAIN_KEEP_ANNOTATION}-", "--overwrite", timeout=30),
            f"clear the drain-keep override on {node}",
        )

    def kube_node_unschedulable(self, node_name: str) -> bool:
        node = _kube_node_name(node_name)
        value = _require_ok(
            self.kubectl("get", "node", node, "-o", "jsonpath={.spec.unschedulable}", timeout=15),
            f"read unschedulable of {node}",
        ).strip()
        return value == "true"

    def kube_node_exists(self, node_name: str) -> bool:
        node = _kube_node_name(node_name)
        return self.kubectl("get", "node", node, "-o", "name", timeout=15).returncode == 0

    def sandbox_placements(self, sandbox_ids: Sequence[str]) -> dict[str, tuple[str, str | None]]:
        rows = self._psql(
            "SELECT id, lifecycle, coalesce(active_node_id::text, '') FROM sandboxes"
            f" WHERE id IN ({_sql_uuid_list(sandbox_ids)});\n",
            action="read the sandboxes' lifecycles and nodes",
        )
        placements: dict[str, tuple[str, str | None]] = {}
        for line in rows.splitlines():
            if line.strip():
                sandbox_id, lifecycle, node = (part.strip() for part in line.split("|", 2))
                placements[sandbox_id] = (lifecycle, node or None)
        return placements

    def sandbox_residency(self, sandbox_id: str) -> SandboxResidency:
        row = self._psql(
            SANDBOX_RESIDENCY_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read sandbox residency",
        )
        if not row:
            raise RuntimeError(f"sandbox {sandbox_id} has no sandboxes row")
        lifecycle, _, node = row.partition("|")
        return SandboxResidency(lifecycle=lifecycle.strip(), active_node_id=node.strip() or None)

    def network_policy_state(self, sandbox_id: str) -> Mapping[str, str]:
        node = self.sandbox_node_name(sandbox_id)
        if node is None:
            return {"error": "sandbox has no active node"}
        result = self._node_shell_exec(
            node,
            f"timeout 10s space-sbxmgr network-state {shlex.quote(_sql_uuid(sandbox_id))}",
            timeout=15,
        )
        if result.returncode != 0:
            return {"node": node, "error": result.stderr[-1000:], "exit_code": str(result.returncode)}
        fields = dict(
            (key.strip(), value.strip())
            for line in result.stdout.splitlines()
            for key, separator, value in [line.partition(":")]
            if separator and key in {"state", "installed_policy_ref", "interception_readiness"}
        )
        return {"node": node, **fields}

    def sandbox_node_name(self, sandbox_id: str) -> str | None:
        sandbox = self._admin(
            "GET", f"sandboxes/sbx_{quote(_sql_uuid(sandbox_id), safe='')}", expect=(200,)
        )
        node = sandbox.get("active_node") if isinstance(sandbox, dict) else None
        name = node.get("name") if isinstance(node, dict) else None
        return name if isinstance(name, str) and name else None

    def pin_namespace_pod_count(self) -> int:
        self._require_isolated_kind("namespace pod-count quota")
        # `kubectl get pods` over-counts: the quota charges only non-terminal
        # pods, and a naive count includes terminal ones (Completed seed-publish
        # and migrate Jobs, when sandboxes shared the control-plane namespace —
        # the first attempt pinned 16 against a real usage of 14 and admitted
        # the POST — and finished sandbox pods here). Create the quota with a wide
        # cap, let the controller report what it actually charges, then pin the
        # cap to exactly that number.
        wide = (
            "apiVersion: v1\nkind: ResourceQuota\n"
            f"metadata:\n  name: {POD_CAP_QUOTA_NAME}\n  namespace: {KIND_SANDBOX_NAMESPACE}\n"
            'spec:\n  hard:\n    pods: "10000"\n'
        )
        _require_ok(
            self.kubectl(
                "apply", "-f", "-", input_text=wide, timeout=30, namespace=KIND_SANDBOX_NAMESPACE
            ),
            "apply the pod-count quota",
        )
        deadline = time.monotonic() + 60
        while True:
            used = self.kubectl(
                "get", "resourcequota", POD_CAP_QUOTA_NAME,
                "-o", "jsonpath={.status.used.pods}", timeout=15,
                namespace=KIND_SANDBOX_NAMESPACE,
            )
            value = used.stdout.strip() if used.returncode == 0 else ""
            if value.isdigit():
                break
            if time.monotonic() > deadline:
                raise RuntimeError("the pod-count quota never reported usage")
            time.sleep(1)
        count = int(value)
        pinned = wide.replace('pods: "10000"', f'pods: "{count}"')
        _require_ok(
            self.kubectl(
                "apply", "-f", "-", input_text=pinned, timeout=30, namespace=KIND_SANDBOX_NAMESPACE
            ),
            "pin the pod-count quota",
        )
        # Admission reads the quota's status; wait until the pinned hard value
        # is reflected there so the next POST is refused, not admitted.
        deadline = time.monotonic() + 60
        while True:
            hard = self.kubectl(
                "get", "resourcequota", POD_CAP_QUOTA_NAME,
                "-o", "jsonpath={.status.hard.pods}", timeout=15,
                namespace=KIND_SANDBOX_NAMESPACE,
            )
            if hard.returncode == 0 and hard.stdout.strip() == str(count):
                return count
            if time.monotonic() > deadline:
                raise RuntimeError("the pinned pod-count quota never reached status.hard")
            time.sleep(1)

    def lift_namespace_pod_cap(self) -> None:
        result = self.kubectl(
            "delete", "resourcequota", POD_CAP_QUOTA_NAME, "--ignore-not-found", timeout=30,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "delete the pod-count quota")

    def paused_capture_retention(
        self, cancel_and_confirm: Callable[[], None]
    ) -> PausedCaptureRetention:
        """Capture the Lease and standing value before arming the run's cleanup."""
        self._require_isolated_kind("paused capture retention")
        if self._paused_capture_cleanup is not None:
            raise SmokeConfigurationError("a capture drain already holds the worker-cordon Lease")
        ownership = self._cordon_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError("paused capture retention needs the worker-cordon Lease")
        daemonset = f"space-{NODE_SANDBOX_MANAGER}"
        key = CAPTURE_RETENTION_KEY
        standing = self._daemonset_env_literal(daemonset, NODE_SANDBOX_MANAGER, key)
        restore_setting = f"restore {key} to {standing!r} on {daemonset}"
        cleanup = _PausedCaptureCleanup(ownership, restore_setting, standing, secrets.token_hex(16))
        write_dispatched = False
        enabled = False
        successor: tuple[str, str] | None = None
        insert_confirmed = False
        needs_unseal = False

        def note_dispatch() -> None:
            nonlocal write_dispatched
            write_dispatched = True

        def verify_workers(value: str | None) -> None:
            if any(
                self._node_service_env(node, NODE_SANDBOX_MANAGER, key).get(key) != value
                for node in self.sandbox_pool_nodes()
            ):
                raise RuntimeError("worker sandbox-manager did not take the capture setting")

        def apply(value: str | None) -> None:
            self._set_daemonset_env(
                {daemonset: value},
                NODE_SANDBOX_MANAGER,
                key,
                ownership=ownership,
                what="worker sandbox-manager",
                on_dispatch=note_dispatch,
            )
            verify_workers(value)

        def enable() -> None:
            nonlocal enabled
            if self._paused_capture_cleanup is not None:
                raise SmokeConfigurationError("capture cleanup is already armed")
            # No worker write, including a compensating one, on a lost arm reply.
            self._renew_lease(ownership, "recording pending capture cleanup", cleanup.arm)
            self._paused_capture_cleanup = cleanup
            apply("true")
            enabled = True

        def require_ready() -> None:
            if self._paused_capture_cleanup is not cleanup or not enabled:
                raise SmokeConfigurationError("capture retention is not enabled by this run")
            if successor is not None or needs_unseal:
                raise RuntimeError("the previous capture drain has not cleared")

        def arm_recovery() -> None:
            nonlocal needs_unseal
            require_ready()
            self._renew_lease(ownership, "starting the recovery drain")
            needs_unseal = True
            cleanup.remaining = f"confirm undrain and unseal; then {restore_setting}"

        def arm_refusal(sandbox_id: str) -> None:
            nonlocal successor, needs_unseal, insert_confirmed
            require_ready()
            sandbox = _sql_uuid(sandbox_id)
            pod = f"smoke-inactive-{secrets.token_hex(12)}"
            self._renew_lease(ownership, "seeding an inactive successor")
            # Even if the INSERT reply is lost, remove only this run's row.
            successor = sandbox, pod
            insert_confirmed = False
            remove = f"remove synthetic successor {pod} for {sandbox}; then {restore_setting}"
            cleanup.remaining = remove
            result = self._psql(
                f"""INSERT INTO sandbox_k8s_executions
                    (sandbox_id, generation, pod_name, pod_namespace, state, active,
                     pod_materialized_at, terminated_at)
                    SELECT sandbox_id, generation + 1, '{pod}', pod_namespace, 'replaced', false,
                           now(), now()
                    FROM sandbox_k8s_executions
                    WHERE sandbox_id = '{sandbox}' AND active AND pod_uid IS NOT NULL
                    RETURNING pod_name;""",
                action="seed an inactive successor to refuse the resident's capture",
            )
            insert_confirmed = True
            if pod not in result.splitlines():
                raise RuntimeError("no materialized active resident to supersede")
            self._renew_lease(ownership, "starting the capture drain")
            needs_unseal = True
            cleanup.remaining = f"confirm undrain and unseal before attempting to {remove}"

        def clear_fault() -> None:
            nonlocal needs_unseal, successor
            try:
                if needs_unseal:
                    self._renew_lease(ownership, "cancelling the capture drain")
                    cancel_and_confirm()
                    needs_unseal = False
                    cleanup.remaining = restore_setting
                if successor is None:
                    return
                sandbox, pod = successor
                # Removing the successor lets the original registration through.
                remove = f"remove synthetic successor {pod} for {sandbox}"
                cleanup.remaining = f"{remove}; then {restore_setting}"
                self._renew_lease(ownership, remove)
                identity = f"sandbox_id = '{sandbox}' AND pod_name = '{pod}'"
                removed = self._psql(
                    f"""DELETE FROM sandbox_k8s_executions
                        WHERE {identity} AND NOT active AND state = 'replaced' AND pod_uid IS NULL
                        RETURNING pod_name;""",
                    action="remove only the synthetic inactive successor",
                )
                # An unanswered INSERT can still commit after an empty read.
                # After a lost DELETE reply check even rows outside its guard.
                if pod not in removed.splitlines() and (
                    not insert_confirmed
                    or self._psql(
                        f"SELECT count(*) FROM sandbox_k8s_executions WHERE {identity};",
                        action="verify the synthetic successor is absent",
                    ).strip()
                    != "0"
                ):
                    raise RuntimeError(f"could not confirm cleanup: {remove}")
                successor = None
                cleanup.remaining = restore_setting
            except Exception as error:
                raise RuntimeError(
                    f"{error}; retention left enabled; cleanup outstanding: {cleanup.remaining}"
                ) from error

        def restore() -> None:
            nonlocal enabled
            if self._paused_capture_cleanup is None:
                return  # enable never got past the Lease patch
            if self._paused_capture_cleanup is not cleanup or self._cordon_lease_ownership is not ownership:
                raise SmokeConfigurationError("the capture run lost its worker-cordon Lease")
            clear_fault()
            try:
                if not enabled and not write_dispatched:
                    # A failed pre-write Lease renewal needs verification, not a compensating write.
                    verify_workers(standing)
                else:
                    # A timed-out enable can still arrive after a no-op restore.
                    if not enabled and self._daemonset_env_literal(daemonset, NODE_SANDBOX_MANAGER, key) != "true":
                        raise RuntimeError("capture setting write has an unknown outcome")
                    enabled = True
                    apply(standing)
                if self._daemonset_env_literal(daemonset, NODE_SANDBOX_MANAGER, key) != standing:
                    raise RuntimeError(f"{daemonset} did not restore {key}")
                self._renew_lease(ownership, "clearing confirmed capture cleanup", cleanup.disarm)
            except Exception as error:
                raise RuntimeError(f"{error}; cleanup outstanding: {restore_setting}") from error
            self._paused_capture_cleanup = None

        return PausedCaptureRetention(enable, arm_refusal, arm_recovery, clear_fault, restore)

    def set_suspend_handoff_fault(self, placement: SandboxPodPlacement, stage: str | None) -> None:
        """Arm only the fixture's VM. Its cache directory also owns the marker's lifetime."""
        path = f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(placement.sandbox_id)}/.smoke-suspend-handoff"
        if stage is None:
            script = f"rm -f -- {path}"
        else:
            if stage not in ("before", "after") or self.sandbox_pod_placement(placement.sandbox_id) != placement:
                raise SmokeConfigurationError("refusing a handoff fault without the original pod")
            script = f"set -C; printf %s {stage} > {path} && chmod 644 {path}"
        _require_ok(self._node_shell_exec(placement.node_name, script, timeout=20), "set suspend handoff fault")

    def suspend_pin(self, node_name: str, sandbox_id: str) -> str:
        path = f"{SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/snapshot/snapshot.json"
        result = self._node_shell_exec(node_name, f"cat {path}", timeout=30)
        if result.returncode:
            raise RuntimeError("could not read the resident's published snapshot")
        metadata = json.loads(result.stdout)
        if metadata["sandbox_id"] != sandbox_id:
            raise RuntimeError("the published snapshot belongs to another resident")
        if metadata["artifact_kind"] != "full" or metadata["artifact_origin"] != "suspend":
            raise RuntimeError("expected a full suspend artifact")
        return _sql_uuid(metadata["local_artifact_id"])

    def published_suspend(self, node_name: str, sandbox_id: str) -> PublishedSuspend:
        pin = self.suspend_pin(node_name, sandbox_id)
        record = self._node_shell_exec(node_name, f"cat {SANDBOX_CACHE_ROOT}/{_sql_uuid(sandbox_id)}/snapshot/capture.json", timeout=30)
        refusal = json.loads(_require_ok(record, "read the resident's capture record"))
        if refusal["local_artifact_id"] != pin or refusal.get("written_at_capture") is not True:
            raise RuntimeError("the published suspend lacks matching capture-time provenance")
        generation = refusal["execution_generation"]
        active = [row.generation for row in self.sandbox_executions(sandbox_id) if row.active]
        if type(generation) is not int or active != [generation]:
            raise RuntimeError("the capture does not belong to the active resident")
        return PublishedSuspend(
            pin, generation, refusal.get("registration_superseded") is True
        )

    def sandbox_executions(self, sandbox_id: str) -> list[ExecutionRow]:
        rows = self._psql(
            SANDBOX_EXECUTIONS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list sandbox execution rows",
        )
        executions: list[ExecutionRow] = []
        for line in rows.splitlines():
            if not line.strip():
                continue
            generation, state, active, pod_name = line.split("|", 3)
            executions.append(
                ExecutionRow(
                    generation=int(generation),
                    state=state,
                    active=active.strip() == "t",
                    pod_name=pod_name,
                )
            )
        return executions

    def sandbox_pods(self, sandbox_id: str) -> list[SandboxPodView]:
        result = self.kubectl(
            "get", "pods", "-l", f"{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}",
            "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "list sandbox pods")
        pods = [_sandbox_pod_view(pod) for pod in json.loads(result.stdout or "{}").get("items", [])]
        return sorted(pods, key=lambda p: p.pod_name)

    def watch_sandbox_pods(self, sandbox_id: str) -> KubectlPodWatch:
        selector = quote(f"{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}", safe="")
        path = f"/api/v1/namespaces/{KIND_SANDBOX_NAMESPACE}/pods?labelSelector={selector}"
        listed = json.loads(
            _require_ok(
                self.kubectl("get", "--raw", path, timeout=15, namespace=KIND_SANDBOX_NAMESPACE),
                "list the sandbox's pods to watch from",
            )
            or "{}"
        )
        resource_version = str((listed.get("metadata") or {}).get("resourceVersion") or "")
        if not resource_version:
            raise RuntimeError("the sandbox pod list carried no resourceVersion to watch from")
        return KubectlPodWatch(
            [
                "kubectl", "--context", self.config.context, "get", "--raw",
                f"{path}&watch=true&resourceVersion={resource_version}&timeoutSeconds=3600",
            ],
            initial=[pod for pod in listed.get("items") or [] if isinstance(pod, dict)],
        )

    def delete_sandbox_pod(self, pod_name: str) -> None:
        self._require_isolated_kind("sandbox pod deletion")
        pod = _kube_pod_name(pod_name)
        if not pod.startswith("space-sbx-"):
            raise ValueError(f"refusing to delete a pod that is not a sandbox execution pod: {pod}")
        _require_ok(
            self.kubectl(
                "delete", "pod", pod, "--wait=false", timeout=60, namespace=KIND_SANDBOX_NAMESPACE
            ),
            f"delete sandbox pod {pod}",
        )

    # --- reconcile-queue GC -------------------------------------------------
    #
    # Named reads and the one seed; the rows' shape and the verdicts live in
    # `space_smoke.reconcile_queue_gc`.

    def reconcile_queue_gc_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), RECONCILE_QUEUE_GC_ENV_KEYS)

    def unregistered_ready_node(self) -> str:
        registered = set(
            self._psql(
                "SELECT DISTINCT k8s_node_name FROM node_k8s;\n",
                action="list the node names SPACE rows carry",
            ).split()
        )
        candidates = sorted(
            (CONTROL_PLANE_LABEL not in node.labels, node.name)
            for node in self.nodes_snapshot()
            if node.ready and node.name not in registered
        )
        if not candidates:
            raise SmokeConfigurationError("no Ready Kubernetes Node is free of SPACE node rows")
        return validate_node_name(candidates[0][1])

    def node_exists(self, name: str) -> bool:
        result = self.kubectl(
            "get", "node", validate_node_name(name), "--ignore-not-found", "-o", "name", timeout=15
        )
        _require_ok(result, f"look up node {name}")
        return bool(result.stdout.strip())

    def seed_reconcile_queue_gc_nodes(
        self,
        *,
        live: tuple[str, str],
        gone: tuple[str, str],
        marker: str,
    ) -> list[ReconcileQueueRef]:
        self._require_isolated_kind("reconcile-queue GC seeding")
        out = self._psql(
            RECONCILE_QUEUE_GC_SEED_SQL.format(
                live_id=_sql_uuid(live[0]),
                live_name=validate_node_name(live[1]),
                gone_id=_sql_uuid(gone[0]),
                gone_name=validate_node_name(gone[1]),
                marker=validate_marker(marker),
            ),
            action="seed the reconcile-queue GC's synthetic nodes",
        )
        return _reconcile_queue_refs(out)

    def reconcile_queue_refs(self, node_ids: Sequence[str]) -> list[ReconcileQueueRef]:
        out = self._psql(
            "SELECT node_id, facet, dead_at IS NOT NULL FROM node_reconcile_queue "
            f"WHERE node_id IN ({_sql_uuid_list(node_ids)}) ORDER BY 1, 2;\n",
            action="read the seeded nodes' reconcile queue",
        )
        return _reconcile_queue_refs(out)

    def delete_seeded_reconcile_queue_nodes(self, node_ids: Sequence[str], *, marker: str) -> int:
        ids = _sql_uuid_list(node_ids)
        out = self._psql(
            "DELETE FROM nodes n USING node_k8s k WHERE k.node_id = n.id "
            f"AND n.id IN ({ids}) AND k.k8s_node_uid = '{validate_marker(marker)}';\n"
            f"SELECT COUNT(*) FROM nodes WHERE id IN ({ids});\n",
            action="delete the reconcile-queue GC's synthetic nodes",
        )
        return int(out.splitlines()[-1])

    def fake_ec2_log_tail(self) -> str:
        result = self.kubectl(
            "logs", "deployment/space-kind-fake-ec2", "--tail=40", "--timestamps", timeout=30
        )
        return result.stdout if result.returncode == 0 else result.stderr

    # --- orphaned-restore-pod GC ---------------------------------------------
    #
    # Thin kubectl wrappers; the key/value lists, the clone shape and the
    # verdicts live in `space_smoke.orphaned_restore_pod_gc`.

    def acquire_controller_mutation(self) -> Callable[[], None]:
        # The retention Lease already serializes cooperating smokes' writes to
        # the cluster-controller Deployment; this is the same resource.
        return self.acquire_retention_sweeper_mutation()

    def orphaned_restore_pod_gc_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), GC_ENV_KEYS)

    def set_orphaned_restore_pod_gc_env(self, overrides: Mapping[str, str]) -> None:
        validate_gc_overrides(overrides)
        self._apply_orphaned_restore_pod_gc_env(overrides)

    def restore_orphaned_restore_pod_gc_env(self, standing: Mapping[str, str | None]) -> None:
        # The captured literals go back verbatim: the controller falls back to
        # a default on an unparseable value, and restoring must not tighten it.
        validate_gc_keys(standing)
        self._apply_orphaned_restore_pod_gc_env(standing)

    def _apply_orphaned_restore_pod_gc_env(self, values: Mapping[str, str | None]) -> None:
        self._set_controller_env(values, "an orphaned-restore-pod GC controller deployment write")

    # --- warm-pool worker readiness & SIGTERM handover -----------------------

    _WARM_POOL_READINESS_ENV_ANNOTATION = "space.pplx.net/warm-pool-readiness-standing-env"
    _WARM_POOL_READINESS_WORKERS_ANNOTATION = "space.pplx.net/warm-pool-readiness-workers"
    _WARM_POOL_READINESS_POOL_ANNOTATION = "space.pplx.net/warm-pool-readiness-pool-id"

    def _held_controller_lease(self, action: str) -> _LeaseOwnership:
        ownership = self._retention_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(f"refusing {action} without the caller's live mutation Lease")
        return ownership

    def warm_pool_worker_readiness_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), WARM_POOL_READINESS_ENV_KEYS)

    def set_warm_pool_worker_readiness_env(self, overrides: Mapping[str, str], *, standing: Mapping[str, str | None]) -> None:
        validate_warm_pool_readiness_overrides(overrides)
        validate_warm_pool_readiness_keys(standing)
        ownership = self._held_controller_lease("warm-pool readiness write")
        ann = {self._WARM_POOL_READINESS_ENV_ANNOTATION: json.dumps(dict(standing), sort_keys=True)}
        self._renew_lease(ownership, "record standing warm-pool readiness state", annotations=ann)
        self._set_controller_env(overrides, "a warm-pool worker readiness controller deployment write")

    def restore_warm_pool_worker_readiness_env(
        self, standing: Mapping[str, str | None], *, workers: Collection[str],
        rollout_timeout: float = 180.0, release_held_workers: bool = True, shared_deadline: bool = False,
    ) -> None:
        validate_warm_pool_readiness_keys(standing)
        checked_workers = [_kube_node_name(w) for w in workers]
        ownership = self._held_controller_lease("restore standing warm-pool worker readiness state")
        prev_dl = _KUBECTL_DEADLINE.get()
        raw_dl = time.monotonic() + rollout_timeout if shared_deadline else None
        deadline = min(prev_dl, raw_dl) if prev_dl is not None and raw_dl is not None else (raw_dl if raw_dl is not None else prev_dl)
        token = _KUBECTL_DEADLINE.set(deadline) if raw_dl is not None else None
        try:
            failed_workers: dict[str, str] = {}
            first_error: Exception | None = None
            if release_held_workers:
                for worker, expected_token in sorted(self._held_readiness_workers.items()):
                    try:
                        self._release_worker_template_manager_or_container(worker, ownership, expected_token=expected_token)
                        self._held_readiness_workers.pop(worker, None)
                    except ScenarioTimedOut:
                        raise
                    except Exception as error:  # noqa: BLE001 - still restore controller env
                        failed_workers[worker] = expected_token
                        first_error = first_error or error
            else:
                failed_workers = dict(sorted(self._held_readiness_workers.items()))
            self._set_controller_env(standing, "restore the standing warm-pool worker readiness controller env", timeout=rollout_timeout)
            restored = self.warm_pool_worker_readiness_env()
            if restored != dict(standing):
                raise RuntimeError(f"controller warm-pool readiness env is {restored}, not standing {dict(standing)}")
            self._finish_warm_pool_readiness_restore(ownership, standing, checked_workers, pending_workers=failed_workers, deadline=deadline)
            if first_error is not None:
                raise first_error
        finally:
            if token is not None:
                _KUBECTL_DEADLINE.reset(token)

    def _finish_warm_pool_readiness_restore(
        self, ownership: _LeaseOwnership, standing: Mapping[str, str | None] | None,
        workers: Collection[str], *, pending_workers: Mapping[str, str] | None = None,
        deadline: float | None = None, clear_env: bool = True,
    ) -> None:
        pending = dict(sorted((pending_workers or {}).items()))
        if standing is not None and not _truthy_default(standing.get("SPACE_NODE_SERVICE_READINESS_ENABLED"), False):
            labeled = {w for w, v in self.worker_service_readiness_labels().items() if v is not None}
            for worker in sorted((set(workers) | labeled) - set(pending)):
                self._renew_lease(ownership, f"clear {NODE_SERVICES_READY_LABEL} on {worker}", deadline=deadline)
                self.admin_label_node(worker, NODE_SERVICES_READY_LABEL, None)
        annotations: dict[str, str | None] = {self._WARM_POOL_READINESS_WORKERS_ANNOTATION: json.dumps(pending) if pending else None}
        if clear_env and not pending:
            annotations[self._WARM_POOL_READINESS_ENV_ANNOTATION] = None
        self._renew_lease(ownership, "update warm-pool readiness env and worker repair records", annotations=annotations, deadline=deadline)

    def _wait_scenario_warm_pool_open_slots_drained(
        self, pool_id: str, ownership: _LeaseOwnership, *, deadline: float, disabled_at: float | None = None
    ) -> None:
        checked = _sql_uuid(pool_id)
        pending_adopted: set[str] = set()
        template_name, checked_template_sandboxes, empty_polls, slot_rows = "", False, 0, -1
        settle_until = (disabled_at + 15.0) if disabled_at is not None else 0.0
        row: ScenarioWarmPoolRow | None = None
        renders: dict[str, SandboxPodRender] = {}
        last_delete_error: Exception | None = None

        def _budget(cap: float = 15.0) -> float:
            left = deadline - time.monotonic()
            if left <= 0:
                detail = f", last_delete_error={last_delete_error!r}" if last_delete_error is not None else ""
                raise RuntimeError(
                    f"scenario warm pool {checked} retained slots, pods, or adopted sandboxes: "
                    f"row={row}, slot_rows={slot_rows}, pods={sorted(renders)}, "
                    f"pending_adopted={sorted(pending_adopted)}{detail}"
                ) from last_delete_error
            return min(cap, left)

        while True:
            row = self.scenario_warm_pool_row(checked, timeout=_budget())
            if row is not None and row.template_name.startswith("space-smoke-parent-"):
                template_name = row.template_name
            slot_rows = int(
                self._psql(
                    f"SELECT COUNT(*) FROM kubernetes_pool_slots WHERE config_id = '{checked}';",
                    action="count scenario warm-pool slots", timeout=_budget(),
                ) or "0"
            )
            config_disabled = row is None or (not row.enabled and row.target_ready_slots == 0)
            open_drained = config_disabled and (row is None or (row.warming_slots + row.ready_slots) == 0)
            renders = self.warm_pool_pod_renders(checked, include_terminating=True, timeout=_budget())
            if open_drained:
                for render in renders.values():
                    if sandbox_id := render.annotations.get("space.pplx.net/sandbox-id", ""):
                        pending_adopted.add(sandbox_id)
                if template_name and (not checked_template_sandboxes or (slot_rows > 0 and not pending_adopted)):
                    cursor, listed_all = "", True
                    for _ in range(5):
                        query = urlencode({"cursor": cursor, "limit": 100, "template": template_name})
                        listed = self.console_api("GET", f"/admin/api/v1/sandboxes?{query}", timeout=_budget())
                        if listed.status != 200 or not isinstance(listed.body, dict):
                            listed_all = False
                            break
                        for sbx in listed.body.get("sandboxes") or []:
                            if isinstance(sbx, dict) and sbx.get("status") != "deleted" and sbx.get("id"):
                                pending_adopted.add(str(sbx["id"]))
                        if not (cursor := str(listed.body.get("next_cursor") or "")):
                            break
                    checked_template_sandboxes = checked_template_sandboxes or (listed_all and not cursor)
                for sandbox_id in sorted(pending_adopted):
                    call_timeout = _budget()
                    try:
                        if self.admin_force_delete_sandbox(sandbox_id, timeout=call_timeout):
                            pending_adopted.discard(sandbox_id)
                    except ScenarioTimedOut:
                        raise
                    except SmokeConfigurationError as error:
                        if "timed out" in str(error) or time.monotonic() >= deadline:
                            raise
                        last_delete_error = error
                    except Exception as error:  # noqa: BLE001 - try remaining adopted sandboxes before retrying
                        if time.monotonic() >= deadline:
                            raise
                        last_delete_error = error
            drained_now = (
                config_disabled and slot_rows == 0 and not renders and not pending_adopted
                and (not template_name or checked_template_sandboxes)
            )
            empty_polls = empty_polls + 1 if drained_now else 0
            if empty_polls >= 2 and (row is None or time.monotonic() >= settle_until):
                return
            sleep_s = _budget(1.0)
            self._renew_lease(ownership, f"wait for scenario warm pool {checked} to drain", deadline=deadline)
            time.sleep(sleep_s)

    def _drain_scenario_warm_pool_with_lease(
        self, checked: str, ownership: _LeaseOwnership, *, timeout_seconds: float = 60.0
    ) -> None:
        deadline = time.monotonic() + timeout_seconds
        self._renew_lease(ownership, f"disable scenario warm pool {checked}", deadline=deadline)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(f"timed out before disabling scenario warm pool {checked}")
        existing = self.scenario_warm_pool_row(checked, timeout=min(15.0, remaining))
        if existing is not None and not existing.template_name.startswith("space-smoke-parent-"):
            raise SmokeConfigurationError(f"refusing to disable non-smoke warm pool {checked} ({existing.template_name!r})")
        if (remaining := deadline - time.monotonic()) <= 0:
            raise RuntimeError(f"timed out before disabling scenario warm pool {checked}")
        status, _, _ = self._admin_request("DELETE", f"warm-pools/{checked}", timeout=min(20.0, remaining))
        if status not in (200, 404):
            raise RuntimeError(f"admin DELETE warm-pools/{checked} returned HTTP {status}")
        self._wait_scenario_warm_pool_open_slots_drained(checked, ownership, deadline=deadline, disabled_at=time.monotonic())
        self._renew_lease(
            ownership, f"clear recorded scenario warm pool {checked}",
            annotations={self._WARM_POOL_READINESS_POOL_ANNOTATION: None}, deadline=deadline,
        )
        if self._recorded_readiness_pool_id == checked:
            self._recorded_readiness_pool_id = None

    def repair_orphaned_warm_pool_readiness_faults(self) -> bool:
        if self._kind_context_missing():
            return False
        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]
        lease_name = f"space-smoke-retention-{context_hash}"
        observed = self.kubectl("get", "lease", lease_name, "-o", "json", timeout=15)
        if observed.returncode != 0:
            if "notfound" in (observed.stdout + observed.stderr).lower():
                return False
            _require_ok(observed, f"read {lease_name}")
        document = json.loads(observed.stdout or "{}")
        annotations = _lease_annotations(document)
        recorded_keys = (self._WARM_POOL_READINESS_ENV_ANNOTATION, self._WARM_POOL_READINESS_WORKERS_ANNOTATION, self._WARM_POOL_READINESS_POOL_ANNOTATION)
        if not any(annotations.get(key) for key in recorded_keys):
            return False
        self._require_isolated_kind("orphaned warm-pool readiness repair")
        try:
            release = self.acquire_warm_pool_readiness_mutation()
        except SmokeConfigurationError as error:
            _, spec = _lease_parts(document)
            raise SmokeConfigurationError(
                f"refusing to run while the controller mutation Lease records warm-pool worker-readiness state (holder {spec.get('holderIdentity') or '<none>'}): {error}"
            ) from error
        release()
        return True

    def _release_container_template_manager(self, worker: str, ownership: _LeaseOwnership, *, expected_token: str = "") -> bool:
        container = self._kind_worker_container(worker)
        inspected = self.executor.run(["docker", "inspect", "-f", "{{.State.Running}}", container], timeout=15)
        if inspected.returncode != 0:
            if "no such object" in (inspected.stdout + inspected.stderr).lower():
                return False
            _require_ok(inspected, f"inspect Kind worker container {container}")
        if inspected.stdout.strip() == "true":
            action = f"release template-manager in container {container}"
            self._renew_lease(ownership, action)
            cmd = ["docker", "exec", container, "bash", "-c", _RELEASE_TEMPLATE_MANAGER_SCRIPT, "space-smoke-node-shell", expected_token]
            _require_ok(self.executor.run(cmd, timeout=30), action)
            return True
        return False

    def _await_worker_template_manager_ready(
        self, worker: str, ownership: _LeaseOwnership, *, timeout_seconds: float = 90.0
    ) -> None:
        target = _kube_node_name(worker)
        step_left = cleanup_seconds_left()
        budget = min(timeout_seconds, max(5.0, step_left - 3.0)) if step_left is not None else timeout_seconds
        deadline = time.monotonic() + budget
        selector = _node_service_selector(NODE_TEMPLATE_MANAGER)
        restarted_backoff = False

        def _left(cap: float = 15.0) -> float:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"template-manager pod on {target} didn't become Ready within {budget:.0f}s")
            return min(cap, remaining)

        while True:
            self._renew_lease(ownership, f"wait for template-manager Ready on {target}", deadline=deadline)
            observed = self.kubectl(
                "get", "pods", "-l", selector, "--field-selector", f"spec.nodeName={target}", "-o", "json",
                timeout=_left(),
            )
            raw = _require_ok(observed, f"list {NODE_TEMPLATE_MANAGER} pods on {target}")
            live = [
                p for p in (json.loads(raw or "{}").get("items") or [])
                if not (p.get("metadata") or {}).get("deletionTimestamp")
            ]
            if sum(
                any(c.get("type") == "Ready" and c.get("status") == "True" for c in ((p.get("status") or {}).get("conditions") or []))
                for p in live
            ) == 1:
                return
            if not restarted_backoff:
                for item in live:
                    pod_name = str((item.get("metadata") or {}).get("name") or "")
                    statuses = (item.get("status") or {}).get("containerStatuses") or []
                    if pod_name and any(
                        ((st.get("state") or {}).get("waiting") or {}).get("reason") == "CrashLoopBackOff"
                        for st in statuses
                    ):
                        deleted = self.kubectl("delete", "pod", pod_name, "--wait=false", timeout=_left())
                        if deleted.returncode == 0 or "notfound" in (deleted.stdout + deleted.stderr).lower():
                            restarted_backoff = True
                        break
            time.sleep(_left(1.0))

    def _release_worker_template_manager_or_container(self, worker: str, ownership: _LeaseOwnership, *, expected_token: str = "") -> None:
        released_live = False
        if self.node_exists(worker):
            try:
                self._release_template_manager_with_lease(worker, ownership, expected_token=expected_token)
                released_live = True
            except ScenarioTimedOut:
                raise
            except Exception:  # noqa: BLE001 - fall back to container check (e.g. stopped worker with keep_node=True)
                pass
        if not released_live:
            released_live = self._release_container_template_manager(worker, ownership, expected_token=expected_token)
        if released_live and self.node_exists(worker):
            self._await_worker_template_manager_ready(worker, ownership)

    def _undo_recorded_warm_pool_readiness_writes(self, ownership: _LeaseOwnership, annotations: Mapping[str, object]) -> None:
        recorded_env = annotations.get(self._WARM_POOL_READINESS_ENV_ANNOTATION)
        recorded_workers = annotations.get(self._WARM_POOL_READINESS_WORKERS_ANNOTATION)
        recorded_pool = annotations.get(self._WARM_POOL_READINESS_POOL_ANNOTATION)
        if recorded_env is None and recorded_workers is None and recorded_pool is None:
            return
        self._require_isolated_kind("an orphaned warm-pool readiness repair")
        workers: list[str] = []
        failed_workers: dict[str, str] = {}
        first_error: Exception | None = None
        def _parse_json(raw: object) -> object:
            try:
                return json.loads(raw) if isinstance(raw, str) else None
            except ValueError:
                return None

        def _capture(fn: Callable[[], None], *, failed_worker: tuple[str, str] | None = None) -> bool:
            nonlocal first_error
            try:
                fn()
                return True
            except ScenarioTimedOut:
                raise
            except Exception as error:  # noqa: BLE001 - continue remaining repair steps
                if failed_worker is not None:
                    failed_workers[failed_worker[0]] = failed_worker[1]
                first_error = first_error or error
                return False

        if recorded_workers is not None:
            parsed = _parse_json(recorded_workers)
            hex_list = re.compile(r"[0-9a-f]+(?:,[0-9a-f]+)*")
            if isinstance(parsed, dict) and all(isinstance(k, str) and isinstance(v, str) and (v == "" or bool(hex_list.fullmatch(v))) for k, v in parsed.items()):
                worker_tokens = {_kube_node_name(k): v for k, v in parsed.items()}
            elif isinstance(parsed, list) and all(isinstance(i, str) for i in parsed):
                worker_tokens = {_kube_node_name(i): "" for i in parsed}
            else:
                raise SmokeConfigurationError("malformed worker list on warm-pool readiness Lease")
            workers = sorted(worker_tokens)
            for worker in workers:
                tok = worker_tokens[worker]
                _capture(partial(self._release_worker_template_manager_or_container, worker, ownership, expected_token=tok), failed_worker=(worker, tok))
        if recorded_pool is not None:
            if not isinstance(recorded_pool, str):
                raise SmokeConfigurationError("malformed warm-pool ID on warm-pool readiness Lease")
            _capture(partial(self._drain_scenario_warm_pool_with_lease, _sql_uuid(recorded_pool), ownership))
        standing: dict[str, str | None] | None = None
        env_restored = recorded_env is None
        if recorded_env is not None:
            loaded = _parse_json(recorded_env)
            if not isinstance(loaded, dict) or not all(isinstance(k, str) and (v is None or isinstance(v, str)) for k, v in loaded.items()):
                raise SmokeConfigurationError("malformed standing env on warm-pool readiness Lease")
            validate_warm_pool_readiness_keys(loaded)
            standing, env_deadline = loaded, time.monotonic() + 180.0

            def _restore_env() -> None:
                token = _KUBECTL_DEADLINE.set(env_deadline)
                try:
                    self._renew_lease(ownership, "an orphaned warm-pool readiness controller restore", deadline=env_deadline)
                    self._set_deployment_env(self._controller_deployment(), standing, timeout=180)
                finally:
                    _KUBECTL_DEADLINE.reset(token)

            env_restored = _capture(_restore_env)
        _capture(lambda: self._finish_warm_pool_readiness_restore(ownership, standing if env_restored else None, workers, pending_workers=failed_workers, clear_env=env_restored))
        if first_error is not None:
            raise first_error

    def hold_template_manager(self, node_name: str) -> None:
        target, action = _kube_node_name(node_name), f"hold template-manager on {_kube_node_name(node_name)}"
        ownership, token = self._held_controller_lease(action), secrets.token_hex(16)
        prev = self._held_readiness_workers.get(target)
        next_workers = dict(sorted({**self._held_readiness_workers, target: f"{prev},{token}" if prev else token}.items()))
        self._renew_lease(ownership, action, annotations={self._WARM_POOL_READINESS_WORKERS_ANNOTATION: json.dumps(next_workers)})
        self._held_readiness_workers = next_workers
        _require_ok(self._node_shell_exec(target, _ARM_TEMPLATE_MANAGER_HOLD_SCRIPT, token, timeout=15), f"arm {action}")
        _require_ok(self._node_shell_exec(target, _HOLD_TEMPLATE_MANAGER_SCRIPT, token, timeout=30), action)

    def release_template_manager(self, node_name: str) -> None:
        target, action = _kube_node_name(node_name), f"release template-manager on {_kube_node_name(node_name)}"
        ownership = self._held_controller_lease(action)
        if (expected_token := self._held_readiness_workers.get(target)) is None:
            return
        self._release_worker_template_manager_or_container(target, ownership, expected_token=expected_token)
        remaining = dict(sorted((w, t) for w, t in self._held_readiness_workers.items() if w != target))
        self._renew_lease(ownership, f"record released template-manager on {target}", annotations={self._WARM_POOL_READINESS_WORKERS_ANNOTATION: json.dumps(remaining) if remaining else None})
        self._held_readiness_workers = remaining

    def _release_template_manager_with_lease(self, node_name: str, ownership: _LeaseOwnership, *, expected_token: str = "") -> None:
        target, action = _kube_node_name(node_name), f"release template-manager on {_kube_node_name(node_name)}"
        self._renew_lease(ownership, action)
        _require_ok(self._node_shell_exec(target, _RELEASE_TEMPLATE_MANAGER_SCRIPT, expected_token, timeout=30), action)

    def upsert_scenario_warm_pool(
        self, template_name: str, *, vcpu: int, memory_mib: int, target_ready_slots: int, enabled: bool
    ) -> ScenarioWarmPoolRow:
        alias = _template_alias(template_name)
        if not alias.startswith("space-smoke-parent-"):
            raise SmokeConfigurationError(f"refusing scenario warm pool on non-dedicated template {alias!r}")
        ownership = self._held_controller_lease("upsert scenario warm pool")
        body = {
            "template_name": alias, "vcpu": vcpu, "memory_mib": memory_mib,
            "namespace": KIND_SANDBOX_NAMESPACE, "target_ready_slots": target_ready_slots,
            "refill_per_tick": 1, "max_warming_slots": 1, "enabled": enabled, "encryptable": False,
        }
        if enabled and self._recorded_readiness_pool_id is None:
            # Seed disabled first so a lost response leaves no enabled pool, and
            # record the pool ID on the Lease before flipping enabled=True.
            self._renew_lease(ownership, "seed disabled scenario warm pool")
            seeded = _scenario_warm_pool_row(self._admin("PUT", "warm-pools", expect=(200,), body={**body, "enabled": False}))
            self._renew_lease(ownership, f"record scenario warm pool {seeded.id}", annotations={self._WARM_POOL_READINESS_POOL_ANNOTATION: seeded.id})
            self._recorded_readiness_pool_id = seeded.id
        self._renew_lease(ownership, "upsert scenario warm pool")
        row = _scenario_warm_pool_row(self._admin("PUT", "warm-pools", expect=(200,), body=body))
        if self._recorded_readiness_pool_id != row.id:
            if self._recorded_readiness_pool_id is not None:
                self._admin("DELETE", f"warm-pools/{self._recorded_readiness_pool_id}", expect=(200, 404))
            self._renew_lease(ownership, f"record scenario warm pool {row.id}", annotations={self._WARM_POOL_READINESS_POOL_ANNOTATION: row.id})
            self._recorded_readiness_pool_id = row.id
        return row

    def scenario_warm_pool_row(self, pool_id: str, *, timeout: float = 20) -> ScenarioWarmPoolRow | None:
        checked = _sql_uuid(pool_id)
        rows = self._admin("GET", "warm-pools", expect=(200,), timeout=timeout)
        if not isinstance(rows, list):
            raise RuntimeError("GET /admin/api/v1/warm-pools didn't return a list")
        for item in rows:
            if isinstance(item, Mapping) and item.get("id") == checked:
                return _scenario_warm_pool_row(item)
        return None

    def drain_scenario_warm_pool(self, pool_id: str, *, timeout_seconds: float = 90.0) -> None:
        checked = _sql_uuid(pool_id)
        ownership = self._held_controller_lease(f"drain scenario warm pool {checked}")
        self._drain_scenario_warm_pool_with_lease(checked, ownership, timeout_seconds=timeout_seconds)

    def warm_pool_pod_renders(
        self, config_id: str, *, include_terminating: bool = False, timeout: float = 15
    ) -> dict[str, SandboxPodRender]:
        checked = _sql_uuid(config_id)
        selector = f"space.pplx.net/pool-config-id={checked},space.pplx.net/pool-role=warm"
        result = self.kubectl(
            "get", "pods", "-l", selector, "-o", "json", timeout=timeout, namespace=KIND_SANDBOX_NAMESPACE
        )
        _require_ok(result, "list warm-pool pods by config_id")
        renders: dict[str, SandboxPodRender] = {}
        for pod in json.loads(result.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            uid = str(metadata.get("uid") or "")
            if uid and (include_terminating or not metadata.get("deletionTimestamp")):
                renders[uid] = _pod_render_from_item(pod)
        return renders

    def warm_pool_pod_uids(self, config_id: str) -> tuple[str, ...]:
        return tuple(sorted(self.warm_pool_pod_renders(config_id)))

    def terminate_controller_pod(self, pod_name: str) -> float:
        self._require_isolated_kind("terminate a cluster-controller pod")
        ownership = self._held_controller_lease("terminate a cluster-controller pod")
        live_names = {pod.name for pod in self.controller_pods()}
        if pod_name not in live_names:
            raise SmokeConfigurationError(f"refusing to delete {pod_name!r}; not among cluster-controller pods {sorted(live_names)}")
        self._renew_lease(ownership, f"terminate cluster-controller pod {pod_name}")
        started_at = time.monotonic()
        _require_ok(self.kubectl("delete", "pod", pod_name, "--wait=false", timeout=15), f"send SIGTERM to cluster-controller pod {pod_name}")
        return started_at

    # --- orphaned-sandbox reconciler -----------------------------------------
    #
    # The key/value lists live in `space_smoke.orphaned_sandbox_lost`; the
    # reads are named, read-only queries.

    def orphaned_sandbox_reconciler_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), RECONCILER_ENV_KEYS)

    def set_orphaned_sandbox_reconciler_env(self, overrides: Mapping[str, str]) -> None:
        validate_reconciler_overrides(overrides)
        self._set_controller_env(overrides, "an orphaned-sandbox reconciler controller deployment write")

    def restore_orphaned_sandbox_reconciler_env(self, standing: Mapping[str, str | None]) -> None:
        # The captured literals go back verbatim, as for the GC's.
        validate_reconciler_keys(standing)
        self._set_controller_env(standing, "an orphaned-sandbox reconciler controller deployment write")

    def sandbox_observed_by(self, sandbox_id: str) -> str | None:
        value = self._psql(
            SANDBOX_OBSERVED_BY_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read which node reports the sandbox",
        ).strip()
        return value.removeprefix("row:") if value.startswith("row:") else None

    def sandbox_idle_age_seconds(self, sandbox_id: str) -> float:
        value = self._psql(
            SANDBOX_IDLE_AGE_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read the sandbox's idle age",
        ).strip()
        if not value.startswith("age:"):
            raise RuntimeError(f"sandbox {sandbox_id} has no sandboxes row")
        return float(value.removeprefix("age:"))

    def sandbox_node_holds(self, sandbox_id: str, node_id: str, k8s_node_name: str) -> NodeHolds:
        out = self._psql(
            SANDBOX_NODE_HOLDS_SQL.format(
                sandbox_id=_sql_uuid(sandbox_id),
                node_id=_sql_uuid(node_id),
                node_name=validate_node_name(k8s_node_name),
            ),
            action="read the node's terminate-check references to the sandbox",
        ).strip()
        fields = out.split("|")
        if len(fields) != 3 or any(field not in ("true", "false") for field in fields):
            raise RuntimeError(f"unexpected node-holds read: {out!r}")
        active, target, execution = (field == "true" for field in fields)
        return NodeHolds(active=active, target=target, execution=execution)

    def controller_sandbox_events(
        self, sandbox_id: str, event_type: str, *, since_time: str
    ) -> list[dict[str, Any]]:
        canonical = _sql_uuid(sandbox_id)
        listing = self.kubectl(
            "get", "pods", "-l", KIND_CONTROLLER_SELECTOR, "-o", "json", timeout=15
        )
        _require_ok(listing, "list cluster-controller pods")
        events: list[dict[str, Any]] = []
        for pod in json.loads(listing.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            if (pod.get("status") or {}).get("phase") != "Running":
                continue
            name = _kube_pod_name(str(metadata.get("name", "")))
            logs = self.kubectl(
                "logs", name, "-c", CONTROLLER_CONTAINER, "--since-time", since_time, timeout=60
            )
            _require_ok(logs, f"read cluster-controller logs on {name}")
            for line in logs.stdout.splitlines():
                if canonical not in line or f'"{event_type}"' not in line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if (
                    isinstance(event, dict)
                    and event.get("event_type") == event_type
                    and event.get("sandbox_id") == canonical
                ):
                    events.append(event)
        return events

    # --- controller env for the drain ---------------------------------------
    #
    # The key/value lists live in `space_smoke.drain_v2`.

    def _set_controller_env(
        self, values: Mapping[str, str | None], purpose: str, *, timeout: float = 180
    ) -> None:
        """Write `values` (None unsets) to the cluster-controller Deployment and
        await its rollout, under the caller's live controller-mutation Lease.

        At the charts' pace, not `_fast_rollout`'s: the loops these values
        configure run on the Lease holder, so the rollout's end is when they
        run under them.
        """

        self._require_isolated_kind(purpose)
        ownership = self._retention_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                f"refusing {purpose} without the caller's live mutation Lease"
            )
        self._assert_lease_owned(ownership, purpose, timeout=15)
        self._set_deployment_env(self._controller_deployment(), values, timeout=timeout)

    def drain_v2_switches(self) -> dict[str, str | None]:
        api = self._deployment_env_literals(self._public_api_deployment(), (DRAIN_V2_ENABLED_ENV,))
        controller = self._deployment_env_literals(
            self._controller_deployment(), (DRAIN_V2_ENABLED_ENV,)
        )
        return {"api": api[DRAIN_V2_ENABLED_ENV], "controller": controller[DRAIN_V2_ENABLED_ENV]}

    def drain_v2_test_hooks(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), DRAIN_V2_HOOK_KEYS)

    def drain_v2_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), DRAIN_V2_ENV_KEYS)

    def set_drain_v2_env(self, overrides: Mapping[str, str]) -> None:
        validate_drain_v2_overrides(overrides)
        self._apply_drain_v2_env(overrides)

    def restore_drain_v2_env(self, standing: Mapping[str, str | None]) -> None:
        validate_drain_v2_keys(standing)
        self._apply_drain_v2_env(standing)
        restored = self.drain_v2_env()
        if restored != dict(standing):
            raise RuntimeError(
                f"the controller's drain v2 env is {restored}, not the standing {dict(standing)}"
            )

    def _apply_drain_v2_env(self, values: Mapping[str, str | None]) -> None:
        self._set_controller_env(values, "a drain v2 controller deployment write")

    # --- public API env for the drain -----------------------------------------
    #
    # The evacuation cap is read by the API that answers `:drain`: the shared
    # surface's Deployment, which the harness's admin calls reach.

    def drain_v2_api_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._public_api_deployment(), DRAIN_V2_API_ENV_KEYS)

    def set_drain_v2_api_env(self, overrides: Mapping[str, str]) -> None:
        validate_drain_v2_api_overrides(overrides)
        self._apply_drain_v2_api_env(overrides, "set the drain v2 public API env")

    def restore_drain_v2_api_env(self, standing: Mapping[str, str | None]) -> None:
        validate_drain_v2_api_keys(standing)
        self._apply_drain_v2_api_env(standing, "restore the drain v2 public API env")
        restored = self.drain_v2_api_env()
        if restored != dict(standing):
            raise RuntimeError(
                f"the public API's drain v2 env is {restored}, not the standing {dict(standing)}"
            )

    def _apply_drain_v2_api_env(self, values: Mapping[str, str | None], action: str) -> None:
        """Write `values` (None unsets) to the public API Deployment and await
        its rollout, under the caller's live public-API mutation Lease."""

        self._require_isolated_kind(action)
        ownership = self._held_public_api_lease(action)
        self._renew_lease(ownership, action)
        assignments = [f"{k}-" if v is None else f"{k}={v}" for k, v in values.items()]
        if not assignments:
            return
        name = self._public_api_deployment()
        container = self._public_api_container(name)
        with self._fast_rollout(name, ownership):
            _require_ok(
                self.kubectl("set", "env", f"deploy/{name}", "-c", container, *assignments, timeout=30),
                action,
            )
            self.wait_public_api_rollout(timeout=240)
        self.wait_public_api_ready(timeout=120)

    # --- the restore-source pin ---------------------------------------------
    #
    # Read once, at start, by every process that renders a restore pod: the
    # public API's and the dedicated admin API's, the same binary, and the
    # cluster-controller's, whose operation dispatcher runs queued wakes.

    def _restore_source_pin_deployments(self) -> dict[str, str]:
        deployments = {"api": self._public_api_deployment()}
        admin = self._admin_api_deployment()
        if admin is not None:
            deployments["admin-api"] = admin
        deployments["controller"] = self._controller_deployment()
        return deployments

    def restore_source_pin_env(self) -> dict[str, str | None]:
        return {
            role: self._deployment_env_literals(name, (RESTORE_SOURCE_PIN_ENV,))[RESTORE_SOURCE_PIN_ENV]
            for role, name in self._restore_source_pin_deployments().items()
        }

    def set_restore_source_pin_env(self, values: Mapping[str, str | None]) -> None:
        validate_restore_source_pin(values)
        self._write_restore_source_pin_env(values)

    def put_back_restore_source_pin_env(self, standing: Mapping[str, str | None]) -> None:
        # The standing strings as read, unchecked: a value the scenario never set.
        self._write_restore_source_pin_env(standing)

    def _write_restore_source_pin_env(self, values: Mapping[str, str | None]) -> None:
        action = "set the restore-source pin"
        self._require_isolated_kind(action)
        deployments = self._restore_source_pin_deployments()
        missing = sorted(set(values) - set(deployments))
        if missing:
            raise SmokeConfigurationError(f"refusing the restore-source pin on absent Deployments {missing}")
        apis = {role: value for role, value in values.items() if role != "controller"}
        if apis:
            ownership = self._held_public_api_lease(action)
            self._renew_lease(ownership, action)
            rolling: list[str] = []
            with contextlib.ExitStack() as paces:
                for role, value in apis.items():
                    name = deployments[role]
                    paces.enter_context(self._fast_rollout(name, ownership))
                    if self._set_deployment_env_only(name, {RESTORE_SOURCE_PIN_ENV: value}):
                        rolling.append(name)
                for name in rolling:
                    self._await_deployment_rollout(name, timeout=300)
            self.wait_public_api_ready(timeout=120)
        if "controller" in values:
            # Under the caller's controller-mutation Lease, at the chart's pace.
            self._set_controller_env({RESTORE_SOURCE_PIN_ENV: values["controller"]}, action)
        written = {role: value for role, value in self.restore_source_pin_env().items() if role in values}
        if written != dict(values):
            raise RuntimeError(f"the restore-source pin reads {written}, not the {dict(values)} written")

    def restore_source_pin_in_processes(self) -> dict[str, dict[str, dict[str, str | None]]]:
        # Filtered in the pod: no other variable of the process leaves it. The
        # environment is read as its own step, so a read that fails fails the
        # call; only a read that succeeds with no entry means the pin is unset.
        script = (
            "tr '\\0' '\\n' < /proc/1/cmdline | head -n 1; "
            "environ=$(tr '\\0' '\\n' < /proc/1/environ) "
            "|| { echo 'cannot read /proc/1/environ' >&2; exit 3; }; "
            f"printf '%s\\n' \"$environ\" | grep -E '^{RESTORE_SOURCE_PIN_ENV}=' || [ $? -eq 1 ]"
        )
        running: dict[str, dict[str, dict[str, str | None]]] = {}
        for role, name in self._restore_source_pin_deployments().items():
            container = self._public_api_container(name)
            process = RESTORE_SOURCE_PIN_PROCESSES[role]
            pods: dict[str, dict[str, str | None]] = {}
            for pod in self._ready_deployment_pod_names(name):
                result = self.kubectl("exec", pod, "-c", container, "--", "sh", "-c", script, timeout=30)
                if result.returncode != 0:
                    raise RuntimeError(
                        f"read the restore-source pin of {pod}'s process failed ({result.returncode}): "
                        f"{result.stderr.strip()[:300]}"
                    )
                lines = result.stdout.splitlines()
                if not lines or lines[0] != process:
                    raise SmokeConfigurationError(
                        f"PID 1 of {pod} is {lines[0] if lines else 'unreadable'!r}, not {process}"
                    )
                pinned = [line.split("=", 1)[1] for line in lines[1:]]
                if len(pinned) > 1:
                    raise SmokeConfigurationError(f"{pod}'s process holds {RESTORE_SOURCE_PIN_ENV} twice")
                described = json.loads(
                    _require_ok(self.kubectl("get", "pod", pod, "-o", "json", timeout=15), f"read {pod}")
                    or "{}"
                )
                statuses = [
                    status
                    for status in (described.get("status") or {}).get("containerStatuses") or []
                    if status.get("name") == container
                ]
                pods[pod] = {
                    "pin": pinned[0] if pinned else None,
                    "uid": (described.get("metadata") or {}).get("uid"),
                    "node": (described.get("spec") or {}).get("nodeName"),
                    "image": statuses[0].get("image") if statuses else None,
                    "image_id": statuses[0].get("imageID") if statuses else None,
                }
            if not pods:
                raise SmokeConfigurationError(f"{name} has no ready pod whose process could be read")
            running[role] = pods
        return running

    def sandbox_pod_node_affinity(self, sandbox_id: str) -> list[dict[str, Any]]:
        result = self.kubectl(
            "get", "pods", "-l", f"{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}",
            "-o", "json", timeout=15,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        _require_ok(result, "list sandbox pods")
        pods = []
        for pod in json.loads(result.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            spec = pod.get("spec") or {}
            node_affinity = (spec.get("affinity") or {}).get("nodeAffinity") or {}
            required = node_affinity.get("requiredDuringSchedulingIgnoredDuringExecution") or {}
            pods.append({
                "pod_name": metadata.get("name"),
                "uid": metadata.get("uid"),
                "deleting": bool(metadata.get("deletionTimestamp")),
                "phase": (pod.get("status") or {}).get("phase"),
                "node_name": spec.get("nodeName"),
                "required_terms": required.get("nodeSelectorTerms") or [],
                "preferred_terms": node_affinity.get("preferredDuringSchedulingIgnoredDuringExecution") or [],
            })
        return sorted(pods, key=lambda pod: str(pod["pod_name"]))

    def kind_node_provider_id(self, node_name: str) -> str:
        node = _kube_node_name(node_name)
        listed = self.kubectl("get", "node", node, "-o", "jsonpath={.spec.providerID}", timeout=15)
        return _require_ok(listed, f"read the providerID of {node}").strip()

    def _kind_provider_id(self, container: str) -> str:
        """The providerID Kind gives a node, which names no EC2 instance."""

        return f"kind://docker/{self.config.cluster}/{container}"

    def _rewritten_kubelet_flags(self, flags: str, provider_id: str, container: str) -> str:
        """kubeadm's kubelet flags with `--provider-id` set to `provider_id`:
        a fake AWS one, or Kind's own for `container`."""

        if provider_id != self._kind_provider_id(container):
            validate_fake_provider_id(provider_id)
        rewritten, count = re.subn(r"--provider-id=[^\s\"]*", f"--provider-id={provider_id}", flags)
        if count != 1:
            raise RuntimeError(
                "the Kind worker's kubeadm-flags.env does not set --provider-id exactly once"
            )
        return rewritten

    def set_kind_worker_provider_id(
        self, node_name: str, provider_id: str, labels: Mapping[str, str], *, timeout: float
    ) -> None:
        self._require_isolated_kind("re-registering a Kind worker")
        container = self._kind_worker_container(node_name)
        read = self.executor.run(
            ["docker", "exec", container, "cat", KIND_KUBELET_FLAGS], timeout=30
        )
        flags = self._rewritten_kubelet_flags(
            _require_ok(read, f"read the kubelet flags of {container}"), provider_id, container
        )
        # A Node's providerID can't change once set, so the kubelet registers
        # a new Node: delete the old one, then restart the kubelet with the
        # rewritten flag.
        _require_ok(
            self.executor.run(
                ["docker", "exec", "-i", container, "sh", "-c", f"cat > {KIND_KUBELET_FLAGS}"],
                timeout=30,
                input_text=flags,
            ),
            f"write the kubelet flags of {container}",
        )
        _require_ok(
            self.kubectl("delete", "node", container, "--wait=true", timeout=120),
            f"delete the Kubernetes Node {container}",
        )
        _require_ok(
            self.executor.run(
                ["docker", "exec", container, "systemctl", "restart", "kubelet"], timeout=60
            ),
            f"restart the kubelet of {container}",
        )
        self._await_reregistered(container, labels, timeout=timeout)
        registered = self.kind_node_provider_id(container)
        if registered != provider_id:
            raise RuntimeError(
                f"Kind worker {container} registered providerID {registered!r}, "
                f"not {provider_id!r}"
            )

    def restore_kind_worker_provider_id(
        self, node_name: str, labels: Mapping[str, str], *, timeout: float
    ) -> None:
        container = self._kind_worker_container(node_name)
        self.set_kind_worker_provider_id(
            node_name, self._kind_provider_id(container), labels, timeout=timeout
        )

    def fake_ec2_terminate(self, instance_id: str) -> None:
        self._require_isolated_kind("terminating a fake EC2 instance")
        validate_fake_instance_id(instance_id)
        _require_ok(
            self.kubectl(
                "exec", "deployment/space-kind-fake-ec2", "--",
                "space-kind-fake-ec2", "terminate", instance_id,
                timeout=30,
            ),
            f"terminate {instance_id} in the fake EC2",
        )

    def set_fake_ec2_terminate_delay(self, seconds: int) -> None:
        self._require_isolated_kind("setting the fake EC2's termination delay")
        if not 0 <= seconds <= 3600:
            raise ValueError(f"refusing a termination delay of {seconds}s")
        _require_ok(
            self.kubectl(
                "exec", "deployment/space-kind-fake-ec2", "--",
                "space-kind-fake-ec2", "delay", str(seconds),
                timeout=30,
            ),
            f"set the fake EC2's termination delay to {seconds}s",
        )

    def release_fake_ec2_instance(self, instance_id: str) -> None:
        self._require_isolated_kind("releasing a fake EC2 instance")
        validate_fake_instance_id(instance_id)
        _require_ok(
            self.kubectl(
                "exec", "deployment/space-kind-fake-ec2", "--",
                "space-kind-fake-ec2", "release", instance_id,
                timeout=30,
            ),
            f"release {instance_id} in the fake EC2",
        )

    def fake_ec2_instance_state(self, instance_id: str) -> str:
        self._require_isolated_kind("reading a fake EC2 instance")
        validate_fake_instance_id(instance_id)
        result = self.kubectl(
            "exec", "deployment/space-kind-fake-ec2", "--",
            "space-kind-fake-ec2", "state", instance_id,
            timeout=30,
        )
        _require_ok(result, f"read {instance_id} in the fake EC2")
        return result.stdout.strip()

    def _fake_ec2_json(
        self, args: Sequence[str], what: str, *, input_text: str | None = None
    ) -> dict[str, Any]:
        self._require_isolated_kind(what)
        stdin = ("-i",) if input_text is not None else ()
        result = self.kubectl(
            "exec", *stdin, "deployment/space-kind-fake-ec2", "--",
            "space-kind-fake-ec2", *args,
            input_text=input_text,
            timeout=30,
        )
        _require_ok(result, what)
        answer = json.loads(result.stdout)
        if not isinstance(answer, dict):
            raise RuntimeError(f"{what}: the fake EC2 answered {result.stdout[:200]!r}")
        return answer

    def set_fake_asg_groups(self, model: Mapping[str, Any]) -> dict[str, Any]:
        return self._fake_ec2_json(
            ("groups", "set"), "set the fake EC2's group model", input_text=json.dumps(model)
        )

    def reset_fake_asg_groups(self) -> dict[str, Any]:
        return self._fake_ec2_json(("groups", "reset"), "reset the fake EC2's group model")

    def fake_asg_groups(self) -> dict[str, Any]:
        return self._fake_ec2_json(("groups", "show"), "read the fake EC2's group model")

    def fake_ec2_requests(self, after: int) -> dict[str, Any]:
        if after < 0:
            raise ValueError(f"refusing a request sequence of {after}")
        return self._fake_ec2_json(
            ("requests", "-after", str(after)), "read the fake EC2's request log"
        )

    def set_node_recorded_instance(self, node_id: str, instance_id: str | None) -> None:
        self._require_isolated_kind("writing a node's recorded instance")
        if instance_id is not None:
            validate_fake_instance_id(instance_id)
        value = "NULL" if instance_id is None else f"'{instance_id}'"
        self._psql(
            f"UPDATE node_k8s SET instance_id = {value} WHERE node_id = '{_sql_uuid(node_id)}';",
            action="write the node's recorded instance",
        )

    def node_recorded_instance(self, node_id: str) -> str | None:
        out = self._psql(
            f"SELECT coalesce(instance_id, '') FROM node_k8s WHERE node_id = '{_sql_uuid(node_id)}';",
            action="read the node's recorded instance",
        )
        return out.strip() or None

    def node_row_exists(self, node_id: str) -> bool:
        out = self._psql(
            f"SELECT count(*) FROM nodes WHERE id = '{_sql_uuid(node_id)}';",
            action="read the node row",
        )
        return out.strip() == "1"

    def creating_snapshots_from_node(self, node_id: str) -> list[str]:
        out = self._psql(
            "SELECT id FROM snapshots"
            f" WHERE source_node_id = '{_sql_uuid(node_id)}' AND state = 'creating'"
            " ORDER BY id;",
            action="read the node's creating snapshots",
        )
        return [line.strip() for line in out.splitlines() if line.strip()]

    def node_created_at(self, node_id: str) -> str | None:
        out = self._psql(
            f"SELECT created_at FROM nodes WHERE id = '{_sql_uuid(node_id)}';",
            action="read the node row's creation time",
        )
        return out.strip() or None

    def _kind_worker_container(self, node_name: str) -> str:
        container = self._kind_node_container(_kube_node_name(node_name))
        if not re.fullmatch(rf"{re.escape(self.config.cluster)}-worker[0-9]*", container):
            raise ValueError(f"refusing to stop {container!r}: not a Kind worker")
        return container

    def kind_node_labels(self, node_name: str) -> dict[str, str]:
        container = self._kind_worker_container(node_name)
        listed = self.kubectl("get", "node", container, "-o", "jsonpath={.metadata.labels}", timeout=15)
        labels = json.loads(_require_ok(listed, f"read the labels of {container}") or "{}")
        return {str(key): str(value) for key, value in labels.items()}

    def stop_kind_worker(self, node_name: str, *, keep_node: bool = False) -> None:
        self._require_isolated_kind("stopping a Kind worker")
        container = self._kind_worker_container(node_name)
        stopped = self.executor.run(["docker", "stop", container], timeout=120)
        _require_ok(stopped, f"stop Kind worker container {container}")
        if keep_node:
            return
        _require_ok(
            self.kubectl("delete", "node", container, "--wait=true", timeout=120),
            f"delete the Kubernetes Node {container}",
        )

    def kube_node_uid(self, node_name: str) -> str | None:
        container = self._kind_worker_container(node_name)
        listed = self.kubectl(
            "get", "node", container, "--ignore-not-found", "-o", "jsonpath={.metadata.uid}",
            timeout=15,
        )
        return _require_ok(listed, f"read the uid of {container}").strip() or None

    def delete_kube_node(self, node_name: str, *, uid: str) -> None:
        self._require_isolated_kind("deleting a Kind worker's Node")
        container = self._kind_worker_container(node_name)
        if not re.fullmatch(r"[0-9a-f-]{36}", uid):
            raise ValueError(f"refusing Node uid {uid!r}")
        body = json.dumps(
            {"kind": "DeleteOptions", "apiVersion": "v1", "preconditions": {"uid": uid}}
        )
        _require_ok(
            self.kubectl(
                "delete", "--raw", f"/api/v1/nodes/{container}", "-f", "-",
                input_text=body,
                timeout=60,
            ),
            f"delete the Kubernetes Node {container} with uid {uid}",
        )

    def start_kind_worker(
        self,
        node_name: str,
        labels: Mapping[str, str],
        *,
        timeout: float,
        provider_id: str | None = None,
    ) -> None:
        self._require_isolated_kind("starting a Kind worker")
        container = self._kind_worker_container(node_name)
        if provider_id is not None:
            # A same-name replacement: the stopped container's kubelet starts
            # under a new providerID, so it registers a new instance.
            with tempfile.TemporaryDirectory() as scratch:
                local = Path(scratch) / "kubeadm-flags.env"
                _require_ok(
                    self.executor.run(
                        ["docker", "cp", f"{container}:{KIND_KUBELET_FLAGS}", str(local)],
                        timeout=30,
                    ),
                    f"copy the kubelet flags out of {container}",
                )
                local.write_text(
                    self._rewritten_kubelet_flags(local.read_text(), provider_id, container)
                )
                _require_ok(
                    self.executor.run(
                        ["docker", "cp", str(local), f"{container}:{KIND_KUBELET_FLAGS}"],
                        timeout=30,
                    ),
                    f"copy the kubelet flags into {container}",
                )
        _require_ok(
            self.executor.run(["docker", "start", container], timeout=120),
            f"start Kind worker container {container}",
        )
        if provider_id is not None:
            # A same-name replacement stands for a new machine, which starts
            # with an empty sandbox-manager database: the one the stopped
            # machine left would come back sealed under its drain, holding the
            # drain's records. Its Node was deleted, and sandbox-manager's
            # DaemonSet runs only on a Node with the bring-up labels, which go
            # back on below, so nothing has the database open yet. The cache
            # it described is reformatted on every start of the node.
            _require_ok(
                self.executor.run(
                    ["docker", "exec", container, "rm", "-f", *SANDBOX_MANAGER_DB_FILES],
                    timeout=30,
                ),
                f"remove the sandbox-manager database the stopped {container} left",
            )
        self._await_reregistered(container, labels, timeout=timeout)

    def _await_reregistered(
        self, container: str, labels: Mapping[str, str], *, timeout: float
    ) -> None:
        """Wait for the kubelet to re-register the Node it lost, put back the
        bring-up's labels, then wait for the Node and its node services."""

        deadline = time.monotonic() + timeout
        while not self.kube_node_exists(container):
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Kind worker {container} did not re-register its Node")
            time.sleep(2)
        # The kubelet registers only the labels it was started with; the
        # bring-up labels the node after that, and the delete took those. Put
        # them back first, so a wait below that fails leaves them in place.
        current = self.kind_node_labels(container)
        missing = [f"{key}={value}" for key, value in labels.items() if key not in current]
        if missing:
            _require_ok(
                self.kubectl("label", "node", container, *missing, timeout=30),
                f"restore the labels of {container}",
            )
        # Each wait has the whole budget.
        budget = max(int(timeout), 1)
        _require_ok(
            self.kubectl(
                "wait", "--for=condition=Ready", f"node/{container}", f"--timeout={budget}s",
                timeout=budget + 30,
            ),
            f"await Kind worker {container} Ready",
        )
        # The node services' DaemonSet pods come back with the Node; a sandbox
        # on it can't be deleted until they serve.
        _require_ok(
            self.kubectl(
                "wait", "--for=condition=Ready", "pod", "--all",
                "--field-selector", f"spec.nodeName={container}", f"--timeout={budget}s",
                timeout=budget + 30,
            ),
            f"await the node services on {container}",
        )
        # node-ctl advertises the sandbox network slots on the new Node a
        # moment after its pods are Ready; until then a sandbox pod can't be
        # scheduled there.
        while True:
            listed = self.kubectl(
                "get", "node", container, "-o",
                "jsonpath={.status.allocatable.space\\.pplx\\.net/network-slots}",
                timeout=15,
            )
            slots = _require_ok(listed, f"read the network slots of {container}").strip()
            if slots.isdigit() and int(slots) > 0:
                break
            if time.monotonic() >= deadline + budget:
                raise RuntimeError(f"Kind worker {container} never advertised network slots")
            time.sleep(2)

    def sandbox_row_states(self, sandbox_ids: Sequence[str]) -> list[SandboxRowState]:
        ids = ",".join(_sql_uuid(sandbox_id) for sandbox_id in sandbox_ids)
        out = self._psql(
            SANDBOX_ROW_STATES_SQL.format(sandbox_ids=ids), action="read sandbox row states"
        )
        rows = []
        for line in out.splitlines():
            fields = line.strip().split("|")
            if len(fields) != 6:
                continue
            sandbox_id, lifecycle, placement, active, target, updated_at = fields
            rows.append(
                SandboxRowState(
                    sandbox_id=sandbox_id,
                    lifecycle=lifecycle,
                    placement=placement,
                    active_node_id=active or None,
                    target_node_id=target or None,
                    updated_at=updated_at,
                )
            )
        return rows

    def controller_log_records(self, *, since_time: str) -> list[dict[str, Any]]:
        listing = self.kubectl(
            "get", "pods", "-l", KIND_CONTROLLER_SELECTOR, "-o", "json", timeout=15
        )
        _require_ok(listing, "list cluster-controller pods")
        records: list[dict[str, Any]] = []
        for pod in json.loads(listing.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            containers = (pod.get("spec") or {}).get("containers") or []
            if (
                metadata.get("deletionTimestamp")
                or (pod.get("status") or {}).get("phase") != "Running"
                or not containers
            ):
                continue
            name = _kube_pod_name(str(metadata.get("name", "")))
            logs = self.kubectl(
                "logs", name, "-c", str(containers[0].get("name", "")),
                "--since-time", since_time, timeout=60,
            )
            _require_ok(logs, f"read cluster-controller logs on {name}")
            for line in logs.stdout.splitlines():
                if GC_LOG_NEEDLE not in line:
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if isinstance(record, dict):
                    records.append(record)
        return records

    def restore_pod_document(self, pod_name: str) -> dict[str, Any] | None:
        pod = _kube_pod_name(pod_name)
        result = self.kubectl(
            "get", "pod", pod, "-o", "json", timeout=15, namespace=KIND_SANDBOX_NAMESPACE
        )
        if result.returncode != 0 and "notfound" in result.detail().lower().replace(" ", ""):
            return None
        document = json.loads(_require_ok(result, f"read pod {pod}") or "{}")
        return document if isinstance(document, dict) else None

    def plant_orphaned_restore_pod(
        self,
        template: Mapping[str, Any],
        *,
        name: str,
        sandbox_id: str,
        generation: int,
        token: str,
    ) -> str:
        self._require_isolated_kind("planting an orphaned restore pod")
        manifest = build_planted_orphan(
            template,
            name=_kube_pod_name(name),
            sandbox_id=sandbox_id,
            generation=generation,
            token=token,
        )
        created = self.kubectl(
            "create", "-f", "-", "-o", "json", input_text=json.dumps(manifest), timeout=30,
            namespace=KIND_SANDBOX_NAMESPACE,
        )
        uid = (json.loads(_require_ok(created, f"create the planted orphan {name}") or "{}")
               .get("metadata", {}).get("uid"))
        if not isinstance(uid, str) or not uid:
            raise RuntimeError(f"the planted orphan {name} came back without a uid")
        return uid

    def remove_planted_restore_pods(self, token: str) -> None:
        # Select on the per-plant label only, never a name: whatever else the
        # namespace holds, only this plant can match.
        if not re.fullmatch(r"[a-f0-9]{8}", token):
            raise ValueError(f"refusing plant token {token!r}")
        _require_ok(
            self.kubectl(
                "delete", "pods", "-l", f"{PLANTED_ORPHAN_LABEL}={token}",
                "--ignore-not-found", "--wait=false", timeout=30,
                namespace=KIND_SANDBOX_NAMESPACE,
            ),
            f"remove planted orphan pods {token}",
        )

    def retire_paused_suspend(self, sandbox_id: str, *, generation: int, pod_uid: str) -> str | None:
        self._require_isolated_kind("retiring a paused execution as suspended")
        target = self._returned_value(
            self._psql(
                RETIRE_PAUSED_SUSPEND_SQL.format(
                    sandbox_id=_sql_uuid(sandbox_id),
                    generation=int(generation),
                    pod_uid=_sql_uuid(pod_uid),
                ),
                action="retire a paused execution as suspended",
            )
        )
        return target.removeprefix("target=") if target else None

    # --- node-ctl's unanswered-template wait ---------------------------------
    #
    # One allowlisted key on the worker node-ctl DaemonSet, under its own
    # Lease. The captured literal goes back verbatim: node-ctl falls back to
    # its one-hour default on an unparseable value, and restoring must not
    # change what the bench ran with.

    def acquire_node_ctl_mutation(self, *, stamped: bool = False) -> Callable[[], None]:
        """`stamped` marks this holder on the Lease, so it can be reclaimed if it dies holding it."""

        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]
        stamp = (FIREWALL_RULES_NODE_CTL_HOLDER_ANNOTATION,) if stamped else ()
        ownership = self._acquire_named_mutation_lease(
            f"space-smoke-node-ctl-{context_hash}",
            "worker node-ctl DaemonSet mutation",
            # Only a stamped holder reclaims a dead stamped one; others keep
            # waiting out a dead holder's Lease, as before.
            reclaim_dead_holder=(
                partial(_has_lease_holder_marker, annotation_key=FIREWALL_RULES_NODE_CTL_HOLDER_ANNOTATION) if stamped else None
            ),
            holder_annotations=stamp,
            clear_on_release=stamp,
        )
        self._node_ctl_lease_ownership = ownership

        def release() -> None:
            self._release_lease(ownership)
            if self._node_ctl_lease_ownership is ownership:
                self._node_ctl_lease_ownership = None

        return release

    def unanswered_template_evict_env(self) -> str | None:
        return self._daemonset_env_literal(
            WORKER_NODE_CTL_DAEMONSET, NODE_CTL, UNANSWERED_TEMPLATE_EVICT_AFTER_ENV
        )

    def set_unanswered_template_evict_after(self, seconds: int) -> None:
        low, high = UNANSWERED_TEMPLATE_EVICT_AFTER_BOUNDS
        if isinstance(seconds, bool) or not isinstance(seconds, int) or not low <= seconds <= high:
            raise ValueError(f"refusing an unanswered-template wait of {seconds!r} s outside {low}..{high}")
        self._apply_unanswered_template_evict_env(str(seconds))

    def restore_unanswered_template_evict_env(self, standing: str | None) -> None:
        self._apply_unanswered_template_evict_env(standing)

    def _apply_unanswered_template_evict_env(self, value: str | None) -> None:
        self._set_daemonset_env(
            {WORKER_NODE_CTL_DAEMONSET: value},
            NODE_CTL,
            UNANSWERED_TEMPLATE_EVICT_AFTER_ENV,
            ownership=self._node_ctl_lease_ownership,
            what="worker node-ctl",
        )

    def _daemonset_env_literal(self, daemonset: str, container: str, key: str) -> str | None:
        """The literal `key` holds on a DaemonSet's container, None if unset."""

        result = self.kubectl(
            "get", "daemonset", daemonset, "-o",
            f"jsonpath={{.spec.template.spec.containers[?(@.name=='{container}')].env}}",
            timeout=15,
        )
        _require_ok(result, f"read env of {daemonset}")
        return _env_literals(
            json.loads(result.stdout or "[]"), (key,),
            owner=daemonset,
            value_from_refusal="; refusing to override what a literal restore could not put back",
        )[key]

    def _set_daemonset_env(
        self,
        values: Mapping[str, str | None],
        container: str,
        key: str,
        *,
        ownership: _LeaseOwnership | None,
        what: str,
        rollout_timeout: float = 300,
        shared_deadline: bool = False,
        on_dispatch: Callable[[], None] | None = None,
    ) -> None:
        """Set `key` (None unsets) on each DaemonSet under the caller's Lease, then await every rollout."""

        self._require_isolated_kind(f"{what} env override")
        if ownership is None:
            raise SmokeConfigurationError(
                f"refusing a {what} DaemonSet write without the caller's live mutation Lease"
            )
        deadline = time.monotonic() + rollout_timeout if shared_deadline else None
        self._renew_lease(ownership, f"a {what} DaemonSet write")
        for daemonset, value in values.items():
            set_timeout = (
                min(30.0, max(1.0, deadline - time.monotonic()))
                if deadline is not None
                else 30
            )
            _require_ok(
                self.kubectl(
                    "set",
                    "env",
                    f"daemonset/{daemonset}",
                    "-c",
                    container,
                    f"{key}-" if value is None else f"{key}={value}",
                    timeout=set_timeout,
                    on_dispatch=on_dispatch,
                ),
                f"set env on {daemonset}",
            )
        for daemonset in values:
            remaining = (
                max(0.1, deadline - time.monotonic())
                if deadline is not None
                else rollout_timeout
            )
            self._await_daemonset_rollout(
                daemonset, timeout=remaining, shared_deadline=shared_deadline
            )

    def _await_daemonset_rollout(
        self, name: str, *, timeout: float, shared_deadline: bool = False
    ) -> None:
        """`rollout status`, then until each node runs one pod and none is Terminating.

        The node services surge: the replaced pod is still shutting down when
        the rollout reports done, and a per-node read would find two pods.
        """

        shared_end = time.monotonic() + timeout if shared_deadline else None
        rollout_secs = max(1, math.ceil(timeout)) if shared_deadline else int(timeout)
        kubectl_timeout = max(2.0, timeout + 2.0) if shared_deadline else timeout + 30
        _require_ok(
            self.kubectl(
                "rollout", "status", f"daemonset/{name}", f"--timeout={rollout_secs}s",
                timeout=kubectl_timeout,
            ),
            f"await rollout of {name}",
        )
        deadline = shared_end if shared_end is not None else time.monotonic() + timeout
        while True:
            read_timeout = (
                min(15.0, max(1.0, deadline - time.monotonic()))
                if shared_end is not None
                else 15
            )
            daemonset = json.loads(
                _require_ok(
                    self.kubectl("get", "daemonset", name, "-o", "json", timeout=read_timeout),
                    f"read {name}",
                )
            )
            desired = int((daemonset.get("status") or {}).get("desiredNumberScheduled", 0))
            match_labels = daemonset["spec"]["selector"].get("matchLabels") or {}
            if not match_labels:
                raise SmokeConfigurationError(f"{name} has no matchLabels selector to list its pods by")
            selector = ",".join(f"{key}={value}" for key, value in sorted(match_labels.items()))
            pods_timeout = (
                min(15.0, max(1.0, deadline - time.monotonic()))
                if shared_end is not None
                else 15
            )
            pods = json.loads(
                _require_ok(
                    self.kubectl("get", "pods", "-l", selector, "-o", "json", timeout=pods_timeout),
                    f"list {name} pods",
                )
            ).get("items", [])
            terminating = [pod["metadata"]["name"] for pod in pods if pod["metadata"].get("deletionTimestamp")]
            if not terminating and len(pods) == desired:
                return
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"{name} pods did not settle to {desired} within {timeout:g}s "
                    f"(present={len(pods)}, terminating={terminating})"
                )
            sleep_for = (
                min(2.0, max(0.0, deadline - time.monotonic()))
                if shared_end is not None
                else 2
            )
            if sleep_for > 0:
                time.sleep(sleep_for)

    def running_unanswered_template_evict_env(self, node_name: str) -> str | None:
        return self._node_service_env(node_name, NODE_CTL).get(UNANSWERED_TEMPLATE_EVICT_AFTER_ENV)

    # --- node-ctl's egress forward rules label --------------------------------
    #
    # The three keys in `FORWARD_RULES_LABEL_ENV_KEYS` on the worker node-ctl
    # DaemonSet, under the node-ctl mutation Lease, and one smoke-owned link
    # to the installed shim on a worker's host.

    def forward_rules_label_env(self) -> dict[str, str | None]:
        return {
            key: self._daemonset_env_literal(WORKER_NODE_CTL_DAEMONSET, NODE_CTL, key)
            for key in FORWARD_RULES_LABEL_ENV_KEYS
        }

    def set_forward_rules_label_env(self, values: Mapping[str, str | None]) -> None:
        """Set each key (None unsets) in one DaemonSet change, then await the rollout."""

        for key, value in values.items():
            _check_forward_rules_label_env(key, value)
        self._require_isolated_kind("worker node-ctl env override")
        ownership = self._node_ctl_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                "refusing a worker node-ctl DaemonSet write without the caller's live mutation Lease"
            )
        self._renew_lease(ownership, "a worker node-ctl DaemonSet write")
        _require_ok(
            self.kubectl(
                "set", "env", f"daemonset/{WORKER_NODE_CTL_DAEMONSET}", "-c", NODE_CTL,
                *(f"{key}-" if value is None else f"{key}={value}" for key, value in values.items()),
                timeout=30,
            ),
            f"set env on {WORKER_NODE_CTL_DAEMONSET}",
        )
        self._await_daemonset_rollout(WORKER_NODE_CTL_DAEMONSET, timeout=300)

    def running_forward_rules_label_env(self, node_name: str) -> dict[str, str | None]:
        return self._node_service_env(node_name, NODE_CTL, *FORWARD_RULES_LABEL_ENV_KEYS)

    def node_ctl_poll_interval_seconds(self) -> int:
        result = self.kubectl("get", "daemonset", WORKER_NODE_CTL_DAEMONSET, "-o", "json", timeout=15)
        daemonset = json.loads(_require_ok(result, f"read {WORKER_NODE_CTL_DAEMONSET}") or "{}")
        containers = ((((daemonset.get("spec") or {}).get("template") or {}).get("spec") or {}).get("containers")) or []
        matching = [container for container in containers if container.get("name") == NODE_CTL]
        if len(matching) != 1:
            raise SmokeConfigurationError(f"{WORKER_NODE_CTL_DAEMONSET} has {len(matching)} {NODE_CTL} containers")
        # The chart passes the flag in `command`; `args` is read too.
        return _node_ctl_poll_interval_seconds([*(matching[0].get("command") or []), *(matching[0].get("args") or [])])

    def link_smoke_shim(self, node_name: str, *, present: bool) -> None:
        """Point `FORWARD_RULES_SMOKE_SHIM_LINK` on the worker at the installed shim, or remove it."""

        self._require_isolated_kind("smoke shim link")
        ownership = self._node_ctl_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError("refusing a smoke shim link change without the caller's live mutation Lease")
        self._renew_lease(ownership, "a smoke shim link change")
        command = (
            ("ln", "-sfn", FORWARD_RULES_INSTALLED_SHIM, FORWARD_RULES_SMOKE_SHIM_LINK)
            if present
            else ("rm", "-f", FORWARD_RULES_SMOKE_SHIM_LINK)
        )
        _require_ok(self._docker_exec(node_name, *command), f"{' '.join(command[:2])} the smoke shim link on {node_name}")

    def label_field_managers(self, node_name: str, key: str) -> list[str]:
        """The field managers whose managed fields hold the Node label `key`."""

        field = f"f:{_label_key(key)}"
        return sorted({
            str(entry.get("manager"))
            for entry in (self._node_json_with_managed_fields(node_name).get("metadata") or {}).get("managedFields") or []
            if field in (((entry.get("fieldsV1") or {}).get("f:metadata") or {}).get("f:labels") or {})
        })

    def _node_json_with_managed_fields(self, node_name: str) -> dict[str, Any]:
        """The Node with its managed fields, which `kubectl get -o json` leaves out by default."""

        result = self.kubectl(
            "get", "node", _kube_node_name(node_name), "-o", "json", "--show-managed-fields=true", timeout=15
        )
        return json.loads(_require_ok(result, f"read node {node_name} with its managed fields") or "{}")

    # --- node-manager's execution allowlist ----------------------------------
    #
    # One key, `SPACE_ALLOWED_EXECUTION_ENVIRONMENTS`, on the worker and the
    # builder node-manager DaemonSets, under its own Lease
    # (`space_smoke/execution_environment.py`). The captured literals go back
    # verbatim.

    def _node_manager_lease_name(self) -> str:
        context_hash = hashlib.sha256(self.config.context.encode()).hexdigest()[:16]
        return f"space-smoke-node-manager-{context_hash}"

    def _ensure_no_recorded_worker_slots_before_node_manager_takeover(
        self, previous: Mapping[str, object], ownership: _LeaseOwnership
    ) -> None:
        observed = self.kubectl("get", "lease", self._public_api_lease_name(), "-o", "json", timeout=15)
        if observed.returncode != 0:
            if "notfound" not in observed.detail().lower():
                raise SmokeConfigurationError(
                    "could not inspect the public API mutation Lease while taking over node-manager Lease: "
                    f"{observed.detail() or '<no output>'}"
                )
        elif _lease_annotations(_lease_document(observed.stdout)).get(NETWORK_POOL_MAX_SLOTS_ANNOTATION):
            raise SmokeConfigurationError(
                "refusing node-manager Lease takeover while the public API mutation Lease still "
                "records an un-repaired worker network-slot setting"
            )
        if _lease_annotations(previous).get(NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION) is not None:
            self._renew_lease(
                ownership,
                "clearing the worker slot-pool holder marker",
                {NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION: None},
            )

    def acquire_node_manager_mutation(self) -> Callable[[], None]:
        # Held from admission until the allowlist is back, which can be a
        # whole scenario and its cleanup, so it outlasts the longest budget.
        # Only a dead holder stamped by `acquire_worker_network_slots_mutation`
        # may be reclaimed here: an unannotated execution-allowlist Lease whose
        # restore failed deliberately blocks the next run until manual cleanup.
        ownership = self._acquire_named_mutation_lease(
            self._node_manager_lease_name(),
            "node-manager DaemonSet mutation",
            repair=self._ensure_no_recorded_worker_slots_before_node_manager_takeover,
            reclaim_dead_holder=_is_slot_pool_node_manager_lease,
            duration_seconds=NODE_MANAGER_MUTATION_LEASE_DURATION_SECONDS,
        )
        self._node_manager_lease_ownership = ownership

        def release() -> None:
            try:
                self._release_lease(ownership)
            finally:
                if self._node_manager_lease_ownership is ownership:
                    self._node_manager_lease_ownership = None

        return release

    def acquire_worker_network_slots_mutation(self) -> Callable[[], None]:
        # Stamped atomically on acquisition so a killed slot-pool holder can be
        # reclaimed by `repair_orphaned_limiter_faults` without ever reclaiming
        # an unannotated execution-allowlist Lease.
        ownership = self._acquire_named_mutation_lease(
            self._node_manager_lease_name(),
            "node-manager DaemonSet mutation",
            reclaim_dead_holder=_is_slot_pool_node_manager_lease,
            holder_annotations=(NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION,),
            clear_on_release=(NODE_MANAGER_SLOT_POOL_HOLDER_ANNOTATION,),
            duration_seconds=NODE_MANAGER_MUTATION_LEASE_DURATION_SECONDS,
        )
        self._node_manager_lease_ownership = ownership

        def release() -> None:
            try:
                self._release_lease(ownership)
            finally:
                if self._node_manager_lease_ownership is ownership:
                    self._node_manager_lease_ownership = None

        return release

    def node_manager_allowed_environments(self) -> dict[str, str | None]:
        return {
            daemonset: self._daemonset_env_literal(daemonset, NODE_MANAGER, ALLOWED_ENVIRONMENTS_ENV)
            for daemonset in NODE_MANAGER_DAEMONSETS
        }

    def set_node_manager_allowed_environments(self, values: Mapping[str, str | None]) -> None:
        unknown = set(values) - set(NODE_MANAGER_DAEMONSETS)
        if unknown:
            raise ValueError(f"refusing to write env on {sorted(unknown)}, not a node-manager DaemonSet")
        for value in values.values():
            if value is not None and (not value or "\n" in value):
                raise ValueError(f"refusing allowlist literal {value!r}")
        self._set_daemonset_env(
            values,
            NODE_MANAGER,
            ALLOWED_ENVIRONMENTS_ENV,
            ownership=self._node_manager_lease_ownership,
            what="node-manager",
        )

    def worker_network_pool_max_slots_env(self) -> str | None:
        return self._daemonset_env_literal(NODE_MANAGER_DAEMONSETS[0], NODE_MANAGER, NETWORK_POOL_MAX_SLOTS_ENV)

    def set_worker_network_pool_max_slots_env(
        self,
        value: str | None,
        *,
        record: tuple[str | None, Mapping[str, int]] | None = None,
        rollout_timeout: float = 300,
        shared_deadline: bool = False,
    ) -> None:
        """Set `SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS` on worker node-manager under both mutation Leases."""

        if not _valid_network_pool_max_slots_literal(value):
            raise ValueError(f"refusing worker network-slot literal {value!r}")
        action = (
            "a worker network-slot env override"
            if record is not None
            else "a worker network-slot env restore"
        )
        public_ownership = self._held_public_api_lease(action)
        if self._node_manager_lease_ownership is None:
            raise SmokeConfigurationError(
                "refusing a worker network-slot write without the caller's live node-manager mutation Lease"
            )
        if record is not None:
            standing_env, standing_capacities = record
            encoded = json.dumps(
                {"env": standing_env, "capacities": {str(k): int(v) for k, v in standing_capacities.items()}},
                sort_keys=True,
            )
            _recorded_network_pool_max_slots(encoded)
            self._renew_lease(
                public_ownership,
                action,
                {NETWORK_POOL_MAX_SLOTS_ANNOTATION: encoded},
            )
        else:
            self._renew_lease(public_ownership, action)
        self._set_daemonset_env(
            {NODE_MANAGER_DAEMONSETS[0]: value},
            NODE_MANAGER,
            NETWORK_POOL_MAX_SLOTS_ENV,
            ownership=self._node_manager_lease_ownership,
            what="worker node-manager",
            rollout_timeout=rollout_timeout,
            shared_deadline=shared_deadline,
        )

    def restore_worker_network_pool_max_slots_env(
        self,
        standing_env: str | None,
        standing_capacities: Mapping[str, int],
        *,
        rollout_timeout: float = 300,
        settle_timeout: float = 120,
        shared_deadline: bool = False,
    ) -> None:
        """Restore `SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS`, await standing node capacities, and clear record."""

        expected = expected_worker_network_pool_capacity(standing_env)
        if not standing_capacities or any(
            not isinstance(node, str)
            or not node
            or not isinstance(count, int)
            or isinstance(count, bool)
            or count != expected
            for node, count in standing_capacities.items()
        ):
            raise SmokeConfigurationError(
                f"refusing worker network-slot restore whose standing env {standing_env!r} "
                f"(produces {expected}) disagrees with capacities {dict(standing_capacities)!r}"
            )
        public_ownership = self._held_public_api_lease("a worker network-slot env restore")
        deadline = time.monotonic() + rollout_timeout if shared_deadline else None
        self.set_worker_network_pool_max_slots_env(
            standing_env,
            rollout_timeout=max(0.1, deadline - time.monotonic()) if deadline is not None else rollout_timeout,
            shared_deadline=shared_deadline,
        )
        remaining_settle = (
            max(0.0, deadline - time.monotonic())
            if deadline is not None
            else settle_timeout
        )
        self._await_repaired_worker_network_slots(standing_env, standing_capacities, timeout=remaining_settle)
        self._renew_lease(
            public_ownership,
            "clearing the worker network-slot setting record",
            {NETWORK_POOL_MAX_SLOTS_ANNOTATION: None},
        )

    def _await_repaired_worker_network_slots(
        self, standing_env: str | None, standing_capacities: Mapping[str, int], *, timeout: float
    ) -> None:
        # Every current sandbox node, not just the recorded ones: a worker that
        # joined during the override advertises the shrunk count too. Nodes
        # that left the pool drop out of the read.
        expected = expected_worker_network_pool_capacity(standing_env)
        deadline = time.monotonic() + timeout
        last_nudge: float | None = None
        last: dict[str, SandboxNodeSlots] = {}
        while True:
            last = self.sandbox_node_slots()
            pending = [
                node_name
                for node_name, slots in last.items()
                if slots.capacity != expected or slots.allocatable != expected
            ]
            if not pending:
                return
            now = time.monotonic()
            if now >= deadline:
                raise SmokeConfigurationError(
                    f"worker network-slot capacity did not return to {expected} on every sandbox node "
                    f"(standing record {dict(standing_capacities)}) within {timeout:g}s (last read: {last})"
                )
            if last_nudge is None or now - last_nudge >= _NODE_CTL_SLOT_RECONCILE_NUDGE_SECONDS:
                for node_name in pending:
                    self.publish_node_ctl_facet(node_name, "template-inventory")
                last_nudge = time.monotonic()
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(1.0, remaining))

    def occupied_worker_network_slots_at_or_above(
        self, min_slot_id: int
    ) -> dict[str, tuple[OccupiedNetworkSlot, ...]]:
        """Per worker node: persisted `network_slots` rows at or above `min_slot_id` that block shrink.

        Mirrors `validate_startup_ownership` in `slot_pool/db.rs`: shrinking
        `SPACE_NODEMGR_NETWORK_POOL_MAX_SLOTS` to `min_slot_id` fails startup
        with `UnsafeShrink` if any persisted slot `>= min_slot_id` still carries
        ownership fields or non-torn-down interface state.
        """

        if min_slot_id < 1:
            raise ValueError(f"min_slot_id must be >= 1, got {min_slot_id}")
        occupied: dict[str, tuple[OccupiedNetworkSlot, ...]] = {}
        for node_name in self.node_manager_nodes(roles=(WORKER_ROLE,)):
            rows = self._query_worker_occupied_slots(node_name, min_slot_id)
            if rows:
                occupied[node_name] = rows
        return occupied

    def _query_worker_occupied_slots(
        self, node_name: str, min_slot_id: int
    ) -> tuple[OccupiedNetworkSlot, ...]:
        self._require_isolated_kind("on-node operations")
        script = (
            "import contextlib, json, os, sqlite3, sys, time\n"
            "db_path = '/space/run/node-manager/node-manager.db'\n"
            "min_slot_id = int(sys.argv[1])\n"
            "query = (\n"
            "    \"SELECT slot_id, NULLIF(sandbox_id, ''), state, health, (\"\n"
            "    \"COALESCE(sandbox_id, '') != '' \"\n"
            "    \"OR COALESCE(sandbox_uid, 0) != 0 \"\n"
            "    \"OR pid IS NOT NULL \"\n"
            "    \"OR pod_netns_path IS NOT NULL \"\n"
            "    \"OR memory_reservation_mib IS NOT NULL\"\n"
            "    \") FROM network_slots \"\n"
            "    \"WHERE slot_id >= ? AND (\"\n"
            "    \"COALESCE(sandbox_id, '') != '' \"\n"
            "    \"OR COALESCE(sandbox_uid, 0) != 0 \"\n"
            "    \"OR pid IS NOT NULL \"\n"
            "    \"OR pod_netns_path IS NOT NULL \"\n"
            "    \"OR memory_reservation_mib IS NOT NULL \"\n"
            "    \"OR state != 'missing' \"\n"
            "    \"OR health != 'unknown'\"\n"
            "    \") ORDER BY slot_id\"\n"
            ")\n"
            "last_error = None\n"
            "for attempt in range(3):\n"
            "    if not os.path.exists(db_path):\n"
            "        print('[]')\n"
            "        raise SystemExit(0)\n"
            "    try:\n"
            "        with contextlib.closing(\n"
            "            sqlite3.connect(f'file:{db_path}?mode=ro', uri=True, timeout=5.0, isolation_level=None)\n"
            "        ) as conn:\n"
            "            conn.execute('PRAGMA busy_timeout = 5000')\n"
            "            conn.execute('BEGIN DEFERRED')\n"
            "            try:\n"
            "                rows = conn.execute(query, (min_slot_id,)).fetchall()\n"
            "            finally:\n"
            "                with contextlib.suppress(sqlite3.Error):\n"
            "                    conn.execute('ROLLBACK')\n"
            "        print(json.dumps(rows))\n"
            "        raise SystemExit(0)\n"
            "    except sqlite3.OperationalError as error:\n"
            "        message = str(error).lower()\n"
            "        if 'no such table' in message or (\n"
            "            'unable to open database file' in message and not os.path.exists(db_path)\n"
            "        ):\n"
            "            print('[]')\n"
            "            raise SystemExit(0) from None\n"
            "        last_error = error\n"
            "    except sqlite3.DatabaseError as error:\n"
            "        last_error = error\n"
            "    if attempt + 1 < 3:\n"
            "        time.sleep(0.2)\n"
            "print(f'sqlite read failed after 3 attempts: {last_error}', file=sys.stderr)\n"
            "raise SystemExit(1)\n"
        )
        # Run in the Kind node container (`kindest/node` ships `/usr/bin/python3`
        # with stdlib `sqlite3` and shares the `/space/run` hostPath inode with
        # `space-node-manager`); `_node_shell_exec` uses `space-worker`, which
        # carries neither `python3` nor `sqlite3`.
        result = self._docker_exec(node_name, "python3", "-c", script, str(min_slot_id), timeout=30)
        if result.returncode != 0:
            raise SmokeConfigurationError(
                f"could not read {node_name}'s node-manager.db: {result.detail() or '<no output>'}"
            )
        try:
            raw_rows = json.loads(result.stdout or "[]")
        except json.JSONDecodeError as error:
            raise SmokeConfigurationError(
                f"could not decode {node_name}'s node-manager.db slot rows: {result.stdout!r}"
            ) from error
        if not isinstance(raw_rows, list) or not all(
            isinstance(row, list) and len(row) == 5 for row in raw_rows
        ):
            raise SmokeConfigurationError(
                f"unexpected {node_name} node-manager.db slot row payload: {raw_rows!r}"
            )
        return tuple(
            OccupiedNetworkSlot(
                slot_id=int(slot_id),
                sandbox_id=str(sandbox_id) if sandbox_id is not None else None,
                state=str(state),
                health=str(health),
                owned=bool(owned),
            )
            for slot_id, sandbox_id, state, health, owned in raw_rows
        )

    def node_manager_daemonsets(self) -> Mapping[str, str]:
        return dict(zip((WORKER_ROLE, BUILDER_ROLE), NODE_MANAGER_DAEMONSETS))

    def node_manager_nodes(self, roles: Collection[str] = NODE_ROLES) -> tuple[str, ...]:
        kind_roles = {WORKER_ROLE: KIND_WORKER_ROLE, BUILDER_ROLE: KIND_BUILDER_ROLE}
        unknown = sorted(set(roles) - set(kind_roles))
        if unknown:
            raise ValueError(f"no node-manager role {unknown}; known: {sorted(kind_roles)}")
        nodes: set[str] = set()
        for role in (kind_roles[role] for role in NODE_ROLES if role in roles):
            result = self.kubectl(
                "get", "pods", "-l", _node_service_selector(NODE_MANAGER, role=role),
                "-o", "jsonpath={.items[*].spec.nodeName}", timeout=15,
            )
            nodes.update(_require_ok(result, f"list {role} node-manager pods").split())
        return tuple(sorted(_kube_node_name(node) for node in nodes))

    def install_runtime_release(self, node_name: str, release: str) -> str:
        if not re.fullmatch(r"[a-z]+-[0-9]+\.[0-9]+\.[0-9]+", release):
            raise ValueError(f"refusing runtime release {release!r}")
        result = self._node_shell_exec(
            node_name, f"space-rtmgr runtimes install {shlex.quote(release)}", timeout=600
        )
        return _require_ok(result, f"install runtime {release} on {node_name}")

    def local_template_names(self, node_name: str) -> frozenset[str]:
        result = self._node_shell_exec(node_name, "space-tmplmgr list", timeout=60)
        output = _require_ok(result, f"list templates on {node_name}")
        # A box-drawn table whose first column is the name; the header row
        # says NAME and the rules hold no name-shaped cell.
        names = set()
        for line in output.splitlines():
            cells = [cell.strip() for cell in re.split(r"[\u2500-\u257f|]", line)]
            first = next((cell for cell in cells if cell), "")
            if re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", first):
                names.add(first)
        return frozenset(names)

    def node_template_presence(self, node_name: str) -> NodeTemplatePresence:
        result = self.kubectl("get", "node", _kube_node_name(node_name), "-o", "json", timeout=15)
        metadata = json.loads(_require_ok(result, f"read {node_name}") or "{}").get("metadata") or {}
        labels = metadata.get("labels") or {}
        annotations = metadata.get("annotations") or {}
        return NodeTemplatePresence(
            labels=frozenset(str(k) for k in labels if str(k).startswith(NODE_TEMPLATE_PRESENCE_PREFIX)),
            annotations={
                str(k): str(v) for k, v in annotations.items() if str(k).startswith(NODE_TEMPLATE_PRESENCE_PREFIX)
            },
        )

    def reconcile_node_ctl_facet(self, node_name: str, facet: str) -> None:
        _require_ok(
            self._node_shell_exec(node_name, f"space-nodectl reconcile --facet {shlex.quote(facet)}", timeout=30),
            f"reconcile node-ctl facet {facet} on {node_name}",
        )

    def node_ctl_facet_run(self, node_name: str, facet: str) -> NodeCtlFacetRun:
        result = self._node_shell_exec(
            node_name, f"space-nodectl facet status {shlex.quote(facet)} --json", timeout=30
        )
        state = json.loads(_require_ok(result, f"read node-ctl facet {facet} status on {node_name}") or "{}")
        inbound = next(
            (entry.get("inbound") for entry in state.get("facets") or [] if entry.get("facet") == facet), None
        )
        if not inbound:
            raise RuntimeError(f"node-ctl on {node_name} reports no inbound status for facet {facet}")
        return NodeCtlFacetRun(
            last_started_at=int(inbound["last_started_at_unix_secs"]),
            last_completed_at=int(inbound["last_completed_at_unix_secs"]),
            last_success_at=int(inbound["last_success_at_unix_secs"]),
            running=bool(inbound["running"]),
            last_error=str(inbound.get("last_error") or ""),
        )

    def node_ctl_log(self, node_name: str, *, since_time: str) -> str:
        return self._node_service_logs(node_name, NODE_CTL, since_time=since_time)
    # --- stopped-resident re-placement ---------------------------------------
    #
    # Thin wrappers; the key/value lists and the verdicts live in
    # `space_smoke.stopped_replacement`. The controller-mutation Lease is
    # `acquire_controller_mutation` above.

    def stopped_replacement_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(
            self._controller_deployment(), STOPPED_REPLACEMENT_ENV_KEYS
        )

    def running_controller_stopped_replacement_envs(self) -> list[dict[str, str | None]]:
        return self._running_controller_env_literals(
            STOPPED_REPLACEMENT_ENV_KEYS, value_from_refusal="; the scenario reads only literal flags"
        )

    def _running_controller_env_literals(
        self, keys: Sequence[str], *, value_from_refusal: str
    ) -> list[dict[str, str | None]]:
        """The literals of `keys` on every running, not-terminating controller pod."""

        listing = self.kubectl(
            "get", "pods", "-l", KIND_CONTROLLER_SELECTOR, "-o", "json", timeout=15
        )
        _require_ok(listing, "list cluster-controller pods")
        envs: list[dict[str, str | None]] = []
        for pod in json.loads(listing.stdout or "{}").get("items", []):
            metadata = pod.get("metadata") or {}
            if (pod.get("status") or {}).get("phase") != "Running" or metadata.get(
                "deletionTimestamp"
            ):
                continue
            containers = (pod.get("spec") or {}).get("containers") or [{}]
            envs.append(
                _env_literals(
                    containers[0].get("env") or [],
                    keys,
                    owner=str(metadata.get("name", "a cluster-controller pod")),
                    value_from_refusal=value_from_refusal,
                )
            )
        return envs

    def set_stopped_replacement_env(self, overrides: Mapping[str, str]) -> None:
        validate_stopped_replacement_overrides(overrides)
        self._apply_stopped_replacement_env(overrides)

    def restore_stopped_replacement_env(self, standing: Mapping[str, str | None]) -> None:
        # The captured literals go back verbatim: `truthy_default` reads an
        # unrecognized value as the default, and restoring must not change that.
        validate_stopped_replacement_keys(standing)
        self._apply_stopped_replacement_env(standing)

    def _apply_stopped_replacement_env(self, values: Mapping[str, str | None]) -> None:
        self._require_isolated_kind("stopped-replacement controller env override")
        ownership = self._retention_lease_ownership
        if ownership is None:
            raise SmokeConfigurationError(
                "refusing a stopped-replacement controller deployment write without the "
                "caller's live mutation Lease"
            )
        self._assert_lease_owned(ownership, "a stopped-replacement controller deployment write")
        self._set_deployment_env(self._controller_deployment(), values, timeout=180)

    def stopped_residency(self, sandbox_id: str) -> StoppedResidency:
        row = self._psql(
            STOPPED_RESIDENCY_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="read sandbox placement columns",
        )
        if not row:
            raise RuntimeError(f"sandbox {sandbox_id} has no sandboxes row")
        lifecycle, node, placement, marker = (part.strip() for part in row.split("|", 3))
        return StoppedResidency(
            lifecycle=lifecycle,
            active_node_id=node or None,
            placement=placement,
            evacuation_restore_target=marker or None,
        )

    def disk_snapshot_ids(self, sandbox_id: str) -> list[str]:
        rows = self._psql(
            DISK_SNAPSHOT_IDS_SQL.format(sandbox_id=_sql_uuid(sandbox_id)),
            action="list disk snapshots",
        )
        return [line.strip() for line in rows.splitlines() if line.strip()]

    def sandbox_manager_lifecycle(self, node_name: str, sandbox_id: str) -> str:
        canonical = _sql_uuid(sandbox_id)
        result = self._node_shell_exec(
            node_name, f"/space/bin/space-sbxmgr doctor {canonical}", timeout=30
        )
        output = _require_ok(result, f"read sandbox-manager state of {canonical} on {node_name}")
        return parse_doctor_lifecycle(output)

    # --- template-manager startup recovery -------------------------------

    def other_sandbox_worker_node(self, excluding_node: str) -> str:
        nodes = [n for n in self.sandbox_pool_nodes() if n != _kube_node_name(excluding_node)]
        if not nodes:
            raise SmokeConfigurationError(
                f"no sandbox-pool node other than {excluding_node}; the startup "
                "recovery scenario needs a second worker to restart"
            )
        return nodes[0]

    def _template_digest_path(self, template: str, digest: str) -> str:
        return f"{TEMPLATE_CACHE_ROOT}/{_smoke_template_name(template)}/{_template_digest(digest)}"

    def remove_template_digest_dir(self, node_name: str, template: str, digest: str) -> None:
        path = shlex.quote(self._template_digest_path(template, digest))
        _require_ok(
            self._node_shell_exec(node_name, f"rm -rf {path}", timeout=60),
            f"remove digest dir {digest} of {template} on {node_name}",
        )

    def orphan_template_digest_dir(self, node_name: str, template: str, digest: str) -> None:
        name = _smoke_template_name(template)
        digest = _template_digest(digest)
        name_dir = f"{TEMPLATE_CACHE_ROOT}/{name}"
        stash = _template_stash_dir(name)
        # The stash sits beside the name directories under a dot-prefixed name,
        # which recovery's directory walk skips; `delete_template` removes it
        # too, so a failure mid-way leaves nothing the scope does not own.
        script = " && ".join(
            [
                "set -eu",
                f"test -d {shlex.quote(f'{name_dir}/{digest}')}",
                f"rm -rf {shlex.quote(stash)}",
                f"mkdir -p {shlex.quote(stash)}",
                f"mv {shlex.quote(f'{name_dir}/{digest}')} {shlex.quote(stash)}/",
                f"space-tmplmgr delete-template --template {name}",
                f"rm -rf {shlex.quote(name_dir)}",
                f"install -d -m 2770 -o {TEMPLATE_CACHE_OWNER} -g {TEMPLATE_CACHE_GROUP} "
                f"{shlex.quote(name_dir)}",
                f"mv {shlex.quote(f'{stash}/{digest}')} {shlex.quote(name_dir)}/",
                f"rmdir {shlex.quote(stash)}",
            ]
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=120),
            f"orphan digest dir {digest} of {template} on {node_name}",
        )

    def corrupt_template_rootfs(self, node_name: str, template: str, digest: str) -> None:
        rootfs = shlex.quote(f"{self._template_digest_path(template, digest)}/rootfs.ext4")
        script = " && ".join(
            [
                "set -eu",
                f"test -f {rootfs}",
                f"dd if=/dev/zero of={rootfs} bs=4096 count=1 conv=notrunc status=none",
                "sync",
            ]
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=60),
            f"corrupt rootfs of {template}/{digest} on {node_name}",
        )

    def truncate_template_rootfs(
        self, node_name: str, template: str, digest: str, *, bytes_removed: int
    ) -> None:
        if bytes_removed <= 0 or bytes_removed > 1024**2:
            raise ValueError(f"refusing to truncate by {bytes_removed} bytes")
        rootfs = shlex.quote(f"{self._template_digest_path(template, digest)}/rootfs.ext4")
        script = " && ".join(
            [
                "set -eu",
                f"cur=$(stat -c %s {rootfs})",
                f'test "$cur" -gt {bytes_removed}',
                f'truncate -s "$((cur - {bytes_removed}))" {rootfs}',
                "sync",
            ]
        )
        _require_ok(
            self._node_shell_exec(node_name, script, timeout=60),
            f"truncate rootfs of {template}/{digest} on {node_name}",
        )

    def restart_node_service(self, node_name: str, component: str, *, timeout: float) -> str:
        """Delete one node service's pod and wait for its Ready replacement.

        Only that service restarts: the node's sandboxes keep running under the
        host runtime-supervisor, and its other services keep serving.
        """

        self._require_isolated_kind("node-service restarts")
        pod = self._node_service_pod(node_name, component)
        _require_ok(
            self.kubectl("delete", "pod", pod, "--wait=true", timeout=timeout),
            f"delete {component} pod {pod}",
        )
        deadline = time.monotonic() + timeout
        while True:
            result = self.kubectl(
                "get",
                "pods",
                "-l",
                _node_service_selector(component),
                "--field-selector",
                f"spec.nodeName={_kube_node_name(node_name)}",
                "-o",
                "json",
                timeout=15,
            )
            ready = _ready_pod_names(
                _require_ok(result, f"list {component} pods on {node_name}"), excluding=pod
            )
            if len(ready) == 1:
                return ready[0]
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"no Ready replacement {component} pod on {node_name} within "
                    f"{timeout:.0f}s after deleting {pod} (ready: {ready})"
                )
            time.sleep(5)

    def node_sandbox_state(self, node_name: str, sandbox_id: str) -> str | None:
        """The sandbox's row state in that node's sandbox-manager, or None without a row."""

        # The short id is hex only, so it needs no quoting in the script.
        script = _NODE_SANDBOX_STATE_SCRIPT.replace(
            "__SHORT_ID__", _sql_uuid(sandbox_id)[-8:]
        ).replace("__STATES__", "|".join(_SANDBOX_MANAGER_ROW_STATES))
        result = self._node_shell_exec(node_name, script, timeout=60)
        if result.returncode == 3:
            return None
        state = _require_ok(result, f"read sandbox {sandbox_id}'s row on {node_name}").strip()
        if state not in _SANDBOX_MANAGER_ROW_STATES:
            raise RuntimeError(
                f"sandbox {sandbox_id}'s row on {node_name} has no recognizable state: {state!r}"
            )
        return state

    def node_disk_snapshot(self, node_name: str, sandbox_id: str) -> str:
        canonical = _sql_uuid(sandbox_id)
        result = self._node_shell_exec(
            node_name, f"space-sbxmgr snapshot --disk {canonical}", timeout=120
        )
        out = _require_ok(result, f"take a disk snapshot of {canonical} on {node_name}")
        # `Disk snapshot: <label> -> <name>`
        name = out.strip().rsplit("->", 1)[-1].strip()
        if not _NODE_SNAPSHOT_NAME.fullmatch(name):
            raise RuntimeError(f"space-sbxmgr snapshot printed no snapshot name: {out.strip()!r}")
        return name

    def node_rollback(self, node_name: str, sandbox_id: str, snapshot: str) -> NodeCliOutcome:
        canonical = _sql_uuid(sandbox_id)
        if not _NODE_SNAPSHOT_NAME.fullmatch(snapshot):
            raise ValueError(f"refusing snapshot name {snapshot!r}")
        result = self._node_shell_exec(
            node_name, f"space-sbxmgr rollback {canonical} {shlex.quote(snapshot)}", timeout=180
        )
        return NodeCliOutcome(
            exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr
        )

    def pause_in_memory(self, sandbox_id: str) -> None:
        """Native `:pause`: keep the VM resident, paused. Returns once accepted."""

        self._require_isolated_kind("native pause")
        public_id = f"sbx_{_sql_uuid(sandbox_id)}"
        request = Request(
            self.config.api_url.rstrip("/") + f"/v1/sandboxes/{quote(public_id, safe='')}:pause",
            method="POST",
            headers={
                "Authorization": "Bearer " + self._admin_token(),
                "Content-Type": "application/json",
                "Idempotency-Key": f"space-smoke-pause-{secrets.token_hex(8)}",
            },
            data=b"{}",
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                response.read()
        except HTTPError as error:
            raise RuntimeError(f"native :pause returned HTTP {error.code}") from None
        except (URLError, OSError):
            raise RuntimeError("native :pause failed") from None

    def native_sandbox_state(self, sandbox_id: str) -> str:
        """The sandbox's control-plane `state` from the native `/v1` read."""

        payload = self._admin_v1("GET", f"sandboxes/sbx_{quote(_sql_uuid(sandbox_id), safe='')}")
        state = payload.get("state") if isinstance(payload, dict) else None
        return str(state) if isinstance(state, str) else ""

    def native_sandbox_present(self, sandbox_id: str) -> bool:
        """Whether the native `/v1` read still finds the sandbox (False on 404)."""

        self._require_isolated_kind("native sandbox read")
        public_id = f"sbx_{_sql_uuid(sandbox_id)}"
        request = Request(
            self.config.api_url.rstrip("/") + f"/v1/sandboxes/{quote(public_id, safe='')}",
            method="GET",
            headers={"Authorization": "Bearer " + self._admin_token()},
        )
        try:
            with _URL_OPEN(request, timeout=20) as response:
                response.read()
                return True
        except HTTPError as error:
            if error.code == 404:
                return False
            raise RuntimeError(f"native sandbox read returned HTTP {error.code}") from None
        except (URLError, OSError):
            raise RuntimeError("native sandbox read failed") from None

    def api_delete(self, sandbox_id: str) -> str:
        """The public delete (`DELETE /v1/sandboxes/{id}`); returns its operation id."""

        self._require_isolated_kind("native delete")
        public_id = f"sbx_{_sql_uuid(sandbox_id)}"
        request = Request(
            self.config.api_url.rstrip("/") + f"/v1/sandboxes/{quote(public_id, safe='')}",
            method="DELETE",
            headers={
                "Authorization": "Bearer " + self._admin_token(),
                "Idempotency-Key": f"space-smoke-delete-{secrets.token_hex(8)}",
            },
        )
        try:
            with _URL_OPEN(request, timeout=60) as response:
                payload = json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"native delete returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError):
            raise RuntimeError("native delete failed") from None
        operation_id = payload.get("operation_id") if isinstance(payload, dict) else None
        if not isinstance(operation_id, str) or not operation_id:
            raise RuntimeError("native delete returned no operation_id")
        return operation_id

    def operation(self, operation_id: str) -> dict[str, Any]:
        """The public operation's record (`GET /v1/operations/{id}`)."""

        payload = self._admin_v1("GET", f"operations/{quote(operation_id, safe='')}")
        return payload if isinstance(payload, dict) else {}

    def hold_node_manager(self, node_name: str) -> None:
        """Stop node-manager on the node (SIGSTOP), so its RPCs wait."""

        result = self._node_shell_exec(node_name, _HOLD_NODE_MANAGER_SCRIPT, timeout=30)
        _require_ok(result, f"hold node-manager on {node_name}")

    def release_node_manager(self, node_name: str) -> None:
        """Continue every node-manager on the node (SIGCONT)."""

        result = self._node_shell_exec(node_name, _RELEASE_NODE_MANAGER_SCRIPT, timeout=30)
        _require_ok(result, f"release node-manager on {node_name}")

    def kill_sandbox_runtime(self, node_name: str, sandbox_id: str) -> str:
        """SIGKILL the sandbox's Firecracker, found through its own `fc.pid` link, and
        wait until it is reaped. Returns the script's report (pid, parent, reap time)."""

        script = _KILL_SANDBOX_RUNTIME_SCRIPT.replace("__SANDBOX__", _sql_uuid(sandbox_id))
        result = self._node_shell_exec(node_name, script, timeout=30)
        return _require_ok(result, f"kill sandbox {sandbox_id}'s runtime on {node_name}").strip()

    def node_sandbox_delete(
        self, node_name: str, sandbox_id: str, *, discard_reason: str | None
    ) -> CommandResult:
        """`space-sbxmgr delete --blocking`, as root on the node; a discard with a reason."""

        command = f"space-sbxmgr delete --blocking {_sql_uuid(sandbox_id)}"
        if discard_reason is not None:
            command += f" --discard-retained-filesystem --reason {shlex.quote(discard_reason)}"
        return self._node_shell_exec(node_name, command, timeout=180)

    def discard_attempt_window_seconds(self, node_name: str) -> int:
        """The window the node's discard refuses within (`SPACE_SBXMGR_DISCARD_WAIT_SECS`).

        Unset or unparsable is the six-hour recovery window, which no smoke can
        wait out.
        """

        raw = str(
            self._node_service_env(node_name, NODE_SANDBOX_MANAGER).get(
                "SPACE_SBXMGR_DISCARD_WAIT_SECS"
            )
            or ""
        ).strip()
        return int(raw) if raw.isdigit() else 6 * 60 * 60

    def startup_recovery_log(self, node_name: str) -> list[str]:
        pod = self._node_service_pod(node_name, NODE_TEMPLATE_MANAGER)
        # Oldest attempt first: a failed startup restarts the container, and
        # its interrupted pass is then only in the previous attempt's log.
        previous = self.kubectl(
            "logs", pod, "-c", NODE_TEMPLATE_MANAGER, "--previous", timeout=60
        )
        current = self.kubectl("logs", pod, "-c", NODE_TEMPLATE_MANAGER, timeout=60)
        log = _require_ok(current, f"read template-manager log on {node_name}")
        if previous.returncode == 0:
            log = previous.stdout + log
        return [
            _redact_storage_uris(line)[:400]
            for line in log.splitlines()
            if "startup recovery" in line or "smoke-rec-" in line
        ][-80:]

    def telemetry_query(self, backend: str, path: str, params: Mapping[str, str]) -> Any:
        base = KIND_TELEMETRY_BACKENDS[backend]
        url = base + path
        if params:
            url += "?" + urlencode(params)
        try:
            with urlopen(Request(url), timeout=30) as response:
                return json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"query {backend} {path} at {base} returned HTTP {error.code}") from None
        except (URLError, OSError, ValueError) as error:
            # The URL a forward serves, not the long query string.
            reason = error.reason if isinstance(error, URLError) else error
            raise RuntimeError(f"query {backend} {path} at {base} failed: {reason}") from None

    def telemetry_mode(self) -> str:
        name = self._public_api_deployment()
        exporters = self._read_deployment_env(name, ("SPACE_METRICS_SINK", "SPACE_TRACE_EXPORTER"))
        metrics, traces = exporters["SPACE_METRICS_SINK"], exporters["SPACE_TRACE_EXPORTER"]
        mode = KIND_TELEMETRY_MODES.get((metrics, traces))
        if mode is None:
            raise SmokeConfigurationError(
                f"{name} runs no Kind telemetry mode: SPACE_METRICS_SINK={metrics or 'unset'}, "
                f"SPACE_TRACE_EXPORTER={traces or 'unset'}"
            )
        return mode

    def rust_build(self) -> str:
        # Read from the images every running SPACE Rust container runs, checked
        # against the build each pod was rendered for; the bring-up uses the
        # same reader.
        result = self.executor.run(
            [sys.executable, str(REPO_ROOT / "infra/space/kind/scripts/deployed-rust-build.py"),
             "--cluster", self.config.cluster],
            timeout=180,
        )
        if result.returncode != 0:
            raise SmokeConfigurationError(f"the bench runs no single Rust build: {result.detail()}")
        return result.stdout.strip()

    def drain_v2_enabled(self) -> bool:
        # The public API Deployment's SPACE_DRAIN_V2_ENABLED, which is what
        # refuses a v1 `:drain`, read with the API's own flag vocabulary
        # (`pplx_space_env_vars::parse_env_flag`).
        name = self._public_api_deployment()
        value = self._read_deployment_env(name, ("SPACE_DRAIN_V2_ENABLED",))["SPACE_DRAIN_V2_ENABLED"]
        return (value or "").strip().lower() in {"1", "true", "yes", "on", "enabled"}

    def substrate(self) -> str:
        # The API Deployment's SPACE_K8S_CONTROL_PLANE, which the bring-up
        # reads too (space_kind_deployed_substrate, infra/space/kind/lib/substrate.sh).
        name = self._public_api_deployment()
        value = self._read_deployment_env(name, (K8S_CONTROL_PLANE_ENV,))[K8S_CONTROL_PLANE_ENV]
        substrate = {"true": "kubernetes", "false": "direct"}.get(value or "")
        if substrate is None:
            raise SmokeConfigurationError(
                f"{name} runs no known substrate: {K8S_CONTROL_PLANE_ENV}={value or 'unset'}"
            )
        return substrate

    # --- cluster-controller leader election ------------------------------------
    #
    # The faults behind `local.leader_election_brownout_keeps_one_leader`: a
    # refused third contender, an unreachable budget control, and the two
    # healthy replicas cut off from the apiserver in their own network
    # namespaces.
    # Container exits and readiness markers are read through `docker exec` and
    # the node's CRI, which see an exit kubelet has already cleaned up.

    def controller_replicas(self) -> int:
        result = self.kubectl(
            "get", "deploy", self._controller_deployment(), "-o", "jsonpath={.spec.replicas}",
            timeout=15,
        )
        return int(_require_ok(result, "read cluster-controller replicas").strip() or "1")

    def controller_leader_election_enabled(self) -> bool:
        value = self._read_deployment_env(
            self._controller_deployment(), (LEADER_ELECTION_ENV,)
        )[LEADER_ELECTION_ENV]
        return value is None or value not in LEADER_ELECTION_FALSE_VALUES

    def controller_reconciler_tick_env(self) -> dict[str, str | None]:
        return self._deployment_env_literals(self._controller_deployment(), tuple(RECONCILER_TICK_ENV))

    def controller_metric_export_interval_seconds(self) -> float:
        raw = self._deployment_env_literals(
            self._controller_deployment(), (OTEL_METRIC_EXPORT_INTERVAL_ENV,)
        )[OTEL_METRIC_EXPORT_INTERVAL_ENV]
        return _metric_export_interval_seconds(raw, owner="the cluster-controller")

    def controller_liveness_budget_env(self, *, refused_contender: bool = False) -> str | None:
        if not refused_contender:
            return self._deployment_env_literals(
                self._controller_deployment(), (LIVENESS_BUDGET_ENV,)
            )[LIVENESS_BUDGET_ENV]
        result = self.kubectl(
            "get", "pod", REFUSED_CONTENDER_NAME, "-o", "jsonpath={.spec.containers[0].env}",
            timeout=15,
        )
        _require_ok(result, "read the refused contender's env")
        return _env_literals(
            json.loads(result.stdout or "[]"), (LIVENESS_BUDGET_ENV,), owner=REFUSED_CONTENDER_NAME,
            value_from_refusal="",
        )[LIVENESS_BUDGET_ENV]

    def set_controller_liveness_budget_env(self, seconds: str, *, lease_ttl: str) -> None:
        # Refuses either value as a contender's placement would.
        _contender_timings(seconds, lease_ttl)
        # Resolved here, in setup, so the restore in cleanup looks nothing up.
        deployment = self._controller_deployment()
        # The restore removes the TTL key rather than writing a captured
        # literal back, which is verbatim only while nothing else sets it.
        standing_ttl = self._deployment_env_literals(deployment, (LEASE_TTL_ENV,))[LEASE_TTL_ENV]
        if standing_ttl is not None:
            raise SmokeConfigurationError(
                f"refusing a controller Deployment that already sets {LEASE_TTL_ENV}={standing_ttl}"
            )
        self._liveness_budget_target = (deployment, self._public_api_container(deployment))
        self._apply_controller_liveness_budget_env(seconds, lease_ttl=lease_ttl)

    def restore_controller_liveness_budget_env(
        self, standing: str | None, *, wait: bool = True
    ) -> None:
        # The captured literal goes back verbatim: the controller keeps its
        # default on an unparseable value, and restoring must not change that.
        # The TTL key, which setup refused to find set, is removed.
        if self._liveness_budget_target is None:
            # Setup refused before its first write (a preset TTL key, or a value
            # it would not write), so there is nothing to put back, and the
            # preset key the refusal named stays as it was. The target is set
            # before the first write, so a write that half-applied is restored.
            return
        self._apply_controller_liveness_budget_env(standing, lease_ttl=None, wait=wait)

    def _apply_controller_liveness_budget_env(
        self, value: str | None, *, lease_ttl: str | None, wait: bool = True
    ) -> None:
        """Write both keys in one request under the caller's Lease; with `wait`, await the rollout.

        Every request is bounded by CLEANUP_REQUEST_SECONDS. Without `wait`,
        as cleanup calls it, the ownership read and the write are tried twice,
        so one request that stalls right after an outage does not leave the
        override in place: at most 4 x CLEANUP_REQUEST_SECONDS in all.
        """

        self._require_isolated_kind("leader-election liveness-budget override")
        ownership = self._retention_lease_ownership
        target = self._liveness_budget_target
        if ownership is None or target is None:
            raise SmokeConfigurationError(
                "refusing a liveness-budget controller deployment write without the caller's "
                "live mutation Lease"
            )
        deployment, container = target
        assignments = (
            f"{LIVENESS_BUDGET_ENV}-" if value is None else f"{LIVENESS_BUDGET_ENV}={value}",
            f"{LEASE_TTL_ENV}-" if lease_ttl is None else f"{LEASE_TTL_ENV}={lease_ttl}",
        )
        attempts = 1 if wait else 2
        for attempt in range(1, attempts + 1):
            try:
                self._assert_lease_owned(
                    ownership, "a liveness-budget controller deployment write",
                    timeout=CLEANUP_REQUEST_SECONDS,
                )
                _require_ok(
                    self.kubectl(
                        "set", "env", f"deploy/{deployment}", "-c", container, *assignments,
                        timeout=CLEANUP_REQUEST_SECONDS,
                    ),
                    f"set env on {deployment}",
                )
                break
            except (RuntimeError, SmokeConfigurationError):
                if attempt == attempts:
                    raise
        if wait:
            self._await_deployment_rollout(deployment, timeout=180)

    def await_controller_rollout(self, *, timeout: float = 180) -> None:
        self._await_deployment_rollout(self._controller_deployment(), timeout=timeout)

    def controller_lease(self, *, timeout: float = 15) -> ControllerLease | None:
        result = self.kubectl(
            "get", "lease", CONTROLLER_LEASE_NAME, "-o", "json", timeout=timeout
        )
        if result.returncode != 0 and "notfound" in result.detail().lower().replace(" ", ""):
            return None
        return _controller_lease(
            json.loads(_require_ok(result, "read the cluster-controller Lease") or "{}")
        )

    def watch_node_container_exits(self, node_name: str) -> CtrExitWatch:
        # Ending `docker exec` leaves the process it started running in the
        # node, so the watch lives only as long as its stdin: closing it, or
        # this process dying, ends `cat` and with it the watch. The node's own
        # `timeout` backs that up after the longest a scenario may run.
        return CtrExitWatch(
            [
                "docker", "exec", "-i", self._kind_node_container(node_name), "sh", "-c",
                "timeout 3600 ctr -n k8s.io events 'topic==\"/tasks/exit\"' & watch=$!; "
                "cat >/dev/null; kill \"$watch\" 2>/dev/null; wait",
            ]
        )

    def controller_pods(
        self, *, refused_contender: bool = False, budget_contender: bool = False
    ) -> list[ControllerPod]:
        selector = REFUSED_CONTENDER_SELECTOR if refused_contender else KIND_CONTROLLER_SELECTOR
        if budget_contender:
            selector = f"app.kubernetes.io/name={BUDGET_CONTENDER_NAME}"
        result = self.kubectl("get", "pods", "-l", selector, "-o", "json", timeout=15)
        pods = []
        for item in json.loads(_require_ok(result, "list cluster-controller pods") or "{}").get(
            "items", []
        ):
            metadata, status = item.get("metadata") or {}, item.get("status") or {}
            container = next(
                (
                    entry
                    for entry in status.get("containerStatuses") or []
                    if entry.get("name") == CONTROLLER_CONTAINER
                ),
                {},
            )
            terminated = (
                (container.get("state") or {}).get("terminated")
                or (container.get("lastState") or {}).get("terminated") or {}
            )
            ready = next(
                (
                    condition
                    for condition in status.get("conditions") or []
                    if condition.get("type") == "Ready"
                ),
                {},
            )
            pods.append(
                ControllerPod(
                    name=str(metadata.get("name", "")),
                    uid=str(metadata.get("uid", "")),
                    node=str((item.get("spec") or {}).get("nodeName") or ""),
                    ready=ready.get("status") == "True",
                    ready_changed_at=_kube_epoch(ready.get("lastTransitionTime")),
                    deleting=bool(metadata.get("deletionTimestamp")),
                    restart_count=int(container.get("restartCount") or 0),
                    started_at=_kube_epoch(
                        ((container.get("state") or {}).get("running") or {}).get("startedAt")
                    ),
                    last_exit_code=terminated.get("exitCode"),
                    last_finished_at=_kube_epoch(terminated.get("finishedAt")),
                )
            )
        return sorted(pods, key=lambda pod: pod.name)

    def place_budget_contender(self, *, liveness_budget: str, lease_ttl: str) -> None:
        """Run the same controller against an unreachable, pod-local API endpoint."""
        self._require_isolated_kind("placing a leader-election budget control")
        result = self.kubectl("get", "deploy", self._controller_deployment(), "-o", "json", timeout=15)
        deployment = json.loads(_require_ok(result, "read the cluster-controller Deployment"))
        nodes = sorted({pod.node for pod in self.controller_pods() if pod.node})
        if not nodes:
            raise SmokeConfigurationError("no controller node for the budget control")
        document = refused_contender_pod(
            deployment, node=nodes[0], env=_contender_timings(liveness_budget, lease_ttl)
        )
        document["metadata"]["name"] = BUDGET_CONTENDER_NAME
        document["metadata"]["labels"]["app.kubernetes.io/name"] = BUDGET_CONTENDER_NAME
        spec = document["spec"]
        if spec.get("hostNetwork"):
            raise SmokeConfigurationError("budget control requires a pod-local network namespace")
        spec["restartPolicy"] = "Never"
        spec["initContainers"] = [
            container for container in spec["initContainers"]
            if container["name"] != REFUSED_CONTENDER_GATE_CONTAINER
        ]
        spec["volumes"] = [volume for volume in spec["volumes"] if volume["name"] != REFUSED_CONTENDER_GATE_CONTAINER]
        controller = next(container for container in spec["containers"] if container["name"] == CONTROLLER_CONTAINER)
        # Config::infer builds its client lazily. The caches' bounded startup
        # wait is shared with the refused contender; the election loop then
        # classifies actual connection failures and must spend its budget.
        overrides = {"KUBERNETES_SERVICE_HOST": "127.0.0.1", "KUBERNETES_SERVICE_PORT": "1"}
        controller["env"] = [env for env in controller.get("env", []) if env["name"] not in overrides]
        controller["env"].extend({"name": name, "value": value} for name, value in overrides.items())
        self.remove_budget_contender(wait=True)
        _require_ok(self.kubectl("create", "-f", "-", input_text=json.dumps(document), timeout=30),
                    "create the leader-election budget control")

    def remove_budget_contender(self, *, wait: bool = False) -> None:
        _require_ok(self.kubectl("delete", "pod", BUDGET_CONTENDER_NAME,
                                "--ignore-not-found", "--wait=false", timeout=CLEANUP_REQUEST_SECONDS),
                    "delete the leader-election budget control")
        if wait:
            deadline = time.monotonic() + 120
            while self.controller_pods(budget_contender=True):
                if time.monotonic() >= deadline:
                    raise SmokeConfigurationError("the old budget control outlived its deletion")
                time.sleep(2)

    def place_refused_contender(self, *, liveness_budget: str, lease_ttl: str) -> None:
        self._require_isolated_kind("placing a refused leader-election contender")
        timings = _contender_timings(liveness_budget, lease_ttl)
        account = f"system:serviceaccount:{KIND_NAMESPACE}:{REFUSED_CONTENDER_SERVICE_ACCOUNT}"
        for verb in ("get", "update"):
            allowed = self.kubectl(
                "auth", "can-i", verb, "leases.coordination.k8s.io", "--as", account, timeout=15
            )
            if allowed.stdout.strip() != "no":
                raise SmokeConfigurationError(
                    f"{REFUSED_CONTENDER_SERVICE_ACCOUNT} may {verb} Leases "
                    f"({allowed.stdout.strip() or allowed.detail()}); its lease calls would not be refused"
                )
        result = self.kubectl(
            "get", "deploy", self._controller_deployment(), "-o", "json", timeout=15
        )
        deployment = json.loads(_require_ok(result, "read the cluster-controller Deployment"))
        # Any node a healthy replica was placed on satisfies the template's
        # placement rules.
        nodes = sorted({pod.node for pod in self.controller_pods() if pod.node})
        if not nodes:
            raise RuntimeError("no cluster-controller pod is bound to a node to place the contender on")
        # A contender a killed run left behind would start the budget window
        # from its own, older container.
        self.remove_refused_contender()
        _require_ok(
            self.kubectl(
                "create", "-f", "-",
                input_text=json.dumps(refused_contender_pod(deployment, node=nodes[0], env=timings)),
                timeout=30,
            ),
            "create the refused leader-election contender",
        )
        deadline = time.monotonic() + 180
        while not self._refused_contender_gate(nodes[0]):
            if time.monotonic() > deadline:
                raise RuntimeError("the refused contender's gate container never started")
            time.sleep(2)

    def release_refused_contender(self) -> None:
        # A plain retry of the read, which kubectl can briefly fail.
        deadline = time.monotonic() + 60
        while True:
            result = self.kubectl(
                "get", "pod", REFUSED_CONTENDER_NAME, "-o", "jsonpath={.spec.nodeName}", timeout=15
            )
            if result.returncode == 0 or time.monotonic() > deadline:
                break
            time.sleep(2)
        node = _require_ok(result, "find the refused contender's node").strip()
        gate = self._refused_contender_gate(node)
        if gate is None:
            raise RuntimeError("the refused contender has no running gate container to open")
        _require_ok(
            self._docker_exec(node, "crictl", "exec", gate, "touch", f"{REFUSED_CONTENDER_GATE_DIR}/open"),
            "open the refused contender's gate",
        )

    def _refused_contender_gate(self, node_name: str) -> str | None:
        """The contender's running gate container on its node, read through the CRI."""

        listing = self._docker_exec(
            node_name, "crictl", "ps", "-q", "--state", "running",
            "--label", f"io.kubernetes.pod.namespace={KIND_NAMESPACE}",
            "--label", f"io.kubernetes.pod.name={REFUSED_CONTENDER_NAME}",
            "--label", f"io.kubernetes.container.name={REFUSED_CONTENDER_GATE_CONTAINER}",
        )
        ids = _require_ok(listing, f"list the refused contender's gate on {node_name}").split()
        return ids[0] if ids else None

    def remove_refused_contender(self, *, wait: bool = True) -> None:
        # The Deployment is the shape earlier versions of the scenario ran the
        # contender as; one a killed run left behind would keep a pod under the
        # contender's selector. Not `--wait`, so cleanup can bound the request
        # at CLEANUP_REQUEST_SECONDS; with `wait`, the poll below outlasts the
        # contender's teardown.
        _require_ok(
            self.kubectl(
                "delete", f"pod/{REFUSED_CONTENDER_NAME}", f"deployment/{REFUSED_CONTENDER_NAME}",
                "--ignore-not-found", "--wait=false",
                timeout=60 if wait else CLEANUP_REQUEST_SECONDS,
            ),
            "delete the refused leader-election contender",
        )
        if not wait:
            return
        deadline = time.monotonic() + 120
        while self.controller_pods(refused_contender=True):
            if time.monotonic() > deadline:
                raise RuntimeError("the refused contender's pod outlived its deletion")
            time.sleep(2)

    def cut_controllers_off_from_apiserver(
        self, pod_names: Sequence[str], targets: Sequence[str], *, timeout: float
    ) -> dict[str, tuple[float, float]]:
        self._require_isolated_kind("cutting a cluster-controller pod off from the apiserver")
        for target in targets:
            if _APISERVER_TARGET.fullmatch(target) is None:
                raise ValueError(f"refusing apiserver target {target!r}")
        # Every lookup comes first, so the cuts follow one another.
        nodes = {}
        for pod_name in pod_names:
            result = self.kubectl("get", "pod", _kube_pod_name(pod_name), "-o", "json", timeout=15)
            spec = json.loads(_require_ok(result, f"read pod {pod_name}") or "{}").get("spec") or {}
            if spec.get("hostNetwork"):
                raise SmokeConfigurationError(
                    f"{pod_name} shares its node's network namespace; cutting it off would cut the node off"
                )
            nodes[pod_name] = str(spec.get("nodeName") or "")
        cuts = {}
        for pod_name in pod_names:
            started = time.time()
            _require_ok(
                self._docker_exec(
                    nodes[pod_name], "sh", "-c", _APISERVER_CUT_SCRIPT, "sh",
                    KIND_NAMESPACE, pod_name, APISERVER_CUT_CHAIN, "cut", *targets,
                    timeout=timeout,
                ),
                f"cut {pod_name} off from the apiserver",
            )
            cuts[pod_name] = (started, time.time())
        return cuts

    def reconnect_controller_to_apiserver(
        self, node_name: str, pod_name: str, *, timeout: float | None = None
    ) -> None:
        # One exec, which looks nothing up through the apiserver, so cleanup
        # can bound it; a pod whose sandbox is gone has no cut left to remove.
        _require_ok(
            self._docker_exec(
                node_name, "sh", "-c", _APISERVER_CUT_SCRIPT, "sh",
                KIND_NAMESPACE, _kube_pod_name(pod_name), APISERVER_CUT_CHAIN, "reconnect",
                timeout=CLEANUP_REQUEST_SECONDS if timeout is None else timeout,
            ),
            f"reconnect {pod_name} to the apiserver",
        )

    def apiserver_cut_targets(self) -> list[str]:
        """`ip:port` of each of the `kubernetes` Service's ClusterIPs and of each of its endpoints."""

        service = json.loads(
            _require_ok(
                self.kubectl("-n", "default", "get", "service", "kubernetes", "-o", "json", timeout=15),
                "read the kubernetes Service",
            )
            or "{}"
        ).get("spec") or {}
        slices = json.loads(
            _require_ok(
                self.kubectl(
                    "-n", "default", "get", "endpointslices",
                    "-l", "kubernetes.io/service-name=kubernetes", "-o", "json", timeout=15,
                ),
                "read the kubernetes Service's endpoints",
            )
            or "{}"
        ).get("items") or []
        # A dual-stack Service lists a second ClusterIP and a second slice of
        # endpoints; a pod could reach the apiserver through either, and the
        # cut covers IPv4 only, so either refuses the bench.
        for item in slices:
            address_type = item.get("addressType")
            if address_type != "IPv4":
                raise SmokeConfigurationError(
                    f"the apiserver cut supports IPv4 only; the kubernetes Service has an "
                    f"EndpointSlice of addressType {address_type!r}"
                )
        cluster_ips = [str(ip) for ip in service.get("clusterIPs") or [service.get("clusterIP") or ""]]
        pairs = {
            (cluster_ip, int(port["port"]))
            for cluster_ip in cluster_ips
            for port in service.get("ports") or []
        }
        pairs.update(
            (str(address), int(port["port"]))
            for item in slices
            for endpoint in item.get("endpoints") or []
            for address in endpoint.get("addresses") or []
            for port in item.get("ports") or []
        )
        targets = []
        for address, port in sorted(pairs):
            try:
                ipaddress.IPv4Address(address)
            except ValueError:
                raise SmokeConfigurationError(
                    f"the apiserver cut supports IPv4 only; the kubernetes Service names {address!r}"
                ) from None
            if not 0 < port < 65536:
                raise ValueError(f"refusing apiserver port {port}")
            targets.append(f"{address}:{port}")
        if len(targets) < 2:
            raise SmokeConfigurationError(f"expected the apiserver's ClusterIP and an endpoint, found {targets}")
        return targets

    def node_controller_containers(self, node_name: str, pod_name: str) -> list[NodeContainer]:
        listing = self._docker_exec(
            node_name, "crictl", "ps", "-a", "-q",
            "--label", f"io.kubernetes.pod.namespace={KIND_NAMESPACE}",
            "--label", f"io.kubernetes.pod.name={_kube_pod_name(pod_name)}",
            "--label", f"io.kubernetes.container.name={CONTROLLER_CONTAINER}",
        )
        containers = []
        for container_id in _require_ok(listing, f"list controller containers on {node_name}").split():
            inspected = self._docker_exec(node_name, "crictl", "inspect", "-o", "json", container_id)
            if inspected.returncode != 0:
                # Removed by kubelet's container GC between the two reads.
                continue
            status = json.loads(inspected.stdout).get("status") or {}
            running = status.get("state") == "CONTAINER_RUNNING"
            containers.append(
                NodeContainer(
                    container_id=container_id,
                    attempt=int((status.get("metadata") or {}).get("attempt") or 0),
                    running=running,
                    started_at=_cri_epoch(status.get("startedAt")),
                    finished_at=None if running else _cri_epoch(status.get("finishedAt")),
                    exit_code=None if running else status.get("exitCode"),
                )
            )
        return sorted(containers, key=lambda container: container.attempt)

    def readiness_marker_present(self, node_name: str, container_id: str) -> bool | None:
        # One exec that names its answer. An exec that fails, including one
        # into a container that has exited meanwhile, says nothing about the
        # marker; one that answers ran inside the running container.
        result = self._docker_exec(
            node_name, "crictl", "exec", container_id, "sh", "-c",
            f"if test -f {CONTROLLER_READINESS_MARKER}; then echo present; else echo absent; fi",
        )
        if result.returncode != 0:
            return None
        return {"present": True, "absent": False}.get(result.stdout.strip())

    def node_container_log_tail(self, node_name: str, container_id: str, *, lines: int) -> str:
        result = self._docker_exec(node_name, "crictl", "logs", "--tail", str(lines), container_id)
        return (result.stdout + result.stderr)[-20_000:]

    def _kind_node_container(self, node_name: str) -> str:
        if not re.fullmatch(
            rf"{re.escape(self.config.cluster)}-(control-plane[0-9]*|worker[0-9]*)", node_name
        ):
            raise ValueError(f"refusing node {node_name!r} outside Kind cluster {self.config.cluster}")
        return node_name

    def _docker_exec(self, node_name: str, *command: str, timeout: float = 30) -> CommandResult:
        return self.executor.run(
            ["docker", "exec", self._kind_node_container(node_name), *command], timeout=timeout
        )

    # --- storage exchange ----------------------------------------------------
    #
    # credential-manager's storage exchange, asked on a sandbox worker's agent
    # volume socket as the volume-manager account (credmgr_socket.py), and S3
    # requests against the store with the session it returns or with the
    # store's root keys. Reads only, except one refused small write.

    def storage_credentials_mode(self) -> str:
        result = self.kubectl(
            "get", "deployments", "-l", "app.kubernetes.io/name=space-credmgr-authority",
            "-o", "jsonpath={.items[*].metadata.labels.space\\.pplx\\.net/kind-storage-credentials}",
            timeout=15,
        )
        modes = set(_require_ok(result, "read the storage credentials mode").split())
        # An authority rendered before the modes existed ran static keys.
        mode = modes.pop() if len(modes) == 1 else "static" if not modes else ""
        if mode not in ("exchange", "static"):
            raise SmokeConfigurationError(f"the authority runs no known storage credentials mode: {sorted(modes)}")
        # The label records how the authority's chart was rendered. Every node
        # service that transfers objects must agree, in its DaemonSet's pod
        # template and in every pod it runs: a failed apply, a stale Tilt
        # resource or a rollout still under way can leave either on the other
        # side of it.
        pods = json.loads(_require_ok(self.kubectl("get", "pods", "-o", "json", timeout=30), "list pods") or "{}")
        for daemonset, container, service in STORAGE_CREDENTIAL_DAEMONSETS:
            result = self.kubectl("get", "daemonset", daemonset, "-o", "json", timeout=15)
            template = json.loads(_require_ok(result, f"read the {service} DaemonSet") or "{}")
            specs = [("its pod template", template.get("spec", {}).get("template", {}).get("spec", {}))] + [
                (f"pod {item['metadata']['name']}", item.get("spec", {}))
                for item in pods.get("items", [])
                if any(
                    owner.get("kind") == "DaemonSet" and owner.get("name") == daemonset
                    for owner in item.get("metadata", {}).get("ownerReferences", [])
                )
            ]
            for where, spec in specs:
                problem = self._storage_keys_disagreement(mode, spec, container)
                if problem:
                    raise SmokeConfigurationError(
                        f"the authority runs storage credentials mode {mode}, but the {service} "
                        f"({daemonset}, {where}) {problem}"
                    )
        return mode

    def _storage_keys_disagreement(self, mode: str, spec: dict[str, Any], container: str) -> str:
        """How one pod spec contradicts `mode`, or "" when it agrees.

        In `exchange`, no container, init and ephemeral ones included, may
        hold a static key name, by `env` or through an `envFrom` Secret or
        ConfigMap, which is resolved to its keys; one that cannot be read is
        refused. In `static`, the consuming container must hold both keys.
        """

        sources: dict[str, set[str] | None] = {}

        def static_keys(item: dict[str, Any]) -> tuple[set[str], list[str]]:
            """The static key names a container gets, and its envFrom sources that cannot be read."""
            found = {str(entry.get("name", "")) for entry in item.get("env") or []}
            unreadable: list[str] = []
            for source in item.get("envFrom") or []:
                if source.get("secretRef"):
                    ref = f"secret/{source['secretRef'].get('name', '')}"
                elif source.get("configMapRef"):
                    ref = f"configmap/{source['configMapRef'].get('name', '')}"
                else:
                    continue
                if ref not in sources:
                    result = self.kubectl("get", ref, "--ignore-not-found", "-o", "json", timeout=15)
                    document = json.loads(_require_ok(result, f"read {ref}") or "null")
                    sources[ref] = (
                        None if document is None
                        else set(document.get("data") or {}) | set(document.get("binaryData") or {})
                    )
                keys = sources[ref]
                if keys is None:
                    unreadable.append(ref)
                else:
                    found |= {str(source.get("prefix") or "") + key for key in keys}
            return {name for name in found if name.startswith("SPACE_OBJECT_STORE_STATIC_")}, unreadable

        containers = [
            item
            for field in ("initContainers", "containers", "ephemeralContainers")
            for item in spec.get(field) or []
        ]
        if mode == "exchange":
            for item in containers:
                keys, unreadable = static_keys(item)
                if keys:
                    return f"has container {item.get('name')} holding static keys ({', '.join(sorted(keys))})"
                if unreadable:
                    return f"has container {item.get('name')} taking env from {unreadable[0]}, which cannot be read"
            return ""
        consumer = next((item for item in containers if item.get("name") == container), None)
        if consumer is None:
            return f"has no {container} container"
        missing = sorted(set(OBJECT_STORE_STATIC_KEYS) - static_keys(consumer)[0])
        return f"has container {container} lacking static keys ({', '.join(missing)})" if missing else ""

    def sandbox_worker_nodes(self) -> list[str]:
        result = self.kubectl(
            "get", "pods", "-l", "app.kubernetes.io/name=space-worker,app.kubernetes.io/component=volume-manager",
            "-o", "jsonpath={.items[*].spec.nodeName}", timeout=15,
        )
        return sorted(set(_require_ok(result, "list worker volume-manager pods").split()))

    def _storage_environment(
        self, access_key_id: str, secret_access_key: str, session_token: str | None
    ) -> dict[str, str | None]:
        return {
            "AWS_SESSION_TOKEN": session_token,
            "AWS_SECURITY_TOKEN": None,
            "AWS_PROFILE": None,
            "AWS_DEFAULT_PROFILE": None,
            "AWS_WEB_IDENTITY_TOKEN_FILE": None,
            "AWS_ROLE_ARN": None,
            "AWS_ROLE_SESSION_NAME": None,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_ACCESS_KEY_ID": access_key_id,
            "AWS_SECRET_ACCESS_KEY": secret_access_key,
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
            # A refusal is the answer under test, never a transient to retry.
            "AWS_MAX_ATTEMPTS": "1",
        }

    def _root_storage_environment(self) -> dict[str, str | None]:
        return self._storage_environment(
            self.environment.get("SPACE_SMOKE_S3_ACCESS_KEY_ID", "localadmin"),
            self.environment.get("SPACE_SMOKE_S3_SECRET_ACCESS_KEY", "localadmin-dev-secret"),
            None,
        )

    def _s3api(self, environment: Mapping[str, str | None], *args: str, timeout: float = 30) -> CommandResult:
        return self.executor.run(
            [
                "aws", "--no-cli-pager", "--endpoint-url",
                self.environment.get("S3_ENDPOINT", "http://127.0.0.1:8333"), "s3api", *args,
            ],
            env=environment,
            timeout=timeout,
        )

    def bucket_objects(self, bucket: str, *, limit: int, prefix: str = "") -> list[StorageObject]:
        args = ["list-objects-v2", "--bucket", bucket, "--max-items", str(limit), "--output", "json"]
        if prefix:
            args += ["--prefix", prefix]
        output = _require_ok(self._s3api(self._root_storage_environment(), *args), f"list {bucket}")
        contents = (json.loads(output) if output.strip() else {}).get("Contents", [])
        return [
            StorageObject(bucket=bucket, key=item["Key"], etag=item.get("ETag", ""), size=int(item.get("Size", 0)))
            for item in contents
        ]

    def snapshot_objects(self, record: SnapshotRecord) -> list[StorageObject]:
        bucket, prefix, _, _ = self._snapshot_storage_target(record)
        return self.bucket_objects(bucket, limit=100, prefix=prefix)

    def head_object(self, bucket: str, key: str) -> StorageObject | None:
        result = self._s3api(self._root_storage_environment(), "head-object", "--bucket", bucket, "--key", key)
        if result.returncode != 0 and ("404" in result.stderr or "Not Found" in result.stderr):
            return None
        head = json.loads(_require_ok(result, f"head {bucket}/{key}"))
        return StorageObject(bucket=bucket, key=key, etag=head.get("ETag", ""), size=int(head.get("ContentLength", 0)))

    def exchange_storage_credentials(
        self, node_name: str, *, subject: str, resource: str, scope: str
    ) -> StorageExchangeOutcome:
        self._require_isolated_kind("on-node operations")
        argv = relay_argv(
            ["kubectl", "--context", self.config.context, "-n", KIND_NAMESPACE],
            self._node_shell_pod(node_name),
            KIND_NODE_SHELL_CONTAINER,
            "/space/run/volume-credentials/credmgr.sock",
            # volume-manager's account; the socket's group admits it
            # (crates/l40_api/credmgr/server/src/run/volume_socket.rs).
            user="space-volmgr",
            groups=("space-volcredclients",),
        )
        credentials, status, detail = exchange_token(argv, resource=resource, scope=scope, subject=subject)
        session = (
            StorageSession(
                access_key_id=credentials.access_key_id,
                secret_access_key=credentials.secret_access_key,
                session_token=credentials.session_token,
                expires_at_unix=credentials.expires_at_unix,
            )
            if credentials is not None
            else None
        )
        return StorageExchangeOutcome(session=session, status=status, detail=detail[:500])

    def storage_request(
        self, session: StorageSession, operation: str, bucket: str, key: str, *, body: bytes | None = None
    ) -> StorageRequestResult:
        environment = self._storage_environment(
            session.access_key_id, session.secret_access_key, session.session_token
        )
        with tempfile.TemporaryDirectory(prefix="space-smoke-s3-") as directory:
            if operation == "head":
                args = ["head-object", "--bucket", bucket, "--key", key]
            elif operation == "get":
                args = ["get-object", "--bucket", bucket, "--key", key, os.path.join(directory, "object")]
            elif operation == "list":
                args = ["list-objects-v2", "--bucket", bucket, "--prefix", key, "--max-items", "1"]
            elif operation == "put":
                if body is None:
                    raise ValueError("a put needs a body")
                path = os.path.join(directory, "body")
                Path(path).write_bytes(body)
                args = ["put-object", "--bucket", bucket, "--key", key, "--body", path]
            else:
                raise ValueError(f"unknown storage operation {operation!r}")
            result = self._s3api(environment, *args, timeout=60)
        detail = result.detail()[-500:]
        # The aws CLI names the S3 status in its error: 403 Forbidden for a
        # body-less refusal, AccessDenied when the store sent an error body.
        refused = result.returncode != 0 and any(
            marker in detail for marker in ("(403)", "AccessDenied", "Forbidden")
        )
        return StorageRequestResult(
            operation=operation,
            target=f"{bucket}/{key}",
            succeeded=result.returncode == 0,
            refused=refused,
            detail=detail,
        )

    # --- sandbox network isolation -------------------------------------------
    #
    # Probes of the sandbox namespace's NetworkPolicies, run in the node's
    # operator shell: in its own network namespace (the control-plane
    # namespace, under no policy), or in a pod's, entered by the netns handle
    # whose eth0 carries the pod IP. A sandbox pod has no process of its own to
    # name with a pid; the handle is what the node's runtime created for it.

    def sandbox_pod_network(self, sandbox_id: str) -> PodNetwork | None:
        result = self.kubectl(
            "get", "pods", "-l", f"{SANDBOX_ID_LABEL}={_sql_uuid(sandbox_id)}", "-o", "json",
            timeout=15, namespace=KIND_SANDBOX_NAMESPACE,
        )
        running = [
            pod
            for pod in json.loads(_require_ok(result, "read the sandbox pod") or "{}").get("items", [])
            if not (pod.get("metadata") or {}).get("deletionTimestamp")
            and (pod.get("status") or {}).get("phase") == "Running"
            and (pod.get("spec") or {}).get("nodeName")
            and (pod.get("status") or {}).get("podIP")
        ]
        if len(running) != 1:
            return None
        pod = running[0]
        return PodNetwork(
            pod_name=str(pod["metadata"]["name"]),
            node_name=str(pod["spec"]["nodeName"]),
            pod_ip=str(pod["status"]["podIP"]),
        )

    def control_plane_targets(self) -> list[TcpTarget]:
        return [
            self._service_target("postgres", "postgres", 5432),
            self._raw_service_target("kubernetes-api", "default", "kubernetes", 443),
            self._service_target("internal-api", "space-internal-api", 9800),
            self._service_target("object-store", "object-store", 8333),
        ]

    def cluster_dns_target(self) -> TcpTarget:
        return self._raw_service_target("cluster-dns", "kube-system", "kube-dns", 53)

    def _service_target(self, name: str, service: str, port: int) -> TcpTarget:
        result = self.kubectl("get", "service", service, "-o", "json", timeout=15)
        return _service_tcp_target(
            name, json.loads(_require_ok(result, f"read Service {service}") or "{}"), port
        )

    def _raw_service_target(self, name: str, namespace: str, service: str, port: int) -> TcpTarget:
        # Outside the two namespaces the harness addresses; `--raw` takes the
        # path verbatim and ignores `-n`.
        path = f"/api/v1/namespaces/{namespace}/services/{service}"
        result = self.kubectl("get", "--raw", path, timeout=15)
        return _service_tcp_target(
            name, json.loads(_require_ok(result, f"read Service {namespace}/{service}") or "{}"), port
        )

    def probe_from_node_shell(
        self, node_name: str, targets: Sequence[TcpTarget], *, timeout: float
    ) -> list[TcpProbe]:
        script = _tcp_probe_script(targets, timeout=timeout, pod_ip=None)
        result = self._node_shell_exec(node_name, script, timeout=60 + timeout * len(targets))
        return _parse_tcp_probes(
            _require_ok(result, f"probe from the operator shell on {node_name}"), targets
        )

    def probe_from_pod_netns(
        self, pod: PodNetwork, targets: Sequence[TcpTarget], *, timeout: float
    ) -> list[TcpProbe]:
        script = _tcp_probe_script(targets, timeout=timeout, pod_ip=pod.pod_ip)
        result = self._node_shell_exec(pod.node_name, script, timeout=60 + timeout * len(targets))
        if result.returncode == 3 and "NETNS none" in result.stdout:
            raise SmokeConfigurationError(
                f"no network namespace on {pod.node_name} carries {pod.pod_name}'s IP {pod.pod_ip}"
            )
        output = _require_ok(result, f"probe from the network namespace of {pod.pod_name}")
        return _parse_tcp_probes(output, targets)

    def start_unselected_pod(self, node_name: str, token: str) -> PodNetwork:
        self._require_isolated_kind("a pod in the sandbox namespace")
        if not re.fullmatch(r"[a-f0-9]{8}", token):
            raise ValueError(f"refusing unselected-pod token {token!r}")
        name = f"space-smoke-unselected-{token}"
        manifest = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": name, "labels": {UNSELECTED_POD_LABEL: token}},
            "spec": {
                # Bound directly: the probe needs it on the sandbox's node,
                # and the scheduler has no say in what this proves.
                "nodeName": _kube_node_name(node_name),
                "automountServiceAccountToken": False,
                "enableServiceLinks": False,
                "terminationGracePeriodSeconds": 0,
                "tolerations": [{"operator": "Exists"}],
                "containers": [
                    {"name": "pause", "image": UNSELECTED_POD_IMAGE, "imagePullPolicy": "IfNotPresent"}
                ],
            },
        }
        _require_ok(
            self.kubectl(
                "create", "-f", "-", input_text=json.dumps(manifest), timeout=30,
                namespace=KIND_SANDBOX_NAMESPACE,
            ),
            f"create {name}",
        )
        deadline = time.monotonic() + UNSELECTED_POD_READY_SECONDS
        while True:
            result = self.kubectl(
                "get", "pod", name, "-o", "json", timeout=15, namespace=KIND_SANDBOX_NAMESPACE
            )
            pod = json.loads(_require_ok(result, f"read {name}") or "{}")
            status = pod.get("status") or {}
            if status.get("phase") == "Running" and status.get("podIP"):
                return PodNetwork(pod_name=name, node_name=node_name, pod_ip=str(status["podIP"]))
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"{name} was not Running with a pod IP within {UNSELECTED_POD_READY_SECONDS}s: "
                    f"phase {status.get('phase')!r}"
                )
            time.sleep(2)

    def remove_unselected_pods(self, token: str) -> None:
        if not re.fullmatch(r"[a-f0-9]{8}", token):
            raise ValueError(f"refusing unselected-pod token {token!r}")
        _require_ok(
            self.kubectl(
                "delete", "pods", "-l", f"{UNSELECTED_POD_LABEL}={token}",
                "--ignore-not-found", "--wait=false", timeout=30,
                namespace=KIND_SANDBOX_NAMESPACE,
            ),
            f"remove the unselected pod {token}",
        )

    def _read_deployment_env(self, name: str, keys: Sequence[str]) -> dict[str, str | None]:
        """The literal each key holds on a Deployment's first container, None if unset.

        Read-only. A value Kubernetes resolves at runtime, from a `valueFrom`
        reference or an `envFrom` source, is refused rather than read as unset.
        """

        result = self.kubectl(
            "get", "deploy", name, "-o", "jsonpath={.spec.template.spec.containers[0]}", timeout=15,
        )
        container = json.loads(_require_ok(result, f"read the container of {name}") or "{}")
        values = _env_literals(
            container.get("env") or [], keys, owner=name,
            value_from_refusal=", not a literal to read",
        )
        unset = [key for key, value in values.items() if value is None]
        if unset and container.get("envFrom"):
            raise SmokeConfigurationError(
                f"{', '.join(unset)} on {name} may come from its envFrom sources, which are not read"
            )
        return values


def _node_service_selector(component: str, *, role: str = KIND_WORKER_ROLE) -> str:
    """Label selector for one node service's pods of one role."""

    return f"app.kubernetes.io/name={role},app.kubernetes.io/component={component}"


def _ready_pod_names(pod_list_json: str, *, excluding: str) -> list[str]:
    """Names of the Ready pods in a `kubectl get pods -o json` document."""

    try:
        document = json.loads(pod_list_json)
    except ValueError:
        return []
    names: list[str] = []
    for item in document.get("items", []) if isinstance(document, dict) else []:
        name = str(item.get("metadata", {}).get("name", ""))
        if not name or name == excluding:
            continue
        conditions = item.get("status", {}).get("conditions", []) or []
        if any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions):
            names.append(name)
    return names


def _storage_uri(value: str) -> str:
    """A storage connection string as it may be spliced into a SQL literal."""

    if not value or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9:/?=&._+%~-]{0,1023}", value):
        raise ValueError(f"refusing storage uri {value!r}")
    return value


def _sql_timestamp(value: str) -> str:
    """An ISO-8601 UTC timestamp as it may be spliced into a SQL literal."""

    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z", value):
        raise ValueError(f"refusing timestamp {value!r}")
    return value


def _object_name(value: str) -> str:
    """One object name under a snapshot prefix, never a path."""

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value):
        raise ValueError(f"refusing object name {value!r}")
    return value


def template_received_uuid(template: str, content_hash: str) -> str:
    """Mirror `deterministic_template_received_uuid`: UUIDv5(NS, "name@hash")."""

    return str(uuid.uuid5(TEMPLATE_RECEIVED_UUID_NAMESPACE, f"{template}@{content_hash}"))


def _race_request(
    request: Request, *, timeout: float, gate: Callable[[], None] | None
) -> RestoreCallerOutcome:
    """One raced HTTP request classified as (status, elapsed, finished_at, detail).

    HTTP errors keep their status and body; a transport failure is status 0.
    The gate, when given, is waited on right before the request leaves so
    every caller in a race departs together.
    """

    if gate is not None:
        gate()
    started = time.monotonic()
    try:
        with urlopen(request, timeout=timeout) as response:
            status = int(response.status)
            response.read()
    except HTTPError as error:
        detail = error.read(2_000).decode(errors="replace").strip()
        finished = time.monotonic()
        return RestoreCallerOutcome(error.code, finished - started, finished, detail[:300])
    except (URLError, OSError) as error:
        reason = getattr(error, "reason", error)
        finished = time.monotonic()
        return RestoreCallerOutcome(0, finished - started, finished, str(reason)[:300])
    finished = time.monotonic()
    return RestoreCallerOutcome(status, finished - started, finished)


def _template_stash_dir(name: str) -> str:
    return f"{TEMPLATE_CACHE_ROOT}/.smoke-stash-{name}"


def _template_cache_gc_config_from_env(
    env: Mapping[str, str | None],
) -> TemplateCacheGcConfig:
    """Mirror `GcConfig::from_env`: unset uses the default budget; 0 or a non-byte-count disables."""

    def positive(key: str, default: int) -> int:
        raw = env.get(key)
        if raw is None:
            return default
        try:
            value = int(raw)
        except ValueError:
            return default
        return value if value > 0 else default

    raw_grace = str(env.get("SPACE_TEMPLATE_GC_GRACE_SECS") or "")
    raw_budget = env.get("SPACE_TEMPLATE_CACHE_BUDGET_BYTES")
    if raw_budget is None:
        budget = _TEMPLATE_GC_DEFAULT_BUDGET_BYTES
    else:
        try:
            parsed = int(str(raw_budget).strip())
        except ValueError:
            parsed = -1
        # The binary parses a u64: a negative or non-numeric value is invalid and
        # disables the loop, like an explicit zero.
        budget = 0 if parsed < 0 else parsed
    # The headroom fraction is a fixed constant in the binary.
    headroom = _TEMPLATE_GC_DEFAULT_HEADROOM
    # Prefetch latest-N: unset → default 5; the binary treats a non-numeric
    # value as the default too, and 0 disables the pass.
    raw_latest = str(env.get("SPACE_TEMPLATE_PREFETCH_LATEST_N") or "")
    latest_n = int(raw_latest) if raw_latest.isdigit() else _TEMPLATE_PREFETCH_DEFAULT_LATEST_N
    return TemplateCacheGcConfig(
        enabled=budget > 0,
        budget_bytes=budget,
        interval_seconds=positive(
            "SPACE_TEMPLATE_GC_INTERVAL_SECS", _TEMPLATE_GC_DEFAULT_INTERVAL_SECONDS
        ),
        # Grace accepts zero (the binary parses it without a positivity
        # filter); only an unset or unparsable value falls back.
        grace_seconds=(
            int(raw_grace) if raw_grace.isdigit() else _TEMPLATE_GC_DEFAULT_GRACE_SECONDS
        ),
        headroom_fraction=headroom,
        prefetch_latest_n=latest_n,
    )


def _cold_eviction_config_from_env(env: Mapping[str, str | None]) -> ColdEvictionConfig:
    """Mirror `EvictionConfig::from_env` for the knobs the scenario gates on."""

    def fraction(key: str, default: float) -> float:
        try:
            value = float(str(env.get(key)))
        except ValueError:
            return default
        if value != value or value in (float("inf"), float("-inf")):
            return default
        return min(1.0, max(0.0, value))

    def positive(key: str, default: int) -> int:
        raw = str(env.get(key) or "")
        return int(raw) if raw.isdigit() and int(raw) > 0 else default

    raw_idle = str(env.get("SPACE_SBX_EVICT_MIN_IDLE_SECS") or "")
    return ColdEvictionConfig(
        enabled=str(env.get("SPACE_SBX_EVICT_ENABLED") or "").strip().lower() in ("1", "true"),
        engage_fraction=fraction("SPACE_SBX_EVICT_ENGAGE_FRACTION", _COLD_EVICTION_DEFAULT_ENGAGE),
        target_fraction=fraction("SPACE_SBX_EVICT_TARGET_FRACTION", _COLD_EVICTION_DEFAULT_TARGET),
        # The daemon honors any parseable idle, zero included; only an unset or
        # unparsable value falls back to the 25 h default.
        min_idle_seconds=(
            int(raw_idle) if raw_idle.isdigit() else _COLD_EVICTION_DEFAULT_MIN_IDLE_SECONDS
        ),
        interval_seconds=positive(
            "SPACE_SBX_EVICT_INTERVAL_SECS", _COLD_EVICTION_DEFAULT_INTERVAL_SECONDS
        ),
    )


def _snapshot_reaper_config_from_env(env: Mapping[str, str | None]) -> SnapshotReaperConfig:
    """Mirror `snapshot_gc::GcConfig::from_env` for the knobs the scenario gates on."""

    def fraction(key: str, default: float) -> float:
        try:
            value = float(str(env.get(key)))
        except ValueError:
            return default
        if value != value or value in (float("inf"), float("-inf")):
            return default
        return min(1.0, max(0.0, value))

    def seconds(key: str, default: int) -> int:
        raw = str(env.get(key) or "")
        return int(raw) if raw.isdigit() else default

    return SnapshotReaperConfig(
        enabled=str(env.get("SPACE_SBX_GC_ENABLED") or "").strip().lower() in ("1", "true"),
        engage_fraction=fraction("SPACE_SBX_GC_ENGAGE_FRACTION", _REAPER_DEFAULT_ENGAGE),
        interval_seconds=seconds("SPACE_SBX_GC_INTERVAL_SECS", _REAPER_DEFAULT_INTERVAL_SECONDS),
        grace_seconds=seconds("SPACE_SBX_GC_GRACE_SECS", _REAPER_DEFAULT_GRACE_SECONDS),
        idle_seconds=seconds("SPACE_SBX_GC_IDLE_SECS", _REAPER_DEFAULT_IDLE_SECONDS),
    )




def _redact_storage_uris(text: str) -> str:
    """`text` with every storage URI replaced by its scheme, for attached evidence."""

    return _STORAGE_URI.sub("s3://<redacted>", text)


def _btrfs_send_interrupt_stop_file(token: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{8,64}", token):
        raise ValueError(f"refusing interrupter token {token!r}")
    return f"/tmp/space-smoke-send-interrupt-{token}"


def _tracing_fields(line: str) -> dict[str, Any] | None:
    """The event fields of one JSON tracing line, whichever layout it uses."""

    try:
        event = json.loads(line)
    except ValueError:
        return None
    if not isinstance(event, dict):
        return None
    merged: dict[str, Any] = {}
    # Span fields first (outermost to innermost), then the event's own; a
    # `trigger` recorded on the enclosing `pull` span is what tags every
    # line template-manager writes inside it.
    for span in event.get("spans") or []:
        if isinstance(span, dict):
            merged.update({k: v for k, v in span.items() if k != "name"})
    span = event.get("span")
    if isinstance(span, dict):
        merged.update({k: v for k, v in span.items() if k != "name"})
    merged.update(event)
    fields = event.get("fields")
    if isinstance(fields, dict):
        merged.update(fields)
    return merged


def _routing_value(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,30}", value):
        raise ValueError(f"refusing routing label value {value!r}")
    return value


def _template_alias(value: str) -> str:
    """Only the scenario's own throwaway aliases reach a shell or a URL."""

    # One category per scenario that builds a run-owned template: `oci` and
    # `parent` (`space_smoke/template_build.py`) and `policy`
    # (`space_smoke/warm_pool_policy.py`). Each alias is a fixed prefix and a
    # random 8-hex suffix, so the guard still admits only throwaway names.
    if not re.fullmatch(r"space-smoke-(oci|parent|policy)-[0-9a-f]{8}", value):
        raise ValueError(f"refusing template alias {value!r}")
    return value


def _endpoint_target_pods(endpoints_json: str) -> list[str]:
    """Pod names behind a Service from a `kubectl get endpoints -o json` document."""

    try:
        document = json.loads(endpoints_json)
    except ValueError:
        return []
    names: list[str] = []
    for subset in (document.get("subsets") or []) if isinstance(document, dict) else []:
        for address in subset.get("addresses") or []:
            target = address.get("targetRef") or {}
            name = str(target.get("name", ""))
            if name:
                names.append(name)
    return sorted(names)


# The shell suite's handoff check: the accepting builder committed a prepared
# rootfs (marker present, in-progress marker gone, a btrfs subvolume, the
# rootfs sized to the marker's MiB) for a sandbox row owned by builder@local,
# within __WINDOW_SECONDS__.
_PREPARED_ROOTFS_HANDOFF_SCRIPT = r"""set -eu
deadline=$(( $(date +%s) + __WINDOW_SECONDS__ ))
while [ "$(date +%s)" -le "$deadline" ]; do
  sandboxes="$(/space/bin/space-sbxmgr list)"
  for marker in /space/cache/firecracker/sandboxes/*/instance/.space-prepared-rootfs-ready; do
    [ -f "$marker" ] || continue
    instance_dir="${marker%/.space-prepared-rootfs-ready}"
    sandbox_dir="${instance_dir%/instance}"
    sandbox_id="${sandbox_dir##*/}"
    short_id="$(printf '%s' "$sandbox_id" | cut -c 29-36)"
    if printf '%s\n' "$sandboxes" | grep -F "$short_id" | grep -Fq 'builder@local'; then
      test ! -e "$instance_dir/.space-prepared-rootfs-in-progress"
      btrfs subvolume show "$instance_dir" >/dev/null
      expected_bytes=$(( $(cat "$marker") * 1024 * 1024 ))
      actual_bytes="$(stat -c %s "$instance_dir/rootfs.ext4")"
      test "$actual_bytes" -eq "$expected_bytes"
      exit 0
    fi
  done
  sleep 0.2
done
echo "committed prepared rootfs was not observed on the accepting builder" >&2
exit 1
"""

# Prints the state cell of the sandbox whose listed short id is __SHORT_ID__
# (the canonical id's last eight characters), or exits 3 without such a row,
# so a failed listing (any other exit, under `set -e`) is never read as "no
# row". The list's cells are separated by `┆`.
_NODE_SANDBOX_STATE_SCRIPT = r"""set -eu
sandboxes="$(/space/bin/space-sbxmgr list)"
row="$(printf '%s\n' "$sandboxes" | grep -F '__SHORT_ID__' || true)"
[ -n "$row" ] || exit 3
printf '%s\n' "$row" | grep -oE '┆ *(__STATES__) *┆' | head -n 1 | tr -d '┆ '
"""

# Kills sandbox-manager while the sandbox's `btrfs receive` runs, then follows
# the restore's transfer scope through the retry; see `interrupt_streamed_restore`.
# The receiver is stopped first, so the kill lands with the stream unfinished
# however fast the bench is. It's continued once volume-manager has closed the
# killed caller's connections, inside volume-manager's 10 s teardown wait:
# node-manager can't answer while its pipe writer is blocked. A detached
# process continues it too, in case this one is killed. The last line printed is
# the report; SIGTERM ends the watch with what it has.
_INTERRUPT_STREAMED_RESTORE_SCRIPT = r"""
import contextlib, json, os, signal, sqlite3, stat, subprocess, sys, time
sandbox, window, cache, database = sys.argv[2], float(sys.argv[3]), sys.argv[4], sys.argv[5]
deadline = time.monotonic() + window
MIN_RECEIVED = 1 << 20
report = {"interrupted": None, "receiver_ended": False, "scopes": [], "received_scopes": [], "row_gone": False}
stopped = backstop = None

def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""

def release():
    global stopped
    if stopped is not None:
        with contextlib.suppress(ProcessLookupError):
            os.kill(stopped, signal.SIGCONT)
        stopped = None
        # Its delayed signal could reach a process that reused the pid.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(backstop.pid, signal.SIGKILL)

def finish(*_):
    release()
    print(json.dumps(report), flush=True)
    os._exit(0)

signal.signal(signal.SIGTERM, finish)

def processes(name):
    return [int(p) for p in os.listdir("/proc") if p.isdigit() and read(f"/proc/{p}/comm").strip() == name]

def identity(name):
    # Start time too, so a restart that reused the pid still shows.
    return [[pid, (read(f"/proc/{pid}/stat").rpartition(")")[2].split() + [""] * 20)[19]] for pid in processes(name)]

def scope_row():
    with contextlib.closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True, timeout=5)) as conn:
        row = conn.execute(
            "SELECT transfer_scope_id FROM sandbox_restore_transfer_scopes WHERE sandbox_id = ?", (sandbox,)
        ).fetchone()
    return row and row[0]

def staging(scope):
    return f".{sandbox}.restore-{scope}"

def receiver(scope):
    # btrfs receive runs with this scope's staging directory as its mounted
    # destination, which tells it from any other sandbox's receive. A streamed
    # receive reads a pipe; the staged fallback reads a downloaded file.
    for pid in processes("btrfs"):
        try:
            piped = stat.S_ISFIFO(os.stat(f"/proc/{pid}/fd/0").st_mode)
        except OSError:
            continue
        if piped and "receive" in read(f"/proc/{pid}/cmdline").split("\0") and staging(scope) in read(f"/proc/{pid}/mountinfo"):
            return pid
    return None

def received_bytes(pid):
    fields = dict(line.split(": ") for line in read(f"/proc/{pid}/io").splitlines())
    return int(fields.get("rchar", 0))

def state(pid):
    return read(f"/proc/{pid}/stat").rpartition(")")[2].split()[:1]

def wait_for(condition, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.01)
    return False

def sockets(name):
    held = set()
    for pid in processes(name):
        for fd in os.listdir(f"/proc/{pid}/fd"):
            with contextlib.suppress(FileNotFoundError):
                held.add(os.readlink(f"/proc/{pid}/fd/{fd}"))
    return held

def callers_sockets(pid):
    # volume-manager's ends of this process's connections to it. `ss` prints
    # "u_str ESTAB 0 0 * <inode> * <peer inode> users:(...pid=N,...)".
    listed = subprocess.run(["ss", "-xnpH"], capture_output=True, text=True, check=True, timeout=2).stdout
    peers = {f"socket:[{line.split()[7]}]" for line in listed.splitlines() if f"pid={pid}," in line}
    return peers & sockets("space-volmgr-sv")

while time.monotonic() < deadline and report["interrupted"] is None:
    scope = scope_row()
    pid = receiver(scope) if scope else None
    if pid is None or received_bytes(pid) < MIN_RECEIVED:
        time.sleep(0.005)
        continue
    managers = processes("space-sbxmgr-sv")
    if len(managers) != 1:
        sys.exit(f"expected one sandbox-manager, found {managers}")
    backstop = subprocess.Popen(["sh", "-c", f"sleep 8; kill -CONT {pid}"], start_new_session=True,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    stopped = pid
    # Every wait below ends well before the detached process continues the receiver.
    held_until = time.monotonic() + 6
    remaining = lambda: held_until - time.monotonic()
    try:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGSTOP)
        if not wait_for(lambda: state(pid) == ["T"], 2):
            sys.exit("the receive ended before it could be stopped")
        root = f"{cache}/{staging(scope)}"
        found = {
            "scope": scope,
            "received_bytes": received_bytes(pid),
            "partial_instance": os.path.isdir(f"{root}/instance.ro"),
            "published_instance": os.path.exists(f"{root}/instance"),
            "volume_manager": identity("space-volmgr-sv"),
            "node_manager": identity("space-nodemgr-s"),
        }
        calls = callers_sockets(managers[0])
        if not calls:
            sys.exit("volume-manager holds no connection from sandbox-manager")
        if remaining() <= 0 or state(pid) != ["T"]:
            sys.exit("the receive moved again before sandbox-manager could be killed")
        os.kill(managers[0], signal.SIGKILL)
        found["killed"] = wait_for(lambda: state(managers[0]) in ([], ["Z"]), remaining())
        # volume-manager stops the transfer after it sees its caller go. This
        # gives it that head start; `completed_instance` below checks that the
        # transfer was cut.
        found["caller_gone"] = wait_for(lambda: not calls & sockets("space-volmgr-sv"), remaining())
        found["receiver_state_after_kill"] = state(pid)
    finally:
        release()
    receiver_pid, released = pid, time.monotonic()
    report["scopes"].append(scope)
    report["interrupted"] = found
    report["completed_instance"] = False

while report["interrupted"] and time.monotonic() < deadline:
    if not report["receiver_ended"] and state(receiver_pid) in ([], ["Z"]):
        report["receiver_ended"] = True
        report["teardown_seconds"] = round(time.monotonic() - released, 3)
    # A receive that finished leaves this until the retry clears the old
    # staging. Sampled: it's normally seen, since sandbox-manager has to restart first.
    report["completed_instance"] |= os.path.exists(f"{root}/instance")
    try:
        scope = scope_row()
    except sqlite3.OperationalError:
        # The restarting sandbox-manager is opening its database.
        time.sleep(0.05)
        continue
    report["row_gone"] = scope is None
    if scope and scope not in report["scopes"]:
        report["scopes"].append(scope)
    if scope and scope not in report["received_scopes"] and receiver(scope) not in (None, receiver_pid):
        report["received_scopes"].append(scope)
    report["volume_manager"] = identity("space-volmgr-sv")
    report["node_manager"] = identity("space-nodemgr-s")
    time.sleep(0.01)
finish()
"""
# What a finished restore must not leave: staging directories and a scope row.
_RESTORE_REMNANTS_SCRIPT = r"""
import contextlib, json, os, sqlite3, sys
sandbox, cache, database = sys.argv[1:]
found = [name for name in os.listdir(cache) if name.startswith(f".{sandbox}.restore-")]
with contextlib.closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True, timeout=5)) as conn:
    found += [f"scope row {row[0]}" for row in conn.execute(
        "SELECT transfer_scope_id FROM sandbox_restore_transfer_scopes WHERE sandbox_id = ?", (sandbox,))]
print(json.dumps(sorted(found)))
"""

# Watches the worker's node-manager and SIGSTOPs it (and an nft child) at a
# moment of its firewall pass; see `stop_node_manager_when`. Prints one JSON
# line; exit 2 when the moment never came.
_STOP_NODE_MANAGER_SCRIPT = r"""
import json, os, signal, subprocess, sys, time
# argv[4] is the watch's tag, which `cancel` finds it by.
mode, deadline, marker, names = sys.argv[1], time.time() + float(sys.argv[2]), sys.argv[3], sys.argv[5:]

def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""

def netns(pid):
    try:
        return os.stat(f"/proc/{pid}/ns/net").st_ino
    except OSError:
        return None

managers = [p for p in os.listdir("/proc") if p.isdigit() and read(f"/proc/{p}/comm").strip() == "space-nodemgr-s"]
if len(managers) != 1:
    sys.exit(f"expected one node-manager, found {managers}")
nm = int(managers[0])
slots = {os.stat(f"/var/run/netns/{n}").st_ino: n for n in names}
known = {os.stat(f"/var/run/netns/{n}").st_ino for n in os.listdir("/var/run/netns")} | {netns(1)}
print("armed", flush=True)

def nft_children():
    found = []
    for task in os.listdir(f"/proc/{nm}/task") if os.path.isdir(f"/proc/{nm}/task") else ():
        for child in read(f"/proc/{nm}/task/{task}/children").split():
            if read(f"/proc/{child}/comm").strip() == "nft":
                found.append(int(child))
    return found

def marked(name):
    out = subprocess.run(
        ["nsenter", f"--net=/var/run/netns/{name}", "nft", "-j", "list", "table", "ip", "space_firewall_rules"],
        capture_output=True, text=True,
    )
    return out.returncode == 0 and marker in out.stdout

stopping = []

def undo(*_):
    # A cancel (pkill's SIGTERM) continues what it stopped, reported or not.
    for pid in stopping:
        try:
            os.kill(pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
    os._exit(3)

signal.signal(signal.SIGTERM, undo)
first = None
while time.time() < deadline:
    child, ino = None, None
    if mode == "settled":
        if not all(marked(name) for name in names):
            time.sleep(0.05)
            continue
    else:
        for pid in nft_children():
            ino = netns(pid)
            if mode == "trial" and ino is not None and ino not in known:
                child = pid
            elif mode == "mid-pass" and ino in slots:
                if first is None:
                    first = ino
                elif ino != first:
                    child = pid
            if child:
                break
        if child is None:
            continue
    stopped = []
    stopping[:] = ([child] if child else []) + [nm]
    for pid in stopping:
        try:
            os.kill(pid, signal.SIGSTOP)
            stopped.append(pid)
        except ProcessLookupError:
            pass
    report = {"main": nm, "stopped": stopped, "at": time.time(), "mode": mode}
    # At once, so a cancel from here on still learns what to continue.
    print(json.dumps(report), flush=True)
    if child:
        report["netns"] = slots.get(ino, ino)
        report["first"] = slots.get(first)
        links = subprocess.run(["nsenter", f"--net=/proc/{child}/ns/net", "ip", "-o", "link"], capture_output=True, text=True)
        report["links"] = [line.split(":")[1].strip() for line in links.stdout.splitlines() if ":" in line]
    print(json.dumps(report))
    sys.exit(0)
sys.exit(2)
"""
_SIGNAL_PROCESSES_SCRIPT = r"""
import json, os, signal, sys, time
sent = []
for pid in map(int, sys.argv[2:]):
    try:
        os.kill(pid, getattr(signal, "SIG" + sys.argv[1]))
        sent.append(pid)
    except ProcessLookupError:
        pass
print(json.dumps({"sent": sent, "at": time.time()}))
"""
# SIGKILLs held pids only while every one is still stopped and the main one
# runs in the named container; exit 3 otherwise, killing nothing.
_KILL_HELD_SCRIPT = r"""
import json, os, signal, sys, time
container, main, pids = sys.argv[1], int(sys.argv[2]), [int(p) for p in sys.argv[3:]]

def status(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            return dict(line.split(":", 1) for line in f if ":" in line).get("State", "").strip()
    except OSError:
        return None

def cgroup(pid):
    try:
        with open(f"/proc/{pid}/cgroup") as f:
            return f.read()
    except OSError:
        return ""

states = {pid: status(pid) for pid in pids}
if not all(state and state.startswith("T") for state in states.values()) or container not in cgroup(main):
    print(json.dumps({"states": states, "cgroup": cgroup(main).strip()}))
    sys.exit(3)
for pid in pids:
    os.kill(pid, signal.SIGKILL)
for _ in range(100):
    if all(status(pid) in (None, "Z (zombie)") for pid in pids):
        print(json.dumps({"at": time.time()}))
        sys.exit(0)
    time.sleep(0.1)
print(json.dumps({"states": {pid: status(pid) for pid in pids}}))
sys.exit(5)
"""
_READ_NETWORK_SLOTS_SCRIPT = r"""
import json, sqlite3
conn = sqlite3.connect("file:/space/run/node-manager/node-manager.db?mode=ro", uri=True, timeout=5.0)
conn.execute("PRAGMA busy_timeout = 5000")
print(json.dumps(conn.execute(
    "SELECT slot_id, state, health, NULLIF(sandbox_id, '') FROM network_slots WHERE state != 'missing' ORDER BY slot_id"
).fetchall()))
"""
# Stops the node's one node-manager. Its RPCs then wait, so a suspend that
# reached `suspending` can't capture while the scenario faults its runtime.
_HOLD_NODE_MANAGER_SCRIPT = r"""set -eu
pids=""
for d in /proc/[0-9]*; do
  [ "$(cat "$d/comm" 2>/dev/null)" = space-nodemgr-s ] && pids="$pids ${d#/proc/}"
done
set -- $pids
[ "$#" -eq 1 ] || { echo "expected one node-manager, found [$pids]" >&2; exit 3; }
kill -STOP "$1"
"""
_RELEASE_NODE_MANAGER_SCRIPT = r"""set -eu
for d in /proc/[0-9]*; do
  [ "$(cat "$d/comm" 2>/dev/null)" = space-nodemgr-s ] && kill -CONT "${d#/proc/}"
done
true
"""
_ARM_TEMPLATE_MANAGER_HOLD_SCRIPT = r"""set -eu
exec 9>/space/run/space-smoke-hold-tmplmgr.lock
flock 9
printf "%s\n" "$1" > /space/run/space-smoke-hold-tmplmgr.token
[ -f /space/run/space-smoke-hold-tmplmgr.held ] && printf "%s\n" "$1" > /space/run/space-smoke-hold-tmplmgr.held || true
"""
_HOLD_TEMPLATE_MANAGER_SCRIPT = r"""set -eu
token="$1"
pids=""
for _ in 1 2 3 4 5 6 7 8 9 10; do
  pids=""
  for d in /proc/[0-9]*; do [ "$(cat "$d/comm" 2>/dev/null || true)" = space-tmplmgr-s ] && pids="$pids ${d#/proc/}"; done
  [ -n "$pids" ] && break
  sleep 0.5
done
set -- $pids
[ "$#" -ge 1 ] || { echo "expected at least one template-manager, found [$pids]" >&2; exit 3; }
exec 9>/space/run/space-smoke-hold-tmplmgr.lock
flock 9
tag="space-smoke-hold-tmplmgr-keeper"
[ "$(cat /space/run/space-smoke-hold-tmplmgr.token 2>/dev/null || true)" = "$token" ] || exit 0
for d in /proc/[0-9]*; do
  kpid="${d#/proc/}"
  [ "$kpid" != "$$" ] && [ "$(cat "$d/cmdline" 2>/dev/null | tr '\0' '\n' | tail -n 1 || true)" = "$tag" ] && kill "$kpid" 2>/dev/null || true
done
printf "%s\n" "$token" > /space/run/space-smoke-hold-tmplmgr.held
for pid in "$@"; do kill -STOP "$pid" 2>/dev/null || true; done
nohup bash -c 'trap "exit 0" TERM INT; tok="$1"; n=0; while [ "$n" -lt 4500 ]; do
  flock -s /space/run/space-smoke-hold-tmplmgr.lock bash -c '\''
    [ "$(cat /space/run/space-smoke-hold-tmplmgr.token 2>/dev/null || true)" = "$1" ] || exit 3
    for d in /proc/[0-9]*; do [ "$(cat "$d/comm" 2>/dev/null || true)" = space-tmplmgr-s ] && kill -STOP "${d#/proc/}" 2>/dev/null || true; done
  '\'' keeper "$tok" || exit 0
  sleep 0.2; n=$((n + 1))
done' _ "$token" "$tag" </dev/null >/dev/null 2>&1 9>&- &
"""
_RELEASE_TEMPLATE_MANAGER_SCRIPT = r"""set -eu
expected="${1:-}"
exec 9>/space/run/space-smoke-hold-tmplmgr.lock
flock 9
owner="$(cat /space/run/space-smoke-hold-tmplmgr.token 2>/dev/null || cat /space/run/space-smoke-hold-tmplmgr.held 2>/dev/null || true)"
if [ -n "$expected" ]; then
  case ",$expected," in *",$owner,"*) [ -n "$owner" ] || exit 0 ;; *) exit 0 ;; esac
fi
tag="space-smoke-hold-tmplmgr-keeper"
was_held=0
[ -f /space/run/space-smoke-hold-tmplmgr.held ] && was_held=1
rm -f /space/run/space-smoke-hold-tmplmgr.token
keepers=""
for d in /proc/[0-9]*; do
  kpid="${d#/proc/}"
  if [ "$kpid" != "$$" ] && [ "$(cat "$d/cmdline" 2>/dev/null | tr '\0' '\n' | tail -n 1 || true)" = "$tag" ]; then
    kill "$kpid" 2>/dev/null || true; keepers="$keepers $kpid"; was_held=1
  fi
done
for kpid in $keepers; do
  for _ in 1 2 3 4 5 6 7 8 9 10; do [ -d "/proc/$kpid" ] || break; sleep 0.05; done
  if [ -d "/proc/$kpid" ]; then
    kill -KILL "$kpid" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8 9 10; do [ -d "/proc/$kpid" ] || break; sleep 0.05; done
  fi
done
if [ "$was_held" -eq 1 ]; then
  for d in /proc/[0-9]*; do [ "$(cat "$d/comm" 2>/dev/null || true)" = space-tmplmgr-s ] && kill -CONT "${d#/proc/}" 2>/dev/null || true; done
  for d in /proc/[0-9]*; do
    if [ "$(cat "$d/comm" 2>/dev/null || true)" = space-tmplmgr-s ] && grep -q '^State:[[:space:]]*T' "$d/status" 2>/dev/null; then
      echo "template-manager ${d#/proc/} remained stopped after SIGCONT" >&2; exit 4
    fi
  done
fi
rm -f /space/run/space-smoke-hold-tmplmgr.held
"""


def _scenario_warm_pool_row(payload: Any) -> ScenarioWarmPoolRow:
    if not isinstance(payload, Mapping):
        raise RuntimeError(f"warm-pool admin response isn't an object: {payload!r}")
    return ScenarioWarmPoolRow(
        id=str(payload["id"]),
        template_name=str(payload["template_name"]),
        enabled=bool(payload["enabled"]),
        target_ready_slots=int(payload["target_ready_slots"]),
        warming_slots=int(payload.get("warming_slots") or 0),
        ready_slots=int(payload.get("ready_slots") or 0),
        claimed_slots=int(payload.get("claimed_slots") or 0),
    )
# Kills only the process the sandbox's own `fc.pid` link names, and only if it
# is Firecracker.
_KILL_SANDBOX_RUNTIME_SCRIPT = r"""set -eu
target="$(readlink /space/run/firecracker/sandboxes/__SANDBOX__/fc.pid)"
pid="${target#/proc/}"
case "$pid" in ''|*[!0-9]*) echo "fc.pid isn't a /proc link: $target" >&2; exit 3 ;; esac
exe="$(basename "$(readlink "/proc/$pid/exe")")"
[ "$exe" = firecracker ] || { echo "pid $pid is $exe, not firecracker" >&2; exit 4; }
ppid="$(awk '/^PPid/{print $2}' "/proc/$pid/status")"
echo "pid=$pid parent=$ppid:$(cat "/proc/$ppid/comm" 2>/dev/null)"
kill -KILL "$pid"
# Wait for the process to be reaped: until then `/proc/$pid` exists and the
# sandbox's `fc.pid` link still resolves, which reads as a live runtime.
for i in $(seq 100); do
  [ -e "/proc/$pid" ] || { echo "reaped_after_ms=$((i * 100))"; exit 0; }
  sleep 0.1
done
echo "not reaped after 10s, state $(awk '/^State/{print $2}' "/proc/$pid/status" 2>/dev/null)" >&2
exit 5
"""

_SANDBOX_MANAGER_ROW_STATES = (
    "cleanup_required",
    "cleanup_failed",
    "checkpointing",
    "quarantined",
    "suspending",
    "suspended",
    "restoring",
    "creating",
    "starting",
    "stopping",
    "deleting",
    "resuming",
    "pausing",
    "created",
    "started",
    "stopped",
    "paused",
    "failed",
)

# Exits 0 while the builder@local sandbox holding a committed prepared rootfs is
# listed before or in its run (the build's RUN steps run in it), and 3 when
# there is none, so a failed listing (any other exit, under `set -e`) is never
# read as "the build finished". The list's cells are separated by `┆`.
_BUILD_SANDBOX_STARTED_SCRIPT = r"""set -eu
sandboxes="$(/space/bin/space-sbxmgr list)"
for marker in /space/cache/firecracker/sandboxes/*/instance/.space-prepared-rootfs-ready; do
  [ -f "$marker" ] || continue
  sandbox_dir="${marker%/instance/.space-prepared-rootfs-ready}"
  short_id="$(printf '%s' "${sandbox_dir##*/}" | cut -c 29-36)"
  if printf '%s\n' "$sandboxes" | grep -F "$short_id" | grep -F 'builder@local' \
      | grep -Eq '┆ *(creating|created|starting|started) *┆'; then
    exit 0
  fi
done
exit 3
"""

# Prints three lines: the bundle version inside the rootfs, then metadata.json's
# spaced_version and spaced_compatibility_family. The family oracle is Python's.
_GUEST_METADATA_SCRIPT = r"""set -eu
template_dir=__TEMPLATE_DIR__
metadata_path="$(find "$template_dir" -mindepth 2 -maxdepth 2 -type f -name metadata.json -print -quit)"
test -n "$metadata_path"
rootfs_path="${metadata_path%/metadata.json}/rootfs.ext4"
# Some debugfs versions return inline storage capacity rather than inode size.
# Accept only zero padding beyond the logical file, never strip payload bytes.
export LC_ALL=C
inode="$(debugfs -R 'stat /etc/spaced/bundle-version' "$rootfs_path" 2>/dev/null)"
size="$(printf '%s\n' "$inode" | awk '/^User:/ {for (i=1; i<NF; i++) if ($i == "Size:") print $(i+1)}')"
case "$size" in ''|*[!0-9]*) echo 'missing bundle-version inode size' >&2; exit 1 ;; esac
test "$size" -gt 0 && test "$size" -le 4096
scratch="$(mktemp)"
trap 'rm -f "$scratch"' EXIT HUP INT TERM
debugfs -R 'cat /etc/spaced/bundle-version' "$rootfs_path" > "$scratch" 2>/dev/null
test "$(wc -c < "$scratch")" -ge "$size"
test "$(tail -c +$((size + 1)) "$scratch" | tr -d '\000' | wc -c)" -eq 0
head -c "$size" "$scratch" | tr -d '\r\n'; echo
sed -n 's/.*"spaced_version": "\([^"]*\)".*/\1/p' "$metadata_path"
sed -n 's/.*"spaced_compatibility_family": "\([^"]*\)".*/\1/p' "$metadata_path"
"""

# Prints one line per leftover; nothing when clean. The `ctr` listing itself
# must succeed: an unavailable or failing containerd would otherwise read as an
# empty list and let the residue check pass without inspecting anything, so its
# failure exits non-zero with ctr's stderr and the caller raises. Only the greps
# (which exit 1 on no match) are tolerated.
_CONTAINERD_RESIDUE_SCRIPT = r"""set -u
image=__IMAGE__
# containerd records the pull by repository and digest, without the tag: drop
# the reference's digest, then any tag on its last path component.
repo="${image%@*}"
case "${repo##*/}" in *:*) repo="${repo%:*}" ;; esac
if ! images="$(ctr --namespace space-builds images list --quiet)"; then
  echo "ctr images list failed in the space-builds namespace" >&2
  exit 3
fi
printf '%s\n' "$images" | grep -F "$repo@sha256:" | sed 's/^/source-image-record: /' || true
printf '%s\n' "$images" | grep '^space\.local/oci-builds:' | sed 's/^/temp-image-record: /' || true
cache_dir=/space/cache/firecracker/builds/oci
if [ -d "$cache_dir" ]; then
  find "$cache_dir" -mindepth 1 -maxdepth 1 \( -name 'space-oci-rootfs-*' -o -name 'space-oci-assembly-*' \) -print | sed 's/^/temp-path: /'
fi
exit 0
"""
_SELECTOR_EXTRAS_VALUE = re.compile(r"[A-Za-z0-9._/-]+=[A-Za-z0-9._-]*(,[A-Za-z0-9._/-]+=[A-Za-z0-9._-]*)*|")


def _pod_path(value: str) -> str:
    if not re.fullmatch(r"/[A-Za-z0-9._/-]{1,200}", value) or ".." in value:
        raise ValueError(f"refusing pod path {value!r}")
    return value


def _label_value(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9._-]{0,63}", value):
        raise ValueError(f"refusing label value {value!r}")
    return value


def _subresource(value: str) -> str:
    if value not in {"status"}:
        raise ValueError(f"refusing subresource {value!r}")
    return value


def _server_side_apply_args(field_manager: str, subresource: str | None = None) -> list[str]:
    args = ["apply", "--server-side", "--force-conflicts", f"--field-manager={_field_manager(field_manager)}", "-f", "-"]
    if subresource:
        args.insert(3, f"--subresource={_subresource(subresource)}")
    return args


def _field_manager(value: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", value):
        raise ValueError(f"refusing field manager {value!r}")
    return value


def _label_key(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,252}", value):
        raise ValueError(f"refusing label key {value!r}")
    return value


def _parse_nodes(node_list_json: str) -> list[NodeSnapshot]:
    try:
        document = json.loads(node_list_json)
    except ValueError:
        return []
    nodes: list[NodeSnapshot] = []
    for item in (document.get("items") or []) if isinstance(document, dict) else []:
        metadata = item.get("metadata") or {}
        conditions = (item.get("status") or {}).get("conditions") or []
        nodes.append(
            NodeSnapshot(
                name=str(metadata.get("name", "")),
                labels={str(k): str(v) for k, v in (metadata.get("labels") or {}).items()},
                ready=any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions),
                unschedulable=bool((item.get("spec") or {}).get("unschedulable", False)),
            )
        )
    return nodes


def _newest_live_pod_item(pod_list_json: str) -> dict[str, Any] | None:
    """The newest non-terminating pod item: a generation bump can leave two for one sandbox."""

    document = json.loads(pod_list_json or "{}")
    live = [
        item
        for item in ((document.get("items") or []) if isinstance(document, dict) else [])
        if isinstance(item, dict) and not (item.get("metadata") or {}).get("deletionTimestamp")
    ]
    if not live:
        return None
    return max(
        live,
        key=lambda item: (
            str((item.get("metadata") or {}).get("creationTimestamp", "")),
            str((item.get("metadata") or {}).get("name", "")),
        ),
    )


def _matches_dedicated_taint(tol: Mapping[str, Any]) -> bool:
    key = tol.get("key")
    if key == DEDICATED_NODE_TAINT_KEY:
        return True
    if not key and tol.get("operator") == "Exists":
        effect = tol.get("effect")
        return effect is None or effect in ("", "NoSchedule")
    return False


def _parse_pod_boundary_render(pod: dict[str, Any]) -> SandboxPodBoundaryRender:
    metadata = pod.get("metadata") or {}
    spec = pod.get("spec") or {}
    status = pod.get("status") or {}
    node_affinity = ((spec.get("affinity") or {}).get("nodeAffinity")) or {}
    required = node_affinity.get("requiredDuringSchedulingIgnoredDuringExecution") or {}
    preferred = node_affinity.get("preferredDuringSchedulingIgnoredDuringExecution") or []
    required_sets: list[tuple[str, ...]] = []
    any_terms: list[str] = []
    for term in required.get("nodeSelectorTerms") or []:
        in_values: set[str] = set()
        for expr in (term or {}).get("matchExpressions") or []:
            if expr.get("key") != NODE_GROUP_BOUNDARY_LABEL:
                continue
            operator = str(expr.get("operator") or "")
            values = sorted(str(v) for v in (expr.get("values") or []))
            any_terms.append(f"required:{operator}:{','.join(values)}")
            if operator == "In":
                in_values.update(values)
        required_sets.append(tuple(sorted(in_values)))
    for pref in preferred:
        preference = (pref or {}).get("preference") or {}
        for expr in preference.get("matchExpressions") or []:
            if expr.get("key") != NODE_GROUP_BOUNDARY_LABEL:
                continue
            operator = str(expr.get("operator") or "")
            values = sorted(str(v) for v in (expr.get("values") or []))
            any_terms.append(f"preferred:{operator}:{','.join(values)}")
    tolerations = tuple(
        DedicatedOrgToleration(
            operator=str(tol["operator"]) if tol.get("operator") is not None else None,
            value=str(tol["value"]) if tol.get("value") is not None else None,
            effect=str(tol["effect"]) if tol.get("effect") is not None else None,
        )
        for tol in (spec.get("tolerations") or [])
        if isinstance(tol, dict) and _matches_dedicated_taint(tol)
    )
    annotations = metadata.get("annotations") or {}
    node_name = spec.get("nodeName")
    phase = status.get("phase")
    return SandboxPodBoundaryRender(
        pod_name=str(metadata.get("name") or ""),
        phase=str(phase) if isinstance(phase, str) and phase else None,
        node_name=str(node_name) if isinstance(node_name, str) and node_name else None,
        required_node_group_sets=tuple(required_sets),
        any_node_group_terms=tuple(any_terms),
        dedicated_org_tolerations=tolerations,
        has_restore_storage_uri=bool(
            annotations.get("space.pplx.net/suspend-restore-storage-uri")
        ),
    )


def _pod_render_from_item(item: Mapping[str, Any]) -> SandboxPodRender:
    metadata = item.get("metadata") or {}
    spec = item.get("spec") or {}
    return SandboxPodRender(
        pod_name=str(metadata.get("name", "")),
        node_selector={str(k): str(v) for k, v in (spec.get("nodeSelector") or {}).items()},
        phase=(item.get("status") or {}).get("phase"),
        node_name=spec.get("nodeName") or None,
        pool_role=(metadata.get("labels") or {}).get("space.pplx.net/pool-role"),
        annotations={str(k): str(v) for k, v in (metadata.get("annotations") or {}).items()},
        required_node_terms=tuple(
            tuple(dict(expression) for expression in (term.get("matchExpressions") or ()))
            for term in (
                (((spec.get("affinity") or {}).get("nodeAffinity") or {})
                 .get("requiredDuringSchedulingIgnoredDuringExecution") or {})
                .get("nodeSelectorTerms") or ()
            )
        ),
    )


def _newest_pod_render(pod_list_json: str) -> SandboxPodRender | None:
    """The newest non-terminating pod: a generation bump can leave two for one sandbox."""

    newest = _newest_live_pod_item(pod_list_json)
    return None if newest is None else _pod_render_from_item(newest)


def _smoke_template_name(value: str) -> str:
    """Only the scenarios' own throwaway names reach the on-node shell."""

    if not re.fullmatch(
        r"smoke-lru-[0-9a-f]{8}|smoke-rec-[0-9a-f]{8}-(happy|stale|orphan|tamper|drift)",
        value,
    ):
        raise ValueError(f"refusing template name {value!r}")
    return value


def _template_digest(value: str) -> str:
    """A digest directory name as a single safe shell word."""

    if not re.fullmatch(r"(?:sha256|blake3):[0-9a-f]{64}", value):
        raise ValueError(f"refusing template digest {value!r}")
    return value


def _template_name(value: str) -> str:
    """A template name or tag as a single safe shell word."""

    if not value or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", value):
        raise ValueError(f"refusing template name {value!r}")
    return value


_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def _ecw_sandbox_id(value: str) -> str:
    """A public ECW sandbox id as one safe path segment (not a kube node name)."""

    if not value or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", value):
        raise ValueError(f"refusing ECW sandbox id {value!r}")
    return value


_PROBE_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


def _service_tcp_target(name: str, service: Mapping[str, Any], port: int) -> TcpTarget:
    """A Service's ClusterIP on one of its declared ports."""

    spec = service.get("spec") or {}
    cluster_ip = str(spec.get("clusterIP") or "")
    try:
        ipaddress.IPv4Address(cluster_ip)
    except ValueError as error:
        raise SmokeConfigurationError(f"{name} has no IPv4 ClusterIP: {cluster_ip!r}") from error
    if not any(
        entry.get("port") == port and entry.get("protocol", "TCP") == "TCP"
        for entry in spec.get("ports") or ()
    ):
        raise SmokeConfigurationError(f"{name}'s Service declares no TCP port {port}")
    return TcpTarget(name=name, host=cluster_ip, port=port)


def _tcp_probe_script(targets: Sequence[TcpTarget], *, timeout: float, pod_ip: str | None) -> str:
    """Bash for the operator shell: one TCP connect per target, one result line each.

    With `pod_ip`, the connects run in the network namespace whose interface
    carries that address, found among the node's netns handles; without it,
    in the shell's own. The connects run concurrently, each under its own
    timeout, so a refusal costs one timeout however many targets there are.
    Each result is one short line, written whole.
    """

    if not targets:
        raise ValueError("a probe needs at least one target")
    if not 0 < timeout <= 30:
        raise ValueError(f"refusing probe timeout {timeout!r}")
    names = [target.name for target in targets]
    if len(set(names)) != len(names):
        raise ValueError(f"duplicate probe targets: {names}")
    lines = ["set -u", 'enter=""']
    if pod_ip is not None:
        address = str(ipaddress.IPv4Address(pod_ip))
        lines += [
            'handle=""',
            "for candidate in /var/run/netns/*; do",
            '  [ -e "$candidate" ] || continue',
            f'  if nsenter --net="$candidate" ip -4 -o addr show 2>/dev/null | grep -qF " inet {address}/"; then',
            '    handle="$candidate"; break',
            "  fi",
            "done",
            'if [ -z "$handle" ]; then echo "NETNS none"; exit 3; fi',
            'echo "NETNS $handle"',
            'enter="nsenter --net=$handle"',
        ]
    seconds = f"{timeout:g}"
    for target in targets:
        if not _PROBE_NAME.fullmatch(target.name) or not 0 < target.port < 65536:
            raise ValueError(f"refusing probe target {target!r}")
        host = str(ipaddress.IPv4Address(target.host))
        lines += [
            "(",
            f"if $enter timeout {seconds} bash -c 'exec 3<>\"/dev/tcp/$0/$1\"' {host} {target.port} 2>/dev/null; then",
            f"  echo 'PROBE {target.name} connected'",
            "else",
            "  rc=$?",
            f"  if [ \"$rc\" = 124 ]; then echo 'PROBE {target.name} timed-out'; else echo \"PROBE {target.name} refused rc=$rc\"; fi",
            "fi",
            ") &",
        ]
    lines.append("wait")
    return "\n".join(lines) + "\n"


def _parse_tcp_probes(output: str, targets: Sequence[TcpTarget]) -> list[TcpProbe]:
    results: dict[str, str] = {}
    for line in output.splitlines():
        if line.startswith("PROBE "):
            _, name, detail = line.split(" ", 2)
            results[name] = detail
    missing = [target.name for target in targets if target.name not in results]
    if missing:
        raise RuntimeError(f"the probe reported nothing for {missing}: {output.strip()!r}")
    return [
        TcpProbe(target=target, connected=results[target.name] == "connected", detail=results[target.name])
        for target in targets
    ]



def _controller_lease(document: Mapping[str, Any]) -> ControllerLease:
    spec = document.get("spec") or {}
    renewed = _kube_epoch(spec.get("renewTime"))
    if renewed is None or not isinstance(spec.get("leaseDurationSeconds"), int):
        raise RuntimeError("the cluster-controller Lease has no renewTime or duration")
    return ControllerLease(
        holder=str(spec.get("holderIdentity") or ""),
        renew_time=renewed,
        acquire_time=_kube_epoch(spec.get("acquireTime")),
        duration_seconds=spec["leaseDurationSeconds"],
        transitions=int(spec.get("leaseTransitions") or 0),
    )


def _sandbox_pod_view(pod: Mapping[str, Any]) -> SandboxPodView:
    metadata = pod.get("metadata", {}) or {}
    annotations = metadata.get("annotations", {}) or {}
    return SandboxPodView(
        pod_name=str(metadata.get("name", "")),
        phase=str((pod.get("status") or {}).get("phase", "")),
        node_name=str((pod.get("spec") or {}).get("nodeName", "") or ""),
        execution_generation=str(annotations.get(EXECUTION_GENERATION_ANNOTATION, "")),
        checkpoint=str(annotations.get(CHECKPOINT_ANNOTATION, "")),
        restore_source_node=str(annotations.get(RESTORE_SOURCE_NODE_ANNOTATION, "")),
        restore_storage_uri=str(annotations.get(RESTORE_STORAGE_URI_ANNOTATION, "")),
        deleting=bool(metadata.get("deletionTimestamp")),
    )


class KubectlPodWatch:
    """A watch of one sandbox's pods from a list's resourceVersion, keeping every version.

    The caller lists the pods first and hands over that list; the watch then
    starts from the list's resourceVersion, so every change after the list is
    delivered however soon after it the watch request lands: a pod created,
    bound and deleted between two polls arrives, deletion included. The
    apiserver streams one JSON event per change. An `ERROR` event (for one, a
    resourceVersion too old to resume from), an event that doesn't parse, or
    kubectl exiting before `stop` means events may be missing, and `failure`
    says so, so a short watch isn't read as "no pod was created".
    """

    STDERR_LIMIT = 4_000

    def __init__(
        self,
        command: Sequence[str],
        *,
        initial: Sequence[Mapping[str, Any]],
        initial_resource_version: str = "",
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._versions: list[tuple[SandboxPodView, Mapping[str, Any]]] = [
            (_sandbox_pod_view(pod), pod) for pod in initial
        ]
        self._listed_uids = frozenset(
            str(uid) for pod in initial if (uid := (pod.get("metadata") or {}).get("uid"))
        )
        self._latest_rv = int(initial_resource_version) if initial_resource_version.isdigit() else 0
        for pod in initial:
            rv = str((pod.get("metadata") or {}).get("resourceVersion") or "")
            if rv.isdigit():
                self._latest_rv = max(self._latest_rv, int(rv))
        self._error: str | None = None
        self._stderr = ""
        self._stopping = False
        self._lock = threading.Lock()
        self._reader: threading.Thread | None = None
        self._stderr_reader: threading.Thread | None = None
        self._process = subprocess.Popen(
            list(command),
            env=dict(env) if env is not None else None,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            self._reader = threading.Thread(target=self._read, name="pod-watch", daemon=True)
            self._reader.start()
            self._stderr_reader = threading.Thread(
                target=self._read_stderr, name="pod-watch-stderr", daemon=True
            )
            self._stderr_reader.start()
        except BaseException:
            self.stop()
            raise

    def _read(self) -> None:
        assert self._process.stdout is not None
        decoder = json.JSONDecoder()
        buffer = ""
        for chunk in iter(lambda: self._process.stdout.read1(65536), b""):  # type: ignore[union-attr]
            buffer += chunk.decode(errors="replace")
            while True:
                buffer = buffer.lstrip()
                try:
                    event, end = decoder.raw_decode(buffer)
                except ValueError:
                    # The apiserver writes one event per line, so a complete
                    # line that doesn't parse is skipped rather than left to
                    # stall every event behind it, and recorded: the event it
                    # carried is lost.
                    if "\n" not in buffer:
                        break
                    line, buffer = buffer.split("\n", 1)
                    with self._lock:
                        self._error = self._error or f"unparsable watch event: {line[:500]!r}"
                    continue
                buffer = buffer[end:]
                if not isinstance(event, dict):
                    continue
                pod = event.get("object")
                event_type = event.get("type")
                if event_type == "ERROR":
                    with self._lock:
                        self._error = self._error or f"watch error event: {json.dumps(pod)[:500]}"
                elif event_type == "BOOKMARK" and isinstance(pod, dict):
                    rv = str((pod.get("metadata") or {}).get("resourceVersion") or "")
                    if rv.isdigit():
                        with self._lock:
                            self._latest_rv = max(self._latest_rv, int(rv))
                elif isinstance(pod, dict) and (pod.get("metadata") or {}).get("name"):
                    rv = str((pod.get("metadata") or {}).get("resourceVersion") or "")
                    with self._lock:
                        if rv.isdigit():
                            self._latest_rv = max(self._latest_rv, int(rv))
                        self._versions.append((_sandbox_pod_view(pod), pod))

    def _read_stderr(self) -> None:
        assert self._process.stderr is not None
        for line in iter(self._process.stderr.readline, b""):
            with self._lock:
                self._stderr = (self._stderr + line.decode(errors="replace"))[-self.STDERR_LIMIT:]

    def versions(self) -> list[tuple[SandboxPodView, Mapping[str, Any]]]:
        with self._lock:
            return list(self._versions)

    def listed_uids(self) -> frozenset[str]:
        return self._listed_uids

    def latest_resource_version(self) -> int:
        with self._lock:
            return self._latest_rv

    def failure(self) -> str | None:
        code = self._process.poll()
        with self._lock:
            if self._error is not None:
                return self._error
            if code is not None and not self._stopping:
                return f"kubectl exited {code}; stderr: {self._stderr.strip() or '<none>'}"
        return None

    def stop(self) -> None:
        with self._lock:
            self._stopping = True
        if self._process.poll() is None:
            self._process.terminate()
            try:
                self._process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait(timeout=5)
        if self._reader is not None and self._reader.is_alive():
            self._reader.join(timeout=5)
        if self._stderr_reader is not None and self._stderr_reader.is_alive():
            self._stderr_reader.join(timeout=5)
        if self._process.stdout is not None:
            self._process.stdout.close()
        if self._process.stderr is not None:
            self._process.stderr.close()


class CtrExitWatch:
    """containerd's task-exit events on one node, keyed by container id.

    Read from the node's own containerd, so it answers while the apiserver
    does not, and it records an exit as it happens: kubelet can remove an
    exited container as soon as it starts the next one, before any listing
    shows it exited, and then reports no last termination for it either.
    """

    # The stderr kept for evidence, from its end.
    STDERR_LIMIT = 4_000

    def __init__(self, command: Sequence[str]) -> None:
        self._process = subprocess.Popen(
            list(command), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        self._exits: dict[str, tuple[int, float]] = {}
        self._stderr = ""
        self._lock = threading.Lock()
        self._reader = threading.Thread(target=self._read, name="node-exit-watch", daemon=True)
        self._reader.start()
        self._stderr_reader = threading.Thread(
            target=self._read_stderr, name="node-exit-watch-stderr", daemon=True
        )
        self._stderr_reader.start()

    def _read(self) -> None:
        assert self._process.stdout is not None
        for line in iter(self._process.stdout.readline, b""):
            parsed = task_exit(line.decode(errors="replace"))
            if parsed is not None:
                container_id, exit_code, exited_at = parsed
                with self._lock:
                    self._exits[container_id] = (exit_code, exited_at)

    def _read_stderr(self) -> None:
        assert self._process.stderr is not None
        for line in iter(self._process.stderr.readline, b""):
            with self._lock:
                self._stderr = (self._stderr + line.decode(errors="replace"))[-self.STDERR_LIMIT:]

    def exits(self) -> dict[str, tuple[int, float]]:
        with self._lock:
            return dict(self._exits)

    def diagnostics(self) -> str:
        code = self._process.poll()
        with self._lock:
            stderr = self._stderr
        state = "running" if code is None else f"exited {code}"
        return f"{state}; stderr: {stderr.strip() or '<none>'}"

    def stop(self) -> None:
        # Closing stdin ends the watch in the node; terminate only if it lingers.
        if self._process.stdin is not None and not self._process.stdin.closed:
            try:
                self._process.stdin.close()
            except OSError:
                pass
        try:
            self._process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._process.terminate()
            try:
                self._process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait(timeout=5)
        self._reader.join(timeout=5)
        self._stderr_reader.join(timeout=5)


def task_exit(line: str) -> tuple[str, int, float] | None:
    """(container id, exit code, exit time) from one `ctr events` line for a container's own task.

    The line ends in the event's JSON. An exec into the container exits with
    its own `id`, so only an event whose `id` is its `container_id` counts.
    The JSON leaves out a zero exit status.
    """

    start = line.find("{")
    if start < 0:
        return None
    try:
        event = json.loads(line[start:])
    except ValueError:
        return None
    if not isinstance(event, dict):
        return None
    container_id = event.get("container_id")
    exited_at = event.get("exited_at")
    if not container_id or event.get("id") != container_id or not isinstance(exited_at, dict):
        return None
    try:
        return (
            str(container_id),
            int(event.get("exit_status", 0)),
            int(exited_at.get("seconds", 0)) + int(exited_at.get("nanos", 0)) / 1e9,
        )
    except (TypeError, ValueError):
        return None


def refused_contender_pod(
    deployment: Mapping[str, Any], *, node: str, env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """The live controller Deployment's pod template as one refused pod under another identity.

    Derived rather than written out, so the contender runs the image and env
    of the replicas it is compared against. Only the name, the selector label,
    the ServiceAccount and the controller's `env` entries change; the pod is
    bound to `node`, and an init container on the controller's image waits for
    a gate file in a volume of its own before the controller container starts.
    """

    template = json.loads(json.dumps((deployment.get("spec") or {}).get("template") or {}))
    labels = {
        **((template.get("metadata") or {}).get("labels") or {}),
        "app.kubernetes.io/name": REFUSED_CONTENDER_NAME,
    }
    spec = template.get("spec") or {}
    spec["serviceAccountName"] = REFUSED_CONTENDER_SERVICE_ACCOUNT
    spec.pop("serviceAccount", None)
    spec["nodeName"] = node
    controller = (spec.get("containers") or [{}])[0]
    if env:
        controller["env"] = [
            *(entry for entry in controller.get("env") or [] if entry.get("name") not in env),
            *({"name": name, "value": value} for name, value in env.items()),
        ]
    spec["initContainers"] = [
        *(spec.get("initContainers") or []),
        {
            "name": REFUSED_CONTENDER_GATE_CONTAINER,
            "image": controller.get("image"),
            "imagePullPolicy": controller.get("imagePullPolicy", "IfNotPresent"),
            # As PID 1 the shell ignores SIGTERM unless it traps it, so a
            # closed gate would hold a deletion for the whole grace period.
            "command": [
                "sh", "-c",
                f"trap 'exit 0' TERM; until test -e {REFUSED_CONTENDER_GATE_DIR}/open; do sleep 0.2; done",
            ],
            "resources": controller.get("resources") or {},
            "volumeMounts": [{"name": REFUSED_CONTENDER_GATE_CONTAINER, "mountPath": REFUSED_CONTENDER_GATE_DIR}],
        },
    ]
    spec["volumes"] = [
        *(spec.get("volumes") or []),
        {"name": REFUSED_CONTENDER_GATE_CONTAINER, "emptyDir": {}},
    ]
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": REFUSED_CONTENDER_NAME,
            "namespace": KIND_NAMESPACE,
            "labels": labels,
            "annotations": (template.get("metadata") or {}).get("annotations") or {},
        },
        "spec": spec,
    }


def _contender_timings(liveness_budget: str, lease_ttl: str) -> dict[str, str]:
    """The budget and TTL hooks a contender is placed with, as the healthy replicas get them.

    Refuses either value unless it is 1 to 9999 whole seconds; the healthy
    replicas' env write checks its values here too.
    """

    for name, value in (("liveness-budget", liveness_budget), ("lease-TTL", lease_ttl)):
        if _LIVENESS_BUDGET_VALUE.fullmatch(value) is None:
            raise ValueError(f"refusing {name} value {value!r}")
    return {LIVENESS_BUDGET_ENV: liveness_budget, LEASE_TTL_ENV: lease_ttl}


# Run on the pod's node: `sh -c SCRIPT sh NAMESPACE POD CHAIN cut|reconnect
# [IP:PORT...]`. The pod sandbox's network namespace outlives its containers,
# so a container kubelet restarts stays cut off; the pause process's pid
# names it. Each mode is one `iptables-restore --noflush` transaction, which
# applies whole or not at all and waits at most 4 s for the xtables lock, so
# the exec's 8 s holds it with the lookups and the lock-free `iptables-save`
# reads around it. Either mode first deletes every jump to the chain the read
# found, so a cut is never doubled; `cut` needs exactly one ready sandbox and
# (re)creates the chain empty, adds a rule per target and one jump, and
# `reconnect` deletes the chain and then checks that it is gone from a read
# that must itself succeed, so an iptables that cannot run is a failure
# rather than a removed cut. The local exec's timeout does not stop the
# script on the node, so a transaction that waits on the lock long enough can
# still land after its exec gave up; the next run's preflight removes it.
_APISERVER_CUT_SCRIPT = r"""set -eu
namespace=$1 pod=$2 chain=$3 mode=$4
shift 4
ids=$(crictl pods -q --state ready --namespace "$namespace" --label "io.kubernetes.pod.name=$pod")
count=$(printf '%s\n' $ids | grep -c . || true)
if [ "$mode" = cut ] && [ "$count" -ne 1 ]; then
  echo "expected one ready sandbox for $pod, found $count" >&2
  exit 1
fi
for id in $ids; do
  pid=$(crictl inspectp -o go-template --template '{{.info.pid}}' "$id")
  rules=$(nsenter -t "$pid" -n iptables-save -t filter)
  jumps=$(printf '%s\n' "$rules" | grep -cx -- "-A OUTPUT -j $chain" || true)
  exists=$(printf '%s\n' "$rules" | grep -c -- "^:$chain " || true)
  if [ "$mode" = reconnect ] && [ "$jumps" -eq 0 ] && [ "$exists" -eq 0 ]; then
    continue
  fi
  {
    echo '*filter'
    i=0
    while [ "$i" -lt "$jumps" ]; do echo "-D OUTPUT -j $chain"; i=$((i + 1)); done
    if [ "$mode" = cut ]; then
      echo ":$chain - [0:0]"
      for target in "$@"; do
        echo "-A $chain -p tcp -d ${target%:*} --dport ${target##*:} -j REJECT --reject-with tcp-reset"
      done
      echo "-I OUTPUT -j $chain"
    elif [ "$exists" -ne 0 ]; then
      echo "-F $chain"
      echo "-X $chain"
    fi
    echo COMMIT
  } | nsenter -t "$pid" -n iptables-restore --noflush -w 4
  if [ "$mode" = reconnect ]; then
    rules=$(nsenter -t "$pid" -n iptables-save -t filter)
    if printf '%s\n' "$rules" | grep -q -- "$chain"; then
      echo "the cut on $pod outlived its removal" >&2
      exit 1
    fi
  fi
done
"""


def _metric_export_interval_seconds(raw: str | None, *, owner: str) -> float:
    """`OTEL_METRIC_EXPORT_INTERVAL` as the Rust producers read it.

    Unset or blank keeps the SDKs' 10 s; anything but a positive whole number
    of milliseconds is refused, since such a producer exports no metrics at
    all (`export_interval_from_value` in
    crates/l10_foundation/observability/src/sink/otlp.rs).
    """

    if raw is None or not raw.strip():
        return OTEL_METRIC_EXPORT_DEFAULT_SECONDS
    try:
        millis = int(raw.strip())
    except ValueError:
        raise SmokeConfigurationError(
            f"{owner} sets {OTEL_METRIC_EXPORT_INTERVAL_ENV}={raw!r}, not milliseconds"
        ) from None
    if millis <= 0:
        raise SmokeConfigurationError(
            f"{owner} sets {OTEL_METRIC_EXPORT_INTERVAL_ENV}={raw!r}, not positive"
        )
    return millis / 1000


_APISERVER_TARGET = re.compile(r"\d{1,3}(?:\.\d{1,3}){3}:\d{1,5}")

_RFC3339 = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})")


def _kube_epoch(value: object) -> float | None:
    """Epoch seconds of a Kubernetes or CRI RFC 3339 time, None when absent.

    The CRI reports nanoseconds, which `datetime` cannot hold; the fraction is
    cut to microseconds.
    """

    if not isinstance(value, str) or not value:
        return None
    match = _RFC3339.fullmatch(value)
    if match is None:
        raise ValueError(f"unparseable timestamp {value!r}")
    whole, fraction, zone = match.groups()
    parsed = datetime.fromisoformat(whole + ("+00:00" if zone == "Z" else zone))
    return parsed.timestamp() + (float("0." + fraction[:6]) if fraction else 0.0)


def _cri_epoch(value: object) -> float | None:
    """`_kube_epoch`, with the CRI's zero time (an unset field) read as None."""

    epoch = _kube_epoch(value)
    return epoch if epoch is not None and epoch > 0 else None

def _kube_pod_name(value: str) -> str:
    if not value or not re.fullmatch(r"[a-z0-9]([-a-z0-9.]*[a-z0-9])?", value):
        raise ValueError(f"refusing kube pod name {value!r}")
    return value


@dataclass(frozen=True)
class _LeaseOwnership:
    name: str
    uid: object
    holder: str
    subject: str
    clear_annotations: tuple[str, ...] = ()


@dataclass
class _PausedCaptureCleanup:
    """The same barrier covers every phase; a successor must never replay cleanup."""

    owner: _LeaseOwnership
    remaining: str
    standing: str | None
    run: str

    @property
    def token(self) -> str:
        return f"capture-cleanup:v1:{self.run}"

    @property
    def record(self) -> str:
        return json.dumps(
            {
                "version": 1,
                "run": self.run,
                "lease_uid": self.owner.uid,
                "holder": self.owner.holder,
                "daemonset": f"space-{NODE_SANDBOX_MANAGER}",
                "container": NODE_SANDBOX_MANAGER,
                "key": CAPTURE_RETENTION_KEY,
                "standing": self.standing,
            }
        )

    def arm(self, metadata: Mapping[str, object]) -> Mapping[str, str | None]:
        return {
            CAPTURE_CLEANUP_ANNOTATION: self.record,
            CORDONED_NODE_ANNOTATION: ",".join([self.token, *_cordon_entries(metadata)]),
        }

    def disarm(self, metadata: Mapping[str, object]) -> Mapping[str, str | None]:
        # _assert_lease_owned checked the exact record and first entry on this version.
        return {
            CAPTURE_CLEANUP_ANNOTATION: None,
            CORDONED_NODE_ANNOTATION: ",".join(_cordon_entries(metadata)[1:]) or None,
        }


def _cordon_entries(metadata: object) -> list[str]:
    """Keep the leading version barrier across ordinary cordon edits."""

    annotations = metadata.get("annotations", {}) if isinstance(metadata, dict) else None
    recorded = annotations.get(CORDONED_NODE_ANNOTATION, "") if isinstance(annotations, dict) else None
    if not isinstance(recorded, str):
        raise SmokeConfigurationError("malformed cordon record; recreate the entire disposable Kind bench")
    return recorded.split(",") if recorded else []


def _check_capture_marker(metadata: Mapping[str, object], expected: _PausedCaptureCleanup | None = None) -> None:
    entries = _cordon_entries(metadata)
    annotations = metadata.get("annotations", {})
    assert isinstance(annotations, dict)  # _cordon_entries validated the annotation map
    if expected is None:
        matches = CAPTURE_CLEANUP_ANNOTATION not in annotations
    else:
        matches = annotations.get(CAPTURE_CLEANUP_ANNOTATION) == expected.record and entries[:1] == [expected.token]
        entries = entries[1:]
    if not matches or any(":" in entry for entry in entries):
        raise SmokeConfigurationError(
            "pending or inconsistent paused capture cleanup; recreate the entire disposable Kind bench"
        )
    for node in entries:
        _kube_node_name(node)


def _kube_node_name(value: str) -> str:
    """Refuse anything that is not a DNS-1123 node name before it reaches kubectl."""

    if not value or not re.fullmatch(r"[a-z0-9]([-a-z0-9.]*[a-z0-9])?", value):
        raise ValueError(f"refusing kube node name {value!r}")
    return value


DEFAULT_ECW_CLIENT_ID = "space-smoke"
ECW_CLIENT_ID_ENV = "SPACE_SMOKE_CLIENT_ID"


class _UnsetClientId:
    pass


_UNSET_CLIENT_ID = _UnsetClientId()


def _default_ecw_client_id() -> str | None:
    raw = os.environ.get(ECW_CLIENT_ID_ENV)
    if raw is None:
        return DEFAULT_ECW_CLIENT_ID
    stripped = raw.strip()
    return stripped or None


@dataclass(frozen=True)
class EcwConfig:
    api_key: str
    domain: str = "local.e2b.test"
    api_url: str | None = None
    api_host: str | None = None
    data_plane_url: str | None = None
    data_plane_domain: str | None = None
    client_id: str | None = field(default_factory=_default_ecw_client_id)

    def _resolved_client_id(
        self, client_id: str | None | _UnsetClientId = _UNSET_CLIENT_ID
    ) -> str | None:
        raw = self.client_id if isinstance(client_id, _UnsetClientId) else client_id
        if raw is None:
            return None
        stripped = raw.strip()
        return stripped or None

    def sdk_options(
        self, *, client_id: str | None | _UnsetClientId = _UNSET_CLIENT_ID
    ) -> dict[str, Any]:
        options: dict[str, Any] = {
            "api_key": self.api_key,
            "domain": self.domain,
        }
        if self.api_url is not None:
            options["api_url"] = self.api_url.rstrip("/")
        headers: dict[str, str] = {}
        if self.api_host is not None:
            headers["Host"] = self.api_host
        resolved_client_id = self._resolved_client_id(client_id)
        if resolved_client_id is not None:
            headers["X-Client-ID"] = resolved_client_id
        if headers:
            options["headers"] = headers
        return options

    def api_endpoint(self, path: str) -> str:
        base_url = self.api_url or f"https://api.{self.domain}"
        return f"{base_url.rstrip('/')}/{path.lstrip('/')}"

    def api_headers(
        self, *, client_id: str | None | _UnsetClientId = _UNSET_CLIENT_ID
    ) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "space-smoke/0.1",
            "X-API-Key": self.api_key,
        }
        if self.api_host is not None:
            headers["Host"] = self.api_host
        resolved_client_id = self._resolved_client_id(client_id)
        if resolved_client_id is not None:
            headers["X-Client-ID"] = resolved_client_id
        return headers


class _SdkSandbox:
    # E2B selects processes from its running-only list.
    reports_exited_processes = False

    def __init__(self, sandbox: Any, config: EcwConfig) -> None:
        self._sandbox = sandbox
        self._config = config
        self.sandbox_id = str(sandbox.sandbox_id)
        self._files = _SdkFilesystem(self)
        self._compatibility = _SdkProtocolCompatibility(self)
        self._local_sdk: Any | None = None
        self._sdk_selector_headers: dict[str, str] = {}
        if config.data_plane_url is not None:
            headers = dict(sandbox.connection_config.sandbox_headers)
            normalized = {name.lower(): value for name, value in headers.items()}
            expected = {
                "e2b-sandbox-id": self.sandbox_id,
                "e2b-sandbox-port": "49983",
            }
            for name, value in expected.items():
                if normalized.get(name) != value:
                    raise RuntimeError(
                        f"E2B SDK sandbox headers omitted or changed {name}={value!r}"
                    )
            self._sdk_selector_headers = {
                name: value
                for name, value in headers.items()
                if name.lower() in expected
            }

    @property
    def files(self) -> _SdkFilesystem:
        return self._files

    @property
    def compatibility(self) -> _SdkProtocolCompatibility:
        return self._compatibility

    def run(
        self,
        command: str,
        *,
        timeout: int = 60,
        user: str | None = None,
        envs: Mapping[str, str] | None = None,
    ) -> EcwCommandResult:
        options: dict[str, object] = {"timeout": timeout}
        if user is not None:
            options["user"] = user
        if envs is not None:
            options["envs"] = dict(envs)
        return _sdk_command_result(
            lambda: self._data_plane_sdk().commands.run(command, **options)
        )

    def start_background(self, command: str, *, timeout: int = 60) -> EcwProcess:
        handle = self._data_plane_sdk().commands.run(
            command,
            background=True,
            timeout=timeout,
        )
        return _SdkProcess(handle)

    def list_processes(self) -> tuple[ProcessInfo, ...]:
        processes = self._data_plane_sdk().commands.list()
        return tuple(
            ProcessInfo(
                process_id=str(process.pid),
                pid=int(process.pid),
                command=(str(process.cmd), *(str(arg) for arg in process.args)),
            )
            for process in processes
        )

    def get_process(self, process_id: str) -> ProcessInfo | None:
        return next(
            (
                process
                for process in self.list_processes()
                if process.process_id == process_id
            ),
            None,
        )

    def signal_process(self, process_id: str, signal: int) -> bool:
        self._compatibility._compatibility_request(
            "/process.Process/SendSignal",
            method="POST",
            body=json.dumps(
                {"process": {"pid": int(process_id)}, "signal": signal},
                separators=(",", ":"),
            ).encode(),
            user=None,
            request_timeout=60,
        )
        return True

    def kill_process(self, process_id: str) -> bool:
        return bool(self._data_plane_sdk().commands.kill(int(process_id)))

    def connect_process(self, pid: int, *, timeout: int = 60) -> EcwProcess:
        try:
            handle = self._data_plane_sdk().commands.connect(pid, timeout=timeout)
        except Exception as error:  # noqa: BLE001 - normalize SDK exception types
            _raise_normalized_data_plane_error(error)
        return _SdkProcess(handle)

    def public_port(self, port: int) -> EcwPublicPort:
        """Resolve one sandbox port through the SDK's public host contract."""

        if not 1 <= port <= 65535:
            raise ValueError("sandbox port must be between 1 and 65535")
        headers: dict[str, str] = {}
        traffic_access_token = getattr(self._sandbox, "traffic_access_token", None)
        if traffic_access_token:
            headers["e2b-traffic-access-token"] = str(traffic_access_token)
        if self._config.data_plane_url is not None:
            # The SDK debug host is localhost:<guest-port>, but Kind exposes
            # every guest port through one local data-plane port-forward. Use
            # the same sandbox-subdomain host shape the deployed SDK returns.
            domain = self._config.data_plane_domain or self._config.domain
            host = f"{port}-{self.sandbox_id}.{domain}"
            headers.update(
                {
                    "Host": host,
                    "e2b-sandbox-id": self.sandbox_id,
                    "e2b-sandbox-port": str(port),
                }
            )
            base_url = self._config.data_plane_url.rstrip("/")
        else:
            host = str(self._sandbox.get_host(port))
            base_url = f"https://{host}"
        return EcwPublicPort(base_url=base_url, headers=headers)

    def kill(self) -> None:
        _kill_with_sdk(self._sandbox.kill)

    def race_connect(
        self, *, timeout: float, gate: Callable[[], None] | None = None
    ) -> RestoreCallerOutcome:
        # No body and no JSON content type: the handler takes an optional JSON
        # body (`Option<Json<..>>`) whose only field, `timeout`, would also
        # rewrite the auto-lifecycle policy. The hammer sent none; so do we.
        headers = {k: v for k, v in self._config.api_headers().items() if k != "Content-Type"}
        request = Request(
            self._config.api_endpoint(f"/sandboxes/{quote(self.sandbox_id, safe='')}/connect"),
            data=None,
            headers=headers,
            method="POST",
        )
        return _race_request(request, timeout=timeout, gate=gate)

    def fork_response(
        self, *, timeout: int, idempotency_key: str | None = None
    ) -> Mapping[str, Any]:
        # The server accepts exactly one child per request today.
        key = idempotency_key or f"space-smoke-fork-{secrets.token_hex(16)}"
        deadline = time.monotonic() + timeout + 60
        for attempt in range(3):
            try:
                results = _ecw_control_plane_json(
                    self._config,
                    "POST",
                    f"/sandboxes/{quote(self.sandbox_id, safe='')}/fork",
                    body={"count": 1, "timeout": timeout},
                    idempotency_key=key,
                    expected_status=201,
                    timeout=max(0.001, deadline - time.monotonic()),
                )
                break
            except EcwControlPlaneHttpError as error:
                # Admission contention asks the caller to retry this key.
                # A stuck admission must still fail within a bounded budget.
                if error.status != 503 or attempt == 2 or time.monotonic() + 1 >= deadline:
                    raise
                time.sleep(1)
        if not isinstance(results, list) or len(results) != 1:
            raise RuntimeError(f"fork returned an unexpected body: {results!r}")
        (result,) = results
        if not isinstance(result, dict) or "error" in result or "sandboxID" not in result:
            raise RuntimeError(f"fork result is not a child sandbox: {result!r}")
        return {**result, "sandboxID": _ecw_sandbox_id(str(result["sandboxID"]))}

    def delete_forked(self, child_id: str) -> None:
        # Same lifecycle classification as `_kill_with_sdk`, so the fixture's
        # cleanup retry policy applies to fork children exactly as it does to
        # the run-scoped sandbox: 404 is already-gone, 409 is busy, the
        # transient statuses and transport failures are retryable, anything
        # else is a real failure.
        try:
            _ecw_control_plane_json(
                self._config,
                "DELETE",
                f"/sandboxes/{quote(_ecw_sandbox_id(child_id), safe='')}",
                body=None,
                idempotency_key=None,
                expected_status=None,
                timeout=60,
            )
        except EcwControlPlaneHttpError as error:
            if error.status == 404:
                return
            if error.status == 409:
                raise EcwSandboxBusy(str(error)) from error
            if error.status in _ECW_TRANSIENT_STATUSES:
                raise EcwSandboxDeleteRetryable(str(error)) from error
            raise
        except EcwControlPlaneTransportError as error:
            raise EcwSandboxDeleteRetryable(str(error)) from error

    def get_info(self) -> EcwSandboxInfo:
        return _sdk_sandbox_info(self._sandbox.get_info())

    def try_get_info(self) -> EcwSandboxInfo | None:
        e2b = importlib.import_module("e2b")
        try:
            return self.get_info()
        except e2b.SandboxNotFoundException:
            return None

    def set_timeout(self, timeout: int) -> None:
        # The pinned SDK drops request_timeout on this route. Use a fresh
        # connection with a socket timeout; never replay an ambiguous reset,
        # which could restart the idle clock after the first request applied.
        _ecw_control_plane_json(
            self._config,
            "POST",
            f"/sandboxes/{quote(self.sandbox_id, safe='')}/timeout",
            body={"timeout": timeout},
            idempotency_key=None,
            expected_status=None,
            timeout=_ECW_SET_TIMEOUT_REQUEST_SECONDS,
        )

    def refresh(self) -> None:
        _ecw_control_plane_json(
            self._config,
            "POST",
            f"/sandboxes/{quote(self.sandbox_id, safe='')}/refreshes",
            body={},
            idempotency_key=None,
            expected_status=None,
            timeout=30,
        )

    def pause(self) -> None:
        self._sandbox.pause()

    def connect(self, *, timeout: int = 300) -> EcwSandbox:
        sandbox_type = importlib.import_module("e2b").Sandbox
        self._sandbox = sandbox_type.connect(
            self.sandbox_id,
            timeout=timeout,
            **self._config.sdk_options(),
        )
        self._local_sdk = None
        return self

    def _data_plane_sdk(self) -> Any:
        """Return the real SDK sandbox client routed through Kind's local URL."""

        if self._config.data_plane_url is None:
            return self._sandbox
        if self._local_sdk is not None:
            return self._local_sdk

        sandbox_type = importlib.import_module("e2b").Sandbox
        selector_headers = dict(self._sdk_selector_headers)
        selector_headers.update(
            {
                name: value
                for name, value in self._sandbox.connection_config.sandbox_headers.items()
                if name.lower() != "host"
            }
        )
        domain = self._config.data_plane_domain or self._config.domain
        connection_config_type = importlib.import_module(
            "e2b.connection_config"
        ).ConnectionConfig
        connection_config = connection_config_type(
            api_key=self._config.api_key,
            api_url=self._config.api_url,
            domain=self._config.domain,
            sandbox_url=self._config.data_plane_url,
            headers={"Host": f"49983-{self.sandbox_id}.{domain}"},
            extra_sandbox_headers=selector_headers,
        )
        self._local_sdk = sandbox_type(
            sandbox_id=self.sandbox_id,
            sandbox_domain=self._sandbox.sandbox_domain,
            envd_version=self._sandbox._envd_version,
            envd_access_token=self._sandbox._envd_access_token,
            traffic_access_token=self._sandbox.traffic_access_token,
            connection_config=connection_config,
        )
        return self._local_sdk


class _SdkFilesystem:
    """SDK-shaped filesystem calls for Kind's split local data-plane URL."""

    def __init__(self, sandbox: _SdkSandbox) -> None:
        self._sandbox = sandbox

    def write(
        self,
        path: str,
        data: str | bytes | BinaryIO,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> None:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.write(
                path,
                data,
                **options,
            )
        )

    def write_files(
        self,
        files: Sequence[tuple[str, bytes]],
        *,
        request_timeout: float = 60,
    ) -> None:
        # Without octet-stream uploads, the SDK sends more than one entry as
        # one multipart request, each entry a `file` part named by its path.
        entries = [{"path": path, "data": data} for path, data in files]
        _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.write_files(
                entries,
                use_octet_stream=False,
                request_timeout=request_timeout,
            )
        )

    def read(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> str:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        result = _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.read(
                path,
                **options,
            )
        )
        return str(result)

    def read_bytes(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> bytes:
        options: dict[str, object] = {
            "format": "bytes",
            "request_timeout": request_timeout,
        }
        if user is not None:
            options["user"] = user
        result = _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.read(
                path,
                **options,
            )
        )
        return bytes(result)

    def make_dir(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> None:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.make_dir(
                path,
                **options,
            )
        )

    def exists(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> bool:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        return bool(
            _sdk_data_plane_call(
                lambda: self._sandbox._data_plane_sdk().files.exists(
                    path,
                    **options,
                )
            )
        )

    def list(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> tuple[EcwFileEntry, ...]:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        entries = _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.list(
                path,
                **options,
            )
        )
        return tuple(EcwFileEntry(str(entry.name)) for entry in entries)

    def rename(
        self,
        old_path: str,
        new_path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> None:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.rename(
                old_path,
                new_path,
                **options,
            )
        )

    def remove(
        self,
        path: str,
        *,
        user: str | None = None,
        request_timeout: float = 60,
    ) -> None:
        options: dict[str, object] = {"request_timeout": request_timeout}
        if user is not None:
            options["user"] = user
        _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.remove(
                path,
                **options,
            )
        )

    def watch_dir(
        self,
        path: str,
        *,
        user: str | None = None,
        recursive: bool = False,
        request_timeout: float = 60,
    ) -> EcwWatchHandle:
        options: dict[str, object] = {
            "recursive": recursive,
            "request_timeout": request_timeout,
        }
        if user is not None:
            options["user"] = user
        handle = _sdk_data_plane_call(
            lambda: self._sandbox._data_plane_sdk().files.watch_dir(
                path,
                **options,
            )
        )
        return _SdkWatchHandle(handle)


class _SdkProtocolCompatibility:
    """Public protocol probes unavailable through the pinned SDK surface."""

    def __init__(self, sandbox: _SdkSandbox) -> None:
        self._sandbox = sandbox

    def read_with_basic_auth(
        self,
        path: str,
        *,
        user: str,
        request_timeout: float = 10,
    ) -> str:
        body = self._compatibility_request(
            f"/files?{urlencode({'path': path})}",
            user=user,
            request_timeout=request_timeout,
        )
        return body.decode(errors="replace")

    def probe_watch_stream(
        self,
        path: str,
        *,
        user: str | None = None,
        recursive: bool = True,
        request_timeout: float = 10,
    ) -> None:
        encoded_path = path.encode()
        if len(encoded_path) >= 128:
            raise ValueError("watch path must fit in one protobuf length byte")
        body = b"\x0a" + bytes([len(encoded_path)]) + encoded_path
        if recursive:
            body += b"\x10\x01"
        self._compatibility_request(
            "/filesystem.Filesystem/WatchDir",
            method="POST",
            body=body,
            user=user,
            content_type="application/connect+proto",
            read_limit=5,
            request_timeout=request_timeout,
        )

    def _compatibility_request(
        self,
        path: str,
        *,
        method: str = "GET",
        body: bytes | None = None,
        user: str | None,
        content_type: str = "application/json",
        read_limit: int | None = None,
        request_timeout: float,
    ) -> bytes:
        sdk = self._sandbox._data_plane_sdk()
        headers = dict(sdk.connection_config.sandbox_headers)
        headers["Content-Type"] = content_type
        if user is not None:
            selector = base64.b64encode(f"{user}:".encode()).decode()
            headers["Authorization"] = f"Basic {selector}"
        request = Request(
            f"{sdk.envd_api_url.rstrip('/')}{path}",
            data=body,
            headers=headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=request_timeout) as response:
                return (
                    response.read() if read_limit is None else response.read(read_limit)
                )
        except HTTPError as error:
            detail = error.read(4_000).decode(errors="replace")
            if error.code in {403, 502} and "permission" in detail.casefold():
                raise EcwPermissionDenied(detail or f"HTTP {error.code}") from error
            raise RuntimeError(
                f"ECW {method} {path} returned HTTP {error.code}: {detail}"
            ) from error
        except URLError as error:
            raise RuntimeError(f"ECW {method} {path} failed: {error.reason}") from error


class _SdkWatchHandle:
    def __init__(self, handle: Any) -> None:
        self._handle = handle

    def get_new_events(self) -> tuple[EcwFilesystemEvent, ...]:
        events = _sdk_data_plane_call(self._handle.get_new_events)
        return tuple(
            EcwFilesystemEvent(
                name=str(event.name),
                type=EcwFilesystemEventType(str(event.type.value)),
            )
            for event in events
        )

    def stop(self) -> None:
        _sdk_data_plane_call(self._handle.stop)


class _SdkProcess:
    def __init__(self, handle: Any) -> None:
        self._handle = handle

    @property
    def pid(self) -> int:
        return int(self._handle.pid)

    @property
    def process_id(self) -> str:
        return str(self.pid)

    def disconnect(self) -> None:
        self._handle.disconnect()

    def wait(self) -> EcwCommandResult:
        return _sdk_command_result(self._handle.wait)

    def kill(self) -> bool:
        return bool(self._handle.kill())


def _is_temporary_dns_connect_error(error: BaseException) -> bool:
    cause: BaseException | None = error
    while cause is not None:
        if isinstance(cause, socket.gaierror):
            return cause.errno == socket.EAI_AGAIN
        cause = cause.__cause__ or cause.__context__
    return False


class EcwSdk:
    def __init__(self, config: EcwConfig) -> None:
        self.config = config

    def attach_fork(self, response: Mapping[str, Any]) -> EcwSandbox:
        # SDK connect can wake a stopped child and mask a broken fork startup.
        # Use only the identity and credentials the fork itself returned.
        sandbox_type = importlib.import_module("e2b").Sandbox
        connection_config_type = importlib.import_module("e2b.connection_config").ConnectionConfig
        version_type = importlib.import_module("packaging.version").Version
        sandbox_headers = {
            "E2b-Sandbox-Id": response["sandboxID"],
            "E2b-Sandbox-Port": str(connection_config_type.envd_port),
        }
        if response.get("envdAccessToken") is not None:
            sandbox_headers["X-Access-Token"] = response["envdAccessToken"]
        sandbox = sandbox_type(
            sandbox_id=response["sandboxID"],
            sandbox_domain=response.get("domain"),
            envd_version=version_type(response["envdVersion"]),
            envd_access_token=response.get("envdAccessToken"),
            traffic_access_token=response.get("trafficAccessToken"),
            connection_config=connection_config_type(
                extra_sandbox_headers=sandbox_headers, **self.config.sdk_options()
            ),
        )
        return _SdkSandbox(sandbox, self.config)

    def create(
        self,
        *,
        template: str,
        timeout: int,
        metadata: Mapping[str, str],
        envs: Mapping[str, str] | None = None,
        lifecycle: EcwLifecycle | None = None,
        allow_internet_access: bool | None = None,
        network: NetworkConfig | None = None,
    ) -> EcwSandbox:
        sandbox_type = importlib.import_module("e2b").Sandbox
        create_options: dict[str, Any] = {
            "template": template,
            "timeout": timeout,
            "metadata": dict(metadata),
            **self.config.sdk_options(),
        }
        if envs is not None:
            create_options["envs"] = dict(envs)
        if lifecycle is not None:
            create_options["lifecycle"] = {
                "on_timeout": lifecycle.on_timeout.value,
                "auto_resume": lifecycle.auto_resume,
            }
        if allow_internet_access is not None:
            create_options["allow_internet_access"] = allow_internet_access
        if network is not None:
            create_options["network"] = _serialize_network_config(network)
        try:
            sandbox = sandbox_type.create(
                **create_options,
            )
        except Exception as error:
            httpx = importlib.import_module("httpx")
            # EAI_AGAIN is raised while resolving the API host, before httpx can
            # deliver the POST. Other connect failures retain ambiguous outcome
            # handling because a second create could duplicate a committed request.
            if isinstance(
                error, httpx.ConnectError
            ) and _is_temporary_dns_connect_error(error):
                raise EcwCreateNotDelivered(str(error.__cause__)) from error
            raise
        return _SdkSandbox(sandbox, self.config)

    def build_template(
        self,
        recipe: TemplateRecipe,
        *,
        alias: str,
        cpu_count: int,
        memory_mb: int,
        tags: Sequence[str],
        log_tail: int = 40,
    ) -> TemplateBuildResult:
        """`Template.build` through the SDK, blocking until the build is ready or failed."""

        e2b = importlib.import_module("e2b")
        tail: deque[str] = deque(maxlen=log_tail)

        def on_log(entry: Any) -> None:
            tail.append(
                f"{getattr(entry, 'timestamp', '')} {getattr(entry, 'level', '')} "
                f"{getattr(entry, 'message', entry)}".strip()
            )

        with tempfile.TemporaryDirectory(prefix="space-smoke-template-") as tmp:
            root = Path(tmp)
            for name, text in recipe.files.items():
                if "/" in name or name.startswith("."):
                    raise ValueError(f"refusing context file name {name!r}")
                (root / name).write_text(text)
            dockerfile = root / "Dockerfile"
            dockerfile.write_text(recipe.dockerfile)
            template = e2b.Template(file_context_path=root).from_dockerfile(str(dockerfile))
            if recipe.envs:
                template = template.set_envs(dict(recipe.envs))
            for command, user in recipe.run_cmds:
                template = template.run_cmd(command, user=user)
            final = (
                template
                if recipe.start_cmd is None
                else template.set_start_cmd(
                    recipe.start_cmd, e2b.wait_for_timeout(recipe.ready_timeout_seconds)
                )
            )
            started = time.monotonic()
            info = e2b.Template.build(
                final,
                alias=alias,
                tags=list(tags),
                cpu_count=cpu_count,
                memory_mb=memory_mb,
                on_build_logs=on_log,
                **self._build_sdk_options(),
            )
        return TemplateBuildResult(
            template_id=str(getattr(info, "template_id", "") or ""),
            build_id=str(getattr(info, "build_id", "") or ""),
            alias=alias,
            elapsed_seconds=round(time.monotonic() - started, 1),
            log_tail=tuple(tail),
        )

    def build_status(self, template_id: str, build_id: str) -> str:
        info = _ecw_control_plane_json(
            self.config,
            "GET",
            f"/templates/{quote(template_id, safe='')}/builds/{quote(build_id, safe='')}/status",
            body=None,
            idempotency_key=None,
            expected_status=200,
            timeout=30,
        )
        status = info.get("status") if isinstance(info, dict) else None
        if not isinstance(status, str):
            raise RuntimeError(f"the build status response carried no status: {info!r}")
        return status

    def _build_sdk_options(self) -> dict[str, Any]:
        """SDK options for `Template.build`: the Host header is the API URL's own authority.

        The API derives the file-upload URL it hands back from the request's
        Host header (`request_origin` in the e2b template-build handlers), and
        the SDK uploads to that absolute URL with a fresh client that has to
        resolve the name. A Host with no DNS record — `api.local.e2b.test`, the
        kind default for every other ECW call — fails the upload with `Name or
        service not known` (bench 2026-09-23). The loopback authority is
        allowlisted by the kind chart for exactly this, and is what the shell
        suite derived. Off kind, the authority equals the configured host.
        """

        options = self.config.sdk_options()
        if self.config.api_url is not None:
            authority = urlsplit(self.config.api_url).netloc
            if authority:
                options["headers"] = {**options.get("headers", {}), "Host": authority}
        return options

    def attempt_create(
        self,
        *,
        template: str,
        timeout: int,
        metadata: Mapping[str, str],
        allow_internet_access: bool | None = None,
        network: NetworkConfig | None = None,
    ) -> EcwCreateAttempt:
        """Observe the raw create status when that status is the invariant."""

        body: dict[str, object] = {
            "templateID": template,
            "timeout": timeout,
            "metadata": dict(metadata),
        }
        if allow_internet_access is not None:
            body["allowInternetAccess"] = allow_internet_access
        headers = self.config.api_headers()
        if network is not None:
            body["network"] = _serialize_network_config(network)

        request = Request(
            self.config.api_endpoint("/sandboxes"),
            data=json.dumps(body).encode(),
            headers=headers,
            method="POST",
        )
        try:
            with urlopen(request, timeout=90) as response:
                status = response.status
                response_body = response.read().decode(errors="replace")
        except HTTPError as error:
            status = error.code
            response_body = error.read(4_000).decode(errors="replace")
        except URLError as error:
            raise RuntimeError(f"ECW sandbox create failed: {error.reason}") from error

        sandbox_id: str | None = None
        if 200 <= status < 300:
            try:
                payload = json.loads(response_body)
            except json.JSONDecodeError as error:
                raise RuntimeError(
                    "ECW sandbox create returned a non-JSON success body"
                ) from error
            raw_id = payload.get("sandboxID")
            if not isinstance(raw_id, str) or not raw_id:
                raise RuntimeError("ECW sandbox create success omitted sandboxID")
            sandbox_id = raw_id
        return EcwCreateAttempt(status, response_body, sandbox_id)

    def race_ecw_request(
        self,
        method: str,
        path: str,
        body: Mapping[str, object] | None,
        *,
        client_id: str | None,
        timeout: float,
        gate: Callable[[], None] | None = None,
        api_url: str | None = None,
    ) -> LimiterProbeOutcome:
        """One raw request for `client_id`, classified with its Retry-After and body."""

        headers = self.config.api_headers(client_id=client_id)
        data = None
        if body is None:
            headers.pop("Content-Type", None)
        else:
            data = json.dumps(dict(body)).encode()
        endpoint = (
            f"{api_url.rstrip('/')}/{path.lstrip('/')}"
            if api_url is not None
            else self.config.api_endpoint(path)
        )
        request = Request(endpoint, data=data, headers=headers, method=method)
        if gate is not None:
            gate()
        try:
            with urlopen(request, timeout=timeout) as response:
                status = int(response.status)
                retry_after = response.headers.get("Retry-After")
                text = response.read().decode(errors="replace")
        except HTTPError as error:
            status = error.code
            retry_after = error.headers.get("Retry-After") if error.headers else None
            text = error.read(4_000).decode(errors="replace")
        except (URLError, OSError) as error:
            reason = getattr(error, "reason", error)
            return LimiterProbeOutcome(0, None, str(reason)[:300], None, time.monotonic())
        # Only a parsed string `message` field is kept. A successful create body
        # carries `envdAccessToken`, so raw text must never reach the evidence;
        # an error body that is not JSON (a proxy page, a bare string) is kept
        # as text only when the status says it is an error.
        message = ""
        sandbox_id: str | None = None
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            payload = None
        if not isinstance(payload, dict) and status >= 400:
            message = text.strip()
        if isinstance(payload, dict):
            if isinstance(payload.get("message"), str):
                message = payload["message"]
            raw_id = payload.get("sandboxID")
            if 200 <= status < 300 and isinstance(raw_id, str) and raw_id:
                sandbox_id = raw_id
        return LimiterProbeOutcome(status, retry_after, message[:300], sandbox_id, time.monotonic())

    def kill_sandbox(self, sandbox_id: str) -> None:
        e2b = importlib.import_module("e2b")
        _kill_with_sdk(e2b.Sandbox.kill, _sql_uuid(sandbox_id), **self.config.sdk_options())

    def kill_matching(
        self,
        metadata: Mapping[str, str],
        *,
        attempts: int = 10,
        interval_seconds: float = 1.0,
        scan_whole_window: bool = False,
        deadline: float | None = None,
    ) -> None:
        """Kill what matches `metadata`, polling until something does.

        By default the first scan that matches ends it. `scan_whole_window`
        keeps scanning for every attempt instead, for a caller with several
        creates of unknown outcome under the same metadata: one becoming
        visible says nothing about the others, which may commit later. In
        that mode a failed DELETE doesn't stop the others: the sandbox stays
        eligible for the next scan, and a failure no later DELETE cleared is
        raised once the window ends.

        `deadline` (a `time.monotonic()` value) bounds every list and DELETE
        call by the time left. It stops at the first match, so it can't be
        combined with `scan_whole_window`.
        """

        if attempts <= 0:
            raise ValueError("reconciliation attempts must be positive")
        if deadline is not None:
            if scan_whole_window:
                raise ValueError("deadline-bounded reconciliation stops at the first match")
            self._kill_matching_before_deadline(
                metadata,
                attempts=attempts,
                interval_seconds=interval_seconds,
                deadline=deadline,
            )
            return
        e2b = importlib.import_module("e2b")
        matched_any = False
        unresolved: dict[str, Exception] = {}
        def kill(sandbox_id: str) -> None:
            try:
                _kill_with_sdk(e2b.Sandbox.kill, sandbox_id, **self.config.sdk_options())
            except ScenarioTimedOut:
                raise
            except Exception as error:
                if not scan_whole_window:
                    raise
                unresolved[sandbox_id] = error
            else:
                unresolved.pop(sandbox_id, None)

        incomplete: EcwSandboxDeleteRetryable | None = None
        for attempt in range(attempts):
            matched = False
            seen: set[str] = set()
            incomplete = None
            paginator = None
            try:
                paginator = _sdk_reconcile_call(
                    e2b,
                    lambda: e2b.Sandbox.list(
                        query=e2b.SandboxQuery(metadata=dict(metadata)),
                        limit=100,
                        **self.config.sdk_options(),
                    ),
                )
            except EcwSandboxDeleteRetryable as error:
                incomplete = error
            while paginator is not None and incomplete is None and paginator.has_next:
                try:
                    items = _sdk_reconcile_call(e2b, paginator.next_items)
                except EcwSandboxDeleteRetryable as error:
                    # The pages after this one are unchecked, so this scan
                    # can't end the call; the next attempt lists from the start.
                    incomplete = error
                    break
                for sandbox in items:
                    matched = True
                    seen.add(sandbox.sandbox_id)
                    kill(sandbox.sandbox_id)
            # A DELETE whose reply was lost may have committed, so its sandbox
            # can drop out of the list: retry it by id, which counts a gone
            # sandbox as done, rather than report it as a failure.
            for sandbox_id in [sid for sid in unresolved if sid not in seen]:
                kill(sandbox_id)
            matched_any = matched_any or matched
            if matched and not scan_whole_window and incomplete is None:
                return
            if attempt + 1 < attempts:
                time.sleep(interval_seconds)
        if unresolved:
            raise next(iter(unresolved.values()))
        if incomplete is not None:
            raise incomplete
        if matched_any:
            return
        raise EcwSandboxReconcileUnmatched(
            "sandbox create may have committed, but no sandbox became visible "
            "during run-metadata reconciliation"
        )

    def _kill_matching_before_deadline(
        self,
        metadata: Mapping[str, str],
        *,
        attempts: int,
        interval_seconds: float,
        deadline: float,
    ) -> None:
        # The pinned E2B SDK ignores `request_timeout` on `Sandbox.list` and
        # `Sandbox.kill`, so deadline-bounded reaping drives `/v2/sandboxes` and
        # `DELETE /sandboxes/{id}` over `urlopen(..., timeout=remaining)`.
        encoded_metadata = urlencode({quote(k): quote(v) for k, v in metadata.items()})
        headers = dict(self.config.api_headers())
        headers.pop("Content-Type", None)
        for attempt in range(attempts):
            matched = False
            next_token: str | None = None
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise EcwSandboxDeleteRetryable(
                        "reconciliation deadline expired before listing matching sandboxes"
                    )
                params: dict[str, object] = {"limit": 100}
                if encoded_metadata:
                    params["metadata"] = encoded_metadata
                if next_token:
                    params["nextToken"] = next_token
                list_url = f"{self.config.api_endpoint('/v2/sandboxes')}?{urlencode(params)}"
                payload, next_token = self._reconcile_http_list(
                    Request(list_url, headers=headers, method="GET"),
                    timeout=remaining,
                )
                for item in payload:
                    raw_id = item.get("sandboxID") if isinstance(item, dict) else None
                    if not isinstance(raw_id, str) or not raw_id:
                        raise RuntimeError(f"ECW listed sandbox omitted sandboxID: {item!r}")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise EcwSandboxDeleteRetryable(
                            "reconciliation deadline expired before deleting every matching sandbox"
                        )
                    matched = True
                    delete_url = self.config.api_endpoint(f"/sandboxes/{quote(raw_id, safe='')}")
                    # A 202 is a durable delete still running, which can yet
                    # fail. A repeat DELETE joins it (or starts a new one after
                    # a failure), so repeat until 204 or 404, or the deadline
                    # leaves this probe pending for the next sweep.
                    while not self._reconcile_http_delete(
                        Request(delete_url, headers=headers, method="DELETE"),
                        timeout=remaining,
                    ):
                        time.sleep(min(interval_seconds, max(0.0, deadline - time.monotonic())))
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise EcwSandboxDeleteRetryable(
                                f"reconciliation deadline expired while the delete of {raw_id} was still in progress"
                            )
                if not next_token:
                    break
            if matched:
                return
            if attempt + 1 < attempts:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise EcwSandboxDeleteRetryable(
                        "reconciliation deadline expired before completing run-metadata reconciliation"
                    )
                time.sleep(min(interval_seconds, remaining))
        raise EcwSandboxReconcileUnmatched(
            "sandbox create may have committed, but no sandbox became visible "
            "during run-metadata reconciliation"
        )

    @staticmethod
    def _reconcile_http_list(request: Request, *, timeout: float) -> tuple[list[Any], str | None]:
        # `_URL_OPEN` refuses redirects, so `X-API-Key` never follows one off the Kind API.
        try:
            with _URL_OPEN(request, timeout=timeout) as response:
                next_token = response.headers.get("x-next-token") or None
                body = response.read().decode(errors="replace")
        except HTTPError as error:
            detail = error.read(4_000).decode(errors="replace")
            if error.code in _ECW_TRANSIENT_STATUSES:
                raise EcwSandboxDeleteRetryable(f"HTTP {error.code}: {detail[:300]}") from error
            raise RuntimeError(f"ECW sandbox list failed with HTTP {error.code}: {detail[:300]}") from error
        except (URLError, TimeoutError, HTTPException, OSError) as error:
            raise EcwSandboxDeleteRetryable(str(error)) from error
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as error:
            raise RuntimeError("ECW sandbox list returned a non-JSON response") from error
        if not isinstance(payload, list):
            raise RuntimeError(f"ECW sandbox list returned a non-list JSON body: {payload!r}")
        return payload, next_token

    @staticmethod
    def _reconcile_http_delete(request: Request, *, timeout: float) -> bool:
        """True once the sandbox is gone (204 or 404); False for a 202, a delete still running."""

        try:
            with _URL_OPEN(request, timeout=timeout) as response:
                response.read()
                return int(response.status) != 202
        except HTTPError as error:
            detail = error.read(4_000).decode(errors="replace")
            if error.code == 404:
                return True
            if error.code == 409:
                raise EcwSandboxBusy(f"HTTP 409: {detail[:300]}") from error
            if error.code in _ECW_TRANSIENT_STATUSES:
                raise EcwSandboxDeleteRetryable(f"HTTP {error.code}: {detail[:300]}") from error
            raise RuntimeError(f"ECW sandbox delete failed with HTTP {error.code}: {detail[:300]}") from error
        except (URLError, TimeoutError, HTTPException, OSError) as error:
            raise EcwSandboxDeleteRetryable(str(error)) from error

    def list_pages(
        self,
        metadata: Mapping[str, str],
        *,
        limit: int,
        max_pages: int,
    ) -> EcwSandboxPages:
        if limit <= 0:
            raise ValueError("sandbox page size must be positive")
        if max_pages <= 0:
            raise ValueError("sandbox page cap must be positive")
        e2b = importlib.import_module("e2b")
        paginator = e2b.Sandbox.list(
            query=e2b.SandboxQuery(metadata=dict(metadata)),
            limit=limit,
            **self.config.sdk_options(),
        )
        pages: list[tuple[EcwSandboxInfo, ...]] = []
        while paginator.has_next and len(pages) < max_pages:
            pages.append(
                tuple(_sdk_sandbox_info(item) for item in paginator.next_items())
            )
        return EcwSandboxPages(tuple(pages), bool(paginator.has_next))


def _is_retryable_sdk_reconcile_error(error: Exception, e2b: Any) -> bool:
    sandbox_exc = getattr(e2b, "SandboxException", ())
    timeout_exc = getattr(e2b, "TimeoutException", ())
    rate_limit_exc = getattr(e2b, "RateLimitException", ())
    # The pinned SDK lets an HTTPX transport timeout (`httpx.ReadTimeout` on a
    # page read) escape unwrapped, and it is neither `TimeoutError` nor `OSError`.
    httpx = sys.modules.get("httpx")
    httpx_timeout_exc = getattr(httpx, "TimeoutException", ()) if httpx is not None else ()
    if isinstance(error, (timeout_exc, rate_limit_exc, httpx_timeout_exc, TimeoutError, OSError)):
        return True
    return isinstance(error, sandbox_exc) and _sdk_http_status(error) in _ECW_TRANSIENT_STATUSES


def _sdk_reconcile_call(e2b: Any, operation: Callable[[], Any]) -> Any:
    try:
        return operation()
    except Exception as error:
        if _is_retryable_sdk_reconcile_error(error, e2b):
            raise EcwSandboxDeleteRetryable(str(error)) from error
        raise


def _kill_with_sdk(
    kill: Callable[..., object],
    *args: object,
    **kwargs: Any,
) -> None:
    """Treat SDK not-found as success and normalize transient delete failures."""

    e2b = importlib.import_module("e2b")
    try:
        deleted = kill(*args, **kwargs)
        # The pinned SDK maps an ECW DELETE 404 to False.
        if deleted is False:
            return
    except Exception as error:
        sandbox_exc = getattr(e2b, "SandboxException", ())
        if isinstance(error, sandbox_exc) and _sdk_http_status(error) == 409:
            raise EcwSandboxBusy(str(error)) from error
        if _is_retryable_sdk_reconcile_error(error, e2b):
            raise EcwSandboxDeleteRetryable(str(error)) from error
        raise


class EcwControlPlaneHttpError(RuntimeError):
    """A public ECW route answered with a status the caller did not expect."""

    def __init__(
        self,
        method: str,
        path: str,
        status: int,
        detail: str = "",
        *,
        retry_after: str | None = None,
    ) -> None:
        suffix = f": {detail}" if detail else ""
        super().__init__(f"ECW {method} {path} returned HTTP {status}{suffix}")
        self.status = status
        self.retry_after = retry_after


class EcwControlPlaneTransportError(RuntimeError):
    """A public ECW route could not be reached at all."""


# Statuses the SDK delete path already treats as "try again", mirrored here so
# routes the pinned SDK does not expose classify identically.
_ECW_TRANSIENT_STATUSES = frozenset({408, 429, 502, 503, 504})

_ECW_SET_TIMEOUT_REQUEST_SECONDS = 4.0


def _ecw_control_plane_json(
    config: EcwConfig,
    method: str,
    path: str,
    *,
    body: Mapping[str, object] | None,
    idempotency_key: str | None,
    expected_status: int | None,
    timeout: float,
) -> Any:
    """Call a public ECW route the pinned SDK does not expose; return its JSON.

    Non-2xx (or not `expected_status`) raises `EcwControlPlaneHttpError` with
    the status attached; a failure to reach the server at all raises
    `EcwControlPlaneTransportError`. Callers that need lifecycle semantics
    (retryable, busy, already-gone) classify from those.
    """

    headers = config.api_headers()
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    data = json.dumps(dict(body)).encode() if body is not None else None
    request = Request(config.api_endpoint(path), data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            status = response.status
            # 204 (refresh, delete) carries no body; don't read or parse one.
            raw = response.read() if status != 204 else b""
    except HTTPError as error:
        detail = error.read(4_000).decode(errors="replace").strip()
        retry_after = error.headers.get("Retry-After") if error.headers else None
        raise EcwControlPlaneHttpError(
            method,
            path,
            error.code,
            detail,
            retry_after=retry_after,
        ) from error
    except (URLError, OSError) as error:
        reason = getattr(error, "reason", error)
        raise EcwControlPlaneTransportError(f"ECW {method} {path} failed: {reason}") from error
    if expected_status is not None and status != expected_status:
        raise EcwControlPlaneHttpError(method, path, status, f"expected {expected_status}")
    if expected_status is None and not 200 <= status < 300:
        raise EcwControlPlaneHttpError(method, path, status)
    return json.loads(raw) if raw else None


def _sdk_sandbox_info(info: Any) -> EcwSandboxInfo:
    raw_state = getattr(info, "state", None)
    state = EcwSandboxState(str(raw_state)) if raw_state is not None else None
    template_id = getattr(info, "template_id", None)
    end_at = getattr(info, "end_at", None)
    return EcwSandboxInfo(
        sandbox_id=str(info.sandbox_id),
        template_id=str(template_id) if template_id is not None else None,
        state=state,
        end_at=end_at if isinstance(end_at, datetime) else None,
    )


def _sdk_http_status(error: Exception) -> int | None:
    prefix, separator, _detail = str(error).partition(":")
    if not separator:
        return None
    try:
        return int(prefix)
    except ValueError:
        return None


def ecw_error_http_status(error: Exception) -> int | None:
    """Return the HTTP status carried by an ECW SDK or control-plane error, if any."""

    if isinstance(error, EcwControlPlaneHttpError):
        return error.status
    if isinstance(error, HTTPError):
        return error.code
    for attr in ("status", "status_code"):
        value = getattr(error, attr, None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    response = getattr(error, "response", None)
    response_status = getattr(response, "status_code", None)
    if isinstance(response_status, int) and not isinstance(response_status, bool):
        return response_status
    e2b = sys.modules.get("e2b")
    if e2b is not None:
        if isinstance(error, getattr(e2b, "RateLimitException", ())):
            return 429
        if isinstance(error, getattr(e2b, "AuthenticationException", ())):
            return 401
        if isinstance(error, getattr(e2b, "NotFoundException", ())):
            return 404
        if isinstance(error, getattr(e2b, "InvalidArgumentException", ())):
            return 400
        if isinstance(error, getattr(e2b, "TimeoutException", ())):
            return None
        if isinstance(error, getattr(e2b, "SandboxException", ())):
            return _sdk_http_status(error)
    return None


def parse_retry_after_seconds(value: object) -> float | None:
    """Parse an HTTP Retry-After value (delta-seconds or HTTP-date) into non-negative seconds."""

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value)
        return max(0.0, seconds) if math.isfinite(seconds) else None
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        return max(0.0, (retry_at - datetime.now(UTC)).total_seconds())
    return max(0.0, seconds) if math.isfinite(seconds) else None


def ecw_error_retry_after(error: Exception) -> float | None:
    """Return Retry-After delay in seconds from an ECW error, if present and valid."""

    raw: object = getattr(error, "retry_after", None)
    if raw is None:
        headers = getattr(error, "headers", None)
        if headers is None:
            response = getattr(error, "response", None)
            headers = getattr(response, "headers", None)
        if headers is not None and hasattr(headers, "get"):
            raw = headers.get("Retry-After")
            if raw is None:
                raw = headers.get("retry-after")
    return parse_retry_after_seconds(raw)


def _sdk_data_plane_call(operation: Callable[[], Any]) -> Any:
    try:
        return operation()
    except Exception as error:  # noqa: BLE001 - normalize SDK exception types
        _raise_normalized_data_plane_error(error)


def _sdk_command_result(operation: Callable[[], Any]) -> EcwCommandResult:
    e2b = importlib.import_module("e2b")
    try:
        result = operation()
    except Exception as error:  # noqa: BLE001 - normalize SDK exception types
        if isinstance(error, e2b.CommandExitException):
            command_error: Any = error
            return EcwCommandResult(
                int(command_error.exit_code),
                str(command_error.stdout),
                str(command_error.stderr),
            )
        _raise_normalized_data_plane_error(error)
    return EcwCommandResult(
        int(result.exit_code),
        str(result.stdout),
        str(result.stderr),
    )


def _raise_normalized_data_plane_error(error: Exception) -> NoReturn:
    e2b = importlib.import_module("e2b")
    status = _sdk_http_status(error)
    detail = str(error).casefold()
    # The pinned SDK maps HTTP 502 through format_sandbox_timeout_exception(),
    # which drops the status but preserves the backend's permission message.
    # Keep this narrow to the SDK's timeout type so an arbitrary server error
    # containing the same words cannot satisfy an identity invariant.
    normalized_502_permission_denial = isinstance(error, e2b.TimeoutException) and (
        "permission denied" in detail
    )
    if isinstance(error, e2b.SandboxException) and (
        "code.permission_denied" in detail
        or (status in {403, 502} and "permission denied" in detail)
        or normalized_502_permission_denial
    ):
        raise EcwPermissionDenied(str(error)) from error
    if isinstance(error, e2b.NotFoundException) or (
        isinstance(error, e2b.SandboxException) and status == 404
    ):
        raise EcwDataPlaneNotFound(str(error)) from error
    unavailable_status = status in {408, 429, 502, 503, 504} or (
        status == 409 and "sandbox is not running" in str(error).casefold()
    )
    if isinstance(error, (e2b.TimeoutException, e2b.RateLimitException)) or (
        isinstance(error, e2b.SandboxException) and unavailable_status
    ):
        raise EcwSandboxUnavailable(str(error)) from error
    raise error


def validate_loopback_environment(
    endpoint_url: str,
    allow_remote: bool,
    *,
    scenario_id: str,
    endpoint_name: str = "API_URL",
    remote_override_name: str = "SPACE_SMOKE_ALLOW_REMOTE_API",
) -> None:
    try:
        parsed = urlsplit(endpoint_url)
        port = parsed.port
    except ValueError as error:
        raise SmokeConfigurationError(
            f"{endpoint_name}={endpoint_url} is not a valid endpoint URL"
        ) from error
    if (
        parsed.scheme == "http"
        and parsed.hostname in {"127.0.0.1", "localhost"}
        and port is not None
        and parsed.username is None
        and parsed.password is None
    ):
        return
    if not allow_remote:
        raise SmokeConfigurationError(
            f"{endpoint_name}={endpoint_url} is not loopback; "
            f"{scenario_id} is loopback-only "
            f"(set {remote_override_name}=1 to override)"
        )
