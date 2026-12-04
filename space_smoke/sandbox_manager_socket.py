"""Two sandbox-manager RPCs over a Kind worker's node-local socket, from the host.

sandbox-manager serves gRPC on `/space/run/sandbox-manager/sandbox-manager.sock`
and authorizes each caller by its peer credentials. The harness reaches it the
way `space_smoke.credmgr_socket` reaches credential-manager: a byte relay in
the worker's operator shell, here as root, carried over `kubectl exec`.

Only two calls go this way, both for the cluster-absent eviction scenario
(`space_smoke.irrelevant_local_eviction`):

- `Create`, with a platform-user owner and a sandbox id no control plane
  minted. `space-sbxmgr create` refuses platform owners, and sandbox-manager
  admits them from root (`authorize_sandbox_owner_label`), so this is the one
  way to hold a local row the cluster reports absent without writing to
  Postgres or to sandbox-manager's database.
- `EvictClusterDeletedSandbox`, which node-ctl sends for an absent id. The
  scenario sends it only while sandbox-manager's opt-in is off, to read the
  refusal that names the switch.

The messages are encoded by field number (proto/sandbox/manager/v1/manager.proto)
instead of from generated stubs, which this harness does not build.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

# Encoding and decoding by field number, and the relay, are credential-manager's
# already; the wire format is the same.
from space_smoke.credmgr_socket import _fields, _grpc, _string_field, _varint, relayed_channel

SANDBOX_MANAGER_SOCKET = "/space/run/sandbox-manager/sandbox-manager.sock"
CREATE_METHOD = "/space.sandbox.manager.v1.SandboxManager/Create"
EVICT_CLUSTER_DELETED_METHOD = "/space.sandbox.manager.v1.SandboxManager/EvictClusterDeletedSandbox"
# The trailer sandbox-manager sets on a cluster-deleted eviction it refuses
# because SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED is off
# (`IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA` in the sbx-mgr client crate).
IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA = "space-irrelevant-local-eviction-disabled"
# What the shim sends (`runtime` in shim/space.go): an environment-free create.
LEGACY_RUNTIME = "fc"
_BOOT_MODE_COLD = 1
_POLICY_AUTHORITY_LOCAL = 2


@dataclass(frozen=True)
class CreatedSandbox:
    sandbox_id: str
    pid: int | None


@dataclass(frozen=True)
class EvictionRefusal:
    """How sandbox-manager answered one `EvictClusterDeletedSandbox`.

    `code` is the gRPC status name, `OK` when it accepted the eviction.
    """

    code: str
    details: str
    disabled_marker: bool


def encode_create_request(
    *, template: str, content_hash: str, owner: str, sandbox_id: str, autostart: bool
) -> bytes:
    """A cold `CreateRequest` for a requested id, with auto lifecycle off.

    The empty `auto_lifecycle` message is the disabled policy
    (`AutoLifecyclePolicy::disabled`), set with local authority as
    `space-sbxmgr create --auto-lifecycle-off` sets it, so neither the
    template's default nor an idle stage pauses or suspends the runtime while
    the scenario watches it. A started create blocks until the guest is ready.
    """

    fields = [
        _string_field(1, template),
        _string_field(2, owner),
        _string_field(3, LEGACY_RUNTIME),
        _varint(7 << 3 | 0) + _varint(_BOOT_MODE_COLD),
        _string_field(9, sandbox_id),
        _string_field(10, content_hash),
        _varint(12 << 3 | 2) + _varint(0),
        _varint(17 << 3 | 0) + _varint(_POLICY_AUTHORITY_LOCAL),
    ]
    if autostart:
        fields += [_varint(5 << 3 | 0) + _varint(1), _varint(8 << 3 | 0) + _varint(1)]
    return b"".join(fields)


def decode_create_response(data: bytes) -> CreatedSandbox:
    sandbox_id = ""
    pid: int | None = None
    for number, value in _fields(data):
        if number == 1 and isinstance(value, bytes):
            sandbox_id = value.decode()
        elif number == 2 and isinstance(value, int):
            pid = value
    if not sandbox_id:
        raise ValueError("CreateResponse carries no sandbox id")
    return CreatedSandbox(sandbox_id=sandbox_id, pid=pid)


def create(argv: Sequence[str], request: bytes, *, timeout: float) -> CreatedSandbox:
    """One `Create` through the relay `argv` runs; raises the RPC's error."""

    with relayed_channel(argv) as channel:
        call = channel.unary_unary(
            CREATE_METHOD,
            request_serializer=lambda message: message,
            response_deserializer=lambda message: message,
        )
        return decode_create_response(call(request, timeout=timeout))


def evict_cluster_deleted(argv: Sequence[str], sandbox_id: str, *, timeout: float = 30) -> EvictionRefusal:
    """One `EvictClusterDeletedSandbox` for `sandbox_id`, and how it was answered.

    tonic sends a refusal's metadata as a trailers-only response, which the
    Python client may surface as either initial or trailing metadata, so both
    are read.
    """

    with relayed_channel(argv) as channel:
        call = channel.unary_unary(
            EVICT_CLUSTER_DELETED_METHOD,
            request_serializer=lambda message: message,
            response_deserializer=lambda message: message,
        )
        try:
            call(_string_field(1, sandbox_id), timeout=timeout)
        except _grpc().RpcError as error:
            metadata = [*(error.initial_metadata() or ()), *(error.trailing_metadata() or ())]
            marker = any(key == IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA for key, _ in metadata)
            return EvictionRefusal(error.code().name, error.details() or "", marker)
    return EvictionRefusal("OK", "", False)
