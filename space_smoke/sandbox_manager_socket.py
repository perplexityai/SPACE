"""Two sandbox-manager RPCs over a Kind worker's node-local socket, from the host.

The relay and the field-number encoding are `space_smoke.credmgr_socket`'s,
run as root in the worker's operator shell. Only the cluster-absent eviction
scenario (`space_smoke.irrelevant_local_eviction`) uses them: `Create` for a
platform-user owner and an id no control plane minted, which `space-sbxmgr
create` refuses, and `EvictClusterDeletedSandbox`, as node-ctl sends it.
Messages follow proto/sandbox/manager/v1/manager.proto by field number.
"""

from __future__ import annotations

from collections.abc import Sequence

from space_smoke.capabilities import ClusterDeletedEvictionAnswer
from space_smoke.credmgr_socket import _fields, _grpc, _string_field, _varint, relayed_channel

SANDBOX_MANAGER_SOCKET = "/space/run/sandbox-manager/sandbox-manager.sock"
_SERVICE = "/space.sandbox.manager.v1.SandboxManager/"
# `IRRELEVANT_LOCAL_EVICTION_DISABLED_METADATA` in the sbx-mgr client crate.
DISABLED_METADATA = "space-irrelevant-local-eviction-disabled"
# `SandboxLifecycleState`, for the rows this harness makes.
LIFECYCLE = {"created": 2, "started": 4}


def _call(argv: Sequence[str], method: str, request: bytes, timeout: float) -> bytes:
    with relayed_channel(argv) as channel:
        call = channel.unary_unary(
            _SERVICE + method, request_serializer=lambda m: m, response_deserializer=lambda m: m
        )
        return call(request, timeout=timeout)


def create(
    argv: Sequence[str], *, template: str, content_hash: str, owner: str, sandbox_id: str, start: bool, timeout: float
) -> str:
    """A cold `Create` of `sandbox_id`, auto lifecycle off with local authority; returns the created id.

    The empty `auto_lifecycle` is the disabled policy, as `space-sbxmgr create
    --auto-lifecycle-off` sends it. `start` boots it and blocks until the guest is ready.
    """

    fields = [
        _string_field(1, template),
        _string_field(2, owner),
        _string_field(3, "fc"),  # the shim's environment-free runtime
        _varint(7 << 3) + _varint(1),  # BOOT_MODE_COLD
        _string_field(9, sandbox_id),
        _string_field(10, content_hash),
        _varint(12 << 3 | 2) + _varint(0),
        _varint(17 << 3) + _varint(2),  # POLICY_AUTHORITY_LOCAL
    ]
    if start:
        fields += [_varint(5 << 3) + _varint(1), _varint(8 << 3) + _varint(1)]
    response = _call(argv, "Create", b"".join(fields), timeout)
    created = next((v for n, v in _fields(response) if n == 1 and isinstance(v, bytes)), b"")
    if not created:
        raise ValueError("CreateResponse carries no sandbox id")
    return created.decode()


def evict_cluster_deleted(
    argv: Sequence[str], sandbox_id: str, *, observed_lifecycle: str, timeout: float = 30
) -> ClusterDeletedEvictionAnswer:
    """One `EvictClusterDeletedSandbox` carrying the observed lifecycle, as node-ctl sends it.

    tonic sends a refusal's metadata trailers-only, which the Python client
    may surface as initial or trailing metadata, so both are read.
    """

    request = _string_field(1, sandbox_id) + _varint(2 << 3) + _varint(LIFECYCLE[observed_lifecycle])
    try:
        _call(argv, "EvictClusterDeletedSandbox", request, timeout)
    except _grpc().RpcError as error:
        metadata = [*(error.initial_metadata() or ()), *(error.trailing_metadata() or ())]
        marker = any(key == DISABLED_METADATA for key, _ in metadata)
        return ClusterDeletedEvictionAnswer(error.code().name, (error.details() or "")[:500], marker)
    return ClusterDeletedEvictionAnswer("OK", "", False)
