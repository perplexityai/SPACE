"""Every access path wakes a sandbox that idle-suspended under an access wake
policy, and a reconnect wakes one only when its policy allows access."""
import base64
import json
import time
from collections.abc import Callable
from functools import partial
from typing import cast
from urllib.parse import quote, urljoin, urlsplit

from space_smoke.native_concurrency import command_output
from space_smoke.native_files import FileCalls, data
from space_smoke.native_hardening import NativeEvents, NativeHardeningFixture, NativeResponse
from space_smoke.registry import scenario
from space_smoke.runtime import (
    PathOutcomes,
    cancellation_point,
    pause,
    primary_failure,
    run_concurrently,
)

# Long enough to finish the small setup; suspension itself is observed, not slept.
IDLE_SECONDS = 15
# The idle deadline is checked on reconciler ticks, and the suspend uploads a
# snapshot before the sandbox reports suspended.
SUSPEND_BUDGET_SECONDS = 300
# Restoring onto a node and starting the command, retried as the attach says.
OUTPUT_BUDGET_SECONDS = 180
# The API waits up to 135 s for the wake it starts while preparing a file
# call, and answers a retryable error after that; the write follows the wake.
WAKE_BUDGET_SECONDS = 180
POLICY = {
    "wake": {"on": ["access"]},
    "condition_sets": {
        "access_idle": {"kind": "inactivity", "activity_source": "access"},
    },
    "stages": [
        {"condition_set": "access_idle", "at": f"{IDLE_SECONDS}s", "action": "suspend"},
    ],
}
# Prints once, then a tick a second for as long as the sandbox runs it, so a
# reattach after the suspend reads output only the restored process wrote.
TICKER = ["sh", "-c", "printf start; while sleep 1; do printf .; done"]
# Long enough to outlast the idle suspend and the restore.
TICKER_TIMEOUT_SECONDS = 1800

COMMAND_MARKER = "space-smoke-command-wake-ok"
PROCESS_SESSION_MARKER = "space-smoke-process-session-wake-ok"
REATTACH_MARKER = "space-smoke-session-reattach-ok"


def _header(headers: dict[str, str], name: str) -> str | None:
    return next((value for key, value in headers.items() if key.lower() == name.lower()), None)


def _retry_delay(events: NativeEvents) -> float | None:
    """The attach's own retry advice, or None when it says not to retry."""
    error = events.body.get("error")
    if not isinstance(error, dict) or error.get("retryable") is not True:
        return None
    try:
        return min(float(_header(events.headers, "Retry-After") or "1"), 5.0)
    except ValueError:
        return 1.0


def _attach(url: str, token: str, budget: float) -> tuple[list[str], list[dict[str, object]]]:
    """One WebSocket attachment: the frame types seen and any error frames.
    Stdout is decoded into the returned list, never logged."""
    # Imported here so the registry imports without the smoke-only client:
    # inventories such as the quarantine backlog load every scenario module.
    from websockets.exceptions import ConnectionClosed
    from websockets.sync.client import connect

    stdout: list[str] = []
    frames: list[dict[str, object]] = []
    # An interrupted `run_concurrently` call opens no further attachment.
    cancellation_point()
    with connect(url, subprotocols=[token], open_timeout=min(30, budget)) as socket:
        deadline = time.monotonic() + budget
        while time.monotonic() < deadline:
            try:
                frame = json.loads(socket.recv(timeout=max(1, deadline - time.monotonic())))
            except (ConnectionClosed, TimeoutError):
                break
            kind = frame.get("type")
            if kind == "stdout":
                stdout.append(base64.b64decode(str(frame.get("data_base64", ""))).decode())
            elif kind in {"error", "process_exited", "closed"}:
                frames.append({key: frame.get(key) for key in ("type", "code", "retryable", "exit_code")})
                break
    return stdout, frames


def _websocket_url(test: NativeHardeningFixture, attach: dict[str, object]) -> str:
    base = test.config.data_plane_url.rstrip("/") + "/"
    url = urljoin(base, str(attach["url"]))
    test.context.verify(urlsplit(url).netloc == urlsplit(base).netloc,
                        "the attach URL left the data-plane origin")
    return url.replace("http://", "ws://", 1).replace("https://", "wss://", 1)


def _stdout(events: NativeEvents) -> bytes:
    """The stdout an attach read; a reattach may also carry resync frames."""
    return b"".join(
        base64.b64decode(str(event.data.get("data_base64", "")), validate=True)
        for event in events.events
        if event.data.get("type") == "stdout"
    )


def command_setup(test: NativeHardeningFixture) -> str:
    return test.create_ready({"auto_lifecycle": POLICY})


def command_wake(test: NativeHardeningFixture, sandbox_id: str) -> None:
    """A command sent after an idle suspend runs without a wake or any other
    call first."""
    test.wait_sandbox(sandbox_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)

    command = test.command(sandbox_id, ["printf", COMMAND_MARKER])
    test.context.verify(
        command.status == 201,
        "a command the wake policy allows was refused",
        status=command.status, code=command.body.get("code"), retryable=command.body.get("retryable"),
    )
    deadline = time.monotonic() + OUTPUT_BUDGET_SECONDS
    attaches: list[dict[str, object]] = []
    test.context.record("command_attaches", attaches)
    while True:
        events = test.events(command.body, timeout=min(65, max(1, deadline - time.monotonic())))
        error = events.body.get("error")
        attaches.append({
            "status": events.status,
            "code": error.get("code") if isinstance(error, dict) else None,
            "retry_after": _header(events.headers, "Retry-After"),
        })
        delay = _retry_delay(events)
        if events.status == 200 or delay is None or time.monotonic() + delay >= deadline:
            break
        pause(delay)
    test.context.verify(
        events.status == 200,
        "the command's attach never reached the woken sandbox",
        status=events.status, error=events.body,
    )
    stdout, _ = command_output(events.events, limit=1024)
    test.context.verify(stdout == COMMAND_MARKER.encode(), "the woken sandbox ran the wrong output",
                        stdout=stdout.decode(errors="replace"))


def file_op_setup(test: NativeHardeningFixture) -> tuple[str, FileCalls, str, str]:
    """The sandbox, with state written through the data plane while it runs."""
    sandbox_id = test.create_ready({"auto_lifecycle": POLICY})
    files = FileCalls(test, sandbox_id, test.config.data_plane_url)
    before = f"/tmp/{test.new_key('before')}"
    after = f"/tmp/{test.new_key('after')}"
    first = files.call("write", {"path": before, "data_base64": data(b"kept")}, key=test.new_key("w"))
    test.context.verify(
        first.status == 200, "the data plane did not write to the running sandbox", status=first.status
    )
    return sandbox_id, files, before, after


def file_op_wake(test: NativeHardeningFixture, state: tuple[str, FileCalls, str, str]) -> None:
    """A `files:write` sent to the data plane after an idle suspend wakes the
    sandbox and lands, without a wake or any other call first, and the state
    written before the suspend is still there."""
    sandbox_id, files, before, after = state
    test.wait_sandbox(sandbox_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)

    with test.context.phase("file_op wake: write to the suspended sandbox through the data plane"):
        written = files.call(
            "write",
            {"path": after, "data_base64": data(b"woken")},
            key=test.new_key("wake-write"),
            timeout=WAKE_BUDGET_SECONDS,
        )
        test.context.record("wake_write_seconds", written.elapsed_seconds)
        test.context.verify(
            written.status == 200 and written.body.get("bytes_written") == len(b"woken"),
            "a file write the wake policy allows did not wake the sandbox and land",
            status=written.status, body=written.body,
        )
    for path, content in ((before, b"kept"), (after, b"woken")):
        read = files.call("read", {"path": path, "length": 16})
        test.context.verify(
            read.status == 200 and read.text == content.decode(),
            "the woken sandbox does not hold what was written",
            path=path, status=read.status,
        )


def process_session_setup(test: NativeHardeningFixture) -> str:
    return test.create_ready({"auto_lifecycle": POLICY})


def process_session_wake(test: NativeHardeningFixture, sandbox_id: str) -> None:
    """A process session created after an idle suspend and attached over
    WebSocket runs without a wake first."""
    test.wait_sandbox(sandbox_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)

    session = test.request(
        "POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/process-sessions",
        body={"command": ["printf", PROCESS_SESSION_MARKER]}, idempotency_key=test.new_key("process-session"),
    )
    test.context.verify(
        session.status == 201,
        "a process session the wake policy allows was refused",
        status=session.status, code=session.body.get("code"), retryable=session.body.get("retryable"),
    )
    attach = session.body.get("attach")
    test.context.verify(isinstance(attach, dict), "the process session has no attach info")
    attach = cast(dict[str, object], attach)
    url = _websocket_url(test, attach)

    deadline = time.monotonic() + OUTPUT_BUDGET_SECONDS
    attaches: list[object] = []
    test.context.record("process_session_attaches", attaches)
    stdout: list[str] = []
    while time.monotonic() < deadline:
        stdout, frames = _attach(url, str(attach["token"]), deadline - time.monotonic())
        attaches.append(frames)
        last = frames[-1] if frames else {}
        if last.get("type") == "process_exited" or last.get("retryable") is not True:
            break
        pause(2)
    test.context.verify(
        "".join(stdout) == PROCESS_SESSION_MARKER,
        "the process session never ran on the woken sandbox",
        stdout_bytes=len("".join(stdout)),
    )


def session_reattach_setup(test: NativeHardeningFixture) -> tuple[str, NativeResponse, NativeResponse]:
    """The sandbox, with a command and a process session created while it
    runs and neither attached."""
    sandbox_id = test.create_ready({"auto_lifecycle": POLICY})
    path = f"/v1/sandboxes/{quote(sandbox_id, safe='')}"
    command = test.command(sandbox_id, ["printf", REATTACH_MARKER])
    session = test.request(
        "POST", f"{path}/process-sessions",
        body={"command": ["printf", REATTACH_MARKER]}, idempotency_key=test.new_key("process-session"),
    )
    test.context.verify(
        command.status == 201 and session.status == 201,
        "sessions on a running sandbox were refused",
        command_status=command.status, session_status=session.status,
    )
    return sandbox_id, command, session


def session_reattach_wake(
    test: NativeHardeningFixture, state: tuple[str, NativeResponse, NativeResponse]
) -> None:
    """A command attached over SSE and a process session attached over
    WebSocket, both created while the sandbox ran, each wake it after an idle
    suspend and deliver their output."""
    sandbox_id, command, session = state
    test.wait_sandbox(sandbox_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)

    deadline = time.monotonic() + OUTPUT_BUDGET_SECONDS
    sse: list[dict[str, object]] = []
    test.context.record("sse_attaches", sse)
    while True:
        events = test.events(command.body, timeout=min(65, max(1, deadline - time.monotonic())))
        error = events.body.get("error")
        sse.append({"status": events.status, "code": error.get("code") if isinstance(error, dict) else None})
        delay = _retry_delay(events)
        if events.status == 200 or delay is None or time.monotonic() + delay >= deadline:
            break
        pause(delay)
    test.context.verify(events.status == 200, "the command's reattach never reached the woken sandbox",
                        status=events.status, error=events.body)
    stdout, _ = command_output(events.events, limit=1024)
    test.context.verify(stdout == REATTACH_MARKER.encode(), "the command's reattach ran the wrong output",
                        stdout=stdout.decode(errors="replace"))

    # The WebSocket reattach starts from rest too, not from the sandbox the
    # SSE reattach just woke.
    test.wait_sandbox(sandbox_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)
    deadline = time.monotonic() + OUTPUT_BUDGET_SECONDS
    attach = cast(dict[str, object], session.body["attach"])
    url = _websocket_url(test, attach)
    websocket: list[object] = []
    test.context.record("websocket_attaches", websocket)
    output: list[str] = []
    while time.monotonic() < deadline:
        output, frames = _attach(url, str(attach["token"]), deadline - time.monotonic())
        websocket.append(frames)
        last = frames[-1] if frames else {}
        if last.get("type") == "process_exited" or last.get("retryable") is not True:
            break
        pause(2)
    test.context.verify("".join(output) == REATTACH_MARKER, "the process session's reattach never ran",
                        stdout_bytes=len("".join(output)))


Started = tuple[str, dict[str, object], str]


def _started(test: NativeHardeningFixture, wake_on: list[str]) -> Started:
    """A sandbox under `wake_on` whose command was attached, started and left
    running: its id, the command, and the last event id the attach read."""
    sandbox_id = test.create_ready({"auto_lifecycle": {**POLICY, "wake": {"on": wake_on}}})
    command = test.command(sandbox_id, TICKER, timeout_seconds=TICKER_TIMEOUT_SECONDS)
    command.require(201)
    first = test.events(command.body, timeout=60, max_events=5)
    stdout = _stdout(first)
    test.context.verify(
        first.status == 200 and stdout.startswith(b"start") and first.events[-1].id is not None,
        "the first attach did not start the command",
        wake_on=wake_on, status=first.status, stdout=stdout.decode(errors="replace"),
    )
    return sandbox_id, command.body, str(first.events[-1].id)


def _not_running(sandbox_id: str, events: NativeEvents) -> bool:
    error = events.body.get("error")
    return (
        events.status == 409
        and isinstance(error, dict)
        and error.get("code") == "conflict"
        and error.get("retryable") is False
        and error.get("details") == [
            {"key": "reason", "value": "sandbox_not_running"},
            {"key": "state", "value": "suspended"},
            {"key": "wake", "value": f"POST /v1/sandboxes/{sandbox_id}:wake"},
        ]
    )


def session_reconnect_setup(test: NativeHardeningFixture) -> tuple[Started, Started]:
    return _started(test, ["access"]), _started(test, ["command"])


def session_reconnect(test: NativeHardeningFixture, state: tuple[Started, Started]) -> None:
    """A command attached while its sandbox ran, then reattached after an idle
    suspend: under `wake.on=["access"]` the reattach wakes the sandbox and
    reads the running command's later output; under `wake.on=["command"]` it
    is the final `sandbox_not_running` conflict, and the sandbox stays
    suspended. The node judges a reconnect to a process that already started
    as access, not as a command."""
    (access_id, access_command, access_last), (command_id, command_command, command_last) = state
    test.wait_sandbox(access_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)
    test.wait_sandbox(command_id, "suspended", timeout=SUSPEND_BUDGET_SECONDS)

    refused: list[dict[str, object]] = []
    test.context.record("command_policy_attaches", refused)
    for attempt in range(2):
        events = test.events(command_command, timeout=30, last_event_id=command_last)
        refused.append({"status": events.status, "error": events.body.get("error")})
        test.context.verify(
            _not_running(command_id, events),
            "a reconnect under a command-only wake policy was not the final conflict",
            attempt=attempt,
        )
    sandbox = test.request("GET", f"/v1/sandboxes/{command_id}")
    test.context.verify(
        sandbox.body.get("state") == "suspended",
        "a reconnect woke a sandbox whose policy wakes only for a command",
        state=sandbox.body.get("state"),
    )

    deadline = time.monotonic() + OUTPUT_BUDGET_SECONDS
    woken: list[dict[str, object]] = []
    test.context.record("access_policy_attaches", woken)
    while True:
        events = test.events(
            access_command, timeout=min(65, max(1, deadline - time.monotonic())),
            last_event_id=access_last, max_events=3,
        )
        error = events.body.get("error")
        woken.append({"status": events.status, "code": error.get("code") if isinstance(error, dict) else None})
        delay = _retry_delay(events)
        if events.status == 200 or delay is None or time.monotonic() + delay >= deadline:
            break
        pause(delay)
    stdout = _stdout(events)
    test.context.verify(
        events.status == 200 and b"." in stdout,
        "a reconnect under an access wake policy never read the restored command",
        status=events.status, error=events.body, stdout=stdout.decode(errors="replace"),
    )


def _named(outcomes: PathOutcomes, path: str, check: Callable[[], None]) -> None:
    with outcomes.step(path):
        check()


@scenario(
    "native_contract.access_wakes_idle_suspended_sandboxes",
    api_surfaces=("native",),
)
def access_wakes_idle_suspended_sandboxes(test: NativeHardeningFixture) -> None:
    """With `wake.on=["access"]`, after an idle suspend, each of these wakes
    its own sandbox without a wake or any other call first: a command; a
    `files:write` on the data plane, which keeps the state written before the
    suspend; a process session attached over WebSocket; and a command's SSE
    reattach and a process session's WebSocket reattach, both created while
    the sandbox ran, each from rest. A command's reattach after the suspend
    reads the restored command's later output under `wake.on=["access"]`, and
    under `wake.on=["command"]` is the final `sandbox_not_running` conflict
    that leaves the sandbox suspended. The sandboxes idle out together; a
    failure names the path that failed."""
    # Every create, and the setup each path needs while its sandbox runs,
    # happens here on the scenario's thread, under the fixture's one cleanup;
    # only the idle-out and the wakes run concurrently. Each sandbox's idle
    # deadline runs from its own setup, so they idle out together.
    paths = [
        ("command wake", command_setup, command_wake),
        ("file_op wake", file_op_setup, file_op_wake),
        ("process_session wake", process_session_setup, process_session_wake),
        ("session_reattach wake", session_reattach_setup, session_reattach_wake),
        ("session_reconnect", session_reconnect_setup, session_reconnect),
    ]
    # A setup that fails ends the scenario before any wake: the paths it
    # never reached say so in `path_outcomes`.
    path_outcomes = PathOutcomes(test.context.record, [name for name, _, _ in paths])
    wakes: list[Callable[[], None]] = []
    for name, setup, wake in paths:
        with path_outcomes.step(name, ends=False):
            wakes.append(partial(wake, test, setup(test)))
    outcomes = run_concurrently(
        [partial(_named, path_outcomes, name, check) for (name, _, _), check in zip(paths, wakes)]
    )
    failure = primary_failure(outcomes)
    if failure is not None:
        raise failure
