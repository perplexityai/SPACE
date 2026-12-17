"""The Kind space-db-migrate Job waits for Postgres before its one attempt.

The Job does not retry (backoffLimit 0) and Tilt starts it as soon as the
space-postgres pod is Ready, which can be before the Postgres Service accepts
connections on the Job's node. These tests render the chart and run the wait
step's own script against a local listener.
"""

import socket
import subprocess
import threading
import time

from kind_chart_render import API_CHART, object_named, render

KIND_VALUES = API_CHART / "values-kind.yaml"
CLUSTER_SECRET = "s3cr3t-never-log-me"


def _init_containers(*extra: str) -> list[dict]:
    job = object_named(render(API_CHART, "space", *extra), "Job", "space-db-migrate")
    return job["spec"]["template"]["spec"]["initContainers"]


def _wait_step() -> dict:
    return _init_containers("--values", str(KIND_VALUES))[0]


def _wait_command() -> list[str]:
    command = _wait_step()["command"]
    assert command[:2] == ["bash", "-c"]
    return command


def _run_wait(command: list[str], port_spec: str, wait_seconds: int) -> subprocess.CompletedProcess:
    return subprocess.run(
        command,
        env={
            "PATH": "/usr/bin:/bin",
            "POSTGRES_CONNECTION_STRING": (
                f"postgres://space_admin:{CLUSTER_SECRET}@127.0.0.1{port_spec}/space?sslmode=require"
            ),
            "POSTGRES_WAIT_SECONDS": str(wait_seconds),
        },
        check=False,
        text=True,
        capture_output=True,
        timeout=60,
    )


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_kind_waits_for_postgres_before_the_first_database_step():
    names = [container["name"] for container in _init_containers("--values", str(KIND_VALUES))]
    assert names == ["wait-for-postgres", "bootstrap-roles", "migrate"]
    env = {entry["name"]: entry for entry in _wait_step()["env"]}
    assert env["POSTGRES_WAIT_SECONDS"]["value"] == "120"
    assert env["POSTGRES_CONNECTION_STRING"]["valueFrom"]["secretKeyRef"] == {
        "name": "space-postgres",
        "key": "POSTGRES_CONNECTION_STRING",
    }


def test_a_real_cluster_install_gets_no_wait_step():
    names = [container["name"] for container in _init_containers()]
    assert names == ["bootstrap-roles", "migrate"]


def test_the_wait_ends_once_the_port_starts_accepting():
    # Rendered before the clock starts, so only the wait itself is measured.
    command = _wait_command()
    port = _free_port()
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listening_at = []

    def listen_late():
        time.sleep(2)
        listener.bind(("127.0.0.1", port))
        listener.listen()
        listening_at.append(time.monotonic())

    late = threading.Thread(target=listen_late)
    late.start()
    try:
        result = _run_wait(command, f":{port}", 30)
        returned_at = time.monotonic()
    finally:
        late.join()
        listener.close()
    assert result.returncode == 0, result.stderr
    assert returned_at >= listening_at[0], "returned before the port was listening"
    assert f"127.0.0.1:{port} accepted a TCP connection" in result.stdout
    assert CLUSTER_SECRET not in result.stdout + result.stderr


def test_the_wait_fails_at_its_bound_and_names_only_the_endpoint():
    port = _free_port()
    command = _wait_command()
    started = time.monotonic()
    result = _run_wait(command, f":{port}", 2)
    assert time.monotonic() - started < 3, "ran past its bound"
    assert result.returncode == 1
    assert f"Postgres at 127.0.0.1:{port} accepted no TCP connection within 2s" in result.stderr
    assert CLUSTER_SECRET not in result.stdout + result.stderr


def test_a_connection_string_without_a_port_uses_the_postgres_default():
    result = _run_wait(_wait_command(), "", 1)
    assert "127.0.0.1:5432" in result.stdout + result.stderr
