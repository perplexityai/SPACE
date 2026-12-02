"""The stale seed's guards: what it refuses before anything reaches Postgres or a node."""

from __future__ import annotations

from typing import Any

import pytest

from space_smoke.stale_state_seed import SEED_TAG_KEY, StaleStateSeed

NODE = "space-local-worker"
SANDBOX = "6f4c1e0a-3b0d-4a43-9c55-1d2f3e4a5b6c"


class RecordingExecutor:
    def __init__(self, psql_out: str = "", node_out: str = '{"rows": [], "changed": 0}') -> None:
        self.statements: list[str] = []
        self.node_calls: list[tuple[str, ...]] = []
        self._psql_out = psql_out
        self._node_out = node_out

    def psql(self, sql: str, *, action: str, timeout: float | None = None) -> str:
        self.statements.append(sql)
        return self._psql_out

    def node_python(self, node_name: str, script: str, *args: str, timeout: float = 60) -> str:
        self.node_calls.append((node_name, *args))
        return self._node_out


@pytest.mark.parametrize("tag", ["", "Upper", "a'b", "a;b", "x" * 50])
def test_a_tag_outside_its_vocabulary_never_reaches_sql(tag: str) -> None:
    executor = RecordingExecutor()
    with pytest.raises(ValueError):
        StaleStateSeed(executor).remove_clones(tag)
    assert executor.statements == []


def test_removal_deletes_only_the_runs_tagged_rows() -> None:
    executor = RecordingExecutor(psql_out="BEGIN\nSELECT 0\nDELETE 0\nremoved=0\nCOMMIT\n")
    assert StaleStateSeed(executor).remove_clones("r0123456789ab", "no_copy") == 0
    (statement,) = executor.statements
    assert f"metadata->>'{SEED_TAG_KEY}' = 'r0123456789ab'" in statement


def test_a_removal_that_prints_no_count_fails_rather_than_looping() -> None:
    with pytest.raises(RuntimeError):
        StaleStateSeed(RecordingExecutor(psql_out="COMMIT\n")).remove_clones("r0123456789ab")


@pytest.mark.parametrize("count", [0, -1, 500_001, True])
def test_a_clone_count_out_of_range_never_reaches_sql(count: Any) -> None:
    executor = RecordingExecutor()
    with pytest.raises(ValueError):
        StaleStateSeed(executor).clone_no_copy(
            SANDBOX, SANDBOX, _owner(), tag="r0123456789ab", group="no_copy", count=count,
        )
    assert executor.statements == []


def _owner() -> Any:
    from space_smoke.stale_state_seed import SeedOwner

    return SeedOwner(org_id=SANDBOX, user_id=SANDBOX)


def test_a_write_psql_answers_with_only_its_command_tag_wrote_nothing() -> None:
    seed = StaleStateSeed(RecordingExecutor(psql_out="UPDATE 0\n"))
    assert seed.set_active_node(SANDBOX, SANDBOX) is False
    assert seed.clear_marker(SANDBOX) is False
    seed = StaleStateSeed(RecordingExecutor(psql_out="INSERT 0 0\n"))
    assert seed.reactivate_execution(SANDBOX) is None


def test_a_write_reports_the_id_it_returned() -> None:
    seed = StaleStateSeed(RecordingExecutor(psql_out=f"{SANDBOX}\nINSERT 0 1\n"))
    assert seed.reactivate_execution(SANDBOX) == SANDBOX
