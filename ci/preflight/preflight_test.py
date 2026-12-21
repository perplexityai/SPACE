"""Fails when a required pull-request CI step has no local counterpart and no written CI-only reason."""

import os
from pathlib import Path

import pytest

from ci.preflight import preflight

REPO = Path(os.environ["TEST_SRCDIR"]) / "_main"


def test_every_required_ci_step_is_local_or_ci_only_with_a_reason():
    plan = preflight.load_plan(REPO)
    local, ci_only, problems = preflight.classify(REPO, plan)
    problems += preflight.check_expressions(local, plan)
    assert not problems, "\n".join(problems)
    assert local, "no step is local"
    assert all(reason.strip() for _, reason in ci_only)


@pytest.fixture
def fixture_repo(tmp_path):
    (tmp_path / ".github/workflows").mkdir(parents=True)
    (tmp_path / "ci/preflight").mkdir(parents=True)
    for name in ("pull-ci.yml", "merge-queue-ci.yml"):
        (tmp_path / ".github/workflows" / name).write_text("jobs: {}\n")
    return tmp_path


def write_plan(repo, text):
    (repo / "ci/preflight/steps.toml").write_text(
        '[expressions]\n"github.sha" = "x"\n[runner]\ndrop_env = []\n' + text
    )


def write_pull_ci(repo, steps):
    (repo / ".github/workflows/pull-ci.yml").write_text(f"jobs:\n  lint:\n    steps: {steps}\n")


def problems(repo):
    plan = preflight.load_plan(repo)
    local, _, found = preflight.classify(repo, plan)
    return found + preflight.check_expressions(local, plan)


def test_new_step_without_entry_fails(fixture_repo):
    write_plan(fixture_repo, "")
    write_pull_ci(fixture_repo, '[{name: New check, run: "true"}]')
    assert any("pull-ci.yml/lint/New check: no entry" in p for p in problems(fixture_repo))


def test_entry_for_removed_step_fails(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Gone"\nlocal = true\n')
    assert any("pull-ci.yml/lint/Gone: steps.toml names" in p for p in problems(fixture_repo))


def test_unknown_expression_in_local_step_fails(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n')
    write_pull_ci(fixture_repo, '[{name: Check, run: "echo ${{ secrets.TOKEN }}"}]')
    assert any("secrets.TOKEN" in p for p in problems(fixture_repo))


def test_uses_step_marked_local_fails(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Upload"\nlocal = true\n')
    write_pull_ci(fixture_repo, "[{name: Upload, uses: some/action@v1}]")
    assert any("cannot run locally" in p for p in problems(fixture_repo))


def test_known_step_passes(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n')
    write_pull_ci(fixture_repo, '[{name: Check, run: "echo ${{ github.sha }}"}]')
    assert problems(fixture_repo) == []
