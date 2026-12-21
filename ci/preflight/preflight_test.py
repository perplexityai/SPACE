"""Fails when a required pull-request CI step has no local counterpart and no written CI-only reason."""

import collections
import os
import re
import subprocess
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


def test_excluded_test_tags_are_ones_ci_runs():
    # Whether each tag still matches a test needs `bazel query`, so every run checks that first.
    bazelrc = (REPO / ".bazelrc").read_text()
    (ci_filter,) = re.findall(r"^test:ci --test_tag_filters=(\S+)$", bazelrc, re.M)
    tags = preflight.load_plan(REPO)["exclude_test_tags"]
    assert tags and all(reason.strip() for reason in tags.values())
    for tag in tags:
        assert f"-{tag}" not in ci_filter.split(","), f"CI already leaves out {tag}; drop it from steps.toml"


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


def test_low_disk_fails_before_any_work(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(preflight.shutil, "disk_usage", lambda _: shutil_usage(free=2**30))
    with pytest.raises(SystemExit) as stop:
        preflight.check_disk([tmp_path / "missing/dir"], 40)
    assert "1.0 GiB free; this run needs about 40 GiB" in str(stop.value)
    monkeypatch.setattr(preflight.shutil, "disk_usage", lambda _: shutil_usage(free=50 * 2**30))
    preflight.check_disk([tmp_path], 40)


def shutil_usage(free):
    return collections.namedtuple("usage", "total used free")(0, 0, free)


def test_tag_regex_matches_whole_tags_only():
    pattern = re.compile(preflight.tag_re(["privileged-rbe", "unprivileged-rust"]))
    assert pattern.search("[privileged-rbe]") and pattern.search("[a, unprivileged-rust, b]")
    assert not pattern.search("[privileged-rbe-new]") and not pattern.search("[xunprivileged-rust]")


def test_ci_keys_never_reach_local_processes(monkeypatch):
    monkeypatch.setenv("BB_RO_KEY", "x")
    monkeypatch.setenv("BB_RW_KEY", "x")
    monkeypatch.setenv("RUNFILES_DIR", "x")
    env = preflight.clean_env(preflight.load_plan(REPO)["runner"]["allow_env"])
    assert not {"BB_RO_KEY", "BB_RW_KEY", "RUNFILES_DIR"} & set(env)


def test_interrupted_cold_run_is_not_warm():
    local = [("a",), ("b",), ("build and test",)]
    assert not preflight.reached_last_step(local, ["a"], "b")
    assert not preflight.reached_last_step(local, ["a"], None)  # stopped by an error or Ctrl-C
    assert preflight.reached_last_step(local, ["a", "b"], "build and test")
    assert preflight.reached_last_step(local, ["a", "b", "build and test"], None)


def test_version_check_runs_without_ci_keys(tmp_path, monkeypatch):
    (tmp_path / ".bazelversion").write_text("9.4.0\n")
    monkeypatch.setenv("BB_RO_KEY", "x")
    seen = {}

    def fake_run(cmd, env, **_):
        seen.update(env)
        return collections.namedtuple("done", "stdout")("bazel 9.4.0\n")

    monkeypatch.setattr(preflight.subprocess, "run", fake_run)
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: "/usr/bin/" + tool)
    preflight.check_tools(tmp_path, preflight.load_plan(REPO)["runner"]["allow_env"])
    assert seen and "BB_RO_KEY" not in seen


def test_only_a_completed_run_counts_as_warm(tmp_path):
    cache, output_base = tmp_path / "cache", tmp_path / "output_base"
    cache.mkdir()
    output_base.mkdir()  # an interrupted cold run leaves an output base but no marker
    assert not preflight.is_warm(cache, output_base)
    (cache / "warm").touch()
    assert preflight.is_warm(cache, output_base)
    output_base.rmdir()  # `bazel clean --expunge`
    assert not preflight.is_warm(cache, output_base)


def test_caller_opt_outs_do_not_change_the_step_environment(monkeypatch):
    allow = preflight.load_plan(REPO)["runner"]["allow_env"]
    without = preflight.clean_env(allow)
    monkeypatch.setenv("LEFTHOOK", "0")
    monkeypatch.setenv("LEFTHOOK_EXCLUDE", "rustfmt")
    monkeypatch.setenv("SPACE_TEST_DEPS_OPTIONAL", "1")
    assert preflight.clean_env(allow) == without


def test_duplicate_entries_and_step_names_fail(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n' * 2)
    write_pull_ci(fixture_repo, '[{name: Check, run: "true"}, {name: Check, run: "false"}]')
    found = problems(fixture_repo)
    assert any("more than once" in p for p in found)
    assert any("same name" in p for p in found)


def test_missing_bazel_fails_cleanly(tmp_path, monkeypatch):
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: None if tool == "bazel" else "/usr/bin/" + tool)
    with pytest.raises(SystemExit) as stop:
        preflight.check_tools(tmp_path, set())
    assert "`bazel`, which is not on PATH" in str(stop.value)


def test_uncommitted_and_untracked_files_are_named(tmp_path):
    def run(*args):
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    run("init", "-q")
    (tmp_path / "kept.txt").write_text("a")
    (tmp_path / ".gitignore").write_text("ignored.txt\n")
    run("add", ".")
    run("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x")
    assert preflight.untested(tmp_path) == []
    (tmp_path / "kept.txt").write_text("b")
    (tmp_path / "new.rs").write_text("")
    (tmp_path / "ignored.txt").write_text("")
    lines = preflight.untested(tmp_path)
    assert lines == [
        "preflight: 1 tracked files with uncommitted changes, not tested (only the committed head is): kept.txt",
        "preflight: 1 untracked files not ignored by git, not tested (only the committed head is): new.rs",
    ]
