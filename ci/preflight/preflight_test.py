"""Fails when a required pull-request CI step has no local counterpart and no written CI-only reason."""

import collections
import os
import re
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


@pytest.mark.parametrize("entry", ["local = false", 'local = true\nci_only = "why"', 'ci_only = ""', ""])
def test_entry_needs_exactly_local_true_or_a_reason(fixture_repo, entry):
    write_plan(fixture_repo, f'[[step]]\nid = "pull-ci.yml/lint/Check"\n{entry}\n')
    write_pull_ci(fixture_repo, '[{name: Check, run: "true"}]')
    plan = preflight.load_plan(fixture_repo)
    local, ci_only, found = preflight.classify(fixture_repo, plan)
    assert (local, ci_only) == ([], [])
    assert found == ['pull-ci.yml/lint/Check: steps.toml must give exactly one of `local = true` or `ci_only = "reason"`']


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
    preflight.check_tools(tmp_path, preflight.load_plan(REPO)["runner"]["allow_env"], "bazel")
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


def test_missing_bazel_fails_cleanly(monkeypatch):
    monkeypatch.delenv("BAZELISK", raising=False)
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: None if tool == "bazel" else "/usr/bin/" + tool)
    monkeypatch.setattr(preflight.sys, "argv", ["preflight"])
    with pytest.raises(SystemExit) as stop:
        preflight.main()
    assert str(stop.value) == "preflight: CI steps call `bazel`, which is not on PATH."


def test_bazelisk_parent_is_used_not_the_bazel_it_started(tmp_path):
    real, tools = tmp_path / "downloads/bin", tmp_path / "tools"
    for path in (real / "bazel", tools / "bazelisk"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("")
        path.chmod(0o755)
    environ = {"BAZELISK": str(tools / "bazelisk"), "PATH": f"{real}:/usr/bin"}
    assert preflight.find_bazel(environ) == str(tools / "bazelisk")
    assert environ["PATH"] == "/usr/bin"


def test_without_bazelisk_path_is_left_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: "/opt/bazel/bazel")
    environ = {"PATH": f"{tmp_path}:/usr/bin"}
    assert preflight.find_bazel(environ) == "/opt/bazel/bazel"
    assert environ["PATH"] == f"{tmp_path}:/usr/bin"


def test_uncommitted_and_untracked_files_are_named(monkeypatch):
    # Hermetic: no host git. The flags make git list every untracked file (not
    # directory summaries, whatever status.showUntrackedFiles says) and report a
    # rename as a delete plus an add, so each NUL-separated entry is one path.
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        out = " M kept.txt\0D  old.rs\0A  moved.rs\0?? dir/sub/nested.rs\0?? new.rs\0"
        return collections.namedtuple("done", "stdout")(out)

    monkeypatch.setattr(preflight.subprocess, "run", fake_run)
    lines = preflight.untested(Path("/repo"))
    assert calls == [["git", "status", "--porcelain", "-z", "--untracked-files=all", "--no-renames"]]
    assert lines == [
        "preflight: 3 tracked files with uncommitted changes, not tested (only the committed head is): "
        "kept.txt, old.rs, moved.rs",
        "preflight: 2 untracked files not ignored by git, not tested (only the committed head is): dir/sub/nested.rs, new.rs",
    ]


def test_clean_tree_names_nothing(monkeypatch):
    monkeypatch.setattr(preflight.subprocess, "run", lambda cmd, **kwargs: collections.namedtuple("done", "stdout")(""))
    assert preflight.untested(Path("/repo")) == []


def test_missing_git_is_one_line(monkeypatch):
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: None if tool == "git" else "/usr/bin/" + tool)
    monkeypatch.setattr(preflight.sys, "argv", ["preflight"])
    with pytest.raises(SystemExit) as stop:
        preflight.main()
    assert str(stop.value) == "preflight: CI steps call `git`, which is not on PATH."


def test_exclusion_queries_go_through_ci_wrapper(tmp_path, monkeypatch):
    (tmp_path / ".bazelrc").write_text("test:ci --test_tag_filters=-external\n")
    calls = []

    def fake_run(cmd, cwd, env, **kwargs):
        calls.append((cmd[0], env))
        out = "" if "except attr(tags" in cmd[-1] and "exec_properties" in cmd[-1] else "//a:a_test\n"
        return collections.namedtuple("done", "returncode stdout stderr")(0, out, "")

    monkeypatch.setattr(preflight.subprocess, "run", fake_run)
    env = {"PATH": "/usr/bin", "BAZEL_REPOSITORY_CACHE": "/c", "GITHUB_WORKSPACE": str(tmp_path)}
    assert preflight.exclude_tests(tmp_path, {"t": "why"}, env, "/bin-ci/bazel") == [("t", 1, "why")]
    assert calls and all(call == ("/bin-ci/bazel", env) for call in calls)
    assert (tmp_path / ".bazelrc.user").read_text() == "test:ci --test_tag_filters=-external,-t\n"


def test_bazelisk_pointing_at_a_directory_is_ignored(tmp_path, monkeypatch):
    monkeypatch.setattr(preflight.shutil, "which", lambda tool: "/opt/bazel/bazel")
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin/bazel").write_text("")
    environ = {"BAZELISK": str(tmp_path), "PATH": f"{tmp_path / 'bin'}:/usr/bin"}
    assert preflight.find_bazel(environ) == "/opt/bazel/bazel"
    assert environ["PATH"] == f"{tmp_path / 'bin'}:/usr/bin"


def test_tests_reserve_half_the_cores_by_default(tmp_path):
    line, note = preflight.test_cpu_reservation(None, 8, tmp_path / "none")
    assert line == "test:ci --default_test_resources=cpu=4\n"
    assert "each test reserves 4 of 8 cores" in note and "every test still runs" in note
    assert preflight.test_cpu_reservation(None, 1, tmp_path / "none")[0] == "test:ci --default_test_resources=cpu=1\n"


def test_explicit_test_concurrency_settings_win(tmp_path):
    assert preflight.test_cpu_reservation(2, 8, tmp_path / "none")[0] == "test:ci --default_test_resources=cpu=2\n"
    assert preflight.test_cpu_reservation(99, 8, tmp_path / "none")[0] == "test:ci --default_test_resources=cpu=8\n"
    assert preflight.test_cpu_reservation(0, 8, tmp_path / "none")[0] == ""
    home_rc = tmp_path / ".bazelrc"
    for setting in ("test --local_test_jobs=6\n", "test --default_test_resources=cpu=2\n"):
        home_rc.write_text(setting)
        line, note = preflight.test_cpu_reservation(None, 8, home_rc)
        assert line == "" and str(home_rc) in note
    assert preflight.test_cpu_reservation(3, 8, home_rc)[0] == "test:ci --default_test_resources=cpu=3\n"


def test_usable_cores_honours_a_cgroup_quota(tmp_path):
    affinity = len(os.sched_getaffinity(0))
    cpu_max = tmp_path / "cpu.max"
    assert preflight.usable_cores(tmp_path / "none") == affinity
    cpu_max.write_text("max 100000\n")
    assert preflight.usable_cores(cpu_max) == affinity
    cpu_max.write_text("150000 100000\n")
    assert preflight.usable_cores(cpu_max) == min(affinity, 2)


@pytest.mark.parametrize("cores,line", [(4, "each test reserves 2 of 4 cores"), (6, "each test reserves 3 of 6 cores"), (8, "each test reserves 4 of 8 cores")])
def test_reservation_line_for_small_machines(tmp_path, cores, line):
    assert line in preflight.test_cpu_reservation(None, cores, tmp_path / "none")[1]
