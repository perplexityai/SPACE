"""Fails when a required pull-request CI step has no local counterpart and no written CI-only reason."""

import collections
import itertools
import os
import re
import shlex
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


def test_unnamed_step_is_named_by_its_id(fixture_repo):
    write_plan(fixture_repo, "")
    write_pull_ci(fixture_repo, '[{id: pick, run: "echo first line"}, {run: "echo no id"}]')
    found = problems(fixture_repo)
    assert any(p.startswith("pull-ci.yml/lint/pick: no entry") for p in found)
    assert any(p.startswith("pull-ci.yml/lint/echo no id: no entry") for p in found)


def write_remote_job(repo):
    (repo / ".github/workflows/pull-ci.yml").write_text(
        "jobs:\n  remote:\n    uses: other/repo/.github/workflows/check.yml@v1\n"
    )


def test_reusable_workflow_from_another_repository_without_entry_fails(fixture_repo):
    write_plan(fixture_repo, "")
    write_remote_job(fixture_repo)
    assert problems(fixture_repo) == [
        "pull-ci.yml/remote: calls a workflow in another repository, which cannot run locally; "
        "give it a [[job]] entry with a ci_only reason in ci/preflight/steps.toml"
    ]


def test_reusable_workflow_from_another_repository_with_job_entry_is_ci_only(fixture_repo):
    write_plan(fixture_repo, '[[job]]\nid = "pull-ci.yml/remote"\nci_only = "hosted only"\n')
    write_remote_job(fixture_repo)
    local, ci_only, found = preflight.classify(fixture_repo, preflight.load_plan(fixture_repo))
    assert (local, ci_only, found) == ([], [("pull-ci.yml/remote", "hosted only")], [])


def test_clean_command_quotes_paths_and_names_the_repo():
    repo, cache = Path("/src/my space"), Path("/home/a user/.cache/space-preflight/abc")
    words = list(shlex.shlex(preflight.clean_command(repo, cache), posix=True, punctuation_chars=True))
    assert words[words.index("cd") + 1:words.index("cd") + 3] == ["--", "/home/a user/.cache/space-preflight/abc/tree"]
    assert words[words.index("-C") + 1] == "/src/my space"
    assert words[words.index("--force") + 1:words.index("--force") + 3] == ["--", "/home/a user/.cache/space-preflight/abc/tree"]
    assert words[-3:] == ["-rf", "--", str(cache)]


def test_clean_command_paths_are_absolute(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    words = list(shlex.shlex(preflight.clean_command(Path("-repo"), Path("-cache")), posix=True, punctuation_chars=True))
    assert str(tmp_path / "-repo") in words and str(tmp_path / "-cache") in words
    assert not any(w.startswith("-") and w.endswith(("repo", "cache", "tree")) for w in words)


def test_bazel_user_root_follows_xdg_cache_home(monkeypatch):
    monkeypatch.setenv("HOME", "/home/u")
    assert preflight.bazel_user_root({}, "u") == Path("/home/u/.cache/bazel/_bazel_u")
    assert preflight.bazel_user_root({"XDG_CACHE_HOME": "/x c"}, "u") == Path("/x c/bazel/_bazel_u")


@pytest.mark.parametrize("xdg", ["", "relative/cache", "-x"])
def test_cache_home_ignores_an_xdg_cache_home_that_is_not_absolute(monkeypatch, xdg):
    monkeypatch.setenv("HOME", "/home/u")
    assert preflight.cache_home({"XDG_CACHE_HOME": xdg}) == Path("/home/u/.cache")


@pytest.mark.parametrize("entry", ["local = true", 'ci_only = ""', 'local = true\nci_only = "why"', "ci_only = 1"])
def test_job_entry_needs_a_reason_and_no_local(fixture_repo, entry):
    write_plan(fixture_repo, f'[[job]]\nid = "pull-ci.yml/lint"\n{entry}\n')
    write_pull_ci(fixture_repo, '[{name: Check, run: "true"}]')
    assert problems(fixture_repo) == [
        'pull-ci.yml/lint: a [[job]] entry needs a non-empty `ci_only = "reason"` and no `local`; jobs cannot be marked local'
    ]


def test_unknown_expression_in_working_directory_fails(fixture_repo):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n')
    write_pull_ci(fixture_repo, '[{name: Check, run: "true", working-directory: "${{ inputs.dir }}"}]')
    assert problems(fixture_repo) == ["pull-ci.yml/lint/Check working-directory: `${{ inputs.dir }}` has no local value"]


def test_failed_query_prints_a_command_that_can_be_pasted(tmp_path, monkeypatch):
    (tmp_path / ".bazelrc").write_text("test:ci --test_tag_filters=-a\n")
    monkeypatch.setattr(preflight.subprocess, "run", lambda *a, **k: subprocess_result(1))
    with pytest.raises(SystemExit) as stop:
        preflight.exclude_tests(tmp_path, {"t": "why"}, {}, "bazel")
    (command,) = re.findall(r"`(bazel query .*)` failed", str(stop.value))
    assert shlex.split(command)[:2] == ["bazel", "query"] and len(shlex.split(command)) == 3


def subprocess_result(rc):
    return collections.namedtuple("result", "returncode stdout stderr")(rc, "", "")


GIT_LOCATION = {"GIT_DIR": "/victim/.git", "GIT_WORK_TREE": "/victim", "GIT_INDEX_FILE": "/victim/.git/index",
                "GIT_COMMON_DIR": "/victim/.git", "GIT_OBJECT_DIRECTORY": "/victim/.git/objects"}
GIT_KEPT = {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.extraHeader", "GIT_CONFIG_VALUE_0": "x",
            "GIT_SSH_COMMAND": "ssh -i k", "SSH_AUTH_SOCK": "/agent", "GIT_AUTHOR_NAME": "caller"}


class FakeGit:
    """Records preflight's git calls and answers them as a healthy worktree at `tree` would."""

    def __init__(self, tmp_path, top=None):
        self.calls, self.tree = [], tmp_path / "cache/tree"
        self.gitdir = tmp_path / "repo/.git/worktrees/tree"
        self.top = top or self.tree

    def __call__(self, cmd, cwd=None, env=None, **kwargs):
        self.calls.append((cmd, cwd, os.environ if env is None else env))
        args, out = cmd[1:], ""
        if args[:2] == ["worktree", "add"]:
            (self.tree / ".git").parent.mkdir(parents=True, exist_ok=True)
            (self.tree / ".git").write_text(f"gitdir: {self.gitdir}\n")
            self.gitdir.mkdir(parents=True, exist_ok=True)
            (self.gitdir / "gitdir").write_text(f"{self.tree / '.git'}\n")
        out = {"merge-tree": "tree\n", "commit-tree": "merge\n"}.get(args[0], "")
        if args == ["rev-parse", "--show-toplevel"]:
            out = f"{self.top}\n"
        if args == ["rev-parse", "--absolute-git-dir"]:
            out = f"{self.gitdir}\n"
        return collections.namedtuple("done", "returncode stdout stderr")(0, out, "")

    def commands(self):
        return [cmd[1] for cmd, _, _ in self.calls]


def test_caller_git_location_never_reaches_preflight_git_but_config_and_auth_do(tmp_path, monkeypatch):
    for key, value in {**GIT_LOCATION, **GIT_KEPT}.items():
        monkeypatch.setenv(key, value)
    fake = FakeGit(tmp_path)
    monkeypatch.setattr(preflight.subprocess, "run", fake)
    repo, cache = tmp_path / "repo", tmp_path / "cache"
    preflight.prepare_tree(repo, cache, preflight.make_merge(repo, "base", "head"))
    preflight.untested(repo)
    preflight.resolve(repo, "origin/main", "HEAD")
    assert {"merge-tree", "commit-tree", "worktree", "checkout", "clean", "status", "fetch", "rev-parse"} <= set(fake.commands())
    for cmd, _cwd, env in fake.calls:
        assert not set(GIT_LOCATION) & set(env), cmd
        assert {k: env[k] for k in GIT_KEPT if k != "GIT_AUTHOR_NAME"} == {k: v for k, v in GIT_KEPT.items() if k != "GIT_AUTHOR_NAME"}
    (commit,) = [env for cmd, _, env in fake.calls if cmd[1] == "commit-tree"]
    assert commit["GIT_AUTHOR_NAME"] == "preflight" and commit["GIT_COMMITTER_DATE"] == "@0 +0000"
    assert [cwd for cmd, cwd, _ in fake.calls if cmd[1] in ("checkout", "clean")] == [cache / "tree"] * 2


def test_prepare_tree_never_prunes_other_worktrees(tmp_path, monkeypatch):
    fake = FakeGit(tmp_path)
    monkeypatch.setattr(preflight.subprocess, "run", fake)
    preflight.prepare_tree(tmp_path / "repo", tmp_path / "cache", "merge")
    preflight.prepare_tree(tmp_path / "repo", tmp_path / "cache", "merge")
    assert not any(cmd[1:3] == ["worktree", "prune"] for cmd, _, _ in fake.calls)


def test_symlink_at_cache_tree_is_refused_and_its_target_untouched(tmp_path, monkeypatch):
    other = tmp_path / "other"
    other.mkdir()
    (other / "keep.ign").write_text("x")
    (tmp_path / "cache").mkdir()
    (tmp_path / "cache/tree").symlink_to(other)
    fake = FakeGit(tmp_path)
    monkeypatch.setattr(preflight.subprocess, "run", fake)
    with pytest.raises(SystemExit, match="is a symlink"):
        preflight.prepare_tree(tmp_path / "repo", tmp_path / "cache", "merge")
    assert fake.calls == [] and (other / "keep.ign").read_text() == "x"
    with pytest.raises(SystemExit, match="is a symlink"):
        preflight.refuse_symlinks(tmp_path / "cache/tree")


def test_tree_that_git_resolves_elsewhere_is_not_checked_out_or_cleaned(tmp_path, monkeypatch):
    fake = FakeGit(tmp_path, top=tmp_path / "home")
    monkeypatch.setattr(preflight.subprocess, "run", fake)
    with pytest.raises(SystemExit, match="not touching it"):
        preflight.prepare_tree(tmp_path / "repo", tmp_path / "cache", "merge")
    assert not {"checkout", "clean"} & set(fake.commands())


def test_origin_base_is_read_from_remote_tracking_refs_in_full(tmp_path, monkeypatch):
    # A tag or local branch named origin/main must not stand in for the fetched branch.
    fake = FakeGit(tmp_path)
    monkeypatch.setattr(preflight.subprocess, "run", fake)
    preflight.resolve(tmp_path, "origin/main", "-x")
    preflight.resolve(tmp_path, "abc123", "HEAD")
    parsed = [cmd[2:] for cmd, _, _ in fake.calls if cmd[1] == "rev-parse"]
    assert parsed == [["--verify", "--end-of-options", "refs/remotes/origin/main^{commit}"],
                      ["--verify", "--end-of-options", "-x^{commit}"],
                      ["--verify", "--end-of-options", "abc123^{commit}"],
                      ["--verify", "--end-of-options", "HEAD^{commit}"]]


def test_a_job_entry_skips_every_step_level_check(fixture_repo):
    write_plan(fixture_repo, '[[job]]\nid = "pull-ci.yml/hosted"\nci_only = "hosted only"\n')
    (fixture_repo / ".github/workflows/pull-ci.yml").write_text(
        "jobs:\n  hosted:\n    defaults: {run: {shell: pwsh}}\n"
        "    steps: [{name: Same, run: a}, {name: Same, run: b}, {uses: some/action@v1}, {}]\n")
    local, ci_only, found = preflight.classify(fixture_repo, preflight.load_plan(fixture_repo))
    assert (local, ci_only, found) == ([], [("pull-ci.yml/hosted", "hosted only")], [])


@pytest.mark.parametrize(("run", "why"), [("echo ${{ github.sha ||\n  secrets.TOKEN }}", "secrets.TOKEN"), ("echo ${{ github.sha", "closing")])
def test_multiline_or_unclosed_expression_in_local_step_fails(fixture_repo, run, why):
    write_plan(fixture_repo, '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n')
    (fixture_repo / ".github/workflows/pull-ci.yml").write_text(
        "jobs:\n  lint:\n    steps:\n      - name: Check\n        run: " + repr(run).replace("'", '"') + "\n")
    (found,) = problems(fixture_repo)
    assert why in found


def test_github_env_overrides_job_env_and_yields_to_step_env(tmp_path, monkeypatch):
    seen = {}
    monkeypatch.setattr(preflight.subprocess, "run", lambda cmd, cwd, env: seen.update(env) or collections.namedtuple("d", "returncode")(0))
    ctx = {"values": {}, "drop_env": set(), "allow": {"PATH": ""}, "temp": tmp_path, "tree": tmp_path, "runner_env": {}}
    step = {"run": "true", "shell": "bash", "env": {"STEP": "step"}}
    preflight.run_step("s", "j", step, {"WF": "workflow"}, {"JOB": "job"}, ctx, {"WF": "earlier", "JOB": "earlier", "STEP": "earlier"}, [])
    assert (seen["WF"], seen["JOB"], seen["STEP"]) == ("earlier", "earlier", "step")


UNKNOWN = "${{ vars.NOPE }}"


def guard_and_run(tmp_path, monkeypatch, wenv, jenv, written, senv, drop=()):
    """(guard problems, the env run_step builds, or the Unsupported it raises) for one step."""
    step = {"run": "true", "shell": "bash", "env": senv}
    plan = {"expressions": {"github.sha": "x"}, "runner": {"drop_env": list(drop)}}
    found = preflight.check_expressions([("s", "j", step, wenv, jenv)], plan)
    seen = {}
    monkeypatch.setattr(preflight.subprocess, "run", lambda cmd, cwd, env: seen.update(env) or collections.namedtuple("d", "returncode")(0))
    ctx = {"values": {"github.sha": "x"}, "drop_env": set(drop), "allow": {"PATH": ""}, "temp": tmp_path, "tree": tmp_path, "runner_env": {}}
    try:
        preflight.run_step("s", "j", step, wenv, jenv, ctx, dict(written), [])
    except preflight.Unsupported as err:
        return found, err
    return found, seen


@pytest.mark.parametrize("layer", ["workflow", "job"])
def test_step_env_over_an_unknown_expression_passes_guard_and_run(tmp_path, monkeypatch, layer):
    wenv, jenv = ({"X": UNKNOWN}, {}) if layer == "workflow" else ({}, {"X": UNKNOWN})
    found, env = guard_and_run(tmp_path, monkeypatch, wenv, jenv, {}, {"X": "/tools"})
    assert found == [] and env["X"] == "/tools"


@pytest.mark.parametrize("workflow", ["static", "${{ github.sha }}"])
def test_github_env_value_wins_over_workflow_env_and_stays_literal(tmp_path, monkeypatch, workflow):
    found, env = guard_and_run(tmp_path, monkeypatch, {"X": workflow}, {}, {"X": "a ${{ written }}"}, {})
    assert found == [] and env["X"] == "a ${{ written }}"


def test_guard_is_stricter_than_the_run_for_a_value_github_env_replaces(tmp_path, monkeypatch):
    # The guard runs before any step writes GITHUB_ENV, so it still checks the workflow value.
    found, env = guard_and_run(tmp_path, monkeypatch, {"X": UNKNOWN}, {}, {"X": "written"}, {})
    assert len(found) == 1 and "vars.NOPE" in found[0]
    assert env["X"] == "written"


@pytest.mark.parametrize("layers", [({"X": UNKNOWN}, {}, {}), ({}, {"X": UNKNOWN}, {}), ({}, {}, {"X": UNKNOWN}),
                                    ({"X": "a"}, {}, {"X": UNKNOWN}), ({}, {"X": "a"}, {"X": UNKNOWN})])
def test_unknown_expression_in_the_winning_env_value_fails_closed(tmp_path, monkeypatch, layers):
    wenv, jenv, senv = layers
    found, env = guard_and_run(tmp_path, monkeypatch, wenv, jenv, {}, senv)
    assert len(found) == 1 and "vars.NOPE" in found[0] and isinstance(env, preflight.Unsupported)


def test_guard_without_problems_means_run_step_builds_the_env(tmp_path, monkeypatch):
    # Every combination of known, unknown and absent values in each layer, with and without drop_env.
    choices = [None, "${{ github.sha }}", UNKNOWN, "lit"]
    outcomes = set()
    for w, j, g, st, drop in itertools.product(choices, choices, [None, "lit"], choices, [(), ("X",)]):
        layers = [{"X": v} if v else {} for v in (w, j, g, st)]
        found, env = guard_and_run(tmp_path, monkeypatch, *layers, drop=drop)
        outcomes.add(bool(found))
        if not found:
            assert isinstance(env, dict), (w, j, g, st, drop, env)
    assert outcomes == {False, True}


@pytest.mark.parametrize("where", ["job", "workflow"])
def test_defaults_or_container_in_a_job_with_a_job_entry_is_ci_only(fixture_repo, where):
    write_plan(fixture_repo, '[[job]]\nid = "pull-ci.yml/hosted"\nci_only = "hosted only"\n')
    top = "defaults: {run: {shell: bash}}\n" if where == "workflow" else ""
    job = "    container: ubuntu\n" if where == "job" else ""
    (fixture_repo / ".github/workflows/pull-ci.yml").write_text(
        f"{top}jobs:\n  hosted:\n{job}    steps: [{{run: \"true\"}}]\n")
    local, ci_only, found = preflight.classify(fixture_repo, preflight.load_plan(fixture_repo))
    assert (local, ci_only, found) == ([], [("pull-ci.yml/hosted", "hosted only")], [])


@pytest.mark.parametrize("entry", ["", '[[step]]\nid = "pull-ci.yml/lint/Check"\nlocal = true\n',
                                   '[[job]]\nid = "pull-ci.yml/lint"\nlocal = true\n'])
def test_defaults_or_container_in_a_job_without_a_valid_job_entry_fails_closed(fixture_repo, entry):
    write_plan(fixture_repo, entry)
    (fixture_repo / ".github/workflows/pull-ci.yml").write_text(
        "jobs:\n  lint:\n    defaults: {run: {shell: bash}}\n    steps: [{name: Check, run: \"true\"}]\n")
    with pytest.raises(preflight.Unsupported, match="pull-ci.yml/lint: workflow or job defaults"):
        problems(fixture_repo)


def test_low_disk_fails_before_any_work(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(preflight.shutil, "disk_usage", lambda _: shutil_usage(free=2**30))
    with pytest.raises(SystemExit) as stop:
        preflight.check_disk([tmp_path / "missing/dir"], 40)
    assert "1.0 GiB free; this run needs about 40 GiB" in str(stop.value)
    assert f"Bazel output base ({tmp_path / 'missing/dir'})" in str(stop.value)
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


def test_tests_reserve_half_of_bazels_cores_by_default():
    line, note = preflight.test_cpu_reservation(None)
    assert line == "test:ci --default_test_resources=cpu=HOST_CPUS*.5\n"
    assert "each test reserves half of the cores Bazel sees" in note and "it leaves no test out" in note
    assert "~/.bazelrc overrides this" in note and "--local_test_jobs from any rc file still applies" in note


def test_explicit_test_cpus(monkeypatch):
    assert preflight.test_cpu_reservation(3) == (
        "test:ci --default_test_resources=cpu=3\n",
        preflight.test_cpu_reservation(3)[1])
    assert "each test reserves 3 cores" in preflight.test_cpu_reservation(3)[1]
    line, note = preflight.test_cpu_reservation(0)
    assert line == "" and "--test-cpus 0" in note
    monkeypatch.setattr(preflight.sys, "argv", ["preflight", "--test-cpus", "-1"])
    with pytest.raises(SystemExit) as stop:
        preflight.main()
    assert str(stop.value) == "preflight: --test-cpus must be 0 or more."


def test_runner_writes_replace_a_bazelrc_user_symlink_and_leave_its_target_alone(tmp_path, monkeypatch):
    # A merge can track .bazelrc.user as a symlink; preflight's two writes must not follow it.
    tree, outside = tmp_path / "tree", tmp_path / "home.bazelrc"
    tree.mkdir()
    outside.write_text("mine\n")
    (tree / ".bazelrc").write_text("test:ci --test_tag_filters=-external\n")
    (tree / ".bazelrc.user").symlink_to(outside)

    def fake_run(cmd, cwd, env, **kwargs):
        out = "" if "except attr(tags" in cmd[-1] and "exec_properties" in cmd[-1] else "//a:a_test\n"
        return collections.namedtuple("done", "returncode stdout stderr")(0, out, "")

    monkeypatch.setattr(preflight.subprocess, "run", fake_run)
    preflight.exclude_tests(tree, {"t": "why"}, {"PATH": "/usr/bin"}, "/bin-ci/bazel")
    preflight.write_own(tree / ".bazelrc.user", "test:ci --default_test_resources=cpu=2\n", append=True)
    assert outside.read_text() == "mine\n"
    assert not (tree / ".bazelrc.user").is_symlink()
    assert (tree / ".bazelrc.user").read_text() == "test:ci --test_tag_filters=-external,-t\ntest:ci --default_test_resources=cpu=2\n"


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory"])
def test_write_own_never_writes_through_what_was_at_the_path(tmp_path, kind):
    outside, path = tmp_path / "outside", tmp_path / "cache/warm"
    outside.write_text("keep")
    path.parent.mkdir()
    {"symlink": lambda: path.symlink_to(outside), "hardlink": lambda: os.link(outside, path), "directory": path.mkdir}[kind]()
    preflight.write_own(path, "x")
    assert outside.read_text() == "keep" and path.is_file() and not path.is_symlink() and path.read_text() == "x"


def test_lock_path_that_is_a_symlink_is_refused_and_its_target_untouched(tmp_path):
    outside = tmp_path / "outside"
    outside.write_text("keep")
    (tmp_path / "cache").mkdir()
    (tmp_path / "cache/lock").symlink_to(outside)
    with pytest.raises(SystemExit, match="not a regular file"):
        preflight.open_lock(tmp_path / "cache")
    assert outside.read_text() == "keep"


def test_lock_is_not_truncated_and_a_second_run_is_refused(tmp_path):
    (tmp_path / "lock").write_text("old")
    fd = preflight.open_lock(tmp_path)
    try:
        assert (tmp_path / "lock").read_text() == "old"
        with pytest.raises(SystemExit, match="another run is using"):
            preflight.open_lock(tmp_path)
    finally:
        os.close(fd)


def test_step_files_left_as_symlinks_are_replaced_not_written_through(tmp_path, monkeypatch):
    outside = tmp_path / "outside"
    outside.write_text("keep")
    temp = tmp_path / "runner-temp"
    temp.mkdir()
    for name in ("step.sh", "github_env.txt", "github_path.txt", "github_output.txt", "github_step_summary.txt"):
        (temp / name).symlink_to(outside)
    seen = {}
    monkeypatch.setattr(preflight.subprocess, "run", lambda cmd, cwd, env: seen.update(env) or collections.namedtuple("d", "returncode")(0))
    ctx = {"values": {}, "drop_env": set(), "allow": {"PATH": ""}, "temp": temp, "tree": tmp_path, "runner_env": {}}
    assert preflight.run_step("s", "j", {"run": "echo hi", "shell": "bash"}, {}, {}, ctx, {}, []) == 0
    assert outside.read_text() == "keep" and (temp / "step.sh").read_text() == "echo hi"
    assert not any(p.is_symlink() for p in temp.iterdir())
