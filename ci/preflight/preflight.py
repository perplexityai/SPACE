"""Run the required pull-request CI steps locally, from the workflow files.

`bazel run //ci/preflight -- [--base origin/main]` builds the merge of HEAD
with its base, as Pull CI does, in a separate worktree, and runs there each
step that steps.toml marks `local`, with the step's own `run:` script read
from that merge's workflow files. Nothing here restates a CI command, so a
change to a workflow changes this run too. Every other step is `ci_only`
with a reason, printed at the end of a run that gets as far as its steps.
preflight_test.py fails when a step in a required job has no entry.
"""

from __future__ import annotations

import argparse
import fcntl
import fnmatch
import getpass
import hashlib
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import yaml

OWN = Path(__file__).resolve().parents[2]  # the checkout this copy runs from
ROOTS = (".github/workflows/pull-ci.yml", ".github/workflows/merge-queue-ci.yml")
EXPR = re.compile(r"\$\{\{\s*(.*?)\s*\}\}", re.S)
SHELLS = {"bash": ["bash", "--noprofile", "--norc", "-eo", "pipefail"], None: ["bash", "-e"]}


def matches(name: str, patterns) -> bool:
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


def clean_env(allow) -> dict:
    """Only the caller's variables that steps.toml [runner.allow_env] names, as on a fresh CI runner."""
    return {k: v for k, v in os.environ.items() if matches(k, allow)}


class Unsupported(Exception):
    pass


def steps_of(repo: Path, covered=frozenset()):
    """Yields (step id, job id, step) for every step reachable from ROOTS, in file order.

    A step is named by its `name:`, else its `uses:`, else its `id:`, else the
    first line of its script. A job in `covered` (a valid [[job]] ci_only
    entry) or one that calls a workflow in another repository is yielded once,
    with step None, and is not parsed further."""
    seen = set()

    def walk(rel):
        if rel in seen:
            return
        seen.add(rel)
        doc = yaml.safe_load((repo / rel).read_text())
        name = Path(rel).name
        for job_id, job in doc["jobs"].items():
            if job.get("uses", "").startswith("./"):
                yield from walk(job["uses"][2:])
                continue
            if f"{name}/{job_id}" in covered or "uses" in job:
                yield f"{name}/{job_id}", f"{name}/{job_id}", None, {}, {}
                continue
            if "defaults" in job or "container" in job or "defaults" in doc:
                raise Unsupported(f"{name}/{job_id}: workflow or job defaults, or a job container")
            for step in job.get("steps", []):
                label = step.get("name") or step.get("uses") or step.get("id") or step["run"].strip().splitlines()[0]
                yield f"{name}/{job_id}/{label}", f"{name}/{job_id}", step, doc.get("env", {}), job.get("env", {})

    for root in ROOTS:
        yield from walk(root)


def load_plan(repo: Path) -> dict:
    return tomllib.loads((repo / "ci/preflight/steps.toml").read_text())


def classify(repo: Path, plan: dict):
    """Returns (local steps in plan order, ci_only (id, reason) list, problems)."""
    by_step = {s["id"]: s for s in plan.get("step", [])}
    by_job = {j["id"]: j.get("ci_only") for j in plan.get("job", [])}
    ids = [e["id"] for e in plan.get("step", []) + plan.get("job", [])]
    problems = [f"{i}: steps.toml lists it more than once" for i in sorted({i for i in ids if ids.count(i) > 1})]
    invalid = [j["id"] for j in plan.get("job", []) if "local" in j or not isinstance(j.get("ci_only"), str) or not j["ci_only"].strip()]
    problems += [f"{i}: a [[job]] entry needs a non-empty `ci_only = \"reason\"` and no `local`; jobs cannot be marked local" for i in invalid]
    seen = set()
    uses = plan.get("uses", {})
    local, ci_only, used = {}, [], set()
    order = {}
    for sid, job, step, wenv, jenv in steps_of(repo, frozenset(by_job) - set(invalid)):
        if sid in seen:
            problems.append(f"{sid}: two steps in this job have the same name; give one a distinct `name:`")
        seen.add(sid)
        if step is None:
            if job in by_job:
                ci_only.append((job, by_job[job]))
                used.add(job)
            else:
                problems.append(f"{job}: calls a workflow in another repository, which cannot run locally; "
                                "give it a [[job]] entry with a ci_only reason in ci/preflight/steps.toml")
        elif sid in by_step:
            used.add(sid)
            entry = by_step[sid]
            if (entry.get("local") is True) == bool(entry.get("ci_only")):
                problems.append(f"{sid}: steps.toml must give exactly one of `local = true` or `ci_only = \"reason\"`")
            elif entry.get("local") is True and "uses" not in step:
                local[sid] = (job, step, wenv, jenv)
                order.setdefault(job, []).append(sid)
            elif entry.get("ci_only"):
                ci_only.append((sid, entry["ci_only"]))
            else:
                problems.append(f"{sid}: a `uses:` step cannot run locally; mark it ci_only")
        elif job in by_job:
            if job not in used:
                ci_only.append((job, by_job[job]))
            used.add(job)
        elif "uses" in step and any(step["uses"].startswith(p) for p in uses):
            pass
        else:
            problems.append(f"{sid}: no entry in ci/preflight/steps.toml (mark it local or ci_only with a reason)")
    for key in list(by_step) + list(by_job):
        if key not in used:
            problems.append(f"{key}: steps.toml names a step or job that no required workflow has")
    planned = [s["id"] for s in plan.get("step", []) if s.get("local") is True and s["id"] in local]
    for job, ids in order.items():
        if [i for i in planned if i in ids] != ids:
            problems.append(f"{job}: steps.toml lists its local steps out of workflow order")
    return [(sid, *local[sid]) for sid in planned], ci_only, problems


def check_expressions(local, plan: dict) -> list:
    """Problems that would stop a local step before it runs: unknown `${{ }}` or shell."""
    values, drop, problems = dict.fromkeys(plan["expressions"], ""), set(plan["runner"]["drop_env"]), []
    for sid, _job, step, wenv, jenv in local:
        try:
            # Nothing is written to GITHUB_ENV before the run, so this checks at least every value the run expands.
            for key, (value, literal) in effective_env(wenv, jenv, {}, step.get("env", {}), drop).items():
                if not literal:
                    expand(value, values, f"{sid} env {key}")
            expand(step["run"], values, sid)
            expand(step.get("working-directory", "."), values, f"{sid} working-directory")
            if step.get("shell") not in SHELLS:
                raise Unsupported(f"{sid}: shell {step.get('shell')!r}")
        except Unsupported as err:
            problems.append(str(err))
    return problems


def effective_env(wenv: dict, jenv: dict, written: dict, senv: dict, drop) -> dict:
    """{name: (value, literal)} for a step, as on a runner: workflow and job `env:`, then
    what earlier steps wrote to GITHUB_ENV, then the step's own `env:`, each overriding
    the one before. drop_env names are skipped in the workflow layers only. Values
    written to GITHUB_ENV are literal; the others still need expanding."""
    env = {}
    for literal, layer in ((False, wenv), (False, jenv), (True, written), (False, senv)):
        for key, value in layer.items():
            if literal or key not in drop:
                env[key] = (value, literal)
    return env


def expand(text: str, values: dict, where: str) -> str:
    def one(match):
        if match.group(1) not in values:
            raise Unsupported(f"{where}: `${{{{ {match.group(1)} }}}}` has no local value")
        return values[match.group(1)]

    if "${{" in EXPR.sub("", str(text)):
        raise Unsupported(f"{where}: a `${{{{` without its closing `}}}}`")
    return EXPR.sub(one, str(text))


def read_env_file(path: Path) -> dict:
    out, lines = {}, path.read_text().splitlines() if path.exists() else []
    while lines:
        line = lines.pop(0)
        if "<<" in line and ("=" not in line or line.index("<<") < line.index("=")):
            key, end = line.split("<<", 1)
            body = []
            while lines and lines[0] != end:
                body.append(lines.pop(0))
            lines and lines.pop(0)
            out[key] = "\n".join(body)
        elif "=" in line:
            key, value = line.split("=", 1)
            out[key] = value
    write_own(path, "")
    return out


# Repository-location variables, as a git hook exports them, that would point
# preflight's own git calls at another repository, index or object store:
# `git rev-parse --local-env-vars` (git 2.53) without its config entries, plus
# GIT_NAMESPACE. Config, auth and identity variables are kept, for the fetch.
GIT_LOCATION = {"GIT_DIR", "GIT_WORK_TREE", "GIT_IMPLICIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
                "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_GRAFT_FILE",
                "GIT_NO_REPLACE_OBJECTS", "GIT_REPLACE_REF_BASE", "GIT_PREFIX", "GIT_SHALLOW_FILE", "GIT_NAMESPACE"}


def git_env(extra=None) -> dict:
    env = {k: v for k, v in os.environ.items() if k not in GIT_LOCATION}
    return {**env, **(extra or {})}


def git(*args, cwd=None, extra=None) -> str:
    return subprocess.run(["git", *args], cwd=cwd, env=git_env(extra), check=True, text=True, capture_output=True).stdout.strip()


def resolve(repo: Path, base: str, head: str) -> tuple:
    """(base, head) commit SHAs. An origin/<branch> base is fetched and read
    from refs/remotes in full, so a tag or local branch of that name cannot
    stand in for it."""
    if base.startswith("origin/"):
        branch = base.removeprefix("origin/")
        git("fetch", "--no-tags", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}", cwd=repo)
        base = f"refs/remotes/origin/{branch}"
    return tuple(git("rev-parse", "--verify", "--end-of-options", f"{rev}^{{commit}}", cwd=repo) for rev in (base, head))


def untested(repo: Path) -> list:
    """Lines naming files the run does not test: it tests the committed head, as CI does."""
    out = subprocess.run(["git", "status", "--porcelain", "-z", "--untracked-files=all", "--no-renames"], cwd=repo, env=git_env(), check=True, text=True, capture_output=True).stdout
    status = [line for line in out.split("\0") if line]
    groups = {"tracked files with uncommitted changes": [l[3:] for l in status if not l.startswith("??")],
              "untracked files not ignored by git": [l[3:] for l in status if l.startswith("??")]}
    return [f"preflight: {len(files)} {kind}, not tested (only the committed head is): "
            + ", ".join(files[:10]) + (" ..." if len(files) > 10 else "")
            for kind, files in groups.items() if files]


def check_disk(paths, need_gb: int):
    """Exits before any work when a filesystem the run writes to has less than need_gb free."""
    for path in paths:
        while not path.exists():
            path = path.parent
        free = shutil.disk_usage(path).free / 2**30
        if free < need_gb:
            sys.exit(f"preflight: {path} has {free:.1f} GiB free; this run needs about {need_gb} GiB "
                     f"for its worktree, runner temp and Bazel output base ({', '.join(map(str, paths))}). "
                     "Free space there, for example with `bazel clean --expunge` in checkouts you no longer build, or "
                     "run from a machine whose home disk has room, then rerun.")


def find_bazel(environ) -> str:
    """The Bazel the run and its steps call, or "" when there is none.

    Bazelisk runs the real Bazel with that Bazel's directory put first on
    PATH and its own path in BAZELISK. Left alone, every `bazel` the run calls
    would be the outer checkout's Bazel, not the one the merge pins in
    .bazelversion, so that directory is removed again and bazelisk is used."""
    bazelisk, entries = environ.get("BAZELISK", ""), environ.get("PATH", "").split(os.pathsep)
    if bazelisk and os.path.isfile(bazelisk) and os.access(bazelisk, os.X_OK) and Path(entries[0], "bazel").exists():
        environ["PATH"] = os.pathsep.join(entries[1:])
        return bazelisk
    return shutil.which("bazel") or ""


def need_tools(*tools):
    for tool in tools:
        if not shutil.which(tool):
            sys.exit(f"preflight: CI steps call `{tool}`, which is not on PATH.")


def check_tools(tree: Path, allow, bazel: str):
    need_tools("git", "jq", "python3")
    want = (tree / ".bazelversion").read_text().strip()
    env = clean_env(allow)
    got = subprocess.run([bazel, "--version"], cwd=tree, env=env, text=True, capture_output=True).stdout.split()[-1:]
    if got != [want]:
        sys.exit(f"preflight: CI pins Bazel {want} (.bazelversion); `{bazel} --version` in {tree} "
                 f"prints {got}. Put bazelisk first on PATH as `bazel`.")


def tag_re(names) -> str:
    """A `bazel query` attr() regex matching one of `names` as a whole tag in "[a, b]"."""
    return "[\\[ ](" + "|".join(map(re.escape, names)) + ")[,\\]]"


def exclude_tests(tree: Path, tags: dict, env: dict, bazel: str) -> list:
    """Adds `tags` to the CI test filter in the worktree; returns (tag, count, reason).

    Fails closed when a tag matches no test, or when a test asks for a CI
    executor (test exec_properties, a `*-rbe` tag, the node fixture) and
    carries none of the tags. `bazel` is CI's wrapper, so queries use the same
    repository cache and Go proxy fallback as the steps."""
    found = re.findall(r"^test:ci --test_tag_filters=(\S+)$", (tree / ".bazelrc").read_text(), re.M)
    if len(found) != 1:
        sys.exit("preflight: .bazelrc has no single `test:ci --test_tag_filters=` line to extend; failing closed.")
    write_own(tree / ".bazelrc.user", f"test:ci --test_tag_filters={found[0]},{','.join('-' + t for t in tags)}\n")
    let = f'let t = kind(".*_test rule", //...) except attr(tags, "{tag_re(["manual"])}", //...) in '
    queries = {tag: f'attr(tags, "{tag_re([tag])}", $t)' for tag in tags}
    queries[None] = (f'(attr(exec_properties, "test[.]", $t) + attr(tags, "-rbe[,\\]]", $t) + attr(args, "--node-fixture", $t))'
                     f' except attr(tags, "{tag_re(tags)}", $t)')
    counts = {}
    for tag, query in queries.items():
        out = subprocess.run([bazel, "query", "--output=label", let + query], cwd=tree, env=env, text=True, capture_output=True)
        if out.returncode != 0:
            sys.exit(f"preflight: `bazel query '{let + query}'` failed; failing closed.\n{out.stderr[-2000:]}")
        counts[tag] = out.stdout.split()
    if unlisted := counts.pop(None):
        sys.exit("preflight: these tests need a CI executor but no [exclude_test_tags] entry covers them; "
                 "add their tag to ci/preflight/steps.toml with a reason:\n  " + "\n  ".join(unlisted))
    if empty := [tag for tag, labels in counts.items() if not labels]:
        sys.exit(f"preflight: [exclude_test_tags] {empty} match no test; remove them from ci/preflight/steps.toml.")
    return [(tag, len(counts[tag]), tags[tag]) for tag in tags]


def test_cpu_reservation(requested):
    """The `.bazelrc.user` line for how many cores each test action reserves, and the line to print.

    CI runs each test on its own remote executor. Here every test shares one
    machine with the other tests and with compile actions, and load-sensitive
    tests time out or lose races. Reserving cores for each test lowers how
    many actions run beside it; it leaves no test out, and CI's attempts apply.
    By default Bazel's own core count decides (HOST_CPUS, which follows the
    cgroup CPU quota). Bazel reads ~/.bazelrc after the worktree's
    .bazelrc.user, so a `test:ci --default_test_resources` line there wins."""
    if requested == 0:
        return "", ("preflight: test concurrency: Bazel's default of 1 core per test (--test-cpus 0); "
                    "--local_test_jobs from any rc file still applies.")
    value, what = ("HOST_CPUS*.5", "half of the cores Bazel sees") if requested is None else (str(requested), f"{requested} cores")
    return (f"test:ci --default_test_resources=cpu={value}\n",
            f"preflight: test concurrency: each test reserves {what} (test:ci --default_test_resources=cpu={value}), "
            "so fewer actions run beside it, since CI gives each test its own executor; it leaves no test out, and CI's attempts apply. "
            "--test-cpus N sets N cores, 0 adds nothing; a test:ci --default_test_resources line in ~/.bazelrc overrides this, "
            "and --local_test_jobs from any rc file still applies.")


def make_merge(repo: Path, base: str, head: str) -> str:
    result = subprocess.run(["git", "merge-tree", "--write-tree", base, head], cwd=repo, env=git_env(), text=True, capture_output=True)
    if result.returncode != 0:
        sys.exit(f"preflight: {head} does not merge cleanly with {base}; CI cannot test it either.\n{result.stdout}")
    ident = {"GIT_AUTHOR_NAME": "preflight", "GIT_AUTHOR_EMAIL": "preflight@localhost",
             "GIT_COMMITTER_NAME": "preflight", "GIT_COMMITTER_EMAIL": "preflight@localhost",
             "GIT_AUTHOR_DATE": "@0 +0000", "GIT_COMMITTER_DATE": "@0 +0000"}
    tree = result.stdout.split()[0]
    return git("commit-tree", tree, "-p", base, "-p", head, "-m", f"Merge {head} into {base}", cwd=repo, extra=ident)


def write_own(path: Path, text: str, append: bool = False):
    """Writes a file preflight itself owns. Anything else at `path` (a symlink, a
    directory, a hard link) is removed first, and the open refuses a symlink that
    appears after that, so the write never lands outside the cache or worktree."""
    if path.is_symlink() or (path.exists() and (not path.is_file() or path.stat().st_nlink > 1)):
        shutil.rmtree(path) if path.is_dir() and not path.is_symlink() else path.unlink()
    flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | (os.O_APPEND if append else os.O_TRUNC)
    with os.fdopen(os.open(path, flags, 0o644), "w") as out:
        out.write(text)


def open_lock(cache: Path) -> int:
    path = cache / "lock"
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o644)
    except OSError:
        fd = None
    if fd is None or not stat.S_ISREG(os.fstat(fd).st_mode):
        sys.exit(f"preflight: {path} is not a regular file (a symlink?); not using it. Remove it and rerun.")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"preflight: another run is using {cache}; wait for it to finish.")
    return fd


def refuse_symlinks(*paths):
    for path in paths:
        if path.is_symlink():
            sys.exit(f"preflight: {path} is a symlink; preflight writes and deletes there, so it uses only a real "
                     "directory. Remove the link and rerun.")


def check_own_worktree(tree: Path):
    """Exits, touching nothing, unless git in `tree` is the worktree at `tree` itself."""
    try:
        top = git("rev-parse", "--show-toplevel", cwd=tree)
        gitdir = Path(git("rev-parse", "--absolute-git-dir", cwd=tree))
        backlink = (gitdir / "gitdir").read_text().strip()
    except (subprocess.CalledProcessError, OSError):
        top, gitdir, backlink = "?", "?", "?"
    if os.path.realpath(top) != os.path.realpath(tree) or os.path.realpath(backlink) != os.path.realpath(tree / ".git"):
        sys.exit(f"preflight: git in {tree} resolves to {top} (git dir {gitdir}), not to that worktree; "
                 "not touching it. Remove it with the clean command above and rerun.")


def prepare_tree(repo: Path, cache: Path, merge: str) -> Path:
    tree = cache / "tree"
    refuse_symlinks(cache, tree)
    listed = git("worktree", "list", "--porcelain", cwd=repo)
    if f"worktree {tree}" not in listed.splitlines() or not (tree / ".git").exists():
        if tree.exists():
            shutil.rmtree(tree)
        # --force also takes over this path's own stale registration; other worktrees are left alone.
        git("worktree", "add", "--detach", "--force", str(tree), merge, cwd=repo)
    check_own_worktree(tree)
    git("checkout", "--detach", "--force", merge, cwd=tree)
    git("clean", "-ffdxq", cwd=tree)
    return tree


def is_warm(cache: Path, output_base: Path) -> bool:
    """Only a run that reached the last local step writes `warm`; an expunged output base undoes it."""
    return (cache / "warm").exists() and output_base.exists()


def reached_last_step(local, ran, failed) -> bool:
    """True once the last local step (Build and test) ran, passed or not."""
    return bool(local) and (len(ran) == len(local) or failed == local[-1][0])


def run_step(sid, job, step, wenv, jenv, ctx, job_env, job_path) -> int:
    values = ctx["values"]
    env = clean_env(ctx["allow"])
    for key, (value, literal) in effective_env(wenv, jenv, job_env, step.get("env", {}), ctx["drop_env"]).items():
        env[key] = value if literal else expand(value, values, f"{sid} env {key}")
    env["PATH"] = os.pathsep.join(job_path + [env["PATH"]])
    files = {k: ctx["temp"] / f"{k.lower()}.txt" for k in ("GITHUB_ENV", "GITHUB_PATH", "GITHUB_OUTPUT", "GITHUB_STEP_SUMMARY")}
    for key, path in files.items():
        write_own(path, "")
        env[key] = str(path)
    env.update(ctx["runner_env"])
    shell = step.get("shell")
    if shell not in SHELLS:
        raise Unsupported(f"{sid}: shell {shell!r}")
    script = ctx["temp"] / "step.sh"
    write_own(script, expand(step["run"], values, sid))
    cwd = ctx["tree"] / expand(step.get("working-directory", "."), values, sid)
    print(f"\n=== {sid}", flush=True)
    started = time.monotonic()
    rc = subprocess.run([*SHELLS[shell], str(script)], cwd=cwd, env=env).returncode
    print(f"=== {sid}: exit {rc} after {time.monotonic() - started:.0f}s", flush=True)
    job_env.update(read_env_file(files["GITHUB_ENV"]))
    job_path[:0] = [p for p in files["GITHUB_PATH"].read_text().splitlines()[::-1] if p]
    for key, value in read_env_file(files["GITHUB_OUTPUT"]).items():
        print(f"    output {key}={value}")
    return rc


def clean_command(repo: Path, cache: Path) -> str:
    """The printed command that removes this run's worktree, cache and Bazel output base; it works from any directory."""
    repo, cache = Path(repo).absolute(), Path(cache).absolute()
    repo, tree, cache = shlex.quote(str(repo)), shlex.quote(str(cache / "tree")), shlex.quote(str(cache))
    return f"(cd -- {tree} && bazel clean --expunge); git -C {repo} worktree remove --force -- {tree}; rm -rf -- {cache}"


def cache_home(environ) -> Path:
    """$XDG_CACHE_HOME, or ~/.cache when it is unset, empty or not absolute (as the XDG spec says)."""
    xdg = environ.get("XDG_CACHE_HOME", "")
    return Path(xdg) if os.path.isabs(xdg) else Path.home() / ".cache"


def bazel_user_root(environ, user: str) -> Path:
    """Bazel's default output user root: $XDG_CACHE_HOME/bazel when set, else ~/.cache/bazel."""
    return cache_home(environ) / "bazel" / f"_bazel_{user}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base", default="origin/main", help="branch or commit the PR targets (default origin/main); an origin/<branch> is fetched first, a commit SHA is used as is")
    parser.add_argument("--head", default="HEAD", help="commit to test (default HEAD); uncommitted changes are not tested, as in CI")
    parser.add_argument("--test-cpus", type=int, default=None, metavar="N", help="cores each test reserves (default: half of the cores Bazel sees; 0 for Bazel's default of 1)")
    args = parser.parse_args()
    if args.test_cpus is not None and args.test_cpus < 0:
        sys.exit("preflight: --test-cpus must be 0 or more.")
    if not (bazel := find_bazel(os.environ)):
        sys.exit("preflight: CI steps call `bazel`, which is not on PATH.")
    need_tools("git", "jq", "python3")
    repo = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY") or git("rev-parse", "--show-toplevel"))
    base, head = resolve(repo, args.base, args.head)
    for line in untested(repo):
        print(line)
    cache = cache_home(os.environ) / "space-preflight" / hashlib.sha256(str(repo).encode()).hexdigest()[:12]
    print(f"preflight: cache {cache} (worktree, runner temp); its Bazel output base is `bazel info output_base` in {cache / 'tree'}.\n"
          f"preflight: to clean, when no run is using it: {clean_command(repo, cache)}\n"
          "preflight: that also removes the lock, so do not start a run while it works.")
    refuse_symlinks(cache)
    cache.mkdir(parents=True, exist_ok=True)
    lock = open_lock(cache)  # held until preflight exits
    runner = load_plan(OWN)["runner"]
    user_root = bazel_user_root(os.environ, getpass.getuser())
    output_base = user_root / hashlib.md5(str(cache / "tree").encode()).hexdigest()
    check_disk([cache, user_root], runner["warm_free_gb" if is_warm(cache, output_base) else "cold_free_gb"])
    merge = make_merge(repo, base, head)
    tree = prepare_tree(repo, cache, merge)
    print(f"preflight: base {args.base} = {base}\npreflight: head {head}\npreflight: merge {merge} in {tree}")
    # A merge that predates this tool has no steps.toml; use the running copy's.
    plan = load_plan(tree if (tree / "ci/preflight/steps.toml").exists() else OWN)
    allow = plan["runner"]["allow_env"]
    if dropped := sorted(k for k in os.environ if not matches(k, allow) and matches(k, plan["runner"]["notable_env"])):
        print(f"preflight: not passed to CI steps, as on a CI runner (they change what checks do): {', '.join(dropped)}")
    check_tools(tree, allow, bazel)
    local, ci_only, problems = classify(tree, plan)
    problems += check_expressions(local, plan)
    if problems:
        print("preflight: ci/preflight/steps.toml does not match the workflows:\n  " + "\n  ".join(problems))
        return 1
    temp = cache / "runner-temp"
    refuse_symlinks(temp)
    for child in temp.glob("*") if temp.exists() else []:
        if child.name not in plan["runner"]["keep"]:
            shutil.rmtree(child) if child.is_dir() and not child.is_symlink() else child.unlink()
    temp.mkdir(exist_ok=True)
    values = {k: v.format(base=base, head=head, merge=merge, temp=temp, tree=tree, draft="false")
              for k, v in plan["expressions"].items()}
    runner_env = {k: v.format(base=base, head=head, merge=merge, temp=temp, tree=tree) for k, v in plan["runner"]["env"].items()}
    ctx = {"values": values, "drop_env": set(plan["runner"]["drop_env"]), "allow": allow, "temp": temp, "tree": tree, "runner_env": runner_env}
    ci_bin = temp / "space-ci-bin"
    ci_bin.mkdir(exist_ok=True)
    (ci_bin / "bazel").symlink_to(tree / "tools/ci/bazel.sh")
    runner_env["BAZEL_REAL"] = bazel
    excluded = exclude_tests(tree, plan["exclude_test_tags"], {**clean_env(allow), **runner_env}, str(ci_bin / "bazel"))
    cap, cap_note = test_cpu_reservation(args.test_cpus)
    write_own(tree / ".bazelrc.user", cap, append=True)
    print(cap_note)
    failed, ran, envs = None, [], {}
    try:
        for sid, job, step, wenv, jenv in local:
            job_env, job_path = envs.setdefault(job, ({}, [str(ci_bin)]))
            if run_step(sid, job, step, wenv, jenv, ctx, job_env, job_path) != 0:
                failed = sid
                break
            ran.append(sid)
        if reached_last_step(local, ran, failed):
            write_own(cache / "warm", "")
    except Unsupported as err:
        print(f"preflight: {err}; failing closed")
        failed = sid
    print(f"\npreflight: base {base}, head {head}, merge {merge}")
    print(f"preflight: {len(ran)} of {len(local)} local steps passed")
    print("preflight: not run here, CI only:")
    for sid, reason in ci_only:
        print(f"  - {sid}: {reason}")
    for tag, count, reason in excluded:
        print(f"  - {count} tests tagged {tag}: execution excluded locally, included in CI: {reason}")
    for prefix, reason in plan["uses"].items():
        print(f"  - every `uses: {prefix}...` step: {reason}")
    if failed:
        print(f"preflight: FAILED at local step {failed} (CI job {failed.rsplit('/', 1)[0]} runs this step).")
        print("preflight: steps after it did not run.")
        return 1
    if not ran:
        print("preflight: no step ran; failing.")
    return 0 if ran else 1


if __name__ == "__main__":
    sys.exit(main())
