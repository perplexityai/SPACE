"""Run the required pull-request CI steps locally, from the workflow files.

`bazel run //ci/preflight -- [--base origin/main]` builds the merge of HEAD
with its base, as Pull CI does, in a separate worktree, and runs there each
step that steps.toml marks `local`, with the step's own `run:` script read
from that merge's workflow files. Nothing here restates a CI command, so a
change to a workflow changes this run too. Steps that need what a uid-1000
machine does not have are `ci_only`, and every run prints them with their
reasons. preflight_test.py fails when a step in a required job has no entry.
"""

from __future__ import annotations

import argparse
import fcntl
import fnmatch
import getpass
import hashlib
import os
import re
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import yaml

OWN = Path(__file__).resolve().parents[2]  # the checkout this copy runs from
ROOTS = (".github/workflows/pull-ci.yml", ".github/workflows/merge-queue-ci.yml")
EXPR = re.compile(r"\$\{\{\s*(.*?)\s*\}\}")
SHELLS = {"bash": ["bash", "--noprofile", "--norc", "-eo", "pipefail"], None: ["bash", "-e"]}


def matches(name: str, patterns) -> bool:
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


def clean_env(allow) -> dict:
    """Only the caller's variables that steps.toml [runner.allow_env] names, as on a fresh CI runner."""
    return {k: v for k, v in os.environ.items() if matches(k, allow)}


class Unsupported(Exception):
    pass


def steps_of(repo: Path):
    """Yields (step id, job id, step) for every step reachable from ROOTS, in file order."""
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
            if "defaults" in job or "container" in job:
                raise Unsupported(f"{name}/{job_id}: job defaults or container")
            for step in job.get("steps", []):
                label = step.get("name") or step.get("uses") or step["run"].strip().splitlines()[0]
                yield f"{name}/{job_id}/{label}", f"{name}/{job_id}", step, doc.get("env", {}), job.get("env", {})

    for root in ROOTS:
        yield from walk(root)


def load_plan(repo: Path) -> dict:
    return tomllib.loads((repo / "ci/preflight/steps.toml").read_text())


def classify(repo: Path, plan: dict):
    """Returns (local steps in plan order, ci_only (id, reason) list, problems)."""
    by_step = {s["id"]: s for s in plan.get("step", [])}
    by_job = {j["id"]: j["ci_only"] for j in plan.get("job", [])}
    ids = [e["id"] for e in plan.get("step", []) + plan.get("job", [])]
    problems = [f"{i}: steps.toml lists it more than once" for i in sorted({i for i in ids if ids.count(i) > 1})]
    seen = set()
    uses = plan.get("uses", {})
    local, ci_only, used = {}, [], set()
    order = {}
    for sid, job, step, wenv, jenv in steps_of(repo):
        if sid in seen:
            problems.append(f"{sid}: two steps in this job have the same name; give one a distinct `name:`")
        seen.add(sid)
        if sid in by_step:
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
            for key, value in {**wenv, **jenv, **step.get("env", {})}.items():
                if key not in drop:
                    expand(value, values, f"{sid} env {key}")
            expand(step["run"], values, sid)
            if step.get("shell") not in SHELLS:
                raise Unsupported(f"{sid}: shell {step.get('shell')!r}")
        except Unsupported as err:
            problems.append(str(err))
    return problems


def expand(text: str, values: dict, where: str) -> str:
    def one(match):
        if match.group(1) not in values:
            raise Unsupported(f"{where}: `${{{{ {match.group(1)} }}}}` has no local value")
        return values[match.group(1)]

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
    path.write_text("")
    return out


def git(*args, cwd=None, env=None) -> str:
    return subprocess.run(["git", *args], cwd=cwd, env=env, check=True, text=True, capture_output=True).stdout.strip()


def untested(repo: Path) -> list:
    """Lines naming files the run does not test: it tests the committed head, as CI does."""
    out = subprocess.run(["git", "status", "--porcelain", "-z", "--untracked-files=all", "--no-renames"], cwd=repo, check=True, text=True, capture_output=True).stdout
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
                     "for its worktree, runner temp and Bazel output base (~/.cache/space-preflight, ~/.cache/bazel). "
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
    (tree / ".bazelrc.user").write_text(f"test:ci --test_tag_filters={found[0]},{','.join('-' + t for t in tags)}\n")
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


def usable_cores(cpu_max=Path("/sys/fs/cgroup/cpu.max")) -> int:
    """Cores this process may use: its CPU affinity, lowered by a cgroup v2 quota if one is set."""
    cores = len(os.sched_getaffinity(0))
    quota, period = (cpu_max.read_text().split() + ["", ""])[:2] if cpu_max.exists() else ("max", "")
    if quota != "max" and quota.isdigit() and period.isdigit() and int(period):
        cores = min(cores, max(1, -(-int(quota) // int(period))))
    return cores


def test_cpu_reservation(requested, cores: int, home_rc: Path):
    """The `.bazelrc.user` line for how many cores each test action reserves, and the line to print.

    CI runs each test on its own remote executor. Here every test shares one
    machine with the other tests and with compile actions, and load-sensitive
    tests time out or lose races. Reserving cores for each test lowers how
    many actions run beside it; every test still runs, with CI's attempts.
    `--test-cpus N` sets it, 0 leaves Bazel's default (1), and a
    default_test_resources or local_test_jobs in ~/.bazelrc wins."""
    if requested is None and home_rc.exists() and re.search(r"default_test_resources|local_test_jobs", home_rc.read_text()):
        return "", f"preflight: test concurrency: as set in {home_rc} (nothing added)"
    cpus = max(1, cores // 2) if requested is None else min(requested, cores)
    if cpus == 0:
        return "", "preflight: test concurrency: Bazel's default, 1 core per test (--test-cpus 0)"
    return (f"test:ci --default_test_resources=cpu={cpus}\n",
            f"preflight: test concurrency: each test reserves {cpus} of {cores} cores, so fewer actions run beside it "
            "(CI gives each test its own executor); every test still runs, with CI's attempts. "
            "Change it with --test-cpus N, or 0 for Bazel's default.")


def make_merge(repo: Path, base: str, head: str) -> str:
    result = subprocess.run(["git", "merge-tree", "--write-tree", base, head], cwd=repo, text=True, capture_output=True)
    if result.returncode != 0:
        sys.exit(f"preflight: {head} does not merge cleanly with {base}; CI cannot test it either.\n{result.stdout}")
    ident = {"GIT_AUTHOR_NAME": "preflight", "GIT_AUTHOR_EMAIL": "preflight@localhost",
             "GIT_COMMITTER_NAME": "preflight", "GIT_COMMITTER_EMAIL": "preflight@localhost",
             "GIT_AUTHOR_DATE": "@0 +0000", "GIT_COMMITTER_DATE": "@0 +0000"}
    env = dict(os.environ, **ident)
    tree = result.stdout.split()[0]
    return git("commit-tree", tree, "-p", base, "-p", head, "-m", f"Merge {head} into {base}", cwd=repo, env=env)


def prepare_tree(repo: Path, cache: Path, merge: str) -> Path:
    tree = cache / "tree"
    git("worktree", "prune", cwd=repo)
    listed = git("worktree", "list", "--porcelain", cwd=repo)
    if f"worktree {tree}" not in listed.splitlines():
        if tree.exists():
            shutil.rmtree(tree)
        git("worktree", "add", "--detach", "--force", str(tree), merge, cwd=repo)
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
    for key, value in {**wenv, **jenv, **step.get("env", {})}.items():
        if key not in ctx["drop_env"]:
            env[key] = expand(value, values, sid)
    env.update(job_env)
    env["PATH"] = os.pathsep.join(job_path + [env["PATH"]])
    files = {k: ctx["temp"] / f"{k.lower()}.txt" for k in ("GITHUB_ENV", "GITHUB_PATH", "GITHUB_OUTPUT", "GITHUB_STEP_SUMMARY")}
    for key, path in files.items():
        path.write_text("")
        env[key] = str(path)
    env.update(ctx["runner_env"])
    shell = step.get("shell")
    if shell not in SHELLS:
        raise Unsupported(f"{sid}: shell {shell!r}")
    script = ctx["temp"] / "step.sh"
    script.write_text(expand(step["run"], values, sid))
    cwd = ctx["tree"] / step.get("working-directory", ".")
    print(f"\n=== {sid}", flush=True)
    started = time.monotonic()
    rc = subprocess.run([*SHELLS[shell], str(script)], cwd=cwd, env=env).returncode
    print(f"=== {sid}: exit {rc} after {time.monotonic() - started:.0f}s", flush=True)
    job_env.update(read_env_file(files["GITHUB_ENV"]))
    job_path[:0] = [p for p in files["GITHUB_PATH"].read_text().splitlines()[::-1] if p]
    for key, value in read_env_file(files["GITHUB_OUTPUT"]).items():
        print(f"    output {key}={value}")
    return rc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base", default="origin/main", help="branch or commit the PR targets (default origin/main); an origin/<branch> is fetched first, a commit SHA is used as is")
    parser.add_argument("--head", default="HEAD", help="commit to test (default HEAD); uncommitted changes are not tested, as in CI")
    parser.add_argument("--test-cpus", type=int, default=None, metavar="N", help="cores each test reserves (default: half the cores, at least 1; 0 for Bazel's default of 1)")
    args = parser.parse_args()
    if args.test_cpus is not None and args.test_cpus < 0:
        sys.exit("preflight: --test-cpus must be 0 or more.")
    if not (bazel := find_bazel(os.environ)):
        sys.exit("preflight: CI steps call `bazel`, which is not on PATH.")
    need_tools("git", "jq", "python3")
    repo = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY") or git("rev-parse", "--show-toplevel"))
    if args.base.startswith("origin/"):
        branch = args.base.removeprefix("origin/")
        git("fetch", "--no-tags", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}", cwd=repo)
    base, head = git("rev-parse", f"{args.base}^{{commit}}", cwd=repo), git("rev-parse", f"{args.head}^{{commit}}", cwd=repo)
    for line in untested(repo):
        print(line)
    cache = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "space-preflight" / hashlib.sha256(str(repo).encode()).hexdigest()[:12]
    print(f"preflight: cache {cache} (worktree, runner temp); its Bazel output base is `bazel info output_base` in {cache / 'tree'}.\n"
          f"preflight: to clean: (cd {cache / 'tree'} && bazel clean --expunge); git worktree remove --force {cache / 'tree'}; rm -rf {cache}")
    cache.mkdir(parents=True, exist_ok=True)
    lock = (cache / "lock").open("w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(f"preflight: another run is using {cache}; wait for it to finish.")
    runner = load_plan(OWN)["runner"]
    user_root = Path.home() / ".cache/bazel" / f"_bazel_{getpass.getuser()}"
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
    cap, cap_note = test_cpu_reservation(args.test_cpus, usable_cores(), Path.home() / ".bazelrc")
    with (tree / ".bazelrc.user").open("a") as rc:
        rc.write(cap)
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
            (cache / "warm").touch()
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
