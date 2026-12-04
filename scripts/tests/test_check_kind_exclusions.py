"""ci/scripts/check-kind-exclusions.py fails a non-test target that compiles a
file the Kind path lists exclude as test-only. Rust clippy runs it against the
real tree (ci/scripts/run-rust-checks.sh); these cases show it bites.

Each case builds a checkout holding the real ci/kind-pull-paths.txt, and the
messages and dep-info a clippy pass over it would write, so the globs under
test are the ones the selector reads.
"""

import json
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "ci/scripts/check-kind-exclusions.py"
PATH_LIST = "ci/kind-pull-paths.txt"

SOURCES = (
    "crates/a/src/lib.rs",
    "crates/a/src/tests.rs",
    "crates/a/src/foo_tests.rs",
    "crates/a/src/foo/tests/bar.rs",
    "crates/a/src/with space/tests.rs",
    "crates/a/src/snapshots/restore.rs",
    "crates/a/src/snapshots/a__tests__row.snap",
    "crates/a/src/test_support.rs",
    "crates/a/tests/published_state.rs",
    "crates/a/build.rs",
)


def checkout(tmp_path):
    repo = tmp_path / "repo"
    for source in SOURCES:
        (repo / source).parent.mkdir(parents=True, exist_ok=True)
        (repo / source).write_text("\n")
    (repo / PATH_LIST).parent.mkdir(parents=True)
    shutil.copy(ROOT / PATH_LIST, repo / PATH_LIST)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    return repo


def unit(repo, name, kind, test, compiled, *, package="path+file:///repo/crates/a#0.1.0"):
    """A compiler-artifact message and the dep-info rustc wrote for it, in the
    layout Cargo 1.100 uses: `out/libNAME-HASH.rmeta` beside `out/NAME-HASH.d`,
    a proc-macro's `out/libNAME-HASH.so` beside the same `.d`, and a build
    script's `out/build_script_build` beside its `.d`."""

    out = repo / "target/debug/build" / name / ("t" if test else "n") / "out"
    out.mkdir(parents=True, exist_ok=True)
    if kind == "custom-build":
        output, dep_info = out / "build_script_build", out / "build_script_build.d"
    else:
        suffix = ".so" if kind == "proc-macro" else ".rmeta"
        output, dep_info = out / f"lib{name}-0123{suffix}", out / f"{name}-0123.d"
    # rustc writes workspace sources relative to the workspace root.
    deps = " ".join(compiled)
    dep_info.write_text(f"{dep_info}: {deps}\n\n{output}: {deps}\n\n# env-dep:X=1\n")
    return json.dumps({
        "reason": "compiler-artifact",
        "package_id": package,
        "target": {"name": name, "kind": [kind]},
        "profile": {"test": test},
        "filenames": [str(output)],
    })


def check(repo, *messages):
    (repo / "target/messages.json").write_text(
        "\n".join([json.dumps({"reason": "build-finished", "success": True}), *messages]) + "\n"
    )
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), "target/messages.json", PATH_LIST],
        cwd=repo, capture_output=True, text=True,
    )
    return result.returncode, result.stderr


def test_only_test_units_compile_excluded_files(tmp_path):
    repo = checkout(tmp_path)
    code, stderr = check(
        repo,
        unit(repo, "a", "lib", False, [
            "crates/a/src/lib.rs",
            "crates/a/src/snapshots/restore.rs",
            "crates/a/src/test_support.rs",
        ]),
        unit(repo, "a", "lib", True, [
            "crates/a/src/lib.rs",
            "crates/a/src/tests.rs",
            "crates/a/src/foo_tests.rs",
            "crates/a/src/foo/tests/bar.rs",
    "crates/a/src/with space/tests.rs",
        ]),
        unit(repo, "published_state", "test", True, ["crates/a/tests/published_state.rs"]),
        unit(repo, "sample", "example", False, ["crates/a/src/tests.rs"]),
        unit(repo, "dep", "lib", False, ["crates/a/src/tests.rs"],
             package="registry+https://github.com/rust-lang/crates.io-index#dep@1.0.0"),
        unit(repo, "build_script_build", "custom-build", False, ["crates/a/build.rs"]),
    )
    assert code == 0, stderr
    assert "No non-test target of 2 compiles" in stderr


def test_a_tests_module_without_cfg_test_fails(tmp_path):
    """`mod tests;` declared without `#[cfg(test)]` puts tests.rs in the library."""

    repo = checkout(tmp_path)
    code, stderr = check(
        repo,
        unit(repo, "a", "lib", False, ["crates/a/src/lib.rs", "crates/a/src/tests.rs",
                                       "crates/a/src/foo/tests/bar.rs"]),
    )
    assert code == 1
    for path, glob in (
        ("crates/a/src/tests.rs", "crates/**/tests.rs"),
        ("crates/a/src/foo/tests/bar.rs", "crates/**/tests/**/*.rs"),
    ):
        assert f"{path}: compiled by a (lib), but {PATH_LIST}: !{glob}" in stderr


def test_a_build_script_compiling_an_excluded_file_fails(tmp_path):
    repo = checkout(tmp_path)
    code, stderr = check(
        repo,
        unit(repo, "build_script_build", "custom-build", False,
             ["crates/a/build.rs", "crates/a/src/foo_tests.rs"]),
    )
    assert code == 1
    assert "crates/a/src/foo_tests.rs: compiled by build_script_build (custom-build)" in stderr


def test_a_proc_macro_compiling_an_excluded_file_fails(tmp_path):
    repo = checkout(tmp_path)
    code, stderr = check(
        repo,
        unit(repo, "a_macros", "proc-macro", False,
             ["crates/a/src/lib.rs", "crates/a/src/tests.rs"]),
    )
    assert code == 1
    assert "crates/a/src/tests.rs: compiled by a_macros (proc-macro)" in stderr


def test_every_dep_info_path_form_resolves_into_the_checkout(tmp_path):
    """rustc writes `..` from `include_str!("../x")`, escapes spaces, and writes
    absolute paths for some inputs; each still names the checkout file."""

    repo = checkout(tmp_path)
    code, stderr = check(
        repo,
        unit(repo, "a", "lib", False, [
            "crates/a/src/lib.rs",
            "crates/a/src/../src/tests.rs",
            r"crates/a/src/with\ space/tests.rs",
            str(repo / "crates/a/src/foo_tests.rs"),
        ]),
    )
    assert code == 1
    for path in (
        "crates/a/src/tests.rs",
        "crates/a/src/with space/tests.rs",
        "crates/a/src/foo_tests.rs",
    ):
        assert f"\n  {path}: compiled by a (lib)" in stderr


def test_unreadable_input_fails(tmp_path):
    repo = checkout(tmp_path)
    missing = unit(repo, "a", "lib", False, ["crates/a/src/lib.rs"])
    for dep_info in (repo / "target").rglob("*.d"):
        dep_info.unlink()
    code, stderr = check(repo, missing)
    assert code == 2 and "no dep-info at" in stderr

    # Paths that resolve outside the checkout would hide every file.
    code, stderr = check(repo, unit(repo, "b", "lib", False, ["/elsewhere/src/lib.rs"]))
    assert code == 2 and "lists no file in" in stderr

    code, stderr = check(repo, unit(repo, "c", "lib", True, ["crates/a/src/tests.rs"]))
    assert code == 2 and "reports no non-test workspace target" in stderr
