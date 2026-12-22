"""Every crate that checks the `test-hooks` feature must get it in Bazel Kind builds.

Cargo's Kind build enables `<package>/test-hooks` on every workspace member
that defines the feature. Bazel enables it only on the targets listed in
`_KIND_TEST_HOOKS_EXTRA_FEATURES` in `bazel/rust.bzl`. A crate that starts to
check `#[cfg(feature = "test-hooks")]` without an entry there compiles its hook
out of the Bazel Kind images, and the scenario that needs the hook then waits
for a fault that never fires.

The check is per package, not per target: it does not tell a library's sources
from a binary's.
"""

from __future__ import annotations

import ast
import os
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
RUST_BZL = "bazel/rust.bzl"
WIRING = "_KIND_TEST_HOOKS_EXTRA_FEATURES"
FEATURE = "test-hooks"
# `_with_kind_test_hooks` toggles the hooks crate itself, outside the list.
HOOKS_CRATE = "crates/l10_foundation/test/hooks"
# Compiled by test, bench and example targets, which name their own features.
UNSHIPPED_DIRS = frozenset({"tests", "benches", "examples"})

_FEATURE_CHECK = re.compile(r'\bfeature\s*=\s*"test-hooks"')
_CHAR_LITERAL = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])'")
_RAW_STRING = re.compile(r'r(#*)"')
_WIRING_LITERAL = re.compile(rf"^{WIRING}\s*=\s*(\{{.*?^\}})", re.MULTILINE | re.DOTALL)


def wired_packages(rust_bzl: str) -> set[str]:
    """Packages with a target that gains `test-hooks` under `--config=kind-test-hooks`."""
    match = _WIRING_LITERAL.search(rust_bzl)
    if match is None:
        raise AssertionError(f"{RUST_BZL} no longer defines {WIRING} as a dict literal")
    try:
        entries = ast.literal_eval(match.group(1))
    except (SyntaxError, ValueError) as error:
        raise AssertionError(f"{RUST_BZL}: {WIRING} must stay a literal dict: {error}") from error
    return {package for (package, _target), features in entries.items() if FEATURE in features}


def code_only(text: str) -> str:
    """Blank comments and string contents, keeping offsets and line numbers.

    A string that is exactly the feature name is kept, since that is how a
    predicate names it. Any other string is blanked, so an example quoted in
    a raw string cannot look like a predicate. Char literals are skipped whole
    so `'"'` does not open a string.
    """
    out = list(text)
    index, length = 0, len(text)

    def blank(start: int, end: int) -> None:
        out[start:end] = [c if c == "\n" else " " for c in text[start:end]]

    while index < length:
        char = text[index]
        raw = _RAW_STRING.match(text, index) if char == "r" else None
        if char == "'" and (literal := _CHAR_LITERAL.match(text, index)):
            index = literal.end()
        elif raw or char == '"':
            closing = '"' + raw.group(1) if raw else '"'
            body = raw.end() if raw else index + 1
            end = body
            while end < length and not text.startswith(closing, end):
                end += 2 if text[end] == "\\" and not raw else 1
            if text[body:end] != FEATURE:
                blank(body, end)
            index = end + len(closing)
        elif text.startswith("//", index):
            end = text.find("\n", index)
            end = length if end == -1 else end
            blank(index, end)
            index = end
        elif text.startswith("/*", index):
            depth, end = 1, index + 2
            while end < length and depth:
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                else:
                    end += 1
            blank(index, end)
            index = end
        else:
            index += 1
    return "".join(out)


def first_feature_check(text: str) -> int | None:
    """The line of the first `feature = "test-hooks"` predicate in code, if any."""
    if f'"{FEATURE}"' not in text:
        return None
    code = code_only(text)
    match = _FEATURE_CHECK.search(code)
    return None if match is None else code.count("\n", 0, match.start()) + 1


def checking_packages(root: Path) -> dict[str, str]:
    """Packages whose shipped sources check the feature, with the first place each does."""
    found: dict[str, str] = {}
    crates = root / "crates"
    for directory, subdirectories, files in os.walk(crates, followlinks=True):
        subdirectories[:] = sorted(
            d for d in subdirectories if d != "target" and not d.startswith(".")
        )
        for name in sorted(files):
            if not name.endswith(".rs"):
                continue
            source = Path(directory) / name
            package = _package_of(source, crates)
            if package is None or source.relative_to(package).parts[0] in UNSHIPPED_DIRS:
                continue
            label = package.relative_to(root).as_posix()
            if label in found:
                continue
            line = first_feature_check(source.read_text(encoding="utf-8"))
            if line is not None:
                found[label] = f"{source.relative_to(root).as_posix()}:{line}"
    return found


def _package_of(source: Path, crates: Path) -> Path | None:
    for parent in source.parents:
        if (parent / "Cargo.toml").is_file():
            return parent
        if parent == crates:
            return None
    return None


def violations(root: Path, wired: set[str] | None = None) -> list[str]:
    if wired is None:
        wired = wired_packages((root / RUST_BZL).read_text(encoding="utf-8"))
    checking = checking_packages(root)
    checking.pop(HOOKS_CRATE, None)
    failures = [
        f'{where}: {package} checks cfg(feature = "{FEATURE}") but {WIRING} in {RUST_BZL} '
        f"has no entry for it, so Bazel Kind test-hook builds compile the hook out. "
        f'Add ("{package}", "<target>"): ["{FEATURE}"].'
        for package, where in sorted(checking.items())
        if package not in wired
    ]
    failures += [
        f"{RUST_BZL}: {WIRING} lists {package}, whose sources no longer check "
        f'cfg(feature = "{FEATURE}"). Remove the entry.'
        for package in sorted(wired - checking.keys() - {HOOKS_CRATE})
    ]
    return failures


def test_repository_wires_every_crate_that_checks_the_feature() -> None:
    failures = violations(ROOT)
    assert not failures, "\n".join(failures)


def test_repository_crate_dropped_from_the_wiring_fails() -> None:
    wired = wired_packages((ROOT / RUST_BZL).read_text(encoding="utf-8"))
    assert wired, f"{WIRING} is empty, so this test proves nothing"
    dropped = min(wired)
    already_failing = violations(ROOT, wired)

    failures = [f for f in violations(ROOT, wired - {dropped}) if f not in already_failing]

    assert len(failures) == 1
    assert failures[0].startswith(f"{dropped}/")
    assert f"{dropped} checks" in failures[0]


HOOK = '#[cfg(feature = "test-hooks")]\nfn fault() {}\n'
PACKAGE = "crates/libs/example"


def tree(root: Path, files: dict[str, str], wiring: str = "{\n}") -> Path:
    files = {RUST_BZL: f"{WIRING} = {wiring}\n", **files}
    for relative, content in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    return root


def crate(package: str, files: dict[str, str]) -> dict[str, str]:
    sources = {f"{package}/{name}": text for name, text in files.items()}
    return {f"{package}/Cargo.toml": "", **sources}


def entry(package: str, target: str = "lib", features: str = '["test-hooks"]') -> str:
    return f'{{\n    ("{package}", "{target}"): {features},\n}}'


def test_unwired_crate_fails_and_names_the_first_check(tmp_path: Path) -> None:
    root = tree(tmp_path, crate(PACKAGE, {"src/lib.rs": "fn real() {}\n" + HOOK}))

    failures = violations(root)

    assert len(failures) == 1
    assert failures[0].startswith(f"{PACKAGE}/src/lib.rs:2: ")
    assert f'("{PACKAGE}", "<target>")' in failures[0]


def test_wired_crate_passes(tmp_path: Path) -> None:
    root = tree(tmp_path, crate(PACKAGE, {"src/fault/mod.rs": HOOK}), entry(PACKAGE))

    assert violations(root) == []


def test_entry_enabling_another_feature_does_not_wire_the_crate(tmp_path: Path) -> None:
    wiring = entry(PACKAGE, features='["otel"]')
    root = tree(tmp_path, crate(PACKAGE, {"src/lib.rs": HOOK}), wiring)

    assert len(violations(root)) == 1


def test_entry_for_a_crate_that_stopped_checking_fails(tmp_path: Path) -> None:
    root = tree(tmp_path, crate(PACKAGE, {"src/lib.rs": "fn real() {}\n"}), entry(PACKAGE))

    failures = violations(root)

    assert len(failures) == 1
    assert failures[0].startswith(f"{RUST_BZL}: ")
    assert f"lists {PACKAGE}," in failures[0]


@pytest.mark.parametrize(
    "files",
    [
        pytest.param(crate(HOOKS_CRATE, {"src/lib.rs": HOOK}), id="the-hooks-crate"),
        pytest.param(crate(PACKAGE, {"tests/faults.rs": HOOK}), id="an-integration-test"),
        pytest.param(crate(PACKAGE, {"benches/faults.rs": HOOK}), id="a-bench"),
        pytest.param(crate(PACKAGE, {"src/lib.rs": f"// {HOOK}"}), id="a-line-comment"),
        pytest.param(
            crate(PACKAGE, {"src/lib.rs": f"fn real() {{}} // {HOOK}"}),
            id="a-trailing-comment",
        ),
        pytest.param(crate(PACKAGE, {"src/lib.rs": f"/*\n{HOOK}*/\n"}), id="a-block-comment"),
        pytest.param(
            crate(PACKAGE, {"src/lib.rs": f"/* outer /* inner */\n{HOOK}*/\n"}),
            id="a-nested-block-comment",
        ),
        pytest.param(
            crate(PACKAGE, {"src/lib.rs": f'const EXAMPLE: &str = r#"\n{HOOK}"#;\n'}),
            id="a-raw-string",
        ),
        pytest.param(
            crate(PACKAGE, {"src/lib.rs": 'const NAME: &str = "feature = \\"test-hooks\\"";\n'}),
            id="an-escaped-string",
        ),
        pytest.param({"crates/notes/sketch.rs": HOOK}, id="a-file-outside-any-crate"),
    ],
)
def test_needs_no_entry(tmp_path: Path, files: dict[str, str]) -> None:
    assert violations(tree(tmp_path, files)) == []


@pytest.mark.parametrize(
    ("source", "line"),
    [
        pytest.param(
            '#[cfg(feature =\n    "test-hooks")]\nfn fault() {}\n',
            1,
            id="split-across-lines",
        ),
        pytest.param(
            '#[cfg(all(\n    unix,\n    feature = "test-hooks",\n))]\nfn fault() {}\n',
            3,
            id="inside-all",
        ),
        pytest.param(f"const QUOTE: char = '\"';\n{HOOK}", 2, id="after-a-quote-char"),
        pytest.param(f'const NOTE: &str = "// not a comment";\n{HOOK}', 2, id="after-a-string"),
        pytest.param(f"/* gone */ {HOOK}", 1, id="after-a-block-comment"),
        pytest.param('fn on() -> bool {\n    cfg!(feature = "test-hooks")\n}\n', 2, id="cfg-macro"),
    ],
)
def test_predicate_in_code_is_found(tmp_path: Path, source: str, line: int) -> None:
    root = tree(tmp_path, crate(PACKAGE, {"src/lib.rs": source}))

    failures = violations(root)

    assert len(failures) == 1
    assert failures[0].startswith(f"{PACKAGE}/src/lib.rs:{line}: ")


def test_nested_crate_is_checked_on_its_own(tmp_path: Path) -> None:
    nested = f"{PACKAGE}/macros"
    files = crate(PACKAGE, {"src/lib.rs": "fn real() {}\n"}) | crate(nested, {"src/lib.rs": HOOK})
    root = tree(tmp_path, files, entry(PACKAGE))

    failures = violations(root)

    assert [failure.split(":", 1)[0] for failure in failures] == [f"{nested}/src/lib.rs", RUST_BZL]


@pytest.mark.parametrize(
    "rust_bzl",
    [
        pytest.param("_OTHER = {}\n", id="missing"),
        pytest.param(f"{WIRING} = dict(a = 1)\n", id="not-a-dict-literal"),
        pytest.param(f"{WIRING} = {{\n    key(): [],\n}}\n", id="computed-key"),
    ],
)
def test_unreadable_wiring_fails_loudly(rust_bzl: str) -> None:
    with pytest.raises(AssertionError, match=WIRING):
        wired_packages(rust_bzl)
