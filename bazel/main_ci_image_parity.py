#!/usr/bin/env python3
"""Compare legacy Main CI bundle images with the Bazel images, path by path.

The legacy images (built by `ci/scripts/run-space-bundle-builds.py` from the
Dockerfiles) are the source of truth. For each feature this compares the
legacy image inventory (`oci_inventory.py` JSON, produced by the legacy
workflow from the built or published image) against an inventory of the Bazel
`oci_image` layout, and classifies every difference:

- listed in the differences file as `open`: a known gap still to fix;
- listed as `intentional`: an accepted difference, with its reason;
- unlisted: fails the check.

An entry that matches no difference is stale and also fails, so resolving a
gap forces deleting its entry. `--require-no-open` additionally fails while
any `open` entry remains; the cutover gates on it.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import posixpath
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import oci_inventory
from verify_oci_image import resolve_runfile

ELF_FIELDS = ("class", "machine", "interpreter", "needed", "debug", "symtab")
KINDS = (
    "config",
    "env",
    "label",
    "package",
    "missing",
    "extra",
    "type",
    "mode",
    "owner",
    "link",
    "content",
    "elf-metadata",
    "elf-size",
    *("elf-" + field for field in ELF_FIELDS),
)
STATUSES = ("open", "intentional")
FILE_ATTRIBUTES = (
    ("type", "type"),
    ("mode", "mode"),
    ("owner", "owner"),
    ("link", "link"),
)
REPORT_EXAMPLES = 15


@dataclass
class Difference:
    image: str
    kind: str
    path: str
    legacy: Any = None
    bazel: Any = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "image": self.image,
            "kind": self.kind,
            "path": self.path,
            "legacy": self.legacy,
            "bazel": self.bazel,
        }


@dataclass
class Entry:
    images: list[str]
    kinds: list[str]
    path: str
    status: str
    reason: str
    pattern: re.Pattern[str]
    matches: list[Difference] = field(default_factory=list)

    def label(self) -> str:
        return f"{','.join(self.images)} {','.join(self.kinds)} {self.path}"

    def matches_difference(self, diff: Difference) -> bool:
        return (
            ("*" in self.images or diff.image in self.images)
            and diff.kind in self.kinds
            and bool(self.pattern.fullmatch(diff.path))
        )


def glob_to_regex(glob: str) -> re.Pattern[str]:
    """`**` crosses `/`; `*` and `?` stay within one path component; `{a,b}`
    matches either alternative and may nest."""
    return re.compile(_glob_body(glob))


def _glob_body(glob: str) -> str:
    out = []
    index = 0
    while index < len(glob):
        char = glob[index]
        if glob.startswith("**", index):
            out.append(".*")
            index += 2
            continue
        if char == "{":
            depth, close, cuts = 0, None, [index]
            for scan in range(index, len(glob)):
                if glob[scan] == "{":
                    depth += 1
                elif glob[scan] == "}":
                    depth -= 1
                    if depth == 0:
                        close = scan
                        break
                elif glob[scan] == "," and depth == 1:
                    cuts.append(scan)
            if close is None:
                raise ValueError(f"unbalanced `{{` in glob {glob!r}")
            cuts.append(close)
            options = [glob[a + 1 : b] for a, b in itertools.pairwise(cuts)]
            out.append("(?:" + "|".join(_glob_body(o) for o in options) + ")")
            index = close + 1
            continue
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        else:
            out.append(re.escape(char))
        index += 1
    return "".join(out)


def _as_list(value: Any, name: str, where: str) -> list[str]:
    values = value if isinstance(value, list) else [value]
    if not values or not all(isinstance(item, str) and item for item in values):
        raise ValueError(f"{where}: `{name}` must be a non-empty string or list")
    return values


def load_differences(raw: Any, features: set[str], where: str) -> list[Entry]:
    if raw is None:
        return []
    if (
        not isinstance(raw, dict)
        or "differences" not in raw
        or set(raw) - {"differences", "normalizations", "elf_scopes"}
    ):
        raise ValueError(
            f"{where}: expected a mapping with `differences` and optional"
            " `normalizations` and `elf_scopes`"
        )
    entries: list[Entry] = []
    for index, item in enumerate(raw["differences"] or []):
        at = f"{where}: differences[{index}]"
        if not isinstance(item, dict):
            raise TypeError(f"{at}: expected a mapping")
        unknown = set(item) - {"image", "kind", "path", "status", "reason"}
        if unknown:
            raise ValueError(f"{at}: unknown keys {sorted(unknown)}")
        images = _as_list(item.get("image"), "image", at)
        kinds = _as_list(item.get("kind"), "kind", at)
        bad_images = set(images) - features - {"*"}
        if bad_images:
            raise ValueError(f"{at}: unknown images {sorted(bad_images)}")
        bad_kinds = set(kinds) - set(KINDS)
        if bad_kinds:
            raise ValueError(f"{at}: unknown kinds {sorted(bad_kinds)}")
        status = item.get("status")
        if status not in STATUSES:
            raise ValueError(f"{at}: status must be one of {STATUSES}")
        reason = item.get("reason")
        if not isinstance(reason, str) or not reason.strip() or "\n" in reason.strip():
            raise ValueError(f"{at}: needs a one-line `reason`")
        path = item.get("path")
        if not isinstance(path, str) or not path:
            raise ValueError(f"{at}: needs a `path` glob")
        entries.append(
            Entry(images, kinds, path, status, reason.strip(), glob_to_regex(path))
        )
    return entries


# Comparison rules the differences file may switch on. Each one hides a class
# of differences, so it is listed in the file like an accepted difference.
NORMALIZATIONS = {
    "rust-elf-size": "compare stripped Rust payloads with a per-placement size tolerance",
    "symlink-mode": "ignore a symlink's own mode",
    "symlink-target": "compare symlink targets after resolving them",
}


def load_normalizations(raw: Any, where: str) -> frozenset[str]:
    names = set()
    for index, item in enumerate((raw or {}).get("normalizations") or []):
        at = f"{where}: normalizations[{index}]"
        if not isinstance(item, dict) or not {"rule", "reason"} <= set(item):
            raise ValueError(f"{at}: expected `rule` and `reason`")
        name, reason = item["rule"], item["reason"]
        if name not in NORMALIZATIONS:
            raise ValueError(f"{at}: unknown rule {name!r}")
        if not isinstance(reason, str) or not reason.strip() or "\n" in reason.strip():
            raise ValueError(f"{at}: needs a one-line `reason`")
        keys = {"rule", "reason"}
        if name == "rust-elf-size":
            keys.update({"image", "path", "percent"})
            pct = item.get("percent")
            if type(pct) is not int or not 0 <= pct < 100:
                raise ValueError(f"{at}: percent must be an integer from 0 to 99")
            name += f" {item.get('image')} {item.get('path')} ±{pct}%"
        if set(item) != keys or name in names:
            raise ValueError(f"{at}: unexpected keys or duplicate rule")
        names.add(name)
    return frozenset(names)


def elf_rules(raw, images):
    config = raw or {}
    scopes = config.get("elf_scopes", [])
    if not isinstance(scopes, list) or any(
        not isinstance(scope, dict) for scope in scopes
    ):
        raise ValueError("elf_scopes must list image and path pairs")
    for scope in scopes:
        keys = {"image", "path"}
        if "runtime" in scope:
            keys.add("runtime")
            if scope["runtime"] == "seed":
                keys.add("directory")
                directory = scope.get("directory")
                if (
                    not isinstance(directory, str)
                    or not directory.startswith("/")
                    or ".." in Path(directory).parts
                ):
                    raise ValueError("expected absolute seed directory")
            elif scope["runtime"] == "blocked":
                keys.add("reason")
                if (
                    not isinstance(scope.get("reason"), str)
                    or not scope["reason"].strip()
                ):
                    raise ValueError("blocked runtime needs a reason")
            elif scope["runtime"] != "image":
                raise ValueError("unknown ELF runtime")
        if set(scope) != keys:
            raise ValueError("unexpected ELF scope keys")
    rules = defaultdict(list)
    sizes = [
        r for r in config.get("normalizations") or [] if r["rule"] == "rust-elf-size"
    ]
    for item in scopes + sizes:
        path = item["path"]
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError("expected an absolute ELF path glob")
        for image in _as_list(item["image"], "image", "ELF"):
            if image not in images:
                raise ValueError(f"unknown ELF image {image}")
            if "percent" in item and not rules[image]:
                raise ValueError(f"no ELF scope for {image}")
            rules[image].append((glob_to_regex(path), item.get("percent")))
    return rules


def elf_paths(rules, files):
    """Resolve scopes before tolerances so a size rule cannot grow the scope."""
    paths = {}
    for pattern, percent in rules:
        matches = {
            p for p, f in files.items() if f["type"] == "file" and pattern.fullmatch(p)
        }
        if not matches:
            raise ValueError(f"ELF pattern matches no Bazel file: {pattern.pattern}")
        for path in matches:
            if percent is not None and (path not in paths or paths[path] is not None):
                raise ValueError(f"outside ELF scope or overlapping size rules: {path}")
            paths[path] = percent
    return paths


def _compare_payload(
    image: str,
    path: str,
    old: dict[str, Any],
    new: dict[str, Any],
    elf: Mapping[str, int | None],
) -> list[Difference]:
    diffs = []
    if path in elf and "elf" in old:
        percent = elf[path]
        left, right = old.get("elf") or {}, new.get("elf") or {}
        if not all(key in left and key in right for key in ELF_FIELDS):
            # A partial record is malformed, not a pre-ELF inventory.
            diffs.append(Difference(image, "elf-metadata", path, left, right))
        else:
            for key in ELF_FIELDS:
                if left[key] != right[key] or (
                    key in ("debug", "symtab") and right[key]
                ):
                    diffs.append(
                        Difference(image, "elf-" + key, path, left[key], right[key])
                    )
            if percent is not None and all(d.kind == "elf-needed" for d in diffs):
                before, after = old["size"], new["size"]
                if before <= 0 or abs(after - before) * 100 > before * percent:
                    diffs.append(Difference(image, "elf-size", path, before, after))
                return diffs
    if old.get("sha256") != new.get("sha256"):
        diffs.append(
            Difference(
                image,
                "content",
                path,
                {"size": old.get("size"), "sha256": old.get("sha256")},
                {"size": new.get("size"), "sha256": new.get("sha256")},
            )
        )
    return diffs


def compare(
    image: str,
    legacy: dict[str, Any],
    bazel: dict[str, Any],
    normalizations: frozenset[str] = frozenset(),
    elf: Mapping[str, int | None] | None = None,
) -> list[Difference]:
    diffs: list[Difference] = []
    legacy_config, bazel_config = legacy["config"], bazel["config"]
    for key in sorted((set(legacy_config) | set(bazel_config)) - {"Env", "Labels"}):
        if legacy_config.get(key) != bazel_config.get(key):
            diffs.append(
                Difference(
                    image, "config", key, legacy_config.get(key), bazel_config.get(key)
                )
            )
    for kind, key in (("env", "Env"), ("label", "Labels")):
        old, new = legacy_config.get(key) or {}, bazel_config.get(key) or {}
        for name in sorted(set(old) | set(new)):
            if old.get(name) != new.get(name):
                diffs.append(
                    Difference(image, kind, name, old.get(name), new.get(name))
                )

    # Inventories from before packages were recorded have no `packages`.
    if "packages" in legacy and "packages" in bazel:
        old, new = legacy["packages"], bazel["packages"]
        for name in sorted(set(old) | set(new)):
            if old.get(name) != new.get(name):
                diffs.append(
                    Difference(image, "package", name, old.get(name), new.get(name))
                )

    legacy_files, bazel_files = legacy["files"], bazel["files"]
    for path in sorted(set(legacy_files) | set(bazel_files)):
        old, new = legacy_files.get(path), bazel_files.get(path)
        if new is None:
            diffs.append(Difference(image, "missing", path, old, None))
            continue
        if old is None:
            diffs.append(Difference(image, "extra", path, None, new))
            continue
        for kind, attribute in FILE_ATTRIBUTES:
            if (
                kind == "mode"
                and "symlink-mode" in normalizations
                and old["type"] == new["type"] == "symlink"
            ):
                continue  # Linux ignores a symlink's own mode.
            if (
                kind == "link"
                and "symlink-target" in normalizations
                and old["type"] == new["type"] == "symlink"
                and _link_target(path, old.get("link"))
                == _link_target(path, new.get("link"))
            ):
                continue  # `x`, `./x` and `/abs/dir/x` name the same file.
            if old.get(attribute) != new.get(attribute):
                diffs.append(
                    Difference(
                        image, kind, path, old.get(attribute), new.get(attribute)
                    )
                )
        if old["type"] == new["type"] == "file":
            diffs.extend(_compare_payload(image, path, old, new, elf or {}))
    return diffs


def _link_target(path: str, link: str | None) -> str | None:
    if link is None:
        return None
    # `..` may climb out of a symlinked directory, so only the image's own
    # filesystem could resolve it; such targets compare as written.
    # A trailing `/` or `/.` requires a directory, so it stays as written too.
    if ".." in link.split("/") or link.endswith(("/", "/.")):
        return link
    return posixpath.normpath(posixpath.join(posixpath.dirname(path), link))


def _collapse(diffs: list[Difference]) -> list[tuple[Difference, int]]:
    """Fold missing/extra paths under a directory that is itself missing/extra."""
    roots: dict[tuple[str, str], set[str]] = defaultdict(set)
    folded: list[tuple[Difference, int]] = []
    counts: Counter[tuple[str, str, str]] = Counter()
    for diff in diffs:
        if diff.kind in ("missing", "extra"):
            key = (diff.image, diff.kind)
            parent = posixpath.dirname(diff.path)
            covered = None
            while parent not in ("", "/"):
                if parent in roots[key]:
                    covered = parent
                    break
                parent = posixpath.dirname(parent)
            if covered is not None:
                counts[(diff.image, diff.kind, covered)] += 1
                continue
            record = diff.legacy if diff.kind == "missing" else diff.bazel
            if record and record.get("type") == "dir":
                roots[key].add(diff.path)
        folded.append((diff, 0))
    return [(diff, counts[(diff.image, diff.kind, diff.path)]) for diff, _ in folded]


def _describe(diff: Difference, below: int) -> str:
    if diff.kind in ("missing", "extra"):
        record = diff.legacy if diff.kind == "missing" else diff.bazel
        suffix = f" (+{below} paths below)" if below else ""
        return f"`{diff.path}` {record.get('type')} {record.get('mode')} {record.get('owner')}{suffix}"
    return f"`{diff.path}`: legacy `{json.dumps(diff.legacy)}` vs Bazel `{json.dumps(diff.bazel)}`"


def render_report(
    results: dict[str, list[Difference]],
    entries: list[Entry],
    unlisted: list[Difference],
    skipped: list[str],
    legacy_commit: str,
    bazel_commit: str,
    normalizations: frozenset[str] = frozenset(),
    gated: bool = True,
    source_commit: str = "",
    skipped_elf: tuple[str, ...] = (),
) -> str:
    rules = ", ".join(f"`{name}`" for name in sorted(normalizations)) or "none"
    lines = ["## Main CI image parity", ""]
    if skipped_elf:
        lines += [
            "ELF comparison skipped (older legacy inventory): "
            + ", ".join(skipped_elf)
            + ".",
            "",
        ]
    if not gated:
        lines += [
            (
                f"**Report only**: legacy inventories are from `{legacy_commit}`,"
                f" not this commit `{source_commit or bazel_commit}`, so"
                " differences do not fail"
                " the check."
            ),
            "",
        ]
    lines += [
        f"Legacy images from commit `{legacy_commit}`; Bazel images from `{bazel_commit}`"
        + (
            f" (testing `{source_commit}`)."
            if source_commit and source_commit != bazel_commit
            else "."
        ),
        f"Comparison rules on: {rules}.",
        "",
        "| Image | Differences | Unlisted | Open | Intentional |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for image, diffs in sorted(results.items()):
        open_count = sum(
            1
            for entry in entries
            if entry.status == "open"
            for d in entry.matches
            if d.image == image
        )
        intentional = sum(
            1
            for entry in entries
            if entry.status == "intentional"
            for d in entry.matches
            if d.image == image
        )
        image_unlisted = sum(1 for d in unlisted if d.image == image)
        lines.append(
            f"| {image} | {len(diffs)} | {image_unlisted} | {open_count} | {intentional} |"
        )
    for image in skipped:
        lines.append(f"| {image} | no legacy inventory | | | |")
    lines.append("")

    if unlisted:
        lines += ["### Unlisted differences", ""]
        grouped: dict[tuple[str, str], list[Difference]] = defaultdict(list)
        for diff in unlisted:
            grouped[(diff.image, diff.kind)].append(diff)
        for (image, kind), diffs in sorted(grouped.items()):
            collapsed = _collapse(diffs)
            lines.append(f"- {image} {kind}: {len(diffs)}")
            for diff, below in collapsed[:REPORT_EXAMPLES]:
                lines.append(f"  - {_describe(diff, below)}")
            if len(collapsed) > REPORT_EXAMPLES:
                lines.append(f"  - ... {len(collapsed) - REPORT_EXAMPLES} more")
        lines.append("")

    stale = [entry for entry in entries if not entry.matches]
    if stale:
        lines += ["### Stale entries (match nothing; delete them)", ""]
        lines += [f"- {entry.label()}" for entry in stale]
        lines.append("")

    for status in STATUSES:
        listed = [
            entry for entry in entries if entry.status == status and entry.matches
        ]
        if listed:
            lines += [f"### {status.capitalize()} entries", ""]
            lines += [
                f"- {entry.label()} ({len(entry.matches)}): {entry.reason}"
                for entry in listed
            ]
            lines.append("")
    return "\n".join(lines)


def parse_image_arg(raw: str) -> tuple[str, str]:
    feature, sep, location = raw.partition("=")
    if not sep or not feature or not location:
        raise argparse.ArgumentTypeError(f"expected FEATURE=PATH, got {raw!r}")
    return feature, location


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--image",
        type=parse_image_arg,
        action="append",
        required=True,
        help="FEATURE=Bazel OCI layout (path or rlocationpath)",
    )
    parser.add_argument("--differences")
    parser.add_argument(
        "--list-features",
        action="store_true",
        help="print the image features, one per line, and exit",
    )
    parser.add_argument(
        "--legacy-dir", type=Path, help="directory of <feature>.json legacy inventories"
    )
    parser.add_argument("--legacy-commit", default="")
    parser.add_argument(
        "--legacy-commit-named",
        action="store_true",
        help="the legacy commit was chosen explicitly: gate even if it differs",
    )
    parser.add_argument(
        "--bazel-commit",
        default="",
        help="the commit the Bazel images were built and stamped from",
    )
    parser.add_argument(
        "--source-commit",
        default="",
        help="the commit under test (a pull request's head, not its merge"
        " commit); defaults to --bazel-commit",
    )
    parser.add_argument("--report", type=Path, help="write the Markdown report here")
    parser.add_argument(
        "--diffs-out", type=Path, help="write every difference as JSON here"
    )
    parser.add_argument(
        "--bazel-inventory-dir",
        type=Path,
        help="write the Bazel image inventories here",
    )
    parser.add_argument("--require-no-open", action="store_true")
    parser.add_argument(
        "--allow-missing-legacy",
        action="store_true",
        help="skip features with no legacy inventory instead of failing",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="only validate the differences file against the image names",
    )
    args = parser.parse_args(argv)

    images = dict(args.image)
    if args.list_features:
        print("\n".join(sorted(images)))
        return 0
    if args.differences is None:
        parser.error("--differences is required unless --list-features")

    import yaml

    differences_path = resolve_runfile(args.differences)
    raw = yaml.safe_load(differences_path.read_text(encoding="utf-8"))
    entries = load_differences(raw, set(images), str(args.differences))
    normalizations = load_normalizations(raw, str(args.differences))
    scopes = elf_rules(raw, set(images))
    if args.validate_only:
        print(
            f"{len(entries)} difference entries for {len(images)} images are well formed"
        )
        return 0
    if args.legacy_dir is None:
        parser.error("--legacy-dir is required unless --validate-only")

    results: dict[str, list[Difference]] = {}
    with_packages: set[str] = set()
    elf_available: dict[tuple[str, str], bool] = {}
    skipped_elf: Counter[str] = Counter()
    skipped: list[str] = []
    for feature, location in sorted(images.items()):
        legacy_path = args.legacy_dir / f"{feature}.json"
        if not legacy_path.is_file():
            skipped.append(feature)
            continue
        legacy = json.loads(legacy_path.read_text(encoding="utf-8"))
        bazel = oci_inventory.inventory(
            resolve_runfile(location, expect_dir=True), commit=args.bazel_commit or None
        )
        if args.bazel_inventory_dir:
            args.bazel_inventory_dir.mkdir(parents=True, exist_ok=True)
            (args.bazel_inventory_dir / f"{feature}.json").write_text(
                json.dumps(bazel, indent=1, sort_keys=True) + "\n"
            )
        scoped = elf_paths(scopes[feature], bazel["files"])
        results[feature] = compare(feature, legacy, bazel, normalizations, scoped)
        for path in scoped:
            if path not in legacy["files"]:
                continue
            available = "elf" in legacy["files"][path]
            elf_available[feature, path] = available
            if not available:
                skipped_elf[feature] += 1
        if "packages" in legacy and "packages" in bazel:
            with_packages.add(feature)

    unlisted: list[Difference] = []
    for diffs in results.values():
        for diff in diffs:
            matched = [entry for entry in entries if entry.matches_difference(diff)]
            for entry in matched:
                entry.matches.append(diff)
            if not matched:
                unlisted.append(diff)

    # Entries for images that were not compared cannot be judged stale, and
    # `*` entries only once some image was. Package entries need both
    # inventories to have recorded packages (older ones did not).
    def judgeable(entry: Entry) -> bool:
        if all(kind.startswith("elf-") for kind in entry.kinds):
            availability = [
                available
                for (image, path), available in elf_available.items()
                if ("*" in entry.images or image in entry.images)
                and entry.pattern.fullmatch(path)
            ]
            if availability:  # No matching placement falls through to stale checking.
                return any(availability)
        compared = with_packages if "package" in entry.kinds else set(results)
        return bool(compared) and (
            "*" in entry.images or bool(set(entry.images) & compared)
        )

    judged = [entry for entry in entries if entry.matches or judgeable(entry)]
    stale = [entry for entry in judged if not entry.matches]
    open_entries = [entry for entry in entries if entry.status == "open"]

    # A legacy inventory of another commit (the previous main run, or main
    # for a pull request) reflects that commit's Dockerfiles, so it reports
    # but cannot fail this one; a named legacy commit always gates.
    source_commit = args.source_commit or args.bazel_commit
    gated = (
        args.legacy_commit_named
        or not args.legacy_commit
        or not source_commit
        or args.legacy_commit == source_commit
    )
    report = render_report(
        results,
        judged,
        unlisted,
        skipped,
        args.legacy_commit,
        args.bazel_commit,
        normalizations,
        gated,
        source_commit,
        tuple(f"{image} ({count})" for image, count in sorted(skipped_elf.items())),
    )
    print(report)
    if args.report:
        args.report.write_text(report + "\n")
    if args.diffs_out:
        args.diffs_out.write_text(
            json.dumps(
                [d.as_dict() for diffs in results.values() for d in diffs], indent=1
            )
            + "\n"
        )

    failures = []
    if unlisted:
        failures.append(f"{len(unlisted)} unlisted differences")
    if stale:
        failures.append(f"{len(stale)} stale difference entries")
    if skipped and not args.allow_missing_legacy:
        failures.append(f"no legacy inventory for {', '.join(skipped)}")
    if args.require_no_open and open_entries:
        failures.append(f"{len(open_entries)} open difference entries")
    if failures and not gated:
        print(
            "Main CI image parity (report only, other legacy commit) would fail: "
            + "; ".join(failures),
            file=sys.stderr,
        )
        return 0
    if failures:
        print("Main CI image parity failed: " + "; ".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
