"""Guard against dev-only Bazel repository loads in downstream-consumable packages."""

from __future__ import annotations

import ast
import re
from collections import deque
from dataclasses import dataclass

_LABEL_RE = re.compile(r"(?<![@a-zA-Z0-9_./:-])//([a-zA-Z0-9_./-]*)(?::([a-zA-Z0-9_./-]+))?")
_DEFAULT_FORBIDDEN_NON_CRATE_LOADS = ("@space_dev_test_rules", "//bazel:sh_test.bzl", "//bazel:pytest.bzl")
_NON_BARE_REF_ATTRS = frozenset({
    "args", "cmd", "copts", "crate_name", "cxxopts", "defines", "deprecation", "edition", "env",
    "features", "go_package", "import_prefix", "importpath", "includes", "linkopts", "local_defines",
    "message", "out", "outs", "rustc_env", "rustc_flags", "size", "strip_import_prefix", "tags",
    "testonly", "timeout", "version",
})


@dataclass(frozen=True)
class ModuleInfo:
    non_dev_repos: frozenset[str]
    dev_only_repos: frozenset[str]
    non_dev_local_targets: frozenset[tuple[str, str]]


@dataclass(frozen=True)
class LoadEntry:
    lineno: int
    spec: str
    ext_repo: str | None
    local_bzl: str | None


def _kw_value(call: ast.Call, name: str) -> object:
    return next((kw.value.value for kw in call.keywords if kw.arg == name and isinstance(kw.value, ast.Constant)), None)


def _extract_strs(node: ast.AST, env: dict[str, list[str]]) -> list[str]:
    """Collect string constants and resolve module-local name bindings across an expression."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.Name):
        return list(env.get(node.id, ()))
    children = (*node.args, *(kw.value for kw in node.keywords)) if isinstance(node, ast.Call) else ast.iter_child_nodes(node)
    return [s for child in children for s in _extract_strs(child, env)]


def parse_module_bazel(content: str) -> ModuleInfo:
    """Parse MODULE.bazel to classify non-dev vs dev-only repos and local targets."""
    tree = ast.parse(content, filename="MODULE.bazel")
    non_dev: set[str] = {"bazel_tools"}
    dev_only: set[str] = set()
    ext_is_dev: dict[str, bool] = {}
    repo_rule_vars: set[str] = set()
    local_targets: set[tuple[str, str]] = set()

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and isinstance(stmt.value, ast.Call):
            call = stmt.value
            fn = call.func.id if isinstance(call.func, ast.Name) else None
            if len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                var = stmt.targets[0].id
                if fn == "use_extension":
                    ext_is_dev[var] = _kw_value(call, "dev_dependency") is True
                elif fn == "use_repo_rule":
                    repo_rule_vars.add(var)
        elif isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call):
            call = stmt.value
            fn = call.func.id if isinstance(call.func, ast.Name) else None
            is_dev = _kw_value(call, "dev_dependency") is True
            if fn == "bazel_dep":
                name = _kw_value(call, "repo_name") or _kw_value(call, "name")
                if isinstance(name, str):
                    (dev_only if is_dev else non_dev).add(name)
            elif fn == "use_repo" and call.args and isinstance(call.args[0], ast.Name):
                bucket = dev_only if ext_is_dev.get(call.args[0].id, False) else non_dev
                bucket.update(a.value for a in call.args[1:] if isinstance(a, ast.Constant) and isinstance(a.value, str))
                bucket.update(kw.arg for kw in call.keywords if kw.arg)
            elif fn in repo_rule_vars:
                name = _kw_value(call, "name")
                if isinstance(name, str):
                    (dev_only if is_dev else non_dev).add(name)
            elif (
                isinstance(call.func, ast.Attribute)
                and isinstance(call.func.value, ast.Name)
                and not ext_is_dev.get(call.func.value.id, False)
            ):
                for text in _extract_strs(call, {}):
                    for m in _LABEL_RE.finditer(text):
                        pkg, tgt = m.group(1), m.group(2)
                        if pkg and not pkg.startswith(("visibility", "conditions")):
                            local_targets.add((pkg, tgt or pkg.rsplit("/", 1)[-1]))

    return ModuleInfo(frozenset(non_dev), frozenset(dev_only - non_dev), frozenset(local_targets))


def _owning_pkg(file_path: str, known_pkgs: set[str]) -> str:
    cur = file_path.rsplit("/", 1)[0] if "/" in file_path else ""
    while cur:
        if cur in known_pkgs:
            return cur
        cur = cur.rsplit("/", 1)[0] if "/" in cur else ""
    return ""


def parse_starlark_loads(content: str, file_path: str, owning_pkg: str | None = None) -> list[LoadEntry]:
    """Extract all `load(...)` statements from a BUILD or .bzl file."""
    tree = ast.parse(content, filename=file_path)
    pkg = (file_path.rsplit("/", 1)[0] if "/" in file_path else "") if owning_pkg is None else owning_pkg
    entries: list[LoadEntry] = []
    for stmt in tree.body:
        if not (isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call)):
            continue
        call = stmt.value
        if not (isinstance(call.func, ast.Name) and call.func.id == "load"):
            continue
        if not (call.args and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str)):
            continue
        spec = call.args[0].value
        norm = spec.removeprefix("@@").removeprefix("@") if spec.startswith(("@//", "@@//")) else spec
        ext_repo: str | None = None
        local_bzl: str | None = None
        if norm.startswith("@"):
            raw = norm[1:].lstrip("@")
            ext_repo = raw.split("//", 1)[0] if "//" in raw else raw.split(":", 1)[0]
        elif norm.startswith("//"):
            pkg_part, _, file_part = norm[2:].partition(":")
            local_bzl = f"{pkg_part}/{file_part}" if pkg_part else file_part
        else:
            rel = norm.removeprefix(":")
            local_bzl = f"{pkg}/{rel}" if pkg else rel
        entries.append(LoadEntry(call.lineno, spec, ext_repo, local_bzl))
    return entries


def _build_pkg_map(files: dict[str, str]) -> dict[str, str]:
    pkg_to_build: dict[str, str] = {}
    for path in sorted(files):
        if path == "BUILD.bazel":
            pkg_to_build[""] = path
        elif path == "BUILD":
            pkg_to_build.setdefault("", path)
        elif path.endswith("/BUILD.bazel"):
            pkg_to_build[path[: -len("/BUILD.bazel")]] = path
        elif path.endswith("/BUILD"):
            pkg_to_build.setdefault(path[: -len("/BUILD")], path)
    return pkg_to_build


def _parse_targets(content: str, pkg: str, known_pkgs: set[str]) -> dict[str, tuple[bool, bool, set[tuple[str, str]]]]:
    """Return {target_name: (is_public, is_test, dep_labels)} for a BUILD file."""
    tree = ast.parse(content, filename=f"{pkg}/BUILD.bazel" if pkg else "BUILD.bazel")
    targets: dict[str, tuple[bool, bool, set[tuple[str, str]]]] = {}
    bare_refs: dict[str, set[str]] = {}
    local_strs: dict[str, list[str]] = {}
    default_public = False

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1:
            tgt = stmt.targets[0]
            if isinstance(tgt, ast.Name):
                local_strs[tgt.id] = _extract_strs(stmt.value, local_strs)
            elif (
                isinstance(tgt, (ast.Tuple, ast.List))
                and isinstance(stmt.value, (ast.Tuple, ast.List))
                and len(tgt.elts) == len(stmt.value.elts)
            ):
                for name_elt, val_elt in zip(tgt.elts, stmt.value.elts):
                    if isinstance(name_elt, ast.Name):
                        local_strs[name_elt.id] = _extract_strs(val_elt, local_strs)
            continue
        if isinstance(stmt, ast.AugAssign) and isinstance(stmt.op, ast.Add) and isinstance(stmt.target, ast.Name):
            local_strs[stmt.target.id] = local_strs.get(stmt.target.id, []) + _extract_strs(stmt.value, local_strs)
            continue
        if not (isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call)):
            continue
        call = stmt.value
        if (
            isinstance(call.func, ast.Attribute)
            and isinstance(call.func.value, ast.Name)
            and call.func.attr in ("extend", "append")
            and call.args
        ):
            var = call.func.value.id
            local_strs[var] = local_strs.get(var, []) + _extract_strs(call.args[0], local_strs)
            continue
        fn = call.func.id if isinstance(call.func, ast.Name) else ""
        if fn == "package":
            for kw in call.keywords:
                if kw.arg == "default_visibility":
                    default_public = "//visibility:public" in _extract_strs(kw.value, local_strs)
            continue
        if fn == "exports_files":
            vis_kw = next((kw for kw in call.keywords if kw.arg == "visibility"), None)
            ef_public = True if vis_kw is None else ("//visibility:public" in _extract_strs(vis_kw.value, local_strs))
            srcs_node = call.args[0] if call.args else next((kw.value for kw in call.keywords if kw.arg == "srcs"), None)
            if ef_public and srcs_node is not None:
                for exported in _extract_strs(srcs_node, local_strs):
                    targets.setdefault(exported, (True, False, set()))
                    bare_refs.setdefault(exported, set())
            continue
        if not fn or fn in ("load", "licenses"):
            continue
        name = _kw_value(call, "name")
        if not isinstance(name, str):
            continue
        is_public = default_public
        is_test = fn.endswith(("_test", "_tests")) or "test_wrapper" in fn or fn == "test_suite" or _kw_value(call, "testonly") is True
        deps: set[tuple[str, str]] = set()
        refs: set[str] = set()
        for kw in call.keywords:
            if kw.arg == "visibility":
                is_public = "//visibility:public" in _extract_strs(kw.value, local_strs)
            elif kw.arg != "name":
                for val in _extract_strs(kw.value, local_strs):
                    norm = val.removeprefix("@@").removeprefix("@") if val.startswith(("@//", "@@//")) else val
                    if norm.startswith(":") and len(norm) > 1:
                        deps.add((pkg, norm[1:]))
                    elif "//" in norm:
                        for m in _LABEL_RE.finditer(norm):
                            dp, dn = m.group(1), m.group(2)
                            if dp in known_pkgs and not dp.startswith(("visibility", "conditions")):
                                deps.add((dp, dn or (dp.rsplit("/", 1)[-1] if dp else "")))
                    elif norm and not norm.startswith("@") and kw.arg not in _NON_BARE_REF_ATTRS:
                        refs.add(norm)
        targets[name] = (is_public, is_test, deps)
        bare_refs[name] = refs
    for name, (_, _, deps) in targets.items():
        deps.update((pkg, ref) for ref in bare_refs[name] if ref in targets and ref != name)
    return targets


def _matches_prefix(pkg: str, prefix: str) -> bool:
    return pkg.startswith(prefix) if prefix.endswith("/") else (pkg == prefix or pkg.startswith(prefix + "/"))


def derive_production_packages(
    files: dict[str, str],
    seed_prefixes: tuple[str, ...],
    exclude_prefixes: tuple[str, ...],
    module_targets: frozenset[tuple[str, str]],
) -> dict[str, str]:
    """Derive production packages via target-level BFS from public non-test seed targets."""
    pkg_to_build = _build_pkg_map(files)
    known_pkgs = set(pkg_to_build)
    all_targets = {pkg: _parse_targets(files[bf], pkg, known_pkgs) for pkg, bf in pkg_to_build.items()}
    derived: dict[str, str] = {}
    visited: set[tuple[str, str]] = set()
    queue: deque[tuple[str, str]] = deque()

    for pkg in sorted(known_pkgs):
        if any(_matches_prefix(pkg, s) for s in seed_prefixes) and not any(_matches_prefix(pkg, e) for e in exclude_prefixes):
            for tname, (is_pub, is_test, _) in sorted(all_targets[pkg].items()):
                if is_pub and not is_test:
                    derived.setdefault(pkg, "seed")
                    visited.add((pkg, tname))
                    queue.append((pkg, tname))

    for pkg, tname in sorted(module_targets):
        if pkg in known_pkgs:
            derived.setdefault(pkg, "MODULE.bazel")
            if (pkg, tname) not in visited:
                visited.add((pkg, tname))
                queue.append((pkg, tname))

    while queue:
        pkg, tname = queue.popleft()
        info = all_targets.get(pkg, {}).get(tname)
        if not info:
            continue
        for dp, dn in sorted(info[2]):
            derived.setdefault(dp, f"//{pkg}:{tname}")
            if (dp, dn) not in visited:
                visited.add((dp, dn))
                queue.append((dp, dn))
    return derived


def find_violations(
    files: dict[str, str],
    seed_prefixes: tuple[str, ...],
    exclude_prefixes: tuple[str, ...] = (),
    forbidden_non_crate_loads: tuple[str, ...] = _DEFAULT_FORBIDDEN_NON_CRATE_LOADS,
) -> list[str]:
    """Return all downstream-load violations for the given workspace snapshot."""
    module_info = parse_module_bazel(files["MODULE.bazel"])
    pkg_to_build = _build_pkg_map(files)
    known_pkgs = set(pkg_to_build)
    prod_pkgs = derive_production_packages(files, seed_prefixes, exclude_prefixes, module_info.non_dev_local_targets)
    loads_cache: dict[str, list[LoadEntry]] = {}

    def get_loads(path: str) -> list[LoadEntry]:
        if path not in loads_cache:
            loads_cache[path] = parse_starlark_loads(files[path], path, _owning_pkg(path, known_pkgs)) if path in files else []
        return loads_cache[path]

    violations: list[str] = []
    for pkg in sorted(prod_pkgs):
        build_file, origin, is_crate = pkg_to_build[pkg], prod_pkgs[pkg], pkg.startswith("crates/")
        seen_files = {build_file}
        work: deque[tuple[str, list[str]]] = deque([(build_file, [build_file])])
        while work:
            cur_file, chain = work.popleft()
            for entry in get_loads(cur_file):
                via = " -> ".join(chain)
                if entry.ext_repo and entry.ext_repo not in module_info.non_dev_repos:
                    violations.append(
                        f"{via}:{entry.lineno}: production package //{pkg} (from {origin}) "
                        f"loads dev-only repo @{entry.ext_repo} ({entry.spec})"
                    )
                if not is_crate and any(
                    entry.spec == f or entry.spec.startswith((f + "//", f + ":"))
                    for f in forbidden_non_crate_loads
                ):
                    violations.append(
                        f"{via}:{entry.lineno}: non-crate production package //{pkg} "
                        f"(from {origin}) loads test macro {entry.spec}; move tests to a subpackage"
                    )
                if entry.local_bzl and entry.local_bzl not in seen_files and entry.local_bzl in files:
                    seen_files.add(entry.local_bzl)
                    work.append((entry.local_bzl, [*chain, entry.local_bzl]))
    return violations
