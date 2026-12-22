"""Guard against pin drift between MODULE.bazel and install-prereqs.sh.

While both Bazel system_tools and infra/space/kind/scripts/install-prereqs.sh
exist, kind, kubectl, and grpcurl must stay pinned to identical versions and
SHA-256 digests across all four supported platforms.
"""

from __future__ import annotations

import pathlib
import re
import unittest

PLATFORMS = {
    "linux-amd64": "linux_x86_64",
    "linux-arm64": "linux_aarch64",
    "darwin-amd64": "darwin_x86_64",
    "darwin-arm64": "darwin_arm64",
}

TOOLS = ("kind", "kubectl", "grpcurl")


def parse_install_prereqs(text: str) -> tuple[dict[str, str], dict[tuple[str, str], str]]:
    """Return (versions_by_tool, sha256_by_(tool, shell_platform))."""
    versions: dict[str, str] = {}
    for tool in TOOLS:
        m = re.search(rf"^{tool.upper()}_DEFAULT_VERSION=(\S+)\s*$", text, re.MULTILINE)
        if not m:
            raise AssertionError(f"missing {tool.upper()}_DEFAULT_VERSION in install-prereqs.sh")
        versions[tool] = m.group(1)

    digests: dict[tuple[str, str], str] = {}
    current_platform: str | None = None
    for line in text.splitlines():
        stripped = line.strip()
        plat_match = re.match(r"^(linux-amd64|linux-arm64|darwin-amd64|darwin-arm64)\)$", stripped)
        if plat_match:
            current_platform = plat_match.group(1)
            continue
        if stripped == ";;":
            current_platform = None
            continue
        if current_platform is not None:
            pin_match = re.match(r"^pin\s+(KIND|KUBECTL|GRPCURL)\s+([0-9a-f]{64})$", stripped)
            if pin_match:
                tool = pin_match.group(1).lower()
                digests[(tool, current_platform)] = pin_match.group(2)

    return versions, digests


def parse_module_bazel(text: str) -> dict[str, tuple[str, str]]:
    """Return {repo_name: (sha256, first_url)} for kind/kubectl/grpcurl repos."""
    repos: dict[str, tuple[str, str]] = {}
    block_re = re.compile(r"(?:http_file|http_archive)\((.*?)\n\)", re.DOTALL)
    for match in block_re.finditer(text):
        body = match.group(1)
        name_m = re.search(r'name\s*=\s*"([^"]+)"', body)
        if not name_m:
            continue
        name = name_m.group(1)
        if not any(name.startswith(f"{t}_") for t in TOOLS):
            continue
        sha_m = re.search(r'sha256\s*=\s*"([0-9a-f]{64})"', body)
        url_m = re.search(r'urls\s*=\s*\[\s*"([^"]+)"', body)
        if not sha_m or not url_m:
            raise AssertionError(f"incomplete pin for {name} in MODULE.bazel")
        repos[name] = (sha_m.group(1), url_m.group(1))
    return repos


class PrereqPinsDriftTest(unittest.TestCase):
    def test_module_bazel_matches_install_prereqs(self) -> None:
        module_path = pathlib.Path("MODULE.bazel")
        prereqs_path = pathlib.Path("infra/space/kind/scripts/install-prereqs.sh")

        versions, prereq_digests = parse_install_prereqs(prereqs_path.read_text(encoding="utf-8"))
        module_repos = parse_module_bazel(module_path.read_text(encoding="utf-8"))

        for tool in TOOLS:
            version = versions[tool]
            for shell_plat, bazel_plat in PLATFORMS.items():
                if tool == "grpcurl":
                    bazel_plat = bazel_plat.replace("darwin", "osx").replace("aarch64", "arm64")
                repo_name = f"{tool}_{bazel_plat}"
                self.assertIn(repo_name, module_repos, f"missing {repo_name} in MODULE.bazel")
                self.assertIn(
                    (tool, shell_plat),
                    prereq_digests,
                    f"missing {tool} {shell_plat} pin in install-prereqs.sh",
                )
                mod_sha, mod_url = module_repos[repo_name]
                self.assertEqual(
                    mod_sha,
                    prereq_digests[(tool, shell_plat)],
                    f"sha256 drift for {repo_name} between MODULE.bazel and install-prereqs.sh",
                )
                self.assertIn(
                    version,
                    mod_url,
                    f"version drift for {repo_name}: expected {version} in {mod_url}",
                )
