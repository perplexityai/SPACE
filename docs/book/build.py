"""Stage only the public chapters, build mdBook, and pin repository links."""

from html import escape
from html.parser import HTMLParser
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from urllib.parse import unquote, urlsplit, urlunsplit

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "target/docs/guide"
sys.path.insert(0, str(ROOT / "docs/site"))
from theme_assets import ASSETS as THEME_ASSETS, stage_theme_assets

SUMMARY = ROOT / "docs/book/SUMMARY.md"
# Explicit publication boundary: exactly the chapters linked from SUMMARY.md.
# No recursive copies from docs/.
CHAPTERS = tuple(re.findall(r"\]\(([^)]+)\)", SUMMARY.read_text()))
# Top-level docs/*.md pages deliberately left out of the guide. Every other
# top-level page must appear in SUMMARY.md, so a new page cannot silently miss
# the published guide.
UNPUBLISHED = {
    "runtime-manager-catalog.md": "prototype; artifacts are not selectable yet",
    "snapshot-upload-streaming.md": "implementation notes and measurements",
}
ASSETS = ("guide.css", "navigation.css", "page-toc.js", "mermaid-init.js", "LICENSE-mdBook.txt")
TEMPLATES = ("index.hbs", "header.hbs", "toc.js.hbs")
LIBRARY_ASSETS = {
    "mermaid.min.js": "target/docs/diagram/mermaid.min.js",
    "MERMAID-LICENSES.txt": "target/docs/diagram/MERMAID-LICENSES.txt",
}


def chapter_source(chapter):
    if chapter == "development.md":
        return ROOT / "README.md"
    if chapter == "contributing.md":
        return ROOT / "CONTRIBUTING.md"
    return ROOT / "docs" / chapter


def chapter_markdown(chapter):
    source = chapter_source(chapter).read_text()
    if chapter != "development.md":
        return source
    sections = re.findall(r"^## Development\n(.*?)(?=^## |\Z)", source, re.MULTILINE | re.DOTALL)
    if len(sections) != 1:
        raise ValueError("README must contain exactly one Development section")
    return "# Development workflow\n" + sections[0]


def _load_bazel_staged_manifest():
    manifest_path = os.environ.get("SPACE_DOCS_STAGED_MANIFEST")
    if not manifest_path:
        raise ValueError("SPACE_DOCS_BAZEL_STAGED=1 requires SPACE_DOCS_STAGED_MANIFEST")
    return {
        line.strip()
        for line in Path(manifest_path).read_text(encoding="utf-8").splitlines()
        if line.strip()
    }


def git(*args):
    # Bazel sandboxed doc actions intentionally omit `.git` and the host `git`
    # binary so builds remain hermetic and cacheable. `bazel/docs_runner.py`
    # stages only declared Bazel inputs into a fresh temporary tree and sets
    # SPACE_DOCS_BAZEL_STAGED=1, SPACE_DOCS_COMMIT, and SPACE_DOCS_STAGED_MANIFEST.
    # The clean-checkout check is inapplicable because no untracked host files
    # enter the staged tree, and tracked-file checks validate against the staged
    # manifest. Direct non-Bazel runs preserve the real `git` guards.
    bazel_staged = os.environ.get("SPACE_DOCS_BAZEL_STAGED") == "1"
    commit = os.environ.get("SPACE_DOCS_COMMIT")
    if bazel_staged and commit:
        if args == ("rev-parse", "HEAD"):
            return commit
        if args and args[0] == "status":
            return ""
        if len(args) == 3 and args[:2] == ("ls-files", "--error-unmatch"):
            rel = Path(args[2])
            rel_posix = rel.as_posix()
            staged_files = _load_bazel_staged_manifest()
            candidate = (ROOT / rel).resolve()
            if (
                rel.is_absolute()
                or ".." in rel.parts
                or ".git" in rel.parts
                or rel_posix not in staged_files
                or not candidate.is_relative_to(ROOT.resolve())
                or not candidate.is_file()
            ):
                raise ValueError(f"Untracked or missing file: {args[2]}")
            return rel_posix
        if args == ("ls-files", "docs/*.md"):
            staged_files = _load_bazel_staged_manifest()
            return "\n".join(
                rel
                for rel in sorted(staged_files)
                if rel.startswith("docs/") and "/" not in rel[len("docs/"):] and rel.endswith(".md")
                and (ROOT / rel).is_file()
            )
        raise ValueError(f"Unsupported git command in SPACE_DOCS_BAZEL_STAGED mode: {args!r}")
    return subprocess.check_output(
        ["git", *args], cwd=ROOT, text=True
    ).strip()


def stage_sources(stage):
    (stage / "src").mkdir(parents=True)
    shutil.copyfile(ROOT / "docs/book/book.toml", stage / "book.toml")
    shutil.copyfile(ROOT / "docs/book/SUMMARY.md", stage / "src/SUMMARY.md")
    for asset in ASSETS:
        shutil.copyfile(ROOT / "docs/book" / asset, stage / asset)
    for asset, source in LIBRARY_ASSETS.items():
        shutil.copyfile(ROOT / source, stage / asset)
    stage_theme_assets(ROOT, stage / "theme")
    for name in TEMPLATES:
        source = ROOT / "docs/book/theme" / name
        if source.resolve() != source or not source.is_file():
            raise ValueError(f"Missing or unsafe Guide template: {name}")
        shutil.copyfile(source, stage / "theme" / name)
    for chapter in CHAPTERS:
        (stage / "src" / chapter).write_text(chapter_markdown(chapter))


def repository_link(href, output, commit, source_page=None):
    """Leave book links relative; send other file links to this source revision."""
    url = urlsplit(href)
    if url.scheme or url.netloc or not url.path:
        return href
    path = Path(unquote(url.path))
    if path.is_absolute():
        raise ValueError(f"Root-relative link is not prefix-safe: {href}")
    if (output / path).resolve().is_relative_to(output.resolve()):
        if (output / path).is_file():
            return href
    origin = source_page.parent if source_page else ROOT / "docs"
    source = (origin / path).resolve()
    # mdBook converts Markdown destinations to .html before this pass.
    if source.suffix == ".html":
        source = source.with_suffix(".md")
    for chapter in CHAPTERS:
        if source != chapter_source(chapter):
            continue
        fragment = url.fragment
        if chapter == "development.md":
            if fragment != "development":
                continue
            fragment = ""
        return urlunsplit(("", "", Path(chapter).with_suffix(".html").name, url.query, fragment))
    relative = source.relative_to(ROOT)
    git("ls-files", "--error-unmatch", relative.as_posix())
    if not source.is_file():
        raise ValueError(f"Missing source link: {href}")
    return urlunsplit((
        "https", "github.com",
        f"/perplexityai/SPACE/blob/{commit}/{relative.as_posix()}",
        url.query, url.fragment,
    ))


class RepositoryLinks(HTMLParser):
    def __init__(self, output, commit, source_page=None):
        super().__init__(convert_charrefs=False)
        self.output = output
        self.commit = commit
        self.source_page = source_page
        self.replacements = {}

    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        href = dict(attrs).get("href")
        if href is None:
            return
        # The shared header's destination is relative to docs/, independent
        # of the canonical source directory of the current chapter.
        source_page = None if "docs-api-link" in dict(attrs).get("class", "").split() else self.source_page
        target = repository_link(href, self.output, self.commit, source_page)
        if target == href:
            return
        original = self.get_starttag_text()
        rewritten, count = re.subn(
            r"""(\bhref\s*=\s*)(["']).*?\2""",
            lambda match: f'{match[1]}"{escape(target, quote=True)}"',
            original, count=1,
        )
        if count != 1:
            raise ValueError(f"Cannot rewrite link: {original}")
        self.replacements[original] = rewritten


def build():
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    commit = git("rev-parse", "HEAD")
    with tempfile.TemporaryDirectory(prefix="guide-", dir=OUTPUT.parent) as temp:
        stage = Path(temp)
        stage_sources(stage)
        version = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
        header = stage / "theme/header.hbs"
        header.write_text(header.read_text().replace("{{ space_version }}", escape(version)))
        subprocess.run(["mdbook", "build", str(stage)], check=True)
        rendered = stage / "book"
        for asset in (*LIBRARY_ASSETS, "LICENSE-mdBook.txt"):
            shutil.copyfile(stage / asset, rendered / asset)
        (rendered / "theme").mkdir(exist_ok=True)
        for asset in THEME_ASSETS:
            shutil.copyfile(stage / "theme" / asset, rendered / "theme" / asset)
        # Rewrite each chapter in its canonical source directory. Apply the
        # same unambiguous link rewrites to mdBook's concatenated print page.
        print_links = {}
        pages = sorted(rendered.glob("*.html"), key=lambda page: page.name == "print.html")
        for page in pages:
            chapter = "introduction.md" if page.name == "index.html" else page.with_suffix(".md").name
            source_page = chapter_source(chapter) if chapter in CHAPTERS else None
            html = page.read_text()
            if page.name == "print.html":
                # mdBook normally prints 100 ms after load, before an async
                # diagram may finish. The initializer resolves even on failure.
                print_call = "window.setTimeout(window.print, 100);"
                if html.count(print_call) != 1:
                    raise ValueError("Review mdBook print readiness after an upgrade")
                html = html.replace(print_call, (
                    "(window.spaceDiagramsReady || Promise.resolve()).then(() => "
                    "window.setTimeout(window.print, 100));"
                ))
                for original, rewritten in print_links.items():
                    html = html.replace(original, rewritten)
            links = RepositoryLinks(rendered, commit, source_page)
            links.feed(html)
            for original, rewritten in links.replacements.items():
                if original in print_links and print_links[original] != rewritten:
                    raise ValueError(f"Ambiguous source link in print output: {original}")
                print_links[original] = rewritten
                html = html.replace(original, rewritten)
            source_url = f"https://github.com/perplexityai/SPACE/tree/{commit}"
            if source_page:
                source_url = f"https://github.com/perplexityai/SPACE/blob/{commit}/{source_page.relative_to(ROOT).as_posix()}"
                if chapter == "development.md":
                    source_url += "#development"
            html = html.replace("</main>", (
                '<footer class="docs-build">'
                f'<a href="{source_url}">Source {commit[:8]}</a>'
                ' · <a href="build.json">Build details</a></footer></main>'
            ))
            page.write_text(html)
        metadata = {
            "commit": commit,
            "dirty": bool(git("status", "--porcelain", "--untracked-files=normal")),
            "chapters": list(CHAPTERS),
            "diagramRenderer": "mermaid " + json.loads(
                (ROOT / "docs/api/node_modules/mermaid/package.json").read_text()
            )["version"],
            "chapterSources": {
                chapter: {
                    "path": chapter_source(chapter).relative_to(ROOT).as_posix(),
                    "sha256": sha256(chapter_markdown(chapter).encode()).hexdigest(),
                }
                for chapter in CHAPTERS
            },
            "files": {
                file.relative_to(rendered).as_posix(): sha256(file.read_bytes()).hexdigest()
                for file in sorted(rendered.rglob("*")) if file.is_file()
            },
        }
        (rendered / "build.json").write_text(json.dumps(metadata, indent=2) + "\n")
        if OUTPUT.is_symlink():
            raise ValueError(f"Refusing symlink output directory: {OUTPUT}")
        if OUTPUT.exists():
            shutil.rmtree(OUTPUT)
        shutil.move(rendered, OUTPUT)
    print(f"Built SPACE Guide from {commit} in target/docs/guide")


if __name__ == "__main__":
    build()
