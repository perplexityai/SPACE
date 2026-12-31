use super::*;
use crate::config::Mode;

const MODULE: &str = "\
bazel_dep(name = \"rules_x\", version = \"1.0\")
archive_override(
    module_name = \"rules_x\",
    urls = [\"https://github.com/a/rules_x/archive/abc.tar.gz\"],  # pin
)
use_repo(crates, \"a\")
http_file(name = \"f\", urls = [\"https://host.dev/f\"], build_file_content = \"\"\"
filegroup()
\"\"\")
";

fn tree(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("a temporary directory");
    for (path, text) in files {
        let path = dir.path().join(path);
        fs::create_dir_all(path.parent().expect("a parent")).expect("create it");
        fs::write(path, text).expect("write a file");
    }
    dir
}

fn config() -> ExternalSourcesConfig {
    ExternalSourcesConfig {
        list: "external-sources.txt".to_owned(),
        mode: Mode::Required,
    }
}

fn behaviours(root: &Path) -> Vec<&'static str> {
    check(root, &config())
        .expect("the tree is readable")
        .expect("the inputs are present")
        .into_iter()
        .map(|finding| finding.behaviour)
        .collect()
}

fn lock(version: &str, source: &str) -> String {
    format!("[[package]]\nname = \"c\"\nversion = \"{version}\"\nsource = \"{source}\"\n")
}

#[test]
fn a_changed_source_fails_until_the_list_is_regenerated() {
    let dir = tree(&[
        ("MODULE.bazel", MODULE),
        ("Cargo.lock", &lock("1.0.0", CRATES_IO)),
    ]);
    let root = dir.path();
    assert_eq!(write(root, &config()).expect("write the list"), Some(2));
    // A multi-line string stays on its source's line.
    assert_eq!(behaviours(root), Vec::<&str>::new());

    // Layout, comments, `use_repo`, a registry version and a crates.io
    // version change nothing.
    let edited = MODULE
        .replace("# pin", "# another comment")
        .replace("    module_name", "  module_name")
        .replace("version = \"1.0\"", "version = \"1.1\"")
        .replace("use_repo(crates, \"a\")", "use_repo(crates, \"a\", \"b\")");
    fs::write(root.join("MODULE.bazel"), edited).expect("edit");
    fs::write(root.join("Cargo.lock"), lock("1.0.1", CRATES_IO)).expect("edit");
    assert_eq!(behaviours(root), Vec::<&str>::new());

    fs::write(root.join("MODULE.bazel"), MODULE.replace("abc", "def")).expect("edit");
    assert_eq!(behaviours(root), ["unlisted", "stale_entries"]);
    write(root, &config()).expect("write the list");
    assert_eq!(behaviours(root), Vec::<&str>::new());
}

#[test]
fn each_kind_of_source_is_listed() {
    let sum = "0".repeat(64);
    let dir = tree(&[
        ("MODULE.bazel", ""),
        (
            "Cargo.lock",
            &lock("1.0.0", "git+https://host.dev/c?rev=1#1"),
        ),
        (
            "docker/Dockerfile.x",
            &format!(
                "ARG TOOL_VERSION=1.2\nFROM debian:12 AS b\nRUN curl \\\n  https://host.dev/t && echo {sum}\n"
            ),
        ),
        (
            "repo.bzl",
            "def _impl(ctx):\n    \"\"\"See https://host.dev/doc.\"\"\"\n    ctx.download(\n        url = ctx.attr.url,\n    )\n",
        ),
        (
            "get.sh",
            "# curl https://host.dev/comment\nK_VERSION=\"v1\"\nsum_sha256=hashlib.sha256(x)\n\
             curl \"https://host.dev/$K_VERSION\"\n",
        ),
        ("probe.sh", "PORT_VERSION=1\ncurl http://127.0.0.1:80/\n"),
    ]);
    let found: Vec<String> = scan(dir.path())
        .expect("the tree is readable")
        .into_keys()
        .collect();
    assert_eq!(
        found,
        [
            "Cargo.lock: c git+https://host.dev/c?rev=1#1".to_owned(),
            "docker/Dockerfile.x: FROM debian:12 AS b".to_owned(),
            "docker/Dockerfile.x: TOOL_VERSION=1.2".to_owned(),
            format!("docker/Dockerfile.x: checksum {sum}"),
            "docker/Dockerfile.x: https://host.dev/t".to_owned(),
            "get.sh: K_VERSION=v1".to_owned(),
            "get.sh: https://host.dev/$K_VERSION".to_owned(),
            "repo.bzl: ctx.download(url = ctx.attr.url)".to_owned(),
        ]
    );
}

#[test]
fn a_tree_without_a_module_file_is_skipped() {
    let dir = tree(&[("Cargo.lock", "")]);
    assert!(check(dir.path(), &config()).expect("readable").is_none());
}
