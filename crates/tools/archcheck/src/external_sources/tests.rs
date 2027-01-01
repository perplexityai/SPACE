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

fn listed_sources(dir: &tempfile::TempDir) -> Vec<String> {
    scan(dir.path())
        .expect("the tree is readable")
        .into_keys()
        .collect()
}

#[test]
fn what_awk_reads_is_not_a_pin() {
    let dir = tree(&[(
        "get.sh",
        "curl -fsSL https://host.dev/t -o t\n\
         SHA256=$(sha256sum \"${WORK_DIR}/t\" | awk '{ print $1 }')\n\
         t_sha256=$(awk -F'|' '$2 == name {print $1}' \"${dir}/SHA256SUMS\")\n\
         current_version=$(awk 'NR == 1 {print $2}' <<< \"$e2fsck_output\")\n\
         K_VERSION=$(normalize \"${K_VERSION:-v1.2}\")\n\
         T_VERSION=$(awk '{print $1}' list || echo \"3.4\")\n",
    )]);
    assert_eq!(
        listed_sources(&dir),
        [
            "get.sh: K_VERSION=$(normalize \"${K_VERSION:-v1.2}\")",
            "get.sh: T_VERSION=$(awk '{print $1}' list || echo \"3.4\")",
            "get.sh: https://host.dev/t",
        ]
    );
}

#[test]
fn an_address_of_this_machine_is_not_a_pin() {
    let dir = tree(&[(
        "docker/Dockerfile.x",
        "ENV API_URL=http://localhost:8080\n\
         ENV DATABASE_URL=postgres://postgres@127.0.0.1:${port}/postgres\n\
         ENV BIND_URL=http://[::1]:9000\n\
         ENV MIRROR_URL=http://10.0.0.5:8080\n\
         ENV ALIAS_URL=http://127.0.0.1.nip.io:8080\n\
         ENV USER_URL=http://localhost@host.dev:8080\n\
         ENV PATH_URL=\"https://${MIRROR}/t-1.2.tgz\"\n",
    )]);
    // Changing a local default changes nothing.
    assert_eq!(
        listed_sources(&dir),
        [
            "docker/Dockerfile.x: ALIAS_URL=http://127.0.0.1.nip.io:8080",
            "docker/Dockerfile.x: MIRROR_URL=http://10.0.0.5:8080",
            "docker/Dockerfile.x: PATH_URL=https://${MIRROR}/t-1.2.tgz",
            "docker/Dockerfile.x: USER_URL=http://localhost@host.dev:8080",
        ]
    );
}

#[test]
fn what_a_smoke_test_builds_at_run_time_is_not_a_pin() {
    let dir = tree(&[(
        "smoke.py",
        "urlopen(request)\n\
         url = self.config.api_url.rstrip(\"/\") + \"/admin/api/v1/groups\"\n\
         url=self.environment.get(\"CONSOLE_URL\") or \"http://127.0.0.1:3000\",\n\
         tag=f\"watch-{uuid.uuid4().hex}\",\n\
         a = f\"https://api.{args.domain}\"\n\
         b = \"https://api.\" + domain\n\
         url=f\"https://49983-{sandbox_id}.{domain}{path}\",\n\
         TOOL_URL = urljoin(base, \"/releases/v1.2.3/tool.tgz\")\n\
         IMAGE_TAG=f\"tool-{arch}-5.6\"\n\
         c = \"https://dl.host.dev{path}\"\n",
    )]);
    let found = listed_sources(&dir);
    assert_eq!(
        found,
        [
            "smoke.py: IMAGE_TAG=f\"tool-{arch}-5.6",
            "smoke.py: TOOL_URL=urljoin(base, \"/releases/v1.2.3/tool.tgz\")",
            "smoke.py: https://dl.host.dev{path}",
        ]
    );
}

#[test]
fn a_templated_domain_keeps_a_url_whose_path_names_a_download() {
    let dir = tree(&[(
        "get.sh",
        "curl https://dl.{domain}/v3/tool.tgz\n\
         curl https://dl.{domain}/v3/tool\n\
         curl https://dl.{domain}/latest/tool.tgz\n\
         TOOL_URL=https://get.{domain}/v4/tool\n\
         curl https://api.{domain}{path}\n\
         curl https://api. https://api.{args.domain} https://api.{site}\n\
         curl https://49983-{sandbox_id}.{args.data_domain}{path}\n\
         curl https://api.{domain}/items/{item.v2}\n",
    )]);
    assert_eq!(
        listed_sources(&dir),
        [
            "get.sh: TOOL_URL=https://get.{domain}/v4/tool",
            "get.sh: https://dl.{domain}/latest/tool.tgz",
            "get.sh: https://dl.{domain}/v3/tool",
            "get.sh: https://dl.{domain}/v3/tool.tgz",
        ]
    );
}

/// Git on the fixture alone, whatever a hook set for this process.
fn git(root: &Path, args: &[&str]) {
    let mut command = std::process::Command::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    let status = command
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .arg("-C")
        .arg(root)
        .args(args)
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?}");
}

const FETCH: &str = "curl https://host.dev/t\n";

#[test]
fn untracked_and_ignored_files_are_not_sources() {
    let dir = tree(&[
        (".gitignore", "ignored.sh\n"),
        ("tracked.sh", FETCH),
        ("ignored.sh", FETCH),
        ("scratch/untracked.sh", FETCH),
    ]);
    git(dir.path(), &["init", "-q"]);
    git(dir.path(), &["add", ".gitignore", "tracked.sh"]);
    assert_eq!(listed_sources(&dir), ["tracked.sh: https://host.dev/t"]);
}

#[test]
fn a_staged_new_file_is_a_source() {
    let dir = tree(&[("new/staged.sh", FETCH)]);
    git(dir.path(), &["init", "-q"]);
    git(dir.path(), &["add", "new/staged.sh"]);
    assert_eq!(listed_sources(&dir), ["new/staged.sh: https://host.dev/t"]);
}

#[test]
fn without_git_every_file_is_a_source() {
    let dir = tree(&[("copied.sh", FETCH)]);
    assert_eq!(listed_sources(&dir), ["copied.sh: https://host.dev/t"]);
}

#[test]
fn a_checkout_git_cannot_list_is_an_error() {
    let dir = tree(&[(".git", "gitdir: missing\n"), ("copied.sh", FETCH)]);
    let error = scan(dir.path()).expect_err("no silent fallback to every file");
    assert!(error.to_string().contains("git ls-files"), "{error}");
}

#[test]
fn a_literal_default_of_a_parameter_expansion_is_a_pin() {
    let dir = tree(&[(
        "get.sh",
        "curl https://host.dev/t\n\
         UV_VERSION=\"${SPACE_UV_VERSION:-0.13.4}\"\n\
         KERNEL_VERSION=${A:-${B:-6.1.155}}\n\
         TOOL_VERSION=\"${SPACE_TOOL_VERSION}\"\n\
         NEXT_VERSION=\"${1:-$OTHER_2}\"\n\
         API_URL=\"${API:-http://127.0.0.1:3000}\"\n",
    )]);
    assert_eq!(
        listed_sources(&dir),
        [
            "get.sh: KERNEL_VERSION=${A:-${B:-6.1.155}}",
            "get.sh: UV_VERSION=${SPACE_UV_VERSION:-0.13.4}",
            "get.sh: https://host.dev/t",
        ]
    );
}

#[test]
fn an_argument_that_names_an_image_is_a_source() {
    let dockerfile = |base: &str, tools: &str| {
        format!(
            "ARG BASE_IMAGE={base}\nARG STAGE=\"${{BASE_IMAGE}}\"\nARG TOOLS={tools}\n\
             ARG UNUSED=alpine:edge\nFROM ${{STAGE}}\nCOPY --from=$TOOLS /t /t\n"
        )
    };
    let dir = tree(&[
        ("MODULE.bazel", ""),
        ("Dockerfile", &dockerfile("alpine:latest", "tools:stable")),
    ]);
    let root = dir.path();
    write(root, &config()).expect("write the list");
    assert_eq!(behaviours(root), Vec::<&str>::new());
    let list = fs::read_to_string(root.join("external-sources.txt")).expect("the list");
    assert!(!list.contains("UNUSED"), "{list}");

    for edited in [
        dockerfile("ubuntu:latest", "tools:stable"),
        dockerfile("alpine:latest", "tools:edge"),
    ] {
        fs::write(root.join("Dockerfile"), edited).expect("edit");
        assert_eq!(behaviours(root), ["unlisted", "stale_entries"]);
    }
}

#[test]
fn a_dated_snapshot_pin_is_a_source() {
    let found = |line: &str| super::dockerfile_sources(&format!("FROM scratch\n{line}\n"));
    for name in ["UBUNTU_SNAPSHOT", "DEBIAN_SNAPSHOT"] {
        assert_ne!(
            found(&format!("ARG {name}=20260101T000000Z")),
            found(&format!("ARG {name}=20260202T000000Z")),
            "{name}"
        );
    }
    // A name that only begins with it, or holds it mid-way, pins nothing.
    for line in [
        "ENV SNAPSHOT_EXISTS_SQL=\"SELECT 1\"",
        "ENV NODE_SNAPSHOT_NAME=[a-z]+",
    ] {
        assert_eq!(found(line), found(""), "{line}");
    }
}

#[test]
fn a_from_that_names_no_earlier_stage_is_a_source() {
    let found = |text: &str| -> Vec<String> {
        super::dockerfile_sources(text)
            .into_iter()
            .map(|(item, _)| item)
            .filter(|item| item.starts_with("--from="))
            .collect()
    };
    assert_eq!(
        found("FROM scratch AS Build\nFROM scratch\nCOPY --from=alpine /a /a\n"),
        ["--from=alpine"]
    );
    // A stage named later is an image where it is used.
    assert_eq!(
        found("FROM scratch\nCOPY --from=tools /a /a\nFROM scratch AS tools\n"),
        ["--from=tools"]
    );
    assert_eq!(
        found(
            "FROM scratch AS Build\nFROM scratch\nCOPY --from=build /a /a\nCOPY --from=0 /b /b\nCOPY --from=$TOOLS /c /c\n"
        ),
        Vec::<String>::new()
    );
}

#[test]
fn a_registry_package_is_listed_with_its_version_and_checksum() {
    let found = |source: &str, version: &str, checksum: &str| {
        super::lock_sources(
            std::path::Path::new("Cargo.lock"),
            &format!("[[package]]\nname = \"x\"\nversion = \"{version}\"\nsource = \"{source}\"\nchecksum = \"{checksum}\"\n"),
        )
        .expect("a lock file")
    };
    for source in [
        "registry+https://packages.host.dev/index",
        "sparse+https://packages.host.dev/index/",
    ] {
        let first = found(source, "1.0.0", "aa");
        assert_ne!(first, found(source, "1.1.0", "aa"), "{source}");
        assert_ne!(first, found(source, "1.0.0", "bb"), "{source}");
    }
}
