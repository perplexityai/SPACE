//! archcheck over temporary workspaces: the library for counting, the
//! inventory, findings and the baseline; the binary for modes, exit codes,
//! formats and arguments.

use std::{collections::BTreeMap, fs, path::Path, process::Command};

use pplx_space_archcheck::{
    Baseline, Context, Renames, check,
    config::BaseArchitecture,
    context::code_lines,
    finding::Finding,
    report::{Format, render},
    skipped, write_baseline,
};
use serde_json::{Value, json};
use tempfile::TempDir;

/// A file of `lines` code lines.
fn code(lines: usize) -> String {
    "let x = 1;\n".repeat(lines)
}

const ADVISORY: [&str; 5] = ["advisory"; 5];

/// The summary's line when no base architecture is given.
const POLICY_SKIPPED: &str =
    "archcheck: crate_names.policy_changed skipped (no --base-architecture given)\n";

/// The summary's lines when neither base is given, with [`old_tables_config`].
const SKIPPED: &str = "archcheck: pattern_ratchet.old.no_new_entries and \
                       pattern_ratchet.old.no_raised_caps skipped (no --base-baseline given)\n\
                       archcheck: crate_names.no_new allows only the 16 crates listed when the \
                       rule was added in [crate_names] (no --base-baseline given)\n\
                       archcheck: crate_names.policy_changed skipped (no --base-architecture \
                       given)\n";

/// `crate_names`' lines after the other skip lines, for a base baseline
/// without `[crate_names]` and no base architecture.
const CRATE_NAMES_SKIPPED: [&str; 2] = [
    "the base branch's architecture-baseline.toml has no [crate_names] table; crate_names.no_new \
     allows only the 16 crates listed when the rule was added in [crate_names]",
    "crate_names.policy_changed skipped (no --base-architecture given)",
];

/// `[rules.crate_names]` with the repository's tokens, `no_new` required and
/// the other two behaviours advisory.
const CRATE_NAMES: &str = "[rules.crate_names]\n\
                           banned_tokens = [\"common\", \"shared\", \"util\", \"utils\", \
                           \"helper\", \"helpers\", \"misc\", \"core\"]\n\
                           allow = []\n\
                           [rules.crate_names.no_new]\nmode = \"required\"\n\
                           [rules.crate_names.stale_entries]\nmode = \"advisory\"\n\
                           [rules.crate_names.policy_changed]\nmode = \"advisory\"\n";

/// [`CRATE_NAMES`] with its `key` line replaced with `key = <value>`.
fn with_crate_names(key: &str, value: &str) -> String {
    let advisory = CRATE_NAMES;
    let line = advisory
        .lines()
        .find(|line| line.starts_with(&format!("{key} = ")))
        .expect("CRATE_NAMES has the key");
    advisory.replace(line, &format!("{key} = {value}"))
}

/// `[crate_names]` with these entries.
fn tables(crate_names: &[(&str, &str)]) -> String {
    let mut text = String::from("[crate_names]\n");
    for (name, member) in crate_names {
        text.push_str(&format!("{name:?} = {member:?}\n"));
    }
    text
}

/// A member manifest for package `name`. Its library's source is outside
/// `src/`, so that it is not a production file, and need not exist.
fn package(name: &str) -> String {
    format!("[package]\nname = {name:?}\n[lib]\npath = \"lib.rs\"\n")
}

/// A workspace with members `crates/a` and `crates/b`, [`CRATE_NAMES`] and an
/// empty baseline, with `files` written over those defaults.
fn workspace(files: &[(&str, String)]) -> TempDir {
    let dir = tempfile::tempdir().expect("create a temporary workspace");
    let defaults = [
        (
            "Cargo.toml",
            "[workspace]\nmembers = [\"crates/a\", \"crates/b\"]\n".to_owned(),
        ),
        ("crates/a/Cargo.toml", package("a")),
        ("crates/b/Cargo.toml", package("b")),
        ("ARCHITECTURE.toml", CRATE_NAMES.to_owned()),
        ("architecture-baseline.toml", tables(&[])),
    ];
    // Each path is written once, with its last contents: ext4 starts writing
    // out a file that was truncated and rewritten when it is closed, and on a
    // busy disk that close waits behind the writes queued ahead of it.
    let files: BTreeMap<&str, &String> = defaults
        .iter()
        .chain(files)
        .map(|(path, contents)| (*path, contents))
        .collect();
    for (path, contents) in files {
        let path = dir.path().join(path);
        fs::create_dir_all(path.parent().expect("a parent directory")).expect("create it");
        fs::write(&path, contents).expect("write a workspace file");
    }
    dir
}

/// A workspace with members `crates/a`, `crates/b` and one per
/// `(member, package name)` in `packages`, and `files` written over the
/// defaults.
fn crate_workspace(packages: &[(&str, &str)], files: &[(&str, String)]) -> TempDir {
    let mut members = vec!["crates/a", "crates/b"];
    members.extend(packages.iter().map(|(member, _)| *member));
    let manifests: Vec<(String, String)> = packages
        .iter()
        .map(|(member, name)| (format!("{member}/Cargo.toml"), package(name)))
        .collect();
    let mut all: Vec<(&str, String)> = vec![(
        "Cargo.toml",
        format!("[workspace]\nmembers = {members:?}\n"),
    )];
    all.extend(
        manifests
            .iter()
            .map(|(path, text)| (path.as_str(), text.clone())),
    );
    all.extend(files.iter().cloned());
    workspace(&all)
}

/// The workspace's context, with `base` written to `base-baseline.toml` and
/// read as the base branch's baseline.
fn load(root: &Path, base: Option<&str>) -> Context {
    load_with(root, base, None)
}

/// [`load`], also with `architecture` written to `base-architecture.toml`
/// and read as the base branch's `ARCHITECTURE.toml`.
fn load_with(root: &Path, base: Option<&str>, architecture: Option<&str>) -> Context {
    let mut ctx = Context::load(root).expect("the workspace loads");
    if let Some(text) = base {
        let path = root.join("base-baseline.toml");
        fs::write(&path, text).expect("write the base baseline");
        ctx.base_baseline = Baseline::load_base(&path).expect("the base baseline is readable");
    }
    if let Some(text) = architecture {
        let path = root.join("base-architecture.toml");
        fs::write(&path, text).expect("write the base architecture");
        ctx.base_architecture =
            BaseArchitecture::load(&path).expect("the base architecture is readable");
    }
    ctx
}

/// `(behaviour, message)` of every finding, in reporting order, with `base`
/// as the base branch's baseline.
fn findings_against(root: &Path, base: Option<&str>) -> Vec<(&'static str, String)> {
    findings_with_renames(root, base, None)
}

/// [`findings_against`], with `renames` as `--renames` gives them.
fn findings_with_renames(
    root: &Path,
    base: Option<&str>,
    renames: Option<&[u8]>,
) -> Vec<(&'static str, String)> {
    let mut ctx = load(root, base);
    ctx.renames = renames.map(|renames| Renames::parse(renames).expect("the renames parse"));
    check(&ctx)
        .into_iter()
        .map(|finding| (finding.behaviour, finding.message()))
        .collect()
}

fn rdjson(root: &Path, base: Option<&str>) -> Value {
    let ctx = load(root, base);
    let text = render(Format::Rdjson, &check(&ctx), ctx.files.len());
    serde_json::from_str(&text).expect("one JSON document")
}

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

fn run(root: &Path, args: &[&str]) -> Run {
    let output = Command::new(env!("CARGO_BIN_EXE_archcheck"))
        .arg("--root")
        .arg(root)
        .args(args)
        .output()
        .expect("run archcheck");
    Run {
        code: output.status.code().expect("an exit status"),
        stdout: String::from_utf8(output.stdout).expect("UTF-8 stdout"),
        stderr: String::from_utf8(output.stderr).expect("UTF-8 stderr"),
    }
}

#[test]
fn counting() {
    let cases: &[(&str, &str, usize)] = &[
        ("statements", "let a = 1;\nlet b = 2;\n", 2),
        (
            "comments and blank lines are free",
            "// c\n/// d\n//! e\n\n   \n\tfn f() {}\n",
            1,
        ),
        (
            "block comments and attributes count",
            "/* c */\n#[test]\nfn f() {}\n",
            3,
        ),
        ("a byte order mark", "\u{feff}// c\nfn f() {}\n", 1),
        ("CRLF", "// c\r\nfn f() {}\r\n", 1),
        ("a lone CR ends no comment", "// c\rfn f() {}", 0),
        ("a CR-only file is one line", "fn f() {}\rfn g() {}\r", 1),
        ("U+2028 ends no comment", "// c\u{2028}fn f() {}", 0),
        ("U+2029 ends no comment", "// c\u{2029}fn f() {}", 0),
    ];
    for (name, text, expected) in cases {
        assert_eq!(code_lines(text).count(), *expected, "{name}");
    }
}

#[test]
fn inventory() {
    let cases: &[(&str, bool)] = &[
        ("crates/a/src/lib.rs", true),
        ("crates/a/src/attests.rs", true),
        ("crates/a/src/testsuite/mod.rs", true),
        ("crates/b/src/deep/nested.rs", true),
        ("crates/a/src/tests.rs", false),
        ("crates/a/src/foo_tests.rs", false),
        ("crates/a/src/m/tests/mod.rs", false),
        ("crates/a/src/m/tests/deep/x.rs", false),
        ("crates/a/src/notes.txt", false),
        ("crates/a/tests/it.rs", false),
        ("crates/a/build.rs", false),
        ("crates/c/src/lib.rs", false),
        // A member inside another member's `src/` is listed once.
        ("crates/a/src/inner/src/lib.rs", true),
    ];
    let mut files: Vec<(&str, String)> = cases.iter().map(|(path, _)| (*path, code(1))).collect();
    files.extend([
        ("crates/a/src/inner/Cargo.toml", package("inner")),
        ("crates/c/Cargo.toml", package("c")),
    ]);
    let mut members = vec!["crates/a", "crates/b", "crates/a/src/inner"];
    let mut expected: Vec<&str> = cases
        .iter()
        .filter(|(_, checked)| *checked)
        .map(|(path, _)| *path)
        .collect();
    #[cfg(unix)]
    {
        // `crates/s/src` is a symlink to `shared/src`, made below.
        files.extend([
            ("crates/s/Cargo.toml", package("s")),
            ("shared/src/lib.rs", code(1)),
        ]);
        members.push("crates/s");
        expected.push("crates/s/src/lib.rs");
    }
    files.push((
        "Cargo.toml",
        format!("[workspace]\nmembers = {members:?}\n"),
    ));
    let ws = workspace(&files);
    #[cfg(unix)]
    {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt, os::unix::fs::symlink};

        // Symlinks below `src/` are skipped, to files and to directories; a
        // member's `src` that is a symlink is followed.
        symlink("lib.rs", ws.path().join("crates/a/src/link.rs")).unwrap();
        symlink("deep", ws.path().join("crates/b/src/linked")).unwrap();
        symlink("../../shared/src", ws.path().join("crates/s/src")).unwrap();
        // Only `.rs` names must be UTF-8.
        let src = ws.path().join("crates/b/src");
        fs::write(src.join(OsStr::from_bytes(b"\xff.txt")), "").unwrap();
    }

    let ctx = Context::load(ws.path()).unwrap();

    let checked: Vec<&str> = ctx.files.iter().map(|file| file.path.as_str()).collect();
    expected.sort_unstable();
    assert_eq!(checked, expected);
}

/// From the binary, `--renames` takes git's own output, and a file that
/// can't be read or isn't that output exits 2.
#[test]
fn renames_from_git() {
    const OLD: &str = "crates/a/src/old.rs";
    let listed = |path: &str| ratchet_baseline(&[("old", &[(path, 1)])]);
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
        ("architecture-baseline.toml", listed(OLD)),
        (OLD, "old_table\n".to_owned()),
    ]);
    // Git acts on the temporary repository alone, even when the test runs
    // under a git hook or `git rebase -x`, which set GIT_DIR, GIT_INDEX_FILE
    // and the like for the outer checkout: no GIT_* variable is inherited, no
    // configuration but the test's own is read, and discovery stops at the
    // workspace.
    let git = |args: &[&str]| {
        let mut command = Command::new("git");
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("GIT_") {
                command.env_remove(name);
            }
        }
        let output = command
            .current_dir(ws.path())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env(
                "GIT_CEILING_DIRECTORIES",
                ws.path().parent().expect("a parent directory"),
            )
            .args([
                "-c",
                "user.name=archcheck",
                "-c",
                "user.email=archcheck@example.com",
            ])
            .args(args)
            .output()
            .expect("run git");
        assert!(output.status.success(), "git {args:?}: {output:?}");
        output.stdout
    };
    let base = ws.path().join("base-baseline.toml");
    fs::write(&base, listed(OLD)).unwrap();
    // An empty template copies no hooks.
    git(&["init", "-q", "--template="]);
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "base"]);
    git(&["mv", OLD, "crates/a/src/new.rs"]);
    fs::write(
        ws.path().join("architecture-baseline.toml"),
        listed("crates/a/src/new.rs"),
    )
    .unwrap();
    let renames = ws.path().join("renames");
    fs::write(
        &renames,
        git(&["diff", "-z", "--name-status", "--find-renames", "HEAD"]),
    )
    .unwrap();
    let base = base.to_str().unwrap();
    let run_with = |renames: &Path| {
        let renames = renames.to_str().unwrap();
        run(ws.path(), &["--base-baseline", base, "--renames", renames])
    };

    let renamed = run_with(&renames);
    assert_eq!(renamed.code, 0, "{}", renamed.stderr);
    assert!(
        renamed.stdout.starts_with("archcheck: no findings"),
        "{}",
        renamed.stdout
    );
    let unpaired = run(ws.path(), &["--base-baseline", base]);
    assert!(
        unpaired.stdout.starts_with(
            "pattern_ratchet.old.no_new_entries (advisory):\n  crates/a/src/new.rs is in"
        ),
        "{}",
        unpaired.stdout
    );

    let missing = run_with(&ws.path().join("missing"));
    assert_eq!(missing.code, 2);
    assert!(
        missing
            .stderr
            .starts_with("archcheck: error: could not read ")
            && missing.stderr.contains("missing"),
        "{}",
        missing.stderr
    );

    // Without -z, git quotes and separates paths differently, and ends
    // records with a newline, not a NUL.
    let text = ws.path().join("renames.txt");
    fs::write(
        &text,
        git(&["diff", "--name-status", "--find-renames", "HEAD"]),
    )
    .unwrap();
    let not_z = run_with(&text);
    assert_eq!(not_z.code, 2);
    assert!(
        not_z.stderr.contains(
            "renames.txt as renames: the last record does not end with a NUL; give the complete \
             output of git diff -z --name-status --find-renames"
        ),
        "{}",
        not_z.stderr
    );
}

/// Pairs such as `(member, package name)` or `(behaviour, message)`.
type Pairs<'a> = &'a [(&'a str, &'a str)];

/// The base branch's `[crate_names]`, as a column of the tables below.
#[derive(Clone, Copy)]
enum Base<'a> {
    /// No `--base-baseline`, as when the base can't be resolved.
    Unresolved,
    /// A copy without the table, from before the rule.
    NoTable,
    Names(&'a [&'a str]),
}

impl Base<'_> {
    fn text(self) -> Option<String> {
        match self {
            Self::Unresolved => None,
            Self::NoTable => Some(String::new()),
            Self::Names(names) => {
                let entries: Vec<(&str, &str)> =
                    names.iter().map(|name| (*name, "crates/x")).collect();
                Some(tables(&entries))
            }
        }
    }
}

/// `(behaviour, message)` of each `crate_names` finding.
fn crate_findings(ctx: &Context) -> Vec<(&'static str, String)> {
    check(ctx)
        .into_iter()
        .filter(|finding| finding.rule == "crate_names")
        .map(|finding| (finding.behaviour, finding.message()))
        .collect()
}

fn assert_findings(name: &str, found: &[(&str, String)], expected: &[(&str, &str)]) {
    assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
    for ((behaviour, message), (want_behaviour, want_message)) in found.iter().zip(expected) {
        assert_eq!(behaviour, want_behaviour, "{name}");
        assert!(message.starts_with(want_message), "{name}: {message}");
    }
}

/// One row per situation: the base branch's `[crate_names]`, the baseline's
/// entries, the extra members as `(member, package name)`, and the expected
/// `(behaviour, start of message)` of each `crate_names` finding.
#[test]
fn crate_names_behaviours() {
    const LISTED: &str = "pplx-space-common-io";
    type Case<'a> = (
        &'a str,
        Base<'a>,
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str)],
    );
    let new = |member: &str, name: &str, token: &str| {
        format!("{member}/Cargo.toml: `{name}` uses `{token}`, a catch-all name.")
    };
    let underscores = new("crates/x", "pplx_space_foo_utils", "utils");
    let mixed_case = new("crates/x", "Foo-Utils", "utils");
    let mixed_separators = new("crates/x", "foo_Shared-io", "shared");
    let unprefixed = new("crates/x", "foo-core", "core");
    let first = new("crates/x", "pplx-space-misc-core", "misc");
    let renamed_to_utils = new("crates/x", "pplx-space-io-utils", "utils");
    let not_bootstrap = "pplx-space-foo-utils is in [crate_names] in architecture-baseline.toml \
                         but not one of the 16 crates listed when the rule was added, and there \
                         is no base branch copy of [crate_names] to compare with; catch-all crate \
                         names can't be added. Name the crate for what it does instead.";
    let elsewhere = "crates/new/Cargo.toml: `pplx-space-common-io` is listed in \
                     architecture-baseline.toml at crates/old, but this crate is at crates/new. \
                     An entry only covers the crate at its path: if the listed crate moved here, \
                     update the entry's path; otherwise name this crate for what it does.";
    let foo_utils = [("crates/libs/foo-utils", "pplx-space-foo-utils")];
    let foo_utils_entry = [("pplx-space-foo-utils", "crates/libs/foo-utils")];
    let cases: &[Case] = &[
        (
            "a new catch-all crate",
            Base::Unresolved,
            &[],
            &foo_utils,
            &[(
                "no_new",
                "crates/libs/foo-utils/Cargo.toml: `pplx-space-foo-utils` uses `utils`, a \
                 catch-all name. Name the crate for what it does, and split it if it holds \
                 unrelated things. Existing catch-all crates are listed in \
                 architecture-baseline.toml; new ones can't be added.",
            )],
        ),
        (
            "underscores",
            Base::Unresolved,
            &[],
            &[("crates/x", "pplx_space_foo_utils")],
            &[("no_new", &underscores)],
        ),
        (
            "mixed case",
            Base::Unresolved,
            &[],
            &[("crates/x", "Foo-Utils")],
            &[("no_new", &mixed_case)],
        ),
        (
            "mixed separators",
            Base::Unresolved,
            &[],
            &[("crates/x", "foo_Shared-io")],
            &[("no_new", &mixed_separators)],
        ),
        (
            "a name without the pplx-space- prefix",
            Base::Unresolved,
            &[],
            &[("crates/x", "foo-core")],
            &[("no_new", &unprefixed)],
        ),
        (
            "the first matching part is named",
            Base::Unresolved,
            &[],
            &[("crates/x", "pplx-space-misc-core")],
            &[("no_new", &first)],
        ),
        (
            "whole parts only",
            Base::Unresolved,
            &[],
            &[
                ("crates/p0", "pplx-space-database"),
                ("crates/p1", "pplx-space-coreutils"),
                ("crates/p2", "encore"),
                ("crates/p3", "pplx-space-uncommon"),
                ("crates/p4", "utility_helpersets"),
            ],
            &[],
        ),
        (
            "a listed crate",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/x")],
            &[("crates/x", LISTED)],
            &[],
        ),
        (
            "an entry was added",
            Base::Names(&[]),
            &[(LISTED, "crates/x")],
            &[("crates/x", LISTED)],
            &[(
                "no_new",
                "pplx-space-common-io is in [crate_names] in architecture-baseline.toml but not \
                 in the base branch's copy; catch-all crate names can't be added. Name the crate \
                 for what it does instead.",
            )],
        ),
        (
            "a new crate with an entry of its own",
            Base::Names(&[]),
            &foo_utils_entry,
            &foo_utils,
            &[("no_new", "pplx-space-foo-utils is in [crate_names]")],
        ),
        (
            "an entry in the base, though not a bootstrap crate",
            Base::Names(&["pplx-space-foo-utils"]),
            &foo_utils_entry,
            &foo_utils,
            &[],
        ),
        (
            "no base table: a bootstrap entry",
            Base::NoTable,
            &[(LISTED, "crates/x")],
            &[("crates/x", LISTED)],
            &[],
        ),
        (
            "no base table: any other entry",
            Base::NoTable,
            &foo_utils_entry,
            &foo_utils,
            &[("no_new", not_bootstrap)],
        ),
        (
            "an unresolved base: a bootstrap entry",
            Base::Unresolved,
            &[(LISTED, "crates/x")],
            &[("crates/x", LISTED)],
            &[],
        ),
        (
            "an unresolved base: any other entry",
            Base::Unresolved,
            &foo_utils_entry,
            &foo_utils,
            &[("no_new", not_bootstrap)],
        ),
        (
            "an entry was removed",
            Base::Names(&[LISTED, "pplx-space-misc"]),
            &[(LISTED, "crates/x")],
            &[("crates/x", LISTED)],
            &[],
        ),
        (
            "a listed name at another path",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/old")],
            &[("crates/new", LISTED)],
            &[("no_new", elsewhere)],
        ),
        (
            "a listed crate moved, and its entry's path with it",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/new")],
            &[("crates/new", LISTED)],
            &[],
        ),
        (
            "a listed crate was renamed to a clean name",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/x")],
            &[("crates/x", "pplx-space-io-buffers")],
            &[(
                "stale_entries",
                "pplx-space-common-io: listed in architecture-baseline.toml but no workspace \
                 member has this name. Remove the entry; a renamed crate is checked under its new \
                 name.",
            )],
        ),
        (
            "a listed crate was removed",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/x")],
            &[],
            &[("stale_entries", "pplx-space-common-io: listed in")],
        ),
        (
            "a listed crate was renamed to another catch-all name",
            Base::Names(&[LISTED]),
            &[(LISTED, "crates/x")],
            &[("crates/x", "pplx-space-io-utils")],
            &[
                ("no_new", &renamed_to_utils),
                ("stale_entries", "pplx-space-common-io: listed in"),
            ],
        ),
        (
            "a listed name that is not a catch-all name",
            Base::Names(&["pplx-space-io-buffers"]),
            &[("pplx-space-io-buffers", "crates/x")],
            &[("crates/x", "pplx-space-io-buffers")],
            &[(
                "stale_entries",
                "pplx-space-io-buffers: listed in architecture-baseline.toml but no longer a \
                 catch-all name. Remove the entry.",
            )],
        ),
    ];
    // Each row runs `cargo metadata` over its own workspace, so the rows run
    // on threads of their own; a failed row fails the test when its thread
    // is joined.
    std::thread::scope(|scope| {
        for (name, base, entries, packages, expected) in cases {
            scope.spawn(move || {
                let ws =
                    crate_workspace(packages, &[("architecture-baseline.toml", tables(entries))]);

                let found = crate_findings(&load(ws.path(), base.text().as_deref()));

                assert_findings(name, &found, expected);
            });
        }
    });
}

/// Cargo makes a path dependency inside the workspace a member, though the
/// root manifest's `members` does not list it: both rules check it.
#[test]
fn implicit_members() {
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
        (
            "crates/a/Cargo.toml",
            format!(
                "{}[dependencies]\nfoo = {{ path = \"../../libs/foo-utils\", package = \
                 \"pplx-space-foo-utils\" }}\n",
                package("a")
            ),
        ),
        ("libs/foo-utils/Cargo.toml", package("pplx-space-foo-utils")),
        ("libs/foo-utils/src/big.rs", "old_table\n".to_owned()),
        ("libs/foo-utils/src/ok.rs", code(1)),
    ]);

    let ctx = load(ws.path(), None);

    let files: Vec<&str> = ctx.files.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(
        files,
        ["libs/foo-utils/src/big.rs", "libs/foo-utils/src/ok.rs"]
    );
    let found: Vec<_> = check(&ctx)
        .into_iter()
        .map(|finding| (finding.behaviour, finding.location.path))
        .collect();
    assert_eq!(
        found,
        [
            ("no_crossing", "libs/foo-utils/src/big.rs".to_owned()),
            ("no_new", "libs/foo-utils/Cargo.toml".to_owned()),
        ]
    );
    assert_eq!(run(ws.path(), &[]).code, 1);
}

/// The library's name is checked too, as written in `[lib] name` or derived
/// from the package name; the package name is reported first.
#[test]
fn crate_names_library_names() {
    let cases: &[(&str, &str, Pairs)] = &[
        (
            "pplx-space-io",
            "name = \"utils\"\n",
            &[(
                "no_new",
                "crates/x/Cargo.toml: the library of `pplx-space-io` is named `utils`, which uses \
                 `utils`, a catch-all name. Name the crate",
            )],
        ),
        (
            "pplx-space-io",
            "name = \"io_Helpers\"\n",
            &[(
                "no_new",
                "crates/x/Cargo.toml: the library of `pplx-space-io` is named",
            )],
        ),
        ("pplx-space-io", "name = \"io_buffers\"\n", &[]),
        ("pplx-space-io", "", &[]),
        (
            "pplx-space-misc-io",
            "",
            &[(
                "no_new",
                "crates/x/Cargo.toml: `pplx-space-misc-io` uses `misc`",
            )],
        ),
        (
            "pplx-space-misc-io",
            "name = \"utils\"\n",
            &[(
                "no_new",
                "crates/x/Cargo.toml: `pplx-space-misc-io` uses `misc`",
            )],
        ),
    ];
    for (package, lib, expected) in cases {
        let manifest = format!("[package]\nname = {package:?}\n[lib]\npath = \"lib.rs\"\n{lib}");
        let ws = crate_workspace(
            &[("crates/x", package)],
            &[("crates/x/Cargo.toml", manifest)],
        );

        let found = crate_findings(&load(ws.path(), None));

        assert_findings(&format!("{package} {lib}"), &found, expected);
    }

    // Shown on the `[lib] name` line.
    let ws = crate_workspace(
        &[("crates/x", "pplx-space-io")],
        &[(
            "crates/x/Cargo.toml",
            "[package]\nname = \"pplx-space-io\"\n\n[lib]\npath = \"lib.rs\"\nname = \"utils\"\n"
                .to_owned(),
        )],
    );
    let document = rdjson(ws.path(), None);
    assert_eq!(
        document["diagnostics"][0]["location"]["range"]["start"]["line"],
        6
    );
}

/// `allow` exempts exact package names; one that is also in the baseline is
/// a configuration error, and one that no longer applies is stale.
#[test]
fn crate_names_allow() {
    let shared = "pplx-space-shared-memory";
    let cases: &[(&str, &str, Pairs, Pairs)] = &[
        ("[\"pplx-space-shared-memory\"]", shared, &[], &[]),
        (
            "[\"pplx-space-shared\"]",
            shared,
            &[],
            &[
                (
                    "no_new",
                    "crates/x/Cargo.toml: `pplx-space-shared-memory` uses `shared`",
                ),
                (
                    "stale_entries",
                    "pplx-space-shared: in [rules.crate_names] allow in ARCHITECTURE.toml but no \
                     workspace member has this name. Remove it from allow.",
                ),
            ],
        ),
        (
            "[\"pplx-space-memory\"]",
            "pplx-space-memory",
            &[],
            &[(
                "stale_entries",
                "pplx-space-memory: in [rules.crate_names] allow in ARCHITECTURE.toml but not a \
                 catch-all name. Remove it from allow.",
            )],
        ),
    ];
    for (allow, package, entries, expected) in cases {
        let ws = crate_workspace(
            &[("crates/x", package)],
            &[
                ("ARCHITECTURE.toml", with_crate_names("allow", allow)),
                ("architecture-baseline.toml", tables(entries)),
            ],
        );

        let found = crate_findings(&load(ws.path(), None));

        assert_findings(allow, &found, expected);
    }

    let ws = crate_workspace(
        &[("crates/x", shared)],
        &[
            (
                "ARCHITECTURE.toml",
                with_crate_names("allow", "[\"pplx-space-shared-memory\"]"),
            ),
            (
                "architecture-baseline.toml",
                tables(&[(shared, "crates/x")]),
            ),
        ],
    );
    let error = Context::load(ws.path()).unwrap_err().to_string();
    assert!(
        error.starts_with(
            "pplx-space-shared-memory is in both [rules.crate_names] allow in ARCHITECTURE.toml \
             and [crate_names] in architecture-baseline.toml"
        ),
        "{error}"
    );
    assert_eq!(run(ws.path(), &[]).code, 2);
}

/// `policy_changed` compares `[rules.crate_names]` with the base branch's
/// `ARCHITECTURE.toml` and shows each difference on its line there; the
/// base copy is read leniently.
#[test]
fn crate_names_policy_changed() {
    let base = CRATE_NAMES.to_owned();
    let without_misc = base.replace(", \"misc\"", "");
    let allowing = base.replace(
        "allow = []",
        "allow = [\n  \"pplx-space-shared-memory\",\n]",
    );
    let advisory_no_new = base.replace(
        "[rules.crate_names.no_new]\nmode = \"required\"",
        "[rules.crate_names.no_new]\nmode = \"advisory\"",
    );
    let line_of =
        |text: &str, needle: &str| text.lines().position(|line| line.contains(needle)).unwrap() + 1;
    let tokens = line_of(&base, "banned_tokens");
    type Case<'a> = (&'a str, &'a str, String, &'a [(usize, &'a str)]);
    let cases: &[Case] = &[
        ("unchanged", &base, base.clone(), &[]),
        (
            "a token removed",
            &base,
            without_misc.clone(),
            &[(
                tokens,
                "ARCHITECTURE.toml: `misc` was removed from [rules.crate_names] banned_tokens, so \
                 crate names using it are no longer checked.",
            )],
        ),
        (
            "a token added",
            &without_misc,
            base.clone(),
            &[(
                tokens,
                "ARCHITECTURE.toml: `misc` was added to [rules.crate_names] banned_tokens.",
            )],
        ),
        (
            "an allow entry added",
            &base,
            allowing.clone(),
            &[(
                line_of(&allowing, "\"pplx-space-shared-memory\""),
                "ARCHITECTURE.toml: `pplx-space-shared-memory` was added to [rules.crate_names] \
                 allow, exempting it from the rule.",
            )],
        ),
        (
            "an allow entry removed",
            &allowing,
            base.clone(),
            &[(
                line_of(&base, "allow"),
                "ARCHITECTURE.toml: `pplx-space-shared-memory` was removed from \
                 [rules.crate_names] allow.",
            )],
        ),
        (
            "a mode changed",
            &base,
            advisory_no_new.clone(),
            &[(
                line_of(&advisory_no_new, "[rules.crate_names.no_new]") + 1,
                "ARCHITECTURE.toml: crate_names.no_new mode changed from required to advisory.",
            )],
        ),
        (
            "a base from before the rule",
            "[rules]\n",
            base.clone(),
            &[(
                tokens,
                "ARCHITECTURE.toml: [rules.crate_names] is not in the base branch's copy; the \
                 whole policy is new.",
            )],
        ),
        (
            "unknown keys and behaviours in the base",
            &format!("{base}extra = 1\n[rules.crate_names.retired]\nmode = \"advisory\"\n"),
            base.clone(),
            &[],
        ),
    ];
    for (name, base, policy, expected) in cases {
        let ws = crate_workspace(
            &[("crates/x", "pplx-space-shared-memory")],
            &[("ARCHITECTURE.toml", policy.clone())],
        );

        let ctx = load_with(ws.path(), None, Some(base));

        let found: Vec<_> = check(&ctx)
            .into_iter()
            .filter(|finding| finding.behaviour == "policy_changed")
            .map(|finding| (finding.location.line, finding.message(), finding.mode))
            .collect();
        assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
        for ((line, message, mode), (want_line, want)) in found.iter().zip(*expected) {
            assert_eq!(line, want_line, "{name}");
            assert_eq!(message, want, "{name}");
            assert_eq!(*mode, pplx_space_archcheck::Mode::Advisory, "{name}");
        }
        assert!(
            !skipped(&ctx)
                .iter()
                .any(|line| line.contains("policy_changed")),
            "{name}"
        );
    }

    // A copy that does not parse skips the comparison with a warning, and so
    // does the lack of one; neither fails the check.
    let ws = workspace(&[("base.toml", "[rules\n".to_owned())]);
    let base = ws.path().join("base.toml");
    let run_unusable = run(ws.path(), &["--base-architecture", base.to_str().unwrap()]);
    assert_eq!(run_unusable.code, 0, "{}", run_unusable.stderr);
    let warning = format!(
        "archcheck: warning: could not parse {} at line 1: ",
        base.display()
    );
    // Without [rules.layers] here, whether the base has it is unknown too.
    let last: Vec<&str> = run_unusable.stdout.lines().rev().take(2).collect();
    for (line, skipped) in last.iter().rev().zip([
        "; crate_names.policy_changed skipped",
        "; layers.policy_changed's check for the rule's removal skipped",
    ]) {
        assert!(
            line.starts_with(&warning) && line.ends_with(skipped),
            "{}",
            run_unusable.stdout
        );
    }
    assert!(run(ws.path(), &[]).stdout.ends_with(POLICY_SKIPPED));
    let missing = ws.path().join("missing.toml");
    let run_missing = run(
        ws.path(),
        &["--base-architecture", missing.to_str().unwrap()],
    );
    assert_eq!(run_missing.code, 2);
}

/// The base branch's `[crate_names]` is read on its own: other tables and the
/// values are ignored. Without the table, only the bootstrap crates may be
/// listed; a table that does not parse counts as empty, with a warning. The
/// baseline lists `pplx-space-common-io`, a bootstrap crate.
#[test]
fn crate_names_lenient_base_baseline() {
    /// Name, the base's copy, the `crate_names` behaviours found, the
    /// summary's line or, for a warning, where and why the copy does not
    /// parse, and the exit status.
    type Case<'a> = (&'a str, String, &'a [&'a str], Option<&'a str>, i32);
    let listed = "[crate_names]\n\"pplx-space-common-io\" = \"crates/x\"\n";
    let missing = CRATE_NAMES_SKIPPED[0];
    let cases: &[Case] = &[
        ("the table", listed.to_owned(), &[], None, 0),
        (
            "other tables and keys",
            format!("version = 2\n[other]\nx = 1\n{listed}"),
            &[],
            None,
            0,
        ),
        (
            "values of another shape",
            "[crate_names]\n\"pplx-space-common-io\" = { path = 1 }\n".to_owned(),
            &[],
            None,
            0,
        ),
        (
            "a [pattern_ratchet.<instance>] that does not parse",
            format!("[pattern_ratchet.old]\n\"x\" = \"9\"\n{listed}"),
            &[],
            None,
            0,
        ),
        ("an empty file", String::new(), &[], Some(missing), 0),
        (
            "no [crate_names] table",
            "[pattern_ratchet.old]\n".to_owned(),
            &[],
            Some(missing),
            0,
        ),
        (
            "[crate_names] is not a table",
            "crate_names = 3\n".to_owned(),
            &["no_new"],
            Some("at line 1: invalid type: integer `3`, expected a map"),
            1,
        ),
        (
            "invalid TOML",
            format!("{listed}[pattern_ratchet\n"),
            &["no_new"],
            Some("at line 3: unclosed table, expected `]`"),
            1,
        ),
    ];
    for (name, base, expected, line, code) in cases {
        let ws = crate_workspace(
            &[("crates/x", "pplx-space-common-io")],
            &[
                ("architecture-baseline.toml", listed.to_owned()),
                ("base-baseline.toml", base.clone()),
            ],
        );

        let ctx = load(ws.path(), Some(base));

        let found: Vec<_> = check(&ctx)
            .iter()
            .filter(|finding| finding.rule == "crate_names")
            .map(|finding| finding.behaviour)
            .collect();
        assert_eq!(found, *expected, "{name}");
        // However the copy reads, policy_changed's skip is reported once.
        let policy: Vec<String> = skipped(&ctx)
            .into_iter()
            .filter(|line| line.contains("crate_names.policy_changed"))
            .collect();
        assert_eq!(
            policy,
            [POLICY_SKIPPED.trim_start_matches("archcheck: ").trim_end()],
            "{name}"
        );
        let every_line = skipped(&ctx);
        let skipped: Vec<String> = every_line
            .iter()
            .filter(|line| line.contains("crate_names.no_new"))
            .cloned()
            .collect();
        match line {
            None => assert_eq!(skipped, Vec::<String>::new(), "{name}"),
            Some(at) if at.starts_with("at line") => {
                // A [crate_names] that does not parse or, with no other rule
                // comparing with it, a copy that is not TOML at all gets
                // crate_names' own warning.
                let warning = format!(
                    "warning: could not parse {} {at}; crate_names.no_new counts every \
                     [crate_names] entry as added",
                    ws.path().join("base-baseline.toml").display()
                );
                assert_eq!(
                    every_line,
                    [
                        warning.as_str(),
                        POLICY_SKIPPED.trim_start_matches("archcheck: ").trim_end()
                    ],
                    "{name}"
                );
            }
            Some(line) => assert_eq!(skipped, [*line], "{name}"),
        }
        let base = ws.path().join("base-baseline.toml");
        let run = run(ws.path(), &["--base-baseline", base.to_str().unwrap()]);
        assert_eq!(run.code, *code, "{name}: {}{}", run.stdout, run.stderr);
    }
}

/// `--write-baseline` keeps each entry whose crate still matches, removes
/// the others, adds none, and leaves an entry whose crate is at another path
/// as it is. `[crate_names]` is written even when empty.
#[test]
fn crate_names_write_baseline() {
    let rows: &[(Pairs, Pairs, &str, &[&str])] = &[
        (
            &[
                ("crates/x", "pplx-space-common-io"),
                ("crates/new", "pplx-space-common-jobs"),
                ("crates/y", "pplx-space-io-buffers"),
                ("crates/libs/foo-utils", "pplx-space-foo-utils"),
            ],
            &[
                ("pplx-space-common-io", "crates/x"),
                ("pplx-space-common-jobs", "crates/old"),
                ("pplx-space-io-buffers", "crates/y"),
                ("pplx-space-gone-core", "crates/gone"),
            ],
            "[crate_names]\npplx-space-common-io = \"crates/x\"\n\
             pplx-space-common-jobs = \"crates/old\"\n",
            &[
                "not added: pplx-space-foo-utils (crates/libs/foo-utils/Cargo.toml) uses \
                 `utils`, a catch-all name; name the crate for what it does",
                "not updated: pplx-space-common-jobs is listed at crates/old but is at \
                 crates/new; update the entry's path by hand if it moved",
            ],
        ),
        (
            &[("crates/y", "pplx-space-io-buffers")],
            &[("pplx-space-gone-core", "crates/gone")],
            "[crate_names]\n",
            &[],
        ),
    ];
    for (packages, entries, expected, expected_not_added) in rows {
        let ws = crate_workspace(packages, &[("architecture-baseline.toml", tables(entries))]);

        let written = write_baseline(ws.path()).unwrap();

        let mut not_added = written.not_added.clone();
        not_added.sort();
        assert_eq!(not_added, *expected_not_added);
        let text = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
        assert!(
            text.contains("\n\n# [crate_names] maps each workspace package"),
            "{text}"
        );
        let body: String = text
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .map(|line| format!("{line}\n"))
            .collect();
        assert_eq!(body, *expected);

        let run = run(ws.path(), &["--write-baseline"]);
        assert_eq!(run.code, 0, "{}", run.stderr);
        assert_eq!(
            fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap(),
            text,
            "a generated baseline is written back unchanged"
        );
    }
}

/// `--write-baseline=crate_names` updates only `[crate_names]`, and lists no
/// entries to paste for a crate it did not add; `--write-baseline=<table>`
/// for another table keeps `[crate_names]` as it is.
#[test]
fn crate_names_scoped_write_baseline() {
    const BASELINE: &str = "architecture-baseline.toml";
    let ws = crate_workspace(
        &[
            ("crates/x", "pplx-space-common-io"),
            ("crates/libs/foo-utils", "pplx-space-foo-utils"),
        ],
        &[
            ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
            (
                BASELINE,
                "[pattern_ratchet.old]\n\"crates/a/src/big.rs\" = 9\n\n[crate_names]\n\
                 pplx-space-common-io = \"crates/x\"\npplx-space-gone-core = \"crates/gone\"\n"
                    .to_owned(),
            ),
            ("crates/a/src/big.rs", "old_table\n".to_owned()),
        ],
    );

    let wrote = run(ws.path(), &["--write-baseline=crate_names"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(
        output.not_added,
        [
            "not added: pplx-space-foo-utils (crates/libs/foo-utils/Cargo.toml) uses `utils`, a \
          catch-all name; name the crate for what it does"
        ]
    );
    assert!(
        output
            .summary
            .starts_with("archcheck: wrote 1 crate_names entries to ")
            && output.summary.ends_with("; other tables kept"),
        "{}",
        wrote.stdout
    );
    assert_eq!(output.entries, "");
    let after = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert!(
        after.contains("[pattern_ratchet.old]\n\"crates/a/src/big.rs\" = 9\n"),
        "{after}"
    );
    assert!(
        after.ends_with("[crate_names]\npplx-space-common-io = \"crates/x\"\n"),
        "{after}"
    );

    let wrote = run(ws.path(), &["--write-baseline=pattern_ratchet.old"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert!(
        output
            .summary
            .starts_with("archcheck: wrote 1 pattern_ratchet.old entries to "),
        "{}",
        wrote.stdout
    );
    let kept = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert!(
        kept.contains("[pattern_ratchet.old]\n\"crates/a/src/big.rs\" = 1\n"),
        "{kept}"
    );
    assert!(
        kept.ends_with("[crate_names]\npplx-space-common-io = \"crates/x\"\n"),
        "{kept}"
    );
}

/// A new catch-all crate is an `ERROR` on its manifest's `name =` line and
/// exits 1; a new baseline entry is one on the entry's line; a stale entry is
/// a `WARNING` there.
#[test]
fn crate_names_rdjson_and_exit_codes() {
    let packages = [
        ("crates/x", "pplx-space-common-io"),
        ("crates/libs/foo-utils", "pplx-space-foo-utils"),
    ];
    let baseline = "# A comment.\n\n[crate_names]\n# A comment.\n\"pplx-space-common-io\" = \
                    \"crates/x\"\n'pplx-space-gone-utils' = \"crates/gone\"\n";
    let ws = crate_workspace(
        &packages,
        &[
            (
                "crates/libs/foo-utils/Cargo.toml",
                format!("# A comment.\n\n{}", package("pplx-space-foo-utils")),
            ),
            ("architecture-baseline.toml", baseline.to_owned()),
        ],
    );
    let diagnostic = |path: &str, line: u64, severity: &str, behaviour: &str| {
        json!({
            "path": path,
            "line": line,
            "severity": severity,
            "code": format!("crate_names.{behaviour}"),
        })
    };

    let document = rdjson(
        ws.path(),
        Base::Names(&["pplx-space-gone-utils"]).text().as_deref(),
    );

    let diagnostics: Vec<Value> = document["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            json!({
                "path": d["location"]["path"],
                "line": d["location"]["range"]["start"]["line"],
                "severity": d["severity"],
                "code": d["code"]["value"],
            })
        })
        .collect();
    assert_eq!(
        diagnostics,
        [
            diagnostic("crates/libs/foo-utils/Cargo.toml", 4, "ERROR", "no_new"),
            diagnostic("architecture-baseline.toml", 5, "ERROR", "no_new"),
            diagnostic("architecture-baseline.toml", 6, "WARNING", "stale_entries"),
        ]
    );

    let run_human = run(ws.path(), &[]);
    assert_eq!(run_human.code, 1, "{}", run_human.stderr);
    assert!(
        run_human.stdout.contains(
            "crate_names.no_new (required):\n  crates/libs/foo-utils/Cargo.toml: \
             `pplx-space-foo-utils` uses `utils`"
        ),
        "{}",
        run_human.stdout
    );

    // Only the advisory stale entry left.
    let ws = crate_workspace(
        &packages[..1],
        &[
            ("architecture-baseline.toml", baseline.to_owned()),
            (
                "base.toml",
                tables(&[
                    ("pplx-space-common-io", "crates/x"),
                    ("pplx-space-gone-utils", "crates/gone"),
                ]),
            ),
        ],
    );
    let base = ws.path().join("base.toml");
    let run_stale = run(
        ws.path(),
        &[
            "--format",
            "rdjson",
            "--base-baseline",
            base.to_str().unwrap(),
        ],
    );
    assert_eq!(run_stale.code, 0, "{}", run_stale.stderr);
    let document: Value = serde_json::from_str(&run_stale.stdout).unwrap();
    assert_eq!(document["diagnostics"][0]["severity"], "WARNING");
}

/// `include` limits an instance to the files it matches, and an instance
/// without it checks every production file: others are neither counted nor
/// kept in its table, and `allow` still applies inside the scope. An empty
/// `include` would check nothing, so it is rejected.
#[test]
fn pattern_ratchet_include_scopes_measurement_without_changing_default() {
    for (include, expected) in [
        (None, vec!["crates/a/src/lib.rs", "crates/b/src/lib.rs"]),
        (Some("['crates/a/src/**']"), vec!["crates/a/src/lib.rs"]),
    ] {
        let mut rule = ratchet(
            "scoped",
            &[r"\bold_table\b"],
            &["crates/a/src/owner.rs"],
            REQUIRED,
        );
        if let Some(include) = include {
            rule = rule.replace("patterns =", &format!("include = {include}\npatterns ="));
        }
        let ws = workspace(&[
            ("ARCHITECTURE.toml", format!("{CRATE_NAMES}{rule}")),
            (
                "architecture-baseline.toml",
                ratchet_baseline(&[("scoped", &[])]),
            ),
            ("crates/a/src/lib.rs", "old_table\n".to_owned()),
            ("crates/a/src/owner.rs", "old_table\n".to_owned()),
            ("crates/a/src/tests.rs", "old_table\n".to_owned()),
            ("crates/b/src/lib.rs", "old_table\n".to_owned()),
        ]);
        let ctx = Context::load(ws.path()).unwrap();
        let paths: Vec<_> = check(&ctx)
            .into_iter()
            .filter(|finding| finding.code() == "pattern_ratchet.scoped.no_crossing")
            .map(|finding| finding.path)
            .collect();
        assert_eq!(paths, expected, "include={include:?}");
    }

    let config = format!(
        "{}{}",
        CRATE_NAMES.to_owned(),
        ratchet(
            "old",
            &[r"\bold_table\b"],
            &["crates/a/src/allowed.rs"],
            ADVISORY
        ),
    )
    .replace(
        "allow = ['crates/a/src/allowed.rs']\n",
        "allow = ['crates/a/src/allowed.rs']\ninclude = ['crates/a/**']\n",
    );
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, usize)],
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str)],
    );
    let cases: &[Case] = &[
        (
            "a file inside the include is checked",
            &[],
            &[("crates/a/src/x.rs", "old_table\n")],
            &[("no_crossing", "crates/a/src/x.rs: 1 code line matches")],
        ),
        (
            "a file outside the include is not",
            &[],
            &[("crates/b/src/x.rs", "old_table\n")],
            &[],
        ),
        (
            "allowed paths inside the include may match",
            &[],
            &[("crates/a/src/allowed.rs", "old_table\n")],
            &[],
        ),
        (
            "an entry for a file outside the include is stale",
            &[("crates/b/src/x.rs", 1)],
            &[("crates/b/src/x.rs", "old_table\n")],
            &[(
                "stale_entries",
                "crates/b/src/x.rs is outside the paths [rules.pattern_ratchet.old] in \
                 ARCHITECTURE.toml includes. Remove it from [pattern_ratchet.old] in \
                 architecture-baseline.toml.",
            )],
        ),
    ];
    for (name, entries, files, expected) in cases {
        let mut files: Vec<(&str, String)> = files
            .iter()
            .map(|(path, text)| (*path, (*text).to_owned()))
            .collect();
        files.push(("ARCHITECTURE.toml", config.clone()));
        files.push((
            "architecture-baseline.toml",
            ratchet_baseline(&[("old", entries)]),
        ));
        let ws = workspace(&files);

        let found = ratchet_findings(ws.path());

        assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
        for ((code, message), (want_behaviour, want_message)) in found.iter().zip(*expected) {
            assert_eq!(
                code,
                &format!("pattern_ratchet.old.{want_behaviour}"),
                "{name}"
            );
            assert!(message.starts_with(want_message), "{name}: {message}");
        }
    }

    // An empty `include` would check nothing, so it is rejected; an empty
    // `allow` is still legal.
    let no_allow = config.replace("allow = ['crates/a/src/allowed.rs']", "allow = []");
    let baseline = ratchet_baseline(&[("old", &[])]);
    let ws = workspace(&[
        ("ARCHITECTURE.toml", no_allow.clone()),
        ("architecture-baseline.toml", baseline.clone()),
    ]);
    Context::load(ws.path()).expect("an empty allow list loads");
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            no_allow.replace("include = ['crates/a/**']", "include = []"),
        ),
        ("architecture-baseline.toml", baseline),
    ]);
    let error = Context::load(ws.path()).expect_err("an empty include list is rejected");
    assert!(
        error.to_string().contains(
            "include must list at least one glob; omit it to check every production file"
        ),
        "{error}"
    );
}

#[test]
fn human_report() {
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
        (
            "architecture-baseline.toml",
            ratchet_baseline(&[("old", &[("crates/a/src/grew.rs", 1)])]),
        ),
        ("crates/a/src/grew.rs", "old_table\nold_log\n".to_owned()),
        ("crates/b/src/sub/new.rs", "old_table\n".to_owned()),
    ]);

    let run = run(ws.path(), &[]);

    assert_eq!(run.code, 0, "{}", run.stderr);
    assert_eq!(
        run.stdout,
        "pattern_ratchet.old.no_crossing (advisory):\n  \
         crates/b/src/sub/new.rs: 1 code line matches the old patterns, first on line 1, outside \
         the paths [rules.pattern_ratchet.old] in ARCHITECTURE.toml allows. Move that code \
         behind an allowed path. If the file was renamed, move its entry in \
         [pattern_ratchet.old] in architecture-baseline.toml to the new path; with --renames, \
         no_new_entries accepts the moved entry at or below its old cap.\n\
         pattern_ratchet.old.listed_no_growth (advisory):\n  \
         crates/a/src/grew.rs grew from 1 to 2 code lines matching the old patterns. Once this \
         rule is required, move new matches behind an allowed path.\n\
         \n\
         archcheck: 2 findings (2 advisory, 0 required; 2 production Rust files checked)\n"
            .to_owned()
            + SKIPPED
    );
}

/// Each row replaces one file, or removes it with `None`; loading fails with
/// an error that names the file and the problem.
#[test]
fn configuration_errors() {
    const CONFIG: &str = "ARCHITECTURE.toml";
    const BASELINE: &str = "architecture-baseline.toml";
    const MANIFEST: &str = "Cargo.toml";
    let advisory = CRATE_NAMES;
    let text = |value: &str| Some(value.to_owned());
    let members = |member: &str| {
        text(&format!(
            "[workspace]\nmembers = [\"crates/a\", {member:?}]\n"
        ))
    };
    let instance = |patterns: &[&str], allow: &[&str]| {
        format!("{advisory}{}", ratchet("old", patterns, allow, ADVISORY))
    };
    let valid_instance = instance(&[r"\bold_table\b"], &["crates/a/**"]);
    let parse = "could not parse";
    let cargo = "`cargo metadata` failed";
    let crate_names = |key: &str, value: &str| Some(with_crate_names(key, value));
    let tokens = |list: &str| crate_names("banned_tokens", list);
    let cases: &[(&str, &str, Option<String>, &str)] = &[
        (
            "unknown rule",
            CONFIG,
            Some(format!("{advisory}[rules.module_names]\n")),
            parse,
        ),
        (
            "unknown mode",
            CONFIG,
            Some(advisory.replacen("advisory", "warn", 1)),
            parse,
        ),
        (
            "empty banned tokens",
            CONFIG,
            tokens("[]"),
            "banned_tokens is empty",
        ),
        (
            "banned token with -",
            CONFIG,
            tokens("[\"util\", \"foo-bar\"]"),
            "banned token \"foo-bar\" can never match",
        ),
        (
            "banned token with _",
            CONFIG,
            tokens("[\"foo_bar\"]"),
            "banned token \"foo_bar\" can never match",
        ),
        (
            "uppercase banned token",
            CONFIG,
            tokens("[\"Common\"]"),
            "banned token \"Common\" can never match",
        ),
        (
            "empty banned token",
            CONFIG,
            tokens("[\"\"]"),
            "banned token \"\" can never match",
        ),
        (
            "strip_prefix",
            CONFIG,
            Some(advisory.replace("allow = []", "allow = []\nstrip_prefix = \"x-\"")),
            "unknown field `strip_prefix`",
        ),
        (
            "missing allow",
            CONFIG,
            Some(advisory.replace("allow = []\n", "")),
            "missing field `allow`",
        ),
        (
            "uppercase allow entry",
            CONFIG,
            crate_names("allow", "[\"pplx-space-Shared\"]"),
            "allow entry \"pplx-space-Shared\" is not a lowercase package name",
        ),
        (
            "duplicate allow entry",
            CONFIG,
            crate_names("allow", "[\"x-shared\", \"y\", \"x-shared\"]"),
            "allow lists \"x-shared\" twice",
        ),
        (
            "missing policy_changed",
            CONFIG,
            Some(advisory.replace(
                "[rules.crate_names.policy_changed]\nmode = \"advisory\"\n",
                "",
            )),
            "missing field `policy_changed`",
        ),
        ("unparseable", CONFIG, text("[rules.crate_names\n"), parse),
        (
            "bad regex",
            CONFIG,
            Some(instance(&["(old_table"], &[])),
            "regex parse error",
        ),
        (
            "no patterns",
            CONFIG,
            Some(instance(&[], &[])),
            "patterns must list at least one regex",
        ),
        (
            "bad glob",
            CONFIG,
            Some(instance(&["old_table"], &["crates/{a"])),
            "error parsing glob 'crates/{a'",
        ),
        (
            "unknown instance key",
            CONFIG,
            Some(valid_instance.replace("allow = [", "alow = []\nallow = [")),
            "unknown field `alow`",
        ),
        (
            "unknown instance behaviour key",
            CONFIG,
            Some(format!(
                "{valid_instance}[rules.pattern_ratchet.old.no_crossing.extra]\n"
            )),
            parse,
        ),
        (
            "missing instance behaviour",
            CONFIG,
            Some(valid_instance.replace(
                "[rules.pattern_ratchet.old.stale_entries]\nmode = \"advisory\"\n",
                "",
            )),
            "missing field `stale_entries`",
        ),
        (
            "missing patterns",
            CONFIG,
            Some(valid_instance.replace("patterns = ['\\bold_table\\b']\n", "")),
            "missing field `patterns`",
        ),
        (
            "instance name",
            CONFIG,
            Some(valid_instance.replace("pattern_ratchet.old", "pattern_ratchet.Old")),
            "instance name \"Old\" must be",
        ),
        ("missing", CONFIG, None, "could not read"),
        (
            "unknown baseline section",
            BASELINE,
            text("[crate_names]\n[crate_name]\n"),
            parse,
        ),
        ("missing baseline", BASELINE, None, "could not read"),
        ("missing member", MANIFEST, members("crates/c"), cargo),
        (
            "baseline table for no instance",
            BASELINE,
            text("[pattern_ratchet.gone]\n"),
            "[pattern_ratchet.gone] names no instance in ARCHITECTURE.toml",
        ),
        (
            "non-integer pattern_ratchet cap",
            BASELINE,
            text("[pattern_ratchet.old]\n\"crates/a/src/lib.rs\" = \"1\"\n"),
            parse,
        ),
        (
            "unparseable root manifest",
            MANIFEST,
            text("[workspace\n"),
            cargo,
        ),
        (
            "root manifest without a workspace",
            MANIFEST,
            text("[x]\n"),
            cargo,
        ),
        (
            "member without a package name",
            "crates/a/Cargo.toml",
            text("[package]\nversion = \"0.1.0\"\n"),
            cargo,
        ),
        (
            "member without [package]",
            "crates/b/Cargo.toml",
            text("[lib]\n"),
            cargo,
        ),
        (
            "member without a target",
            "crates/b/Cargo.toml",
            text("[package]\nname = \"b\"\n"),
            "no targets specified",
        ),
    ];
    for (name, file, contents, problem) in cases {
        let ws = workspace(&[]);
        let path = ws.path().join(file);
        match contents {
            Some(contents) => fs::write(&path, contents).unwrap(),
            None => fs::remove_file(&path).unwrap(),
        }

        let error = Context::load(ws.path()).expect_err(name).to_string();

        assert!(error.contains(file), "{name}: {error}");
        assert!(error.contains(problem), "{name}: {error}");
    }

    let cases = [
        (
            "ARCHITECTURE.toml",
            "[rules.crate_names\n",
            "could not parse ",
        ),
        (
            "ARCHITECTURE.toml",
            &instance(&["(old_table"], &[]),
            "regex parse error",
        ),
        (
            "ARCHITECTURE.toml",
            &instance(&["old_table"], &["crates/{a"]),
            "error parsing glob",
        ),
        (
            "Cargo.toml",
            "[workspace]\nmembers = [\"crates/zz\"]\n",
            "`cargo metadata` failed in ",
        ),
    ];
    for (file, contents, problem) in cases {
        let ws = workspace(&[(file, contents.to_owned())]);
        for format in ["human", "rdjson"] {
            let run = run(ws.path(), &["--format", format]);
            assert_eq!(run.code, 2, "{file} {format}");
            assert_eq!(run.stdout, "", "{file} {format}");
            assert!(
                run.stderr.starts_with("archcheck: error: ") && run.stderr.contains(problem),
                "{}",
                run.stderr
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn a_rust_file_name_that_is_not_utf8_exits_2() {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let ws = workspace(&[]);
    let src = ws.path().join("crates/a/src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join(OsStr::from_bytes(b"\xff.rs")), "").unwrap();

    let run = run(ws.path(), &[]);

    assert_eq!(run.code, 2, "{}", run.stdout);
    assert!(
        run.stderr.contains("\\xFF.rs\" is not valid UTF-8"),
        "{}",
        run.stderr
    );
}

/// A `--base-baseline` that cannot be read is an error; one that does not
/// parse is a warning after the summary, with the comparison skipped.
#[test]
fn base_baseline_problems() {
    let cases: &[(&str, &str, Option<&str>, i32, &str)] = &[
        ("missing", "base.toml", None, 2, "could not read"),
        ("a directory", "crates", None, 2, "could not read"),
        (
            "unparseable",
            "base.toml",
            Some("[pattern_ratchet\n"),
            0,
            "could not parse",
        ),
        (
            "non-integer cap",
            "base.toml",
            Some("[pattern_ratchet.old]\n\"crates/a/src/lib.rs\" = \"9\"\n"),
            0,
            "could not parse",
        ),
    ];
    for (name, file, contents, code, problem) in cases {
        let ws = workspace(&[("ARCHITECTURE.toml", old_tables_config(ADVISORY))]);
        let path = ws.path().join(file);
        if let Some(contents) = contents {
            fs::write(&path, contents).unwrap();
        }
        let path = path.to_str().unwrap();
        for format in ["human", "rdjson"] {
            let run = run(ws.path(), &["--format", format, "--base-baseline", path]);

            assert_eq!(run.code, *code, "{name} {format}: {}", run.stderr);
            if *code == 2 {
                assert_eq!(run.stdout, "", "{name} {format}");
                assert!(
                    run.stderr.starts_with("archcheck: error: ")
                        && run.stderr.contains(path)
                        && run.stderr.contains(problem),
                    "{name}: {}",
                    run.stderr
                );
                continue;
            }
            let summary = if format == "human" {
                run.stdout
            } else {
                serde_json::from_str::<Value>(&run.stdout).expect("one JSON document");
                run.stderr
            };
            let warning = summary
                .lines()
                .find(|line| line.contains("pattern_ratchet."))
                .unwrap_or_default();
            assert!(
                warning.starts_with(&format!("archcheck: warning: {problem} {path} at line "))
                    && warning.ends_with("pattern_ratchet.old.no_raised_caps skipped"),
                "{name} {format}: {summary}"
            );
        }
    }
}

/// A finding is an `ERROR` in required mode and a `WARNING` in advisory
/// mode, on its file's first matching line; a new entry, a raised cap, and a
/// stale entry whose file is gone point at the entry's line in the baseline.
#[test]
fn rdjson_document() {
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            old_tables_config(["required", "advisory", "advisory", "advisory", "advisory"]),
        ),
        (
            "architecture-baseline.toml",
            "# A comment.\n\n[pattern_ratchet.old]\n\"crates/a/src/grew.rs\" = 1\n\n\
             'crates/a/src/gone.rs' = 1\n\"crates/a/src/added.rs\" = 1\n\
             \"crates/a/src/raised.rs\" = 2\n"
                .to_owned(),
        ),
        ("crates/a/src/added.rs", "old_table\n".to_owned()),
        (
            "crates/a/src/raised.rs",
            "old_table\nold_table\n".to_owned(),
        ),
        ("crates/a/src/grew.rs", "old_table\nold_table\n".to_owned()),
        ("crates/b/src/sub/new.rs", "old_table\n".to_owned()),
    ]);
    let diagnostic = |message: &str, path: &str, line: u64, severity: &str, behaviour: &str| {
        json!({
            "message": message,
            "location": {"path": path, "range": {"start": {"line": line}}},
            "severity": severity,
            "code": {"value": format!("pattern_ratchet.old.{behaviour}")},
        })
    };

    let base = ratchet_baseline(&[(
        "old",
        &[
            ("crates/a/src/gone.rs", 1),
            ("crates/a/src/grew.rs", 1),
            ("crates/a/src/raised.rs", 1),
        ],
    )]);
    assert_eq!(
        rdjson(ws.path(), Some(&base)),
        json!({
            "source": {"name": "archcheck"},
            "diagnostics": [
                diagnostic(
                    "crates/b/src/sub/new.rs: 1 code line matches the old patterns, first on line \
                     1, outside the paths [rules.pattern_ratchet.old] in ARCHITECTURE.toml \
                     allows. Move that code behind an allowed path. If the file was renamed, move \
                     its entry in [pattern_ratchet.old] in architecture-baseline.toml to the new \
                     path; with --renames, no_new_entries accepts the moved entry at or below its \
                     old cap.",
                    "crates/b/src/sub/new.rs", 1, "ERROR", "no_crossing",
                ),
                diagnostic(
                    "crates/a/src/added.rs is in [pattern_ratchet.old] in \
                     architecture-baseline.toml but not in the base branch's copy; files outside \
                     the paths [rules.pattern_ratchet.old] in ARCHITECTURE.toml allows can't be \
                     added (a renamed file counts as added unless --renames pairs it with an old \
                     path the base branch's copy lists). Move that code behind an allowed path \
                     instead.",
                    "architecture-baseline.toml", 7, "WARNING", "no_new_entries",
                ),
                diagnostic(
                    "crates/a/src/raised.rs: cap raised from 1 to 2 in [pattern_ratchet.old] in \
                     architecture-baseline.toml; caps should only go down. Move that code behind \
                     an allowed path instead.",
                    "architecture-baseline.toml", 8, "WARNING", "no_raised_caps",
                ),
                diagnostic(
                    "crates/a/src/grew.rs grew from 1 to 2 code lines matching the old patterns. \
                     Once this rule is required, move new matches behind an allowed path.",
                    "crates/a/src/grew.rs", 1, "WARNING", "listed_no_growth",
                ),
                diagnostic(
                    "crates/a/src/gone.rs: listed in [pattern_ratchet.old] in \
                     architecture-baseline.toml but no longer a production Rust file. Remove the \
                     entry; a renamed file is checked under its new path.",
                    "architecture-baseline.toml", 6, "WARNING", "stale_entries",
                ),
            ],
        })
    );
    assert_eq!(
        render(Format::Rdjson, &[], 0),
        "{\"source\":{\"name\":\"archcheck\"},\"diagnostics\":[]}\n"
    );
}

/// reviewdog matches each path against the diff, so paths are exact.
#[cfg(unix)]
#[test]
fn rdjson_paths_are_exact() {
    let names = [
        "crates/a/src/q\"uote.rs",
        "crates/a/src/back\\slash.rs",
        "crates/a/src/tab\t.rs",
        "crates/a/src/new\nline.rs",
    ];
    let mut files = names.map(|name| (name, "old_table\n".to_owned())).to_vec();
    files.push(("ARCHITECTURE.toml", old_tables_config(ADVISORY)));
    let ws = workspace(&files);

    let document = rdjson(ws.path(), None);

    let mut paths: Vec<&str> = document["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|diagnostic| diagnostic["location"]["path"].as_str().unwrap())
        .collect();
    paths.sort_unstable();
    let mut expected = names.to_vec();
    expected.sort_unstable();
    assert_eq!(paths, expected);
}

#[test]
fn rdjson_on_stdout_and_the_summary_on_stderr() {
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            old_tables_config(["required", "advisory", "advisory", "advisory", "advisory"]),
        ),
        ("crates/b/src/sub/new.rs", "old_table\n".to_owned()),
    ]);

    let run = run(ws.path(), &["--format=rdjson"]);

    assert_eq!(run.code, 1, "{}", run.stderr);
    let document: Value = serde_json::from_str(&run.stdout).unwrap();
    assert_eq!(document["diagnostics"][0]["severity"], "ERROR");
    assert_eq!(
        run.stderr,
        "archcheck: 1 finding (0 advisory, 1 required; 1 production Rust files checked)\n"
            .to_owned()
            + SKIPPED
    );
}

#[test]
fn arguments() {
    let ws = workspace(&[]);
    // An empty expectation means nothing on stderr.
    let cases: &[(&[&str], i32, &str)] = &[
        (&["--help"], 0, ""),
        (&["-h"], 0, ""),
        (&["--format", "human"], 0, ""),
        (
            &["--format", "json"],
            2,
            "archcheck: unknown format \"json\"; expected human or rdjson",
        ),
        (&["--format", "github"], 2, "archcheck: unknown format"),
        (&["--format"], 2, "archcheck: --format needs a value"),
        (
            &["--base-baseline"],
            2,
            "archcheck: --base-baseline needs a value",
        ),
        (
            &["--write-baseline", "--base-baseline", "base.toml"],
            2,
            "archcheck: --base-baseline cannot be combined with --write-baseline",
        ),
        (
            &["--base-baseline=base.toml", "--write-baseline"],
            2,
            "archcheck: --base-baseline cannot be combined",
        ),
        (
            &["--write-baseline", "--base-architecture", "base.toml"],
            2,
            "archcheck: --base-architecture cannot be combined with --write-baseline",
        ),
        (
            &["--base-architecture"],
            2,
            "archcheck: --base-architecture needs a value",
        ),
        (&["--renames"], 2, "archcheck: --renames needs a value"),
        (
            &["--renames", "renames"],
            2,
            "archcheck: --renames needs --base-baseline, whose entries it pairs renamed files \
             with",
        ),
        (
            &["--write-baseline", "--renames", "renames"],
            2,
            "archcheck: --renames cannot be combined with --write-baseline",
        ),
        (
            &["--bogus"],
            2,
            "archcheck: unexpected argument \"--bogus\"",
        ),
        (
            &["--changed-files", "list"],
            2,
            "archcheck: unexpected argument",
        ),
        (
            &["--summary", "summary.md"],
            2,
            "archcheck: unexpected argument",
        ),
    ];
    for (args, code, stderr) in cases {
        let run = run(ws.path(), args);
        assert_eq!(run.code, *code, "{args:?}: {}", run.stderr);
        if stderr.is_empty() {
            assert_eq!(run.stderr, "", "{args:?}");
        } else {
            assert!(run.stderr.starts_with(stderr), "{args:?}: {}", run.stderr);
        }
        if run.code == 2 {
            assert!(run.stderr.contains("\nusage: archcheck "), "{args:?}");
        }
        if matches!(args[0], "-h" | "--help") {
            assert!(
                run.stdout.starts_with("usage: archcheck [--root <path>]")
                    && run.stdout.ends_with("never adds one\n"),
                "{args:?}: {}",
                run.stdout
            );
        }
    }

    // Without --root: the workspace containing the current directory.
    let in_dir = |dir: &Path| {
        Command::new(env!("CARGO_BIN_EXE_archcheck"))
            .current_dir(dir)
            .output()
            .expect("run archcheck")
            .status
            .code()
    };
    let nested = ws.path().join("crates/a/nested");
    fs::create_dir_all(&nested).unwrap();
    assert_eq!(in_dir(&nested), Some(0));
    assert_eq!(in_dir(tempfile::tempdir().unwrap().path()), Some(2));
}

/// A write to a full device exits 2 instead of panicking.
#[cfg(target_os = "linux")]
#[test]
fn output_write_errors_exit_2() {
    let full = || {
        fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .expect("open /dev/full")
    };
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
        ("crates/b/src/sub/new.rs", "old_table\n".to_owned()),
    ]);
    let cases: &[&[&str]] = &[
        &[],
        &["--format", "rdjson"],
        &["--help"],
        &["--write-baseline"],
    ];
    for args in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_archcheck"))
            .arg("--root")
            .arg(ws.path())
            .args(*args)
            .stdout(full())
            .output()
            .expect("run archcheck");

        assert_eq!(output.status.code(), Some(2), "{args:?}");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 stderr");
        assert!(
            stderr.starts_with("archcheck: error: could not write the output: "),
            "{args:?}: {stderr}"
        );
    }

    // The rdjson summary goes to stderr; with nowhere to report, the exit
    // status still says so.
    let status = Command::new(env!("CARGO_BIN_EXE_archcheck"))
        .arg("--root")
        .arg(ws.path())
        .args(["--format", "rdjson"])
        .stdout(std::process::Stdio::null())
        .stderr(full())
        .status()
        .expect("run archcheck");
    assert_eq!(status.code(), Some(2));
}

/// The behaviours of each `pattern_ratchet` instance, in reporting order.
const BEHAVIOURS: [&str; 5] = [
    "no_crossing",
    "no_new_entries",
    "no_raised_caps",
    "listed_no_growth",
    "stale_entries",
];

const REQUIRED: [&str; 5] = ["required"; 5];

/// A `[rules.pattern_ratchet.<instance>]` table, with the mode of each of
/// [`BEHAVIOURS`] in `modes`.
fn ratchet(instance: &str, patterns: &[&str], allow: &[&str], modes: [&str; 5]) -> String {
    let list = |items: &[&str]| {
        items
            .iter()
            .map(|item| format!("'{item}'"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let table = format!("[rules.pattern_ratchet.{instance}");
    let behaviours: String = BEHAVIOURS
        .iter()
        .zip(modes)
        .map(|(behaviour, mode)| format!("{table}.{behaviour}]\nmode = \"{mode}\"\n"))
        .collect();
    format!(
        "{table}]\npatterns = [{}]\nallow = [{}]\n{behaviours}",
        list(patterns),
        list(allow),
    )
}

/// `ARCHITECTURE.toml` with [`CRATE_NAMES`] and one instance, `old`,
/// restricting `old_table` and, in any case, `old_log` to
/// `crates/a/src/allowed.rs`, `crates/a/src/allowed/**` and
/// `crates/b/src/*.rs`.
fn old_tables_config(modes: [&str; 5]) -> String {
    format!(
        "{CRATE_NAMES}{}",
        ratchet(
            "old",
            &[r"\bold_table\b", r"(?i)\bold_log\b"],
            &[
                "crates/a/src/allowed.rs",
                "crates/a/src/allowed/**",
                "crates/b/src/*.rs"
            ],
            modes,
        ),
    )
}

/// An empty `[crate_names]` table and one `[pattern_ratchet.<instance>]`
/// table per entry of `instances`.
fn ratchet_baseline(instances: &[(&str, &[(&str, usize)])]) -> String {
    let mut text = tables(&[]);
    for (instance, entries) in instances {
        text.push_str(&format!("[pattern_ratchet.{instance}]\n"));
        for (path, cap) in *entries {
            text.push_str(&format!("{path:?} = {cap}\n"));
        }
    }
    text
}

/// `(code, message)` of every `pattern_ratchet` finding, in reporting order.
fn ratchet_findings(root: &Path) -> Vec<(String, String)> {
    let ctx = Context::load(root).expect("the workspace loads");
    check(&ctx)
        .into_iter()
        .filter(|finding| finding.rule == "pattern_ratchet")
        .map(|finding| (finding.code(), finding.message()))
        .collect()
}

/// What a `--write-baseline` run printed.
struct WriteOutput<'a> {
    not_added: Vec<&'a str>,
    summary: &'a str,
    /// The TOML of the entries not added, after its heading line.
    entries: String,
}

fn write_output(stdout: &str) -> WriteOutput<'_> {
    let mut lines = stdout.lines().peekable();
    let mut not_added = Vec::new();
    while let Some(line) = lines.next_if(|line| !line.starts_with("archcheck: ")) {
        not_added.push(line);
    }
    let summary = lines.next().expect("a summary line");
    let entries = match lines.next() {
        None => String::new(),
        Some(heading) => {
            assert_eq!(
                heading,
                "archcheck: the entries not added, for the pull request that adds their instance \
                 to ARCHITECTURE.toml or for a file git detects as renamed from a listed one \
                 (anywhere else, no_new_entries fails them):"
            );
            lines.map(|line| format!("{line}\n")).collect()
        }
    };
    WriteOutput {
        not_added,
        summary,
        entries,
    }
}

/// The comment `--write-baseline` prints before entries for `table`, which
/// the baseline has.
fn inside(table: &str) -> String {
    format!(
        "# add inside the existing [{table}] table, below its header; not at the end of the \
         file, which may be another table\n"
    )
}

/// `baseline` with `entries`, as `--write-baseline` printed them, pasted
/// where each block's comment says: inside the existing table it names,
/// below its header, or at the end of the file for a new table.
fn paste_entries(baseline: &str, entries: &str) -> String {
    const INSIDE: &str = "# add inside the existing [";
    const NEW: &str = "# add as a new table, header included, at the end of the file\n";
    let mut text = baseline.to_owned();
    let mut lines = entries.split_inclusive('\n').peekable();
    while let Some(comment) = lines.next() {
        let mut block = String::new();
        while let Some(line) = lines.next_if(|line| !line.starts_with('#')) {
            block.push_str(line);
        }
        if comment == NEW {
            text.push_str(&block);
            continue;
        }
        let (table, _) = comment
            .strip_prefix(INSIDE)
            .and_then(|rest| rest.split_once(']'))
            .expect("each block starts with a comment saying where it goes");
        let header = format!("[{table}]\n");
        let at = text
            .find(&header)
            .expect("the baseline has the table the comment names");
        text.insert_str(at + header.len(), &block);
    }
    text
}

/// One row per situation for the `old` instance: baseline entries, files,
/// and the expected `(behaviour, start of message)` of each finding.
#[test]
fn pattern_ratchet_behaviours() {
    const LISTED: &str = "crates/a/src/listed.rs";
    const NEW: &str = "crates/b/src/sub/new.rs";
    type Entries<'a> = &'a [(&'a str, usize)];
    type Files<'a> = &'a [(&'a str, &'a str)];
    type Case<'a> = (&'a str, Entries<'a>, Files<'a>, &'a [(&'a str, &'a str)]);
    let cases: &[Case] = &[
        (
            "a new file with matching lines",
            &[],
            &[(
                NEW,
                "fn f() {}\nlet t = \"old_table\";\n\nlet l = old_log;\n",
            )],
            &[(
                "no_crossing",
                "crates/b/src/sub/new.rs: 2 code lines match the old patterns, first on line 2, \
                 outside the paths [rules.pattern_ratchet.old] in ARCHITECTURE.toml allows. Move \
                 that code behind an allowed path. If the file was renamed, move its entry in \
                 [pattern_ratchet.old] in architecture-baseline.toml to the new path; with \
                 --renames, no_new_entries accepts the moved entry at or below its old cap.",
            )],
        ),
        (
            "a line matching several patterns, several times, counts once",
            &[],
            &[(NEW, "old_table old_log old_table\n")],
            &[(
                "no_crossing",
                "crates/b/src/sub/new.rs: 1 code line matches the old",
            )],
        ),
        (
            "only whole identifiers match, case-sensitively by default",
            &[],
            &[(
                NEW,
                "old_table_id\nmy_old_table\nold_tables\nOLD_TABLE\nOLD_LOGS\n",
            )],
            &[],
        ),
        (
            "a (?i) pattern matches in any case",
            &[],
            &[(NEW, "OLD_LOG\nOld_Log\n")],
            &[(
                "no_crossing",
                "crates/b/src/sub/new.rs: 2 code lines match the old patterns, first on line 1,",
            )],
        ),
        (
            "qualified and quoted names are whole identifiers",
            &[],
            &[(NEW, "\"SELECT * FROM public.old_table\"\n")],
            &[(
                "no_crossing",
                "crates/b/src/sub/new.rs: 1 code line matches",
            )],
        ),
        (
            "comment lines do not count",
            &[],
            &[(NEW, "// old_table\n/// old_table\n  //! old_log\n")],
            &[],
        ),
        (
            "a trailing comment is part of its code line",
            &[],
            &[(NEW, "// old_table\nlet x = 1; // old_table\n")],
            &[(
                "no_crossing",
                "crates/b/src/sub/new.rs: 1 code line matches the old patterns, first on line 2,",
            )],
        ),
        (
            "allowed paths may match",
            &[],
            &[
                ("crates/a/src/allowed.rs", "old_table\n"),
                ("crates/a/src/allowed/deep/x.rs", "old_table\n"),
                ("crates/b/src/top.rs", "old_table\n"),
            ],
            &[],
        ),
        (
            "near misses of the allowed paths may not",
            &[],
            &[
                ("crates/a/src/allowed_more.rs", "old_table\n"),
                ("crates/b/src/sub/x.rs", "old_table\n"),
            ],
            &[
                ("no_crossing", "crates/a/src/allowed_more.rs: 1 code line"),
                ("no_crossing", "crates/b/src/sub/x.rs: 1 code line"),
            ],
        ),
        (
            "test files are not production files",
            &[],
            &[
                ("crates/a/src/tests.rs", "old_table\n"),
                ("crates/a/src/x_tests.rs", "old_table\n"),
                ("crates/a/src/m/tests/mod.rs", "old_table\n"),
                ("crates/a/tests/it.rs", "old_table\n"),
            ],
            &[],
        ),
        (
            "a listed file gained a matching line",
            &[(LISTED, 1)],
            &[(LISTED, "old_table\nold_log\n")],
            &[(
                "listed_no_growth",
                "crates/a/src/listed.rs grew from 1 to 2 code lines matching the old patterns. \
                 Once this rule is required, move new matches behind an allowed path.",
            )],
        ),
        (
            "a listed file at its cap",
            &[(LISTED, 2)],
            &[(LISTED, "old_table\nold_log\n")],
            &[],
        ),
        (
            "a listed file lost a matching line",
            &[(LISTED, 2)],
            &[(LISTED, "old_table\n")],
            &[(
                "stale_entries",
                "crates/a/src/listed.rs shrank from 2 to 1 code lines matching the old patterns. \
                 Lower its cap in [pattern_ratchet.old] in architecture-baseline.toml to 1.",
            )],
        ),
        (
            "a listed file has no matching lines left",
            &[(LISTED, 2)],
            &[(LISTED, "// old_table\n")],
            &[(
                "stale_entries",
                "crates/a/src/listed.rs has no code lines left matching the old patterns outside \
                 its allowed paths. Remove it from [pattern_ratchet.old] in \
                 architecture-baseline.toml.",
            )],
        ),
        (
            "a listed file is now allowed",
            &[("crates/a/src/allowed.rs", 1)],
            &[("crates/a/src/allowed.rs", "old_table\n")],
            &[(
                "stale_entries",
                "crates/a/src/allowed.rs has no code lines left",
            )],
        ),
        (
            "a listed file is gone",
            &[(LISTED, 1)],
            &[],
            &[(
                "stale_entries",
                "crates/a/src/listed.rs: listed in [pattern_ratchet.old] in \
                 architecture-baseline.toml but no longer a production Rust file. Remove the \
                 entry; a renamed file is checked under its new path.",
            )],
        ),
        (
            "a listed file became a test file",
            &[(LISTED, 1)],
            &[("crates/a/src/listed_tests.rs", "old_table\n")],
            &[("stale_entries", "crates/a/src/listed.rs: listed in")],
        ),
        (
            "a listed file was renamed",
            &[(LISTED, 1)],
            &[(NEW, "old_table\n")],
            &[
                (
                    "no_crossing",
                    "crates/b/src/sub/new.rs: 1 code line matches",
                ),
                ("stale_entries", "crates/a/src/listed.rs: listed in"),
            ],
        ),
        (
            "a key that names no production file",
            &[("./crates/a/src/listed.rs", 1)],
            &[(LISTED, "old_table\n")],
            &[
                ("no_crossing", "crates/a/src/listed.rs: 1 code line matches"),
                ("stale_entries", "./crates/a/src/listed.rs: listed in"),
            ],
        ),
    ];
    for (name, entries, files, expected) in cases {
        let mut files: Vec<(&str, String)> = files
            .iter()
            .map(|(path, text)| (*path, (*text).to_owned()))
            .collect();
        files.push(("ARCHITECTURE.toml", old_tables_config(ADVISORY)));
        files.push((
            "architecture-baseline.toml",
            ratchet_baseline(&[("old", entries)]),
        ));
        let ws = workspace(&files);

        let found = ratchet_findings(ws.path());

        assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
        for ((code, message), (want_behaviour, want_message)) in found.iter().zip(*expected) {
            assert_eq!(
                code,
                &format!("pattern_ratchet.old.{want_behaviour}"),
                "{name}"
            );
            assert!(message.starts_with(want_message), "{name}: {message}");
        }
    }
}

/// One finding per behaviour, each reported in its own mode; only required
/// findings exit 1. Against the base branch's copy, gone.rs is a new entry
/// and grew.rs's cap was raised from 1 to 2. Without `--base-baseline`,
/// no_new_entries and no_raised_caps are skipped and the summary says so.
#[test]
fn pattern_ratchet_modes_and_exit_codes() {
    let files = |modes: [&str; 5]| {
        vec![
            ("ARCHITECTURE.toml", old_tables_config(modes)),
            (
                "architecture-baseline.toml",
                ratchet_baseline(&[(
                    "old",
                    &[("crates/a/src/gone.rs", 1), ("crates/a/src/grew.rs", 2)],
                )]),
            ),
            (
                "base.toml",
                ratchet_baseline(&[("old", &[("crates/a/src/grew.rs", 1)])]),
            ),
            (
                "crates/a/src/grew.rs",
                "old_table\nold_log\nold_table\n".to_owned(),
            ),
            ("crates/b/src/sub/new.rs", "old_table\n".to_owned()),
        ]
    };
    let mut cases = vec![(ADVISORY, 0)];
    for required in 0..BEHAVIOURS.len() {
        let mut modes = ADVISORY;
        modes[required] = "required";
        cases.push((modes, 1));
    }
    for (modes, expected) in cases {
        let ws = workspace(&files(modes));
        let base = ws.path().join("base.toml");

        let run = run(ws.path(), &["--base-baseline", base.to_str().unwrap()]);

        assert_eq!(
            run.code, expected,
            "{modes:?}: {}{}",
            run.stdout, run.stderr
        );
        let headings: Vec<&str> = run
            .stdout
            .lines()
            .filter(|line| line.starts_with("pattern_ratchet."))
            .collect();
        let expected: Vec<String> = BEHAVIOURS
            .iter()
            .zip(modes)
            .map(|(behaviour, mode)| format!("pattern_ratchet.old.{behaviour} ({mode}):"))
            .collect();
        assert_eq!(headings, expected);
    }

    let mut modes = ADVISORY;
    modes[3] = "required";
    let ws = workspace(&files(modes));
    let growth = "crates/a/src/grew.rs grew from 2 to 3 code lines matching the old patterns. \
                  Move new matches behind an allowed path.";
    assert!(
        ratchet_findings(ws.path())
            .iter()
            .any(|(_, message)| message == growth)
    );

    // Without --base-baseline, both are skipped even when required.
    let ws = workspace(&files([
        "advisory", "required", "required", "advisory", "advisory",
    ]));
    let run_without_base = run(ws.path(), &[]);
    assert_eq!(run_without_base.code, 0, "{}", run_without_base.stderr);
    assert!(!run_without_base.stdout.contains("no_new_entries ("));
    assert!(!run_without_base.stdout.contains("no_raised_caps ("));
    assert!(run_without_base.stdout.ends_with(SKIPPED));

    let clean = workspace(&[("ARCHITECTURE.toml", old_tables_config(REQUIRED))]);
    let summary = "archcheck: no findings (0 production Rust files checked)\n";
    let base = clean.path().join("architecture-baseline.toml");
    let architecture = clean.path().join("ARCHITECTURE.toml");
    for (args, stdout) in [
        (vec![], format!("{summary}{SKIPPED}")),
        (
            vec!["--base-baseline", base.to_str().unwrap()],
            format!("{summary}{POLICY_SKIPPED}"),
        ),
        (
            vec![
                "--base-baseline",
                base.to_str().unwrap(),
                "--base-architecture",
                architecture.to_str().unwrap(),
            ],
            summary.to_owned(),
        ),
    ] {
        let run = run(clean.path(), &args);
        assert_eq!(run.code, 0, "{}", run.stderr);
        assert_eq!(run.stdout, stdout);
    }
}

/// `no_new_entries` and `no_raised_caps` compare each instance's table with
/// the base branch's copy of it, read leniently and on its own: a table for
/// another instance is ignored, and one that does not parse skips only that
/// instance's comparisons, with a warning. The baseline lists
/// `crates/a/src/listed.rs` (cap 2) and `crates/a/src/kept.rs` (cap 1), at
/// their counts.
#[test]
fn pattern_ratchet_base_baseline() {
    const LISTED: &str = "crates/a/src/listed.rs";
    let new = "pattern_ratchet.old.no_new_entries";
    let raised = "pattern_ratchet.old.no_raised_caps";
    // The line's skipped comparisons, for `codes` separated by ", ".
    let both = |codes: &str| {
        let comparisons: Vec<String> = codes
            .split(", ")
            .map(|code| format!("{code}.no_new_entries and {code}.no_raised_caps"))
            .collect();
        format!("{} skipped", comparisons.join(", "))
    };
    // Name, base copy, finding codes, (code, position) of each skip, and
    // the base's tables for instances that are not configured.
    type Case<'a> = (
        &'a str,
        Option<&'a str>,
        &'a [&'a str],
        &'a [(&'a str, &'a str)],
        &'a [&'a str],
    );
    let cases: &[Case] = &[
        (
            "the same entries and caps",
            Some(
                "[pattern_ratchet.old]\n\"crates/a/src/listed.rs\" = 2\n\"crates/a/src/kept.rs\" = 1\n",
            ),
            &[],
            &[],
            &[],
        ),
        (
            "an unknown table and key",
            Some(
                "version = 2\n[pattern_ratchet.old]\n\"crates/a/src/listed.rs\" = 2\n\
                 \"crates/a/src/kept.rs\" = 1\n[crate_names]\nx = \"y\"\n",
            ),
            &[],
            &[],
            &[],
        ),
        (
            "a new entry",
            Some("[pattern_ratchet.old]\n\"crates/a/src/kept.rs\" = 1\n"),
            &[new],
            &[],
            &[],
        ),
        (
            "a raised cap",
            Some(
                "[pattern_ratchet.old]\n\"crates/a/src/listed.rs\" = 1\n\"crates/a/src/kept.rs\" = 1\n",
            ),
            &[raised],
            &[],
            &[],
        ),
        (
            "a lowered cap and a removed entry",
            Some(
                "[pattern_ratchet.old]\n\"crates/a/src/listed.rs\" = 3\n\"crates/a/src/kept.rs\" = 1\n\
                 \"crates/a/src/gone.rs\" = 4\n",
            ),
            &[],
            &[],
            &[],
        ),
        (
            "no table for the instance",
            Some("[crate_names]\n"),
            &[new, new],
            &[],
            &[],
        ),
        ("an empty file", Some(""), &[new, new], &[], &[]),
        (
            "the instance renamed: the old name's table is ignored",
            Some(
                "[pattern_ratchet.older]\n\"crates/a/src/listed.rs\" = 2\n\"crates/a/src/kept.rs\" = 1\n",
            ),
            &[new, new],
            &[],
            &["older"],
        ),
        (
            "a table that does not parse, for an instance not configured",
            Some(
                "[pattern_ratchet.gone]\n\"x\" = \"1\"\n[pattern_ratchet.old]\n\
                 \"crates/a/src/listed.rs\" = 2\n\"crates/a/src/kept.rs\" = 1\n",
            ),
            &[],
            &[],
            &["gone"],
        ),
        (
            "the instance's table does not parse",
            Some(
                "[pattern_ratchet.old]\n\"crates/a/src/kept.rs\" = 1\n\"crates/a/src/listed.rs\" = \"2\"\n",
            ),
            &[],
            &[("pattern_ratchet.old", "at line 3")],
            &[],
        ),
        (
            "[crate_names] does not parse: only crate_names is skipped",
            Some("crate_names = 3\n[pattern_ratchet.old]\n\"crates/a/src/kept.rs\" = 1\n"),
            &[new],
            &[],
            &[],
        ),
        (
            "pattern_ratchet is not a table",
            Some("pattern_ratchet = 3\n"),
            &[],
            &[("pattern_ratchet.old", "at line 1")],
            &[],
        ),
        (
            "the instance is not a table",
            Some("[pattern_ratchet]\nold = 3\n"),
            &[],
            &[("pattern_ratchet.old", "at line 2")],
            &[],
        ),
        (
            "not TOML",
            Some("[pattern_ratchet\n"),
            &[],
            &[("pattern_ratchet.old", "at line 1")],
            &[],
        ),
        (
            "no --base-baseline",
            None,
            &[],
            &[("pattern_ratchet.old", "")],
            &[],
        ),
    ];
    for (name, base, expected, problems, ignored) in cases {
        let ws = workspace(&[
            ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
            (
                "architecture-baseline.toml",
                ratchet_baseline(&[("old", &[(LISTED, 2), ("crates/a/src/kept.rs", 1)])]),
            ),
            (LISTED, "old_table\nold_log\n".to_owned()),
            ("crates/a/src/kept.rs", "old_table\n".to_owned()),
        ]);

        let ctx = load(ws.path(), *base);

        let found: Vec<String> = check(&ctx).iter().map(|finding| finding.code()).collect();
        assert_eq!(found, *expected, "{name}");
        let path = ws.path().join("base-baseline.toml");
        let (info, skipped): (Vec<String>, Vec<String>) = skipped(&ctx)
            .into_iter()
            .filter(|line| !line.contains("crate_names."))
            .partition(|line| line.starts_with("base baseline has "));
        let expected_info: Vec<String> = ignored
            .iter()
            .map(|instance| {
                format!(
                    "base baseline has [pattern_ratchet.{instance}], which is not configured; \
                     skipped"
                )
            })
            .collect();
        assert_eq!(info, expected_info, "{name}");
        assert_eq!(skipped.len(), problems.len(), "{name}: {skipped:?}");
        for (line, (code, at)) in skipped.iter().zip(*problems) {
            match base {
                None => assert_eq!(
                    *line,
                    format!("{} (no --base-baseline given)", both(code)),
                    "{name}"
                ),
                Some(_) => assert!(
                    line.starts_with(&format!(
                        "warning: could not parse {} {at}: ",
                        path.display()
                    )) && line.ends_with(&format!("; {}", both(code)))
                        && !line.contains('\n'),
                    "{name}: {line}"
                ),
            }
        }
    }

    // The messages, for a new entry and a raised cap.
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
        (
            "architecture-baseline.toml",
            ratchet_baseline(&[("old", &[(LISTED, 2), ("crates/a/src/kept.rs", 1)])]),
        ),
        (LISTED, "old_table\nold_log\n".to_owned()),
        ("crates/a/src/kept.rs", "old_table\n".to_owned()),
    ]);
    let found = findings_against(
        ws.path(),
        Some("[pattern_ratchet.old]\n\"crates/a/src/listed.rs\" = 1\n"),
    );
    assert_eq!(
        found,
        [
            (
                "no_new_entries",
                "crates/a/src/kept.rs is in [pattern_ratchet.old] in architecture-baseline.toml \
                 but not in the base branch's copy; files outside the paths \
                 [rules.pattern_ratchet.old] in ARCHITECTURE.toml allows can't be added (a \
                 renamed file counts as added unless --renames pairs it with an old path the base \
                 branch's copy lists). Move that code behind an allowed path instead."
                    .to_owned()
            ),
            (
                "no_raised_caps",
                "crates/a/src/listed.rs: cap raised from 1 to 2 in [pattern_ratchet.old] in \
                 architecture-baseline.toml; caps should only go down. Move that code behind an \
                 allowed path instead."
                    .to_owned()
            ),
        ]
    );
}

/// A pull request that adds an instance seeds its table: when the base
/// branch has no such instance, in its `ARCHITECTURE.toml` or, without one,
/// in its baseline, each entry is an advisory `no_new_entries` finding, even
/// with the behaviour required, saying which copy lacked it. A base that
/// configures the instance but has no table for it, or whose baseline has
/// the table, tolerates nothing; so does one whose `[rules.pattern_ratchet]`
/// can't be read, with a warning.
#[test]
fn pattern_ratchet_seeds_a_new_instance() {
    const REQUIRED: [&str; 5] = ["required"; 5];
    let seeds = |lacks: &str| {
        format!(
            "pattern_ratchet.old.no_new_entries (advisory):\n  crates/a/src/listed.rs is in \
             [pattern_ratchet.old] in architecture-baseline.toml, and {lacks} yet, so this pull \
             request seeds the table. Review each entry.\n"
        )
    };
    let new = "pattern_ratchet.old.no_new_entries (required):\n  crates/a/src/listed.rs is in \
               [pattern_ratchet.old] in architecture-baseline.toml but not in the base branch's \
               copy;"
        .to_owned();
    let no_table = tables(&[]);
    let other_entry = ratchet_baseline(&[("old", &[("crates/a/src/other.rs", 1)])]);
    let unreadable = format!("{CRATE_NAMES}[rules.pattern_ratchet]\nold = 3\n");
    // Name, the base's baseline and ARCHITECTURE.toml, the report's start,
    // the exit status, and a warning after the summary.
    type Case<'a> = (
        &'a str,
        &'a str,
        Option<String>,
        String,
        i32,
        Option<&'a str>,
    );
    let cases: &[Case] = &[
        (
            "the base has no such instance",
            &no_table,
            Some(CRATE_NAMES.to_owned()),
            seeds("the base branch's ARCHITECTURE.toml has no [rules.pattern_ratchet.old]"),
            0,
            None,
        ),
        (
            "no --base-architecture",
            &no_table,
            None,
            seeds("the base branch's copy has no [pattern_ratchet.old] table"),
            0,
            None,
        ),
        (
            "the base has the instance but no table",
            &no_table,
            Some(old_tables_config(REQUIRED)),
            new.clone(),
            1,
            None,
        ),
        (
            "the base's baseline has the table, but not the instance",
            &other_entry,
            Some(CRATE_NAMES.to_owned()),
            new.clone(),
            1,
            None,
        ),
        (
            "the base's [rules.pattern_ratchet] can't be read",
            &no_table,
            Some(unreadable),
            new.clone(),
            1,
            Some(
                "pattern_ratchet's seeding of new instances skipped, and a table the base \
                 baseline lacks tolerates nothing",
            ),
        ),
    ];
    for (name, base, architecture, report, code, warning) in cases {
        let ws = workspace(&[
            ("ARCHITECTURE.toml", old_tables_config(REQUIRED)),
            (
                "architecture-baseline.toml",
                ratchet_baseline(&[("old", &[("crates/a/src/listed.rs", 1)])]),
            ),
            ("crates/a/src/listed.rs", "old_table\n".to_owned()),
            ("base-baseline.toml", base.to_string()),
        ]);
        let base = ws.path().join("base-baseline.toml");
        let base_architecture = ws.path().join("base-architecture.toml");
        let mut args = vec!["--base-baseline", base.to_str().unwrap()];
        if let Some(text) = architecture {
            fs::write(&base_architecture, text).unwrap();
            args.extend(["--base-architecture", base_architecture.to_str().unwrap()]);
        }
        let run = run(ws.path(), &args);
        assert_eq!(run.code, *code, "{name}: {}{}", run.stdout, run.stderr);
        assert!(
            run.stdout.starts_with(report.as_str()),
            "{name}: {}",
            run.stdout
        );
        assert!(
            run.stdout.contains("archcheck: 1 finding "),
            "{name}: {}",
            run.stdout
        );
        let warned = run
            .stdout
            .lines()
            .find(|line| line.starts_with("archcheck: warning: "));
        match warning {
            Some(warning) => assert!(
                warned.is_some_and(|line| line.starts_with(&format!(
                    "archcheck: warning: could not parse {} at line ",
                    base_architecture.display()
                )) && line.ends_with(warning)),
                "{name}: {}",
                run.stdout
            ),
            None => assert_eq!(warned, None, "{name}"),
        }
    }
}

/// `ARCHITECTURE.toml` with [`CRATE_NAMES`] and instances restricting
/// `<instance>_table`, with no allowed paths.
fn instances_config(instances: &[&str]) -> String {
    let mut text = CRATE_NAMES.to_owned();
    for instance in instances {
        text.push_str(&ratchet(
            instance,
            &[&format!(r"\b{instance}_table\b")],
            &[],
            ADVISORY,
        ));
    }
    text
}

/// An entry moved with a file `--renames` says was renamed is compared with
/// the old path's entry in the base branch's copy: at or below its cap it is
/// neither new nor raised. Each row changes one thing from the first: the
/// base's `[pattern_ratchet.old]` lists `old.rs` (cap 8), which became
/// `new.rs` (8 matching lines), and the baseline lists `new.rs` (cap 8).
#[test]
fn pattern_ratchet_renames() {
    const OLD: &str = "crates/a/src/old.rs";
    const NEW: &str = "crates/b/src/sub/new.rs";
    const OLD2: &str = "crates/a/src/old2.rs";
    const NEW2: &str = "crates/b/src/sub/new2.rs";
    const RENAMED: &[u8] = b"R097\0crates/a/src/old.rs\0crates/b/src/sub/new.rs\0";
    let crossing = |path: &str, lines: usize, advice: &str| {
        (
            "no_crossing",
            format!(
                "{path}: {lines} code lines match the old patterns, first on line 1, outside the \
                 paths [rules.pattern_ratchet.old] in ARCHITECTURE.toml allows. Move that code \
                 behind an allowed path.{advice}"
            ),
        )
    };
    let new_entry = |path: &str| {
        (
            "no_new_entries",
            format!(
                "{path} is in [pattern_ratchet.old] in architecture-baseline.toml but not in the \
                 base branch's copy; files outside the paths [rules.pattern_ratchet.old] in \
                 ARCHITECTURE.toml allows can't be added (a renamed file counts as added unless \
                 --renames pairs it with an old path the base branch's copy lists). Move that \
                 code behind an allowed path instead."
            ),
        )
    };
    let raised = |path: &str, renamed: &str, from: usize, to: usize| {
        (
            "no_raised_caps",
            format!(
                "{path}:{renamed} cap raised from {from} to {to} in [pattern_ratchet.old] in \
                 architecture-baseline.toml; caps should only go down. Move that code behind an \
                 allowed path instead."
            ),
        )
    };
    type Counts<'a> = &'a [(&'a str, usize)];
    // Name, base entries, entries, matching lines per file, renames and the
    // expected `(behaviour, message)` of each finding.
    type Case<'a> = (
        &'a str,
        Counts<'a>,
        Counts<'a>,
        Counts<'a>,
        Option<&'a [u8]>,
        Vec<(&'a str, String)>,
    );
    let cases: Vec<Case> = vec![
        (
            "renamed at the same cap",
            &[(OLD, 8)],
            &[(NEW, 8)],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![],
        ),
        (
            "renamed with a lower cap",
            &[(OLD, 8)],
            &[(NEW, 7)],
            &[(NEW, 7)],
            Some(RENAMED),
            vec![],
        ),
        (
            "renamed with a raised cap",
            &[(OLD, 8)],
            &[(NEW, 9)],
            &[(NEW, 9)],
            Some(RENAMED),
            vec![raised(NEW, " renamed from crates/a/src/old.rs, with", 8, 9)],
        ),
        (
            "renamed without --renames",
            &[(OLD, 8)],
            &[(NEW, 8)],
            &[(NEW, 8)],
            None,
            vec![new_entry(NEW)],
        ),
        (
            "a deleted file and an unrelated new file",
            &[(OLD, 8)],
            &[(NEW, 8)],
            &[(NEW, 8)],
            Some(b"D\0crates/a/src/old.rs\0A\0crates/b/src/sub/new.rs\0"),
            vec![new_entry(NEW)],
        ),
        (
            "a copy, not a rename",
            &[(OLD, 8)],
            &[(OLD, 8), (NEW, 8)],
            &[(OLD, 8), (NEW, 8)],
            Some(b"C100\0crates/a/src/old.rs\0crates/b/src/sub/new.rs\0"),
            vec![new_entry(NEW)],
        ),
        (
            "renamed from a file the base does not list",
            &[],
            &[(NEW, 8)],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![new_entry(NEW)],
        ),
        // A path the base lists is compared with its own entry, renamed or
        // not, as without --renames.
        (
            "the base lists the new path too",
            &[(OLD, 8), (NEW, 5)],
            &[(NEW, 8)],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![raised(NEW, "", 5, 8)],
        ),
        (
            "renamed, and the entry not moved",
            &[(OLD, 8)],
            &[(OLD, 8)],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![
                crossing(
                    NEW,
                    8,
                    " It was renamed from crates/a/src/old.rs: move that entry in \
                     [pattern_ratchet.old] in architecture-baseline.toml to the new path, at or \
                     below crates/a/src/old.rs's cap of 8 in the base branch's copy.",
                ),
                (
                    "stale_entries",
                    "crates/a/src/old.rs: listed in [pattern_ratchet.old] in \
                     architecture-baseline.toml but no longer a production Rust file. Remove the \
                     entry; a renamed file is checked under its new path."
                        .to_owned(),
                ),
            ],
        ),
        (
            "renamed, and the entry removed",
            &[(OLD, 8)],
            &[],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![crossing(
                NEW,
                8,
                " It was renamed from crates/a/src/old.rs: give it an entry in \
                 [pattern_ratchet.old] in architecture-baseline.toml at or below \
                 crates/a/src/old.rs's cap of 8 in the base branch's copy.",
            )],
        ),
        // The advice names the cap the new entry would be compared with.
        (
            "renamed, the entry removed, and the base lists the new path",
            &[(OLD, 8), (NEW, 5)],
            &[],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![crossing(
                NEW,
                8,
                " It was renamed from crates/a/src/old.rs: give it an entry in \
                 [pattern_ratchet.old] in architecture-baseline.toml at or below its cap of 5 in \
                 the base branch's copy.",
            )],
        ),
        (
            "renamed from a file neither lists",
            &[],
            &[],
            &[(NEW, 8)],
            Some(RENAMED),
            vec![crossing(NEW, 8, "")],
        ),
        (
            "a matching file that was not renamed",
            &[(OLD, 8)],
            &[(NEW, 8)],
            &[(NEW, 8), ("crates/a/src/big.rs", 6)],
            Some(RENAMED),
            vec![crossing("crates/a/src/big.rs", 6, "")],
        ),
        // Git, not the caps, pairs old paths with new ones.
        (
            "two renames",
            &[(OLD, 8), (OLD2, 6)],
            &[(NEW, 8), (NEW2, 6)],
            &[(NEW, 8), (NEW2, 6)],
            Some(
                b"R090\0crates/a/src/old.rs\0crates/b/src/sub/new.rs\0\
                  R080\0crates/a/src/old2.rs\0crates/b/src/sub/new2.rs\0",
            ),
            vec![],
        ),
        (
            "two renames, paired the other way",
            &[(OLD, 8), (OLD2, 6)],
            &[(NEW, 8), (NEW2, 6)],
            &[(NEW, 8), (NEW2, 6)],
            Some(
                b"R090\0crates/a/src/old.rs\0crates/b/src/sub/new2.rs\0\
                  R080\0crates/a/src/old2.rs\0crates/b/src/sub/new.rs\0",
            ),
            vec![raised(
                NEW,
                " renamed from crates/a/src/old2.rs, with",
                6,
                8,
            )],
        ),
    ];
    for (name, base, entries, counts, renames, expected) in cases {
        let mut files: Vec<(&str, String)> = counts
            .iter()
            .map(|(path, lines)| (*path, "old_table\n".repeat(*lines)))
            .collect();
        files.push(("ARCHITECTURE.toml", old_tables_config(ADVISORY)));
        files.push((
            "architecture-baseline.toml",
            ratchet_baseline(&[("old", entries)]),
        ));
        let ws = workspace(&files);

        let found = findings_with_renames(
            ws.path(),
            Some(&ratchet_baseline(&[("old", base)])),
            renames,
        );

        assert_eq!(found, expected, "{name}");
    }
}

/// A base table that does not parse skips its own instance's comparisons
/// only: another configured instance is still compared, and reports both a
/// new entry and a raised cap.
#[test]
fn pattern_ratchet_base_table_that_does_not_parse_skips_only_its_instance() {
    let ws = workspace(&[
        ("ARCHITECTURE.toml", instances_config(&["alpha", "beta"])),
        (
            "architecture-baseline.toml",
            ratchet_baseline(&[
                ("alpha", &[("crates/a/src/a.rs", 1)]),
                (
                    "beta",
                    &[("crates/a/src/b.rs", 2), ("crates/a/src/c.rs", 1)],
                ),
            ]),
        ),
        ("crates/a/src/a.rs", "alpha_table\n".to_owned()),
        ("crates/a/src/b.rs", "beta_table\nbeta_table\n".to_owned()),
        ("crates/a/src/c.rs", "beta_table\n".to_owned()),
    ]);
    let base = "[pattern_ratchet.alpha]\n\"crates/a/src/a.rs\" = \"1\"\n\
                [pattern_ratchet.beta]\n\"crates/a/src/b.rs\" = 1\n";

    let ctx = load(ws.path(), Some(base));

    let found: Vec<(String, String)> = check(&ctx)
        .iter()
        .map(|finding| (finding.code(), finding.path.clone()))
        .collect();
    assert_eq!(
        found,
        [
            (
                "pattern_ratchet.beta.no_new_entries".to_owned(),
                "crates/a/src/c.rs".to_owned()
            ),
            (
                "pattern_ratchet.beta.no_raised_caps".to_owned(),
                "crates/a/src/b.rs".to_owned()
            ),
        ]
    );
    let path = ws.path().join("base-baseline.toml");
    assert_eq!(
        skipped(&ctx),
        [
            format!(
                "warning: could not parse {} at line 2: invalid type: string \"1\", expected \
                 usize; pattern_ratchet.alpha.no_new_entries and \
                 pattern_ratchet.alpha.no_raised_caps skipped",
                path.display()
            ),
            CRATE_NAMES_SKIPPED[0].to_owned(),
            CRATE_NAMES_SKIPPED[1].to_owned(),
        ]
    );
}

/// The skip lines, in order: each configured instance's, in configuration
/// order, then one per table of an instance that is not configured, in name
/// order, whatever the order of the base copy. A copy that is not TOML gets
/// one line naming every rule's and instance's comparisons.
#[test]
fn skip_lines_come_in_rule_then_instance_order() {
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            instances_config(&["alpha", "beta", "gamma"]),
        ),
        (
            "architecture-baseline.toml",
            ratchet_baseline(&[("alpha", &[]), ("beta", &[]), ("gamma", &[])]),
        ),
    ]);
    let base = "[pattern_ratchet.zeta]\n\
                [pattern_ratchet.gamma]\n\"a\" = -2\n\
                [pattern_ratchet.beta]\n\
                [pattern_ratchet.delta]\nx = \"y\"\n\
                [pattern_ratchet.alpha]\n\"a\" = \"1\"\n";

    let ctx = load(ws.path(), Some(base));

    let path = ws.path().join("base-baseline.toml");
    let warning = |line: usize, error: &str, code: &str| {
        format!(
            "warning: could not parse {} at line {line}: {error}; {code}.no_new_entries and \
             {code}.no_raised_caps skipped",
            path.display()
        )
    };
    assert_eq!(
        skipped(&ctx),
        [
            warning(
                8,
                "invalid type: string \"1\", expected usize",
                "pattern_ratchet.alpha"
            ),
            warning(
                3,
                "invalid value: integer `-2`, expected usize",
                "pattern_ratchet.gamma"
            ),
            "base baseline has [pattern_ratchet.delta], which is not configured; skipped"
                .to_owned(),
            "base baseline has [pattern_ratchet.zeta], which is not configured; skipped".to_owned(),
            CRATE_NAMES_SKIPPED[0].to_owned(),
            CRATE_NAMES_SKIPPED[1].to_owned(),
        ]
    );

    // A copy that is not TOML at all: one line names every rule's and
    // instance's comparisons in the same order, and crate_names reports
    // nothing of its own about the copy.
    let ws = Layered {
        tables: &format!(
            "{}{}",
            ratchet("alpha", &[r"\balpha_table\b"], &[], ADVISORY),
            ratchet("beta", &[r"\bbeta_table\b"], &[], ADVISORY),
        ),
        ..Layered::default()
    }
    .build();

    let ctx = load(ws.path(), Some("[pattern_ratchet\n"));

    assert_eq!(
        skipped(&ctx),
        [
            format!(
                "warning: could not parse {} at line 1: unclosed table, expected `]`; \
                 pattern_ratchet.alpha.no_new_entries and pattern_ratchet.alpha.no_raised_caps, \
                 pattern_ratchet.beta.no_new_entries and pattern_ratchet.beta.no_raised_caps, \
                 layers.direction.no_new_entries, layers.dev_direction.no_new_entries, \
                 layers.storage_access.no_new_entries, layers.codec_features.no_new_entries, \
                 layers.domain_dependencies.no_new_entries and \
                 layers.model_protocol.no_new_entries skipped",
                ws.path().join("base-baseline.toml").display()
            ),
            CRATE_NAMES_SKIPPED[1].to_owned(),
            "layers.policy_changed and layers.placement's check for new or changed unmoved \
             entries skipped (no --base-architecture given)"
                .to_owned(),
        ]
    );
}

/// Each instance reads only its own patterns, allowed paths, modes and
/// baseline table, and reports under its own code.
#[test]
fn pattern_ratchet_instances_are_independent() {
    let files = |w: &str| {
        vec![
            (
                "ARCHITECTURE.toml",
                format!(
                    "{}{}{}",
                    CRATE_NAMES,
                    ratchet("alpha", &[r"\balpha_table\b"], &["crates/a/**"], ADVISORY,),
                    ratchet(
                        "beta",
                        &[r"\bbeta_table\b"],
                        &["crates/a/src/beta_home.rs"],
                        ["advisory", "advisory", "advisory", "required", "advisory"],
                    ),
                ),
            ),
            (
                "architecture-baseline.toml",
                ratchet_baseline(&[
                    ("alpha", &[("crates/b/src/y.rs", 3)]),
                    ("beta", &[("crates/b/src/w.rs", 1)]),
                ]),
            ),
            // alpha allows it; beta does not.
            (
                "crates/a/src/x.rs",
                "alpha_table\nbeta_table\nbeta_table\n".to_owned(),
            ),
            // At alpha's cap; alpha's entry does not cover beta.
            (
                "crates/b/src/y.rs",
                "alpha_table\nalpha_table\nalpha_table\nbeta_table\n".to_owned(),
            ),
            ("crates/b/src/z.rs", "alpha_table\n".to_owned()),
            ("crates/b/src/w.rs", w.to_owned()),
        ]
    };
    let ws = workspace(&files("beta_table\nbeta_table\n"));

    let run_grown = run(ws.path(), &[]);

    assert_eq!(
        run_grown.code, 1,
        "{}{}",
        run_grown.stdout, run_grown.stderr
    );
    let headings: Vec<&str> = run_grown
        .stdout
        .lines()
        .filter(|line| line.starts_with("pattern_ratchet."))
        .collect();
    assert_eq!(
        headings,
        [
            "pattern_ratchet.alpha.no_crossing (advisory):",
            "pattern_ratchet.beta.no_crossing (advisory):",
            "pattern_ratchet.beta.listed_no_growth (required):",
        ]
    );
    let found: Vec<(String, String)> = ratchet_findings(ws.path())
        .into_iter()
        .map(|(code, message)| (code, message.split(" outside").next().unwrap().to_owned()))
        .collect();
    let finding = |code: &str, message: &str| (code.to_owned(), message.to_owned());
    assert_eq!(
        found,
        [
            finding(
                "pattern_ratchet.alpha.no_crossing",
                "crates/b/src/z.rs: 1 code line matches the alpha patterns, first on line 1,",
            ),
            finding(
                "pattern_ratchet.beta.no_crossing",
                "crates/a/src/x.rs: 2 code lines match the beta patterns, first on line 2,",
            ),
            finding(
                "pattern_ratchet.beta.no_crossing",
                "crates/b/src/y.rs: 1 code line matches the beta patterns, first on line 4,",
            ),
            finding(
                "pattern_ratchet.beta.listed_no_growth",
                "crates/b/src/w.rs grew from 1 to 2 code lines matching the beta patterns. Move \
                 new matches behind an allowed path.",
            ),
        ]
    );

    // Without beta's required finding, alpha's advisory one does not fail.
    let ws = workspace(&files("beta_table\n"));
    let run_at_cap = run(ws.path(), &[]);
    assert_eq!(
        run_at_cap.code, 0,
        "{}{}",
        run_at_cap.stdout, run_at_cap.stderr
    );
    assert!(
        run_at_cap
            .stdout
            .contains("pattern_ratchet.alpha.no_crossing (advisory):"),
        "{}",
        run_at_cap.stdout
    );
}

/// `--write-baseline` updates every existing table, empty or not: an entry
/// still matching gets its current count, an entry at zero, now allowed or
/// whose file is gone is removed, as is a `./`-prefixed key that names no
/// production file, and a matching file without an entry is listed, not
/// added.
#[test]
fn pattern_ratchet_write_baseline() {
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            format!(
                "{}{}",
                old_tables_config(REQUIRED),
                ratchet("unused", &[r"\bnowhere\b"], &[], REQUIRED,),
            ),
        ),
        (
            "architecture-baseline.toml",
            "[pattern_ratchet.old]\n\"crates/a/src/z.rs\" = 1\n\"crates/a/src/one.rs\" = 3\n\
             \"crates/a/src/none.rs\" = 1\n\"crates/a/src/allowed.rs\" = 1\n\
             \"crates/a/src/gone.rs\" = 1\n\"crates/b/src/sub/big.rs\" = 2\n\
             \"./crates/a/src/one.rs\" = 1\n[pattern_ratchet.unused]\n"
                .to_owned(),
        ),
        (
            "crates/a/src/z.rs",
            "old_table\n// old_log\nold_log\n".to_owned(),
        ),
        ("crates/a/src/one.rs", "old_log\n".to_owned()),
        ("crates/a/src/none.rs", "old_tables\n".to_owned()),
        ("crates/a/src/allowed.rs", "old_table\n".to_owned()),
        ("crates/a/src/tests.rs", "old_table\n".to_owned()),
        ("crates/b/src/sub/big.rs", "old_table\nold_log\n".to_owned()),
        ("crates/a/src/new.rs", "old_table\nOLD_LOG\n".to_owned()),
    ]);

    let wrote = run(ws.path(), &["--write-baseline"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(
        output.not_added,
        [
            "not added: crates/a/src/new.rs (2 code lines matching the old patterns); move them \
          behind an allowed path; an entry added by hand fails \
          pattern_ratchet.old.no_new_entries unless this pull request adds \
          the instance to ARCHITECTURE.toml or git detects the file as renamed from a listed one"
        ]
    );
    assert!(
        output.summary.starts_with(
            "archcheck: wrote 3 pattern_ratchet.old, 0 pattern_ratchet.unused, 0 crate_names \
             entries to "
        ),
        "{}",
        wrote.stdout
    );
    assert_eq!(
        output.entries,
        format!(
            "{}\"crates/a/src/new.rs\" = 2\n",
            inside("pattern_ratchet.old")
        )
    );
    let written = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    let body: String = written
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(
        body,
        "[pattern_ratchet.old]\n\
         \"crates/a/src/one.rs\" = 1\n\"crates/a/src/z.rs\" = 2\n\
         \"crates/b/src/sub/big.rs\" = 2\n[pattern_ratchet.unused]\n[crate_names]\n"
    );
    // Only the file left out is still a finding.
    let checked = run(ws.path(), &[]);
    assert_eq!(checked.code, 1, "{}{}", checked.stdout, checked.stderr);
    assert_eq!(codes(ws.path()), ["pattern_ratchet.old.no_crossing"]);

    // The old baseline is read, so one that does not parse is left alone.
    let ws = workspace(&[("architecture-baseline.toml", "not toml".to_owned())]);
    let error = write_baseline(ws.path()).unwrap_err().to_string();
    assert!(error.contains("could not parse"), "{error}");
    let left = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert_eq!(left, "not toml");
}

/// Neither form of `--write-baseline` creates the table of an instance the
/// baseline has none for: its matching files are listed, with the table to
/// add by hand, and the scoped form leaves the file alone.
#[test]
fn pattern_ratchet_write_creates_no_table() {
    const BASELINE: &str = "architecture-baseline.toml";
    let generated = "[pattern_ratchet.old]\n\"crates/a/src/o.rs\" = 1\n";
    let hint = "architecture-baseline.toml has no [pattern_ratchet.fresh] table; for a new \
                instance, add the table and its entries by hand";
    let not_added = [
        format!("not added: crates/a/src/f.rs (1 code line matching the fresh patterns); {hint}"),
        format!("not added: crates/b/src/g.rs (2 code lines matching the fresh patterns); {hint}"),
    ];
    let entries = "# add as a new table, header included, at the end of the file\n\
                   [pattern_ratchet.fresh]\n\"crates/a/src/f.rs\" = 1\n\"crates/b/src/g.rs\" = 2\n";
    for scoped in [false, true] {
        let ws = workspace(&[
            (
                "ARCHITECTURE.toml",
                format!(
                    "{}{}",
                    old_tables_config(ADVISORY),
                    ratchet("fresh", &[r"\bfresh_table\b"], &[], ADVISORY),
                ),
            ),
            (BASELINE, generated.to_owned()),
            ("crates/a/src/o.rs", "old_table\n".to_owned()),
            ("crates/a/src/f.rs", "fresh_table\n".to_owned()),
            ("crates/b/src/g.rs", "fresh_table\nfresh_table\n".to_owned()),
        ]);
        let args: &[&str] = if scoped {
            &["--write-baseline=pattern_ratchet.fresh"]
        } else {
            &["--write-baseline"]
        };

        let wrote = run(ws.path(), args);

        assert_eq!(wrote.code, 0, "{args:?}: {}", wrote.stderr);
        let output = write_output(&wrote.stdout);
        assert_eq!(output.not_added, not_added, "{args:?}");
        let summary = if scoped {
            format!(
                "archcheck: {} has no [pattern_ratchet.fresh] table, which only a hand edit \
                 adds; left it alone",
                ws.path().join(BASELINE).display()
            )
        } else {
            format!(
                "archcheck: wrote 1 pattern_ratchet.old, 0 crate_names entries to {}",
                ws.path().join(BASELINE).display()
            )
        };
        assert_eq!(output.summary, summary, "{args:?}");
        assert_eq!(output.entries, entries, "{args:?}");
        let written = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
        assert!(
            !written.contains("[pattern_ratchet.fresh]"),
            "{args:?}: {written}"
        );
        if scoped {
            assert_eq!(written, generated);
        }
        assert_eq!(
            codes(ws.path()),
            [
                "pattern_ratchet.fresh.no_crossing",
                "pattern_ratchet.fresh.no_crossing"
            ],
            "{args:?}"
        );

        // The listed entries, pasted as a new table, are what the instance
        // then tolerates.
        fs::write(ws.path().join(BASELINE), paste_entries(&written, entries)).unwrap();
        assert_eq!(codes(ws.path()), Vec::<String>::new(), "{args:?}");
    }
}

/// `no_crossing`, `listed_no_growth` and a shrank `stale_entries` point at
/// the file's first matching line, and a `stale_entries` for a file without
/// matches at its line 1, so that a pull request changing only the file sees
/// them; `no_new_entries`, `no_raised_caps` and a `stale_entries` for a file
/// that is gone point at the entry's line in the baseline.
#[test]
fn pattern_ratchet_rdjson() {
    let mut modes = ADVISORY;
    modes[0] = "required";
    let ws = workspace(&[
        ("ARCHITECTURE.toml", old_tables_config(modes)),
        (
            "architecture-baseline.toml",
            "# A comment.\n\n[pattern_ratchet.old]\n\"crates/a/src/grew.rs\" = 1\n\
             'crates/a/src/gone.rs' = 3\n\"crates/a/src/shrank.rs\" = 3\n\
             \"crates/a/src/none.rs\" = 1\n"
                .to_owned(),
        ),
        (
            "crates/a/src/grew.rs",
            "fn f() {}\nold_table\nold_log\n".to_owned(),
        ),
        ("crates/a/src/shrank.rs", "\nold_table\n".to_owned()),
        ("crates/a/src/none.rs", "old_tables\n".to_owned()),
        (
            "crates/b/src/sub/new.rs",
            "fn f() {}\n// old_table\nold_log\n".to_owned(),
        ),
    ]);
    let base = "[pattern_ratchet.old]\n\"crates/a/src/grew.rs\" = 1\n\
                \"crates/a/src/gone.rs\" = 3\n\"crates/a/src/shrank.rs\" = 2\n";

    let document = rdjson(ws.path(), Some(base));

    let found: Vec<(&str, &str, u64, &str)> = document["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .map(|diagnostic| {
            (
                diagnostic["code"]["value"].as_str().unwrap(),
                diagnostic["location"]["path"].as_str().unwrap(),
                diagnostic["location"]["range"]["start"]["line"]
                    .as_u64()
                    .unwrap(),
                diagnostic["severity"].as_str().unwrap(),
            )
        })
        .collect();
    const BASELINE: &str = "architecture-baseline.toml";
    assert_eq!(
        found,
        [
            (
                "pattern_ratchet.old.no_crossing",
                "crates/b/src/sub/new.rs",
                3,
                "ERROR"
            ),
            ("pattern_ratchet.old.no_new_entries", BASELINE, 7, "WARNING"),
            ("pattern_ratchet.old.no_raised_caps", BASELINE, 6, "WARNING"),
            (
                "pattern_ratchet.old.listed_no_growth",
                "crates/a/src/grew.rs",
                2,
                "WARNING"
            ),
            ("pattern_ratchet.old.stale_entries", BASELINE, 5, "WARNING"),
            (
                "pattern_ratchet.old.stale_entries",
                "crates/a/src/none.rs",
                1,
                "WARNING"
            ),
            (
                "pattern_ratchet.old.stale_entries",
                "crates/a/src/shrank.rs",
                2,
                "WARNING"
            ),
        ]
    );
}

/// The `[name]` table of a baseline file, from its header line up to the
/// next table's.
fn table_section(text: &str, name: &str) -> String {
    let header = format!("[{name}]");
    let mut lines = text
        .split_inclusive('\n')
        .skip_while(|line| line.trim_end() != header);
    let first = lines.next().expect("the baseline has the table");
    let rest = lines.take_while(|line| !line.starts_with('['));
    std::iter::once(first).chain(rest).collect()
}

/// The codes of every finding, in reporting order.
fn codes(root: &Path) -> Vec<String> {
    check(&Context::load(root).expect("the workspace loads"))
        .iter()
        .map(|finding| finding.code())
        .collect()
}

/// `--write-baseline=<table>` updates only that table, listing only its
/// files left out; the others stay byte for byte as they were, drifted caps
/// included.
#[test]
fn pattern_ratchet_scoped_write_baseline() {
    const BASELINE: &str = "architecture-baseline.toml";
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            format!(
                "{}{}",
                old_tables_config(ADVISORY),
                ratchet("other", &[r"\bother_table\b"], &[], ADVISORY,),
            ),
        ),
        (
            BASELINE,
            "[pattern_ratchet.old]\n\"crates/a/src/shrinks.rs\" = 2\n\
             [pattern_ratchet.other]\n\"crates/b/src/sub/o.rs\" = 1\n"
                .to_owned(),
        ),
        ("crates/a/src/shrinks.rs", "old_table\nold_log\n".to_owned()),
        ("crates/b/src/sub/o.rs", "other_table\n".to_owned()),
    ]);
    // In generated form, so that kept tables can be compared byte for byte.
    let generated = run(ws.path(), &["--write-baseline"]);
    assert_eq!(generated.code, 0, "{}", generated.stderr);
    assert!(
        generated.stdout.starts_with(
            "archcheck: wrote 1 pattern_ratchet.old, 1 pattern_ratchet.other, 0 crate_names \
             entries to "
        ),
        "{}",
        generated.stdout
    );
    // Both tables drift: shrinks.rs loses a matching line, a new file
    // matches `old`, o.rs gains an `other` line, and a new file matches
    // `other`.
    fs::write(ws.path().join("crates/a/src/shrinks.rs"), "old_table\n").unwrap();
    fs::write(ws.path().join("crates/b/src/sub/new.rs"), "old_log\n").unwrap();
    fs::write(
        ws.path().join("crates/b/src/sub/o.rs"),
        "other_table\nother_table\n",
    )
    .unwrap();
    fs::write(ws.path().join("crates/a/src/p.rs"), "other_table\n").unwrap();
    let before = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        generated_table(&before, "pattern_ratchet.other"),
        "[pattern_ratchet.other]\n\"crates/b/src/sub/o.rs\" = 1\n"
    );

    let wrote = run(ws.path(), &["--write-baseline=pattern_ratchet.old"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(
        output.not_added,
        [
            "not added: crates/b/src/sub/new.rs (1 code line matching the old patterns); move \
          them behind an allowed path; an entry added by hand fails \
          pattern_ratchet.old.no_new_entries unless this pull request adds \
          the instance to ARCHITECTURE.toml or git detects the file as renamed from a listed one"
        ]
    );
    assert!(
        output
            .summary
            .starts_with("archcheck: wrote 1 pattern_ratchet.old entries to ")
            && output.summary.ends_with("; other tables kept"),
        "{}",
        wrote.stdout
    );
    assert_eq!(
        output.entries,
        format!(
            "{}\"crates/b/src/sub/new.rs\" = 1\n",
            inside("pattern_ratchet.old")
        )
    );
    let after = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        table_section(&after, "pattern_ratchet.old"),
        "[pattern_ratchet.old]\n\"crates/a/src/shrinks.rs\" = 1\n\n"
    );
    assert_eq!(
        table_section(&after, "pattern_ratchet.other"),
        table_section(&before, "pattern_ratchet.other")
    );
    assert_eq!(
        codes(ws.path()),
        [
            "pattern_ratchet.old.no_crossing",
            "pattern_ratchet.other.no_crossing",
            "pattern_ratchet.other.listed_no_growth"
        ]
    );

    // The other way round, with `old` drifted again: `other` is updated
    // and `old` is kept.
    fs::write(
        ws.path().join("crates/a/src/shrinks.rs"),
        "old_table\nold_log\n",
    )
    .unwrap();
    let wrote = run(ws.path(), &["--write-baseline=pattern_ratchet.other"]);
    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(
        output.not_added,
        [
            "not added: crates/a/src/p.rs (1 code line matching the other patterns); move them \
          behind an allowed path; an entry added by hand fails \
          pattern_ratchet.other.no_new_entries unless this pull request adds \
          the instance to ARCHITECTURE.toml or git detects the file as renamed from a listed one"
        ]
    );
    assert!(
        output
            .summary
            .starts_with("archcheck: wrote 1 pattern_ratchet.other entries to "),
        "{}",
        wrote.stdout
    );
    assert_eq!(
        output.entries,
        format!(
            "{}\"crates/a/src/p.rs\" = 1\n",
            inside("pattern_ratchet.other")
        )
    );
    let after_other = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        generated_table(&after_other, "pattern_ratchet.other"),
        "[pattern_ratchet.other]\n\"crates/b/src/sub/o.rs\" = 2\n"
    );
    assert_eq!(
        table_section(&after_other, "pattern_ratchet.old"),
        table_section(&after, "pattern_ratchet.old")
    );
    assert_eq!(
        codes(ws.path()),
        [
            "pattern_ratchet.old.no_crossing",
            "pattern_ratchet.old.listed_no_growth",
            "pattern_ratchet.other.no_crossing"
        ]
    );

    // An unknown table, or a baseline that does not parse, exits 2 and
    // leaves the file alone.
    for table in ["pattern_ratchet.nope", "crate_name", "pattern_ratchet", ""] {
        let failed = run(ws.path(), &[&format!("--write-baseline={table}")]);
        assert_eq!(failed.code, 2, "{table}: {}", failed.stdout);
        assert!(
            failed.stderr.starts_with(&format!(
                "archcheck: error: no baseline table {table:?}; expected one of: \
                 pattern_ratchet.old, pattern_ratchet.other"
            )),
            "{table}: {}",
            failed.stderr
        );
        assert_eq!(
            fs::read_to_string(ws.path().join(BASELINE)).unwrap(),
            after_other
        );
    }
    fs::write(ws.path().join(BASELINE), "not toml").unwrap();
    let failed = run(ws.path(), &["--write-baseline=pattern_ratchet.old"]);
    assert_eq!(failed.code, 2, "{}", failed.stdout);
    assert!(
        failed.stderr.contains("could not parse"),
        "{}",
        failed.stderr
    );
    assert_eq!(
        fs::read_to_string(ws.path().join(BASELINE)).unwrap(),
        "not toml"
    );
}

/// A scoped write of an existing but empty table updates it like any other,
/// so it stays empty and a matching file is listed, not added, with entries
/// to paste inside that table. It is not the last table, so entries pasted
/// at the end of the file would land in another one.
#[test]
fn pattern_ratchet_scoped_write_keeps_an_empty_table() {
    const BASELINE: &str = "architecture-baseline.toml";
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            format!(
                "{}{}",
                old_tables_config(REQUIRED),
                ratchet("other", &[r"\bother_table\b"], &[], REQUIRED),
            ),
        ),
        (
            BASELINE,
            "[pattern_ratchet.old]\n[pattern_ratchet.other]\n".to_owned(),
        ),
        ("crates/a/src/n.rs", "old_table\n".to_owned()),
    ]);

    let wrote = run(ws.path(), &["--write-baseline=pattern_ratchet.old"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(
        output.not_added,
        [
            "not added: crates/a/src/n.rs (1 code line matching the old patterns); move them \
          behind an allowed path; an entry added by hand fails \
          pattern_ratchet.old.no_new_entries unless this pull request adds \
          the instance to ARCHITECTURE.toml or git detects the file as renamed from a listed one"
        ]
    );
    assert!(
        output
            .summary
            .starts_with("archcheck: wrote 0 pattern_ratchet.old entries to ")
            && output.summary.ends_with("; other tables kept"),
        "{}",
        wrote.stdout
    );
    assert_eq!(
        output.entries,
        format!(
            "{}\"crates/a/src/n.rs\" = 1\n",
            inside("pattern_ratchet.old")
        )
    );
    let after = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        table_section(&after, "pattern_ratchet.old"),
        "[pattern_ratchet.old]\n\n"
    );
    // Only [crate_names], always written last, follows it.
    assert!(
        after.contains("[pattern_ratchet.other]\n\n# [crate_names] ")
            && after.ends_with("\n[crate_names]\n"),
        "{after}"
    );
    assert_eq!(codes(ws.path()), ["pattern_ratchet.old.no_crossing"]);

    // Pasted inside the existing table, as the comment says, the entries
    // parse and are what that table then tolerates.
    fs::write(
        ws.path().join(BASELINE),
        paste_entries(&after, &output.entries),
    )
    .unwrap();
    assert_eq!(codes(ws.path()), Vec::<String>::new());
}

/// The unscoped write lists the entries of every table, each block saying
/// where it goes; pasted there, each lands in its own table, though the
/// tables they name are first, in the middle and missing, not last.
#[test]
fn write_baseline_entries_paste_into_their_tables() {
    const BASELINE: &str = "architecture-baseline.toml";
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            format!(
                "{}{}{}{}",
                old_tables_config(REQUIRED),
                ratchet("first", &[r"\bfirst_table\b"], &[], REQUIRED),
                ratchet("fresh", &[r"\bfresh_table\b"], &[], REQUIRED),
                ratchet("zz", &[r"\bzz_table\b"], &[], REQUIRED),
            ),
        ),
        (
            BASELINE,
            "[pattern_ratchet.first]\n\"crates/a/src/big.rs\" = 1\n[pattern_ratchet.old]\n\
             \"crates/a/src/o.rs\" = 1\n[pattern_ratchet.zz]\n\"crates/a/src/z.rs\" = 1\n"
                .to_owned(),
        ),
        ("crates/a/src/big.rs", "first_table\n".to_owned()),
        ("crates/a/src/huge.rs", "first_table\n".to_owned()),
        ("crates/a/src/o.rs", "old_table\n".to_owned()),
        ("crates/a/src/n.rs", "old_table\n".to_owned()),
        ("crates/a/src/z.rs", "zz_table\n".to_owned()),
        ("crates/a/src/f.rs", "fresh_table\n".to_owned()),
    ]);

    let wrote = run(ws.path(), &["--write-baseline"]);

    assert_eq!(wrote.code, 0, "{}", wrote.stderr);
    let output = write_output(&wrote.stdout);
    assert_eq!(output.not_added.len(), 3, "{}", wrote.stdout);
    assert_eq!(
        output.entries,
        format!(
            "{}\"crates/a/src/huge.rs\" = 1\n\
             # add as a new table, header included, at the end of the file\n\
             [pattern_ratchet.fresh]\n\"crates/a/src/f.rs\" = 1\n\
             {}\"crates/a/src/n.rs\" = 1\n",
            inside("pattern_ratchet.first"),
            inside("pattern_ratchet.old"),
        )
    );
    let written = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        codes(ws.path()),
        [
            "pattern_ratchet.first.no_crossing",
            "pattern_ratchet.fresh.no_crossing",
            "pattern_ratchet.old.no_crossing"
        ]
    );

    fs::write(
        ws.path().join(BASELINE),
        paste_entries(&written, &output.entries),
    )
    .unwrap();
    assert_eq!(codes(ws.path()), Vec::<String>::new());
    let pasted = Baseline::load(&ws.path().join(BASELINE)).expect("the pasted baseline loads");
    assert_eq!(
        pasted.table_names(),
        [
            "pattern_ratchet.first",
            "pattern_ratchet.fresh",
            "pattern_ratchet.old",
            "pattern_ratchet.zz",
            "crate_names"
        ]
    );
    assert_eq!(
        pasted
            .table("pattern_ratchet.zz")
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["crates/a/src/z.rs"]
    );
}

/// Either form of `--write-baseline` refuses, exits 2 and leaves the file
/// alone when the existing baseline has a table for an instance that is no
/// longer configured, or does not exist.
#[test]
fn pattern_ratchet_write_baseline_errors() {
    const BASELINE: &str = "architecture-baseline.toml";
    let stale = "[pattern_ratchet.foo]\n\"crates/a/src/x.rs\" = 1\n";
    let ws = workspace(&[
        (
            "ARCHITECTURE.toml",
            format!(
                "{CRATE_NAMES}{}",
                ratchet("bar", &[r"\bold_table\b"], &[], ADVISORY,),
            ),
        ),
        (BASELINE, stale.to_owned()),
        ("crates/a/src/x.rs", "old_table\n".to_owned()),
    ]);
    let forms: [&[&str]; 2] = [
        &["--write-baseline=pattern_ratchet.bar"],
        &["--write-baseline"],
    ];

    for args in forms {
        let renamed = run(ws.path(), args);

        assert_eq!(renamed.code, 2, "{args:?}: {}", renamed.stdout);
        assert!(
            renamed.stderr.contains(
                "[pattern_ratchet.foo] names no instance in ARCHITECTURE.toml; remove that \
                 table, or rename it if the instance was renamed"
            ),
            "{args:?}: {}",
            renamed.stderr
        );
        assert_eq!(fs::read_to_string(ws.path().join(BASELINE)).unwrap(), stale);
    }

    fs::remove_file(ws.path().join(BASELINE)).unwrap();
    for args in forms {
        let missing = run(ws.path(), args);
        assert_eq!(missing.code, 2, "{args:?}: {}", missing.stdout);
        assert!(
            missing
                .stderr
                .starts_with("archcheck: error: could not read ")
                && missing.stderr.contains("architecture-baseline.toml"),
            "{args:?}: {}",
            missing.stderr
        );
        assert!(!ws.path().join(BASELINE).exists(), "{args:?}");
    }
}

/// A table is only taken as `--write-baseline=<table>`: `--write-baseline`
/// alone is the unscoped write, whatever follows it, and an argument after it
/// that is not a flag is an error rather than a table, with a hint unless
/// `=` already named one.
#[test]
fn write_baseline_takes_a_table_only_after_equals() {
    let ws = workspace(&[("ARCHITECTURE.toml", old_tables_config(ADVISORY))]);
    let baseline = ws.path().join("architecture-baseline.toml");
    let archcheck = |args: &[&std::ffi::OsStr]| {
        let output = Command::new(env!("CARGO_BIN_EXE_archcheck"))
            .args(args)
            .output()
            .expect("run archcheck");
        Run {
            code: output.status.code().expect("an exit status"),
            stdout: String::from_utf8(output.stdout).expect("UTF-8 stdout"),
            stderr: String::from_utf8(output.stderr).expect("UTF-8 stderr"),
        }
    };

    for table in ["crate_names", "pattern_ratchet.old"] {
        let before = fs::read_to_string(&baseline).unwrap();
        let failed = run(ws.path(), &["--write-baseline", table]);
        assert_eq!(failed.code, 2, "{table}: {}", failed.stdout);
        assert!(
            failed.stderr.starts_with(&format!(
                "archcheck: unexpected argument {table:?}; name a table as \
                 --write-baseline={table}\nusage: archcheck "
            )),
            "{table}: {}",
            failed.stderr
        );
        assert_eq!(failed.stdout, "", "{table}");
        assert_eq!(fs::read_to_string(&baseline).unwrap(), before, "{table}");
    }
    let before = fs::read_to_string(&baseline).unwrap();
    let failed = run(ws.path(), &["--write-baseline=crate_names", "extra"]);
    assert_eq!(failed.code, 2, "{}", failed.stdout);
    assert!(
        failed
            .stderr
            .starts_with("archcheck: unexpected argument \"extra\"\nusage: archcheck "),
        "{}",
        failed.stderr
    );
    assert_eq!(fs::read_to_string(&baseline).unwrap(), before);

    let unscoped = [
        archcheck(&[
            "--root".as_ref(),
            ws.path().as_os_str(),
            "--write-baseline".as_ref(),
            "--format".as_ref(),
            "human".as_ref(),
        ]),
        archcheck(&[
            "--write-baseline".as_ref(),
            "--root".as_ref(),
            ws.path().as_os_str(),
        ]),
    ];
    for run in unscoped {
        assert_eq!(run.code, 0, "{}", run.stderr);
        assert!(
            run.stdout
                .starts_with("archcheck: wrote 0 crate_names entries to ")
                && !run.stdout.contains("other tables kept"),
            "{}",
            run.stdout
        );
    }
}

/// A configured instance without a baseline table tolerates nothing, as with
/// an empty table.
#[test]
fn pattern_ratchet_without_a_baseline_table() {
    for (text, expected) in [("old_table\n", 1), ("old_tables\n", 0)] {
        let found = |baseline: String| {
            let ws = workspace(&[
                ("ARCHITECTURE.toml", old_tables_config(ADVISORY)),
                ("architecture-baseline.toml", baseline),
                ("crates/b/src/sub/new.rs", text.to_owned()),
            ]);
            ratchet_findings(ws.path())
        };

        let without_table = found(tables(&[]));

        assert_eq!(
            without_table.len(),
            expected,
            "{text:?}: {without_table:#?}"
        );
        assert!(
            without_table
                .iter()
                .all(|(code, _)| code == "pattern_ratchet.old.no_crossing")
        );
        assert_eq!(without_table, found(ratchet_baseline(&[("old", &[])])));
    }
}

/// Instance names are lowercase ASCII letters, digits and underscores,
/// starting with a letter.
#[test]
fn pattern_ratchet_instance_names() {
    let cases = [
        ("a", true),
        ("a_2", true),
        ("old_tables", true),
        ("a-b", false),
        ("2a", false),
        ("", false),
        ("A", false),
        ("a.b", false),
        ("_a", false),
    ];
    for (name, accepted) in cases {
        let ws = workspace(&[(
            "ARCHITECTURE.toml",
            format!(
                "{CRATE_NAMES}{}",
                ratchet(&format!("{name:?}"), &["x"], &[], ADVISORY,),
            ),
        )]);

        let loaded = Context::load(ws.path());

        match loaded {
            Ok(_) => assert!(accepted, "{name:?} was accepted"),
            Err(error) => {
                let error = error.to_string();
                assert!(!accepted, "{name:?}: {error}");
                assert!(
                    error.contains(&format!("instance name {name:?} must be")),
                    "{name:?}: {error}"
                );
            }
        }
    }
}

/// An invalid regex or glob is reported at its line and column in
/// `ARCHITECTURE.toml`.
#[test]
fn pattern_ratchet_errors_point_at_the_line() {
    let cases = [
        (
            &["(old_table"][..],
            &[][..],
            "patterns",
            "regex parse error",
        ),
        (
            &["old_table"][..],
            &["crates/{a"][..],
            "allow",
            "error parsing glob",
        ),
    ];
    for (patterns, allow, key, problem) in cases {
        let text = format!("{CRATE_NAMES}{}", ratchet("old", patterns, allow, ADVISORY));
        // The last: [rules.crate_names], before the instance, has an allow too.
        let lines: Vec<&str> = text.lines().collect();
        let line = 1 + lines
            .iter()
            .rposition(|line| line.starts_with(&format!("{key} = ")))
            .unwrap();
        let column = key.len() + " = ".len() + 1;
        let ws = workspace(&[("ARCHITECTURE.toml", text)]);

        let error = Context::load(ws.path()).unwrap_err().to_string();

        assert!(
            error.contains(&format!("at line {line}, column {column}")),
            "{key}: {error}"
        );
        assert!(error.contains(problem), "{key}: {error}");
    }
}

/// Every behaviour of the layers rule, as `[rules.layers.<behaviour>]`.
const LAYERS_BEHAVIOURS: [&str; 28] = [
    "placement",
    "layout",
    "direction.no_crossing",
    "direction.no_new_entries",
    "direction.stale_entries",
    "dev_direction.no_crossing",
    "dev_direction.no_new_entries",
    "dev_direction.stale_entries",
    "storage_access.no_crossing",
    "storage_access.no_new_entries",
    "storage_access.stale_entries",
    "codec_features.no_crossing",
    "codec_features.no_new_entries",
    "codec_features.stale_entries",
    "domain_dependencies.no_crossing",
    "domain_dependencies.no_new_entries",
    "domain_dependencies.stale_entries",
    "model_protocol.no_crossing",
    "model_protocol.no_new_entries",
    "model_protocol.stale_entries",
    "test_only",
    "clients",
    "store_edges",
    "coordinators",
    "coordinator_edges",
    "driver_reexports",
    "stale_entries",
    "policy_changed",
];

/// The workspace members of a layered workspace, as `(member, package)`: one
/// or two per layer, a service with a server and a client, and two stores.
const LAYERED: [(&str, &str); 12] = [
    ("crates/l10_foundation/f", "pplx-space-f"),
    ("crates/l10_foundation/g", "pplx-space-g"),
    ("crates/l20_domain/d", "pplx-space-d"),
    ("crates/l30_storage/s/store", "pplx-space-s-store"),
    ("crates/l30_storage/t/store", "pplx-space-t-store"),
    ("crates/l40_api/a/server", "pplx-space-a"),
    ("crates/l40_api/a/client", "pplx-space-a-client"),
    ("crates/l40_api/b/client", "pplx-space-b-client"),
    ("crates/l50_app/p", "pplx-space-p"),
    ("crates/l50_app/q", "pplx-space-q"),
    ("crates/test_support/fixtures", "pplx-space-fixtures"),
    ("crates/tools/bench", "pplx-space-bench"),
];

/// The `[rules.layers.storage]` [`layers_config`] adds when its tables lack
/// one.
const STORAGE: &str = "[rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n";

/// [`CRATE_NAMES`], followed by `[rules.layers]`: its `tables` (`unmoved`,
/// `store_users`, `allowed_edges` and `storage`, as TOML; [`STORAGE`] without
/// `storage`) and every check in `mode`, except `policy_changed`, which is
/// advisory.
fn layers_config(tables: &str, mode: &str) -> String {
    let mut text = format!("{CRATE_NAMES}{tables}");
    if !tables.contains("[rules.layers.storage]") {
        text.push_str(STORAGE);
    }
    for behaviour in LAYERS_BEHAVIOURS {
        let mode = if behaviour == "policy_changed" {
            "advisory"
        } else {
            mode
        };
        text.push_str(&format!("[rules.layers.{behaviour}]\nmode = \"{mode}\"\n"));
    }
    text
}

/// A baseline with the two layers tables with these edges as `(from, to)`,
/// and an empty `[crate_names]`.
fn layers_baseline(direction: &[(&str, &str)], dev_direction: &[(&str, &str)]) -> String {
    let table = |name: &str, edges: &[(&str, &str)]| {
        let mut text = format!("[layers.{name}]\n");
        for (from, to) in edges {
            text.push_str(&format!("{from:?} = [{to:?}]\n"));
        }
        text
    };
    format!(
        "{}{}[crate_names]\n",
        table("dev_direction", dev_direction),
        table("direction", direction)
    )
}

/// A workspace of [`LAYERED`]'s members and `extra` ones, as `(member,
/// package)`, where each `(from, section, to)` of `dependencies` is a path
/// dependency of `from` on `to` in the manifest `section`, such as
/// `dev-dependencies`, under `to`'s name or, as `<key>=<package>`, renamed
/// `<key>`. `ARCHITECTURE.toml` is [`layers_config`] of `tables` with every
/// check required, the baseline [`layers_baseline`] without edges, and
/// `files` are written over all of that.
#[derive(Default)]
struct Layered<'a> {
    extra: &'a [(&'a str, &'a str)],
    dependencies: &'a [(&'a str, &'a str, &'a str)],
    tables: &'a str,
    files: Vec<(&'a str, String)>,
}

impl Layered<'_> {
    fn members(&self) -> Vec<(&str, &str)> {
        LAYERED.iter().chain(self.extra).copied().collect()
    }

    /// The manifest of member `member`, package `name`.
    fn manifest(&self, member: &str, name: &str) -> String {
        let mut sections: BTreeMap<&str, String> = BTreeMap::new();
        let up = "../".repeat(member.split('/').count());
        for (from, section, to) in self.dependencies {
            if *from != name {
                continue;
            }
            let (key, to) = to.split_once('=').unwrap_or((to, to));
            let (target, _) = self
                .members()
                .into_iter()
                .find(|(_, package)| *package == to)
                .expect("a dependency on a member");
            let rename = if key == to {
                String::new()
            } else {
                format!(", package = {to:?}")
            };
            sections
                .entry(section)
                .or_default()
                .push_str(&format!("{key} = {{ path = \"{up}{target}\"{rename} }}\n"));
        }
        let mut text = package(name);
        for (section, entries) in sections {
            text.push_str(&format!("[{section}]\n{entries}"));
        }
        text
    }

    fn build(&self) -> TempDir {
        let members = self.members();
        let names: Vec<&str> = members.iter().map(|(member, _)| *member).collect();
        let mut files: Vec<(String, String)> = vec![
            (
                "Cargo.toml".to_owned(),
                format!("[workspace]\nmembers = {names:?}\n"),
            ),
            (
                "ARCHITECTURE.toml".to_owned(),
                layers_config(self.tables, "required"),
            ),
            (
                "architecture-baseline.toml".to_owned(),
                layers_baseline(&[], &[]),
            ),
        ];
        files.extend(
            members.iter().map(|(member, name)| {
                (format!("{member}/Cargo.toml"), self.manifest(member, name))
            }),
        );
        files.extend(
            self.files
                .iter()
                .map(|(path, text)| ((*path).to_owned(), text.clone())),
        );
        let files: Vec<(&str, String)> = files
            .iter()
            .map(|(path, text)| (path.as_str(), text.clone()))
            .collect();
        workspace(&files)
    }
}

/// `(code, message, location)` of each layers finding, in reporting order.
fn layer_findings(ctx: &Context) -> Vec<(String, String, String)> {
    check(ctx)
        .into_iter()
        .filter(|finding| finding.rule == "layers")
        .map(|finding| {
            let at = format!("{}:{}", finding.location.path, finding.location.line);
            (finding.code(), finding.message(), at)
        })
        .collect()
}

/// Asserts that `found` has one finding per `(code, start of message,
/// location)` of `expected`, in order.
fn assert_layer_findings(
    name: &str,
    found: &[(String, String, String)],
    expected: &[(&str, &str, &str)],
) {
    assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
    for ((code, message, at), (want_code, want_message, want_at)) in found.iter().zip(expected) {
        assert_eq!(code, want_code, "{name}: {message}");
        assert!(message.starts_with(want_message), "{name}: {message}");
        assert_eq!(at, want_at, "{name}: {message}");
    }
}

/// The 1-based line of the first line of `text` containing `needle`.
fn line_with(text: &str, needle: &str) -> usize {
    text.lines()
        .position(|line| line.contains(needle))
        .expect("the text has the line")
        + 1
}

/// A member takes its layer from its directory, or else from its `unmoved`
/// entry; one with neither is reported on its `name =` line. An `unmoved`
/// entry the base branch's `[rules.layers]` lacks, or lists in another
/// layer, is reported on its line, but not when the base has no such table,
/// and without `--base-architecture` the check is skipped with a line saying
/// so.
#[test]
fn layers_placement() {
    const OLD: [(&str, &str); 1] = [("crates/libs/old", "pplx-space-old")];
    let unresolved = Layered {
        extra: &OLD,
        ..Layered::default()
    }
    .build();
    assert_layer_findings(
        "unresolved",
        &layer_findings(&load(unresolved.path(), None)),
        &[(
            "layers.placement",
            "crates/libs/old/Cargo.toml: pplx-space-old is at crates/libs/old, outside the layer \
             directories, and [rules.layers] unmoved in ARCHITECTURE.toml has no entry for it. \
             Put the crate in its layer's directory, crates/<layer>/old,",
            "crates/libs/old/Cargo.toml:2",
        )],
    );

    // The entry gives the crate its layer, which its edges are checked by.
    let unmoved = "[rules.layers.unmoved]\nl20_domain = [\"pplx-space-old\"]\n";
    let ws = Layered {
        extra: &OLD,
        dependencies: &[("pplx-space-old", "dependencies", "pplx-space-a")],
        tables: unmoved,
        ..Layered::default()
    }
    .build();
    assert_layer_findings(
        "unmoved",
        &layer_findings(&load(ws.path(), None)),
        &[(
            "layers.direction.no_crossing",
            "crates/libs/old/Cargo.toml: pplx-space-old (l20_domain) depends on pplx-space-a \
             (l40_api)",
            "crates/libs/old/Cargo.toml:6",
        )],
    );
    let skip = "layers.policy_changed and layers.placement's check for new or changed unmoved \
                entries skipped (no --base-architecture given)";
    assert!(
        skipped(&load(ws.path(), None))
            .iter()
            .any(|line| line == skip),
        "{:?}",
        skipped(&load(ws.path(), None))
    );

    // Against a base whose [rules.layers] lacks the entry, it is new; against
    // one without the rule, the pull request seeds the table.
    let architecture = layers_config(unmoved, "required");
    let entry = format!(
        "ARCHITECTURE.toml:{}",
        line_with(&architecture, "\"pplx-space-old\"")
    );
    type Case<'a> = (&'a str, String, &'a [(&'a str, &'a str, &'a str)]);
    let cases: &[Case] = &[
        (
            "a base with the rule",
            layers_config("", "required"),
            &[(
                "layers.placement",
                "pplx-space-old: was added to [rules.layers] unmoved in ARCHITECTURE.toml, which \
                 lists only crates that predate the layer directories and is not to grow. Put the \
                 crate in crates/l20_domain/old instead.",
                &entry,
            )],
        ),
        (
            "a base with the entry in another layer",
            layers_config(
                "[rules.layers.unmoved]\nl40_api = [\"pplx-space-old\"]\n",
                "required",
            ),
            &[(
                "layers.placement",
                "pplx-space-old: moved from l40_api to l20_domain in [rules.layers] unmoved in \
                 ARCHITECTURE.toml, but an entry keeps the layer its crate had when the layer \
                 directories were added. A crate changes layer by moving into that layer's \
                 directory: put it in crates/l20_domain/old and remove the entry.",
                &entry,
            )],
        ),
        ("a base with the entry", architecture.clone(), &[]),
        ("a base without the rule", CRATE_NAMES.to_owned(), &[]),
    ];
    let ws = Layered {
        extra: &OLD,
        tables: unmoved,
        ..Layered::default()
    }
    .build();
    for (name, base, expected) in cases {
        let ctx = load_with(ws.path(), None, Some(base));
        let found: Vec<_> = layer_findings(&ctx)
            .into_iter()
            .filter(|(code, _, _)| code != "layers.policy_changed")
            .collect();
        assert_layer_findings(name, &found, expected);
        assert!(
            !skipped(&ctx).iter().any(|line| line.contains("placement")),
            "{name}: {:?}",
            skipped(&ctx)
        );
    }

    // The layer change is reported to review as well.
    let base = layers_config(
        "[rules.layers.unmoved]\nl40_api = [\"pplx-space-old\"]\n",
        "required",
    );
    let changed: Vec<_> = layer_findings(&load_with(ws.path(), None, Some(&base)))
        .into_iter()
        .filter(|(code, _, _)| code == "layers.policy_changed")
        .collect();
    assert_layer_findings(
        "policy_changed",
        &changed,
        &[(
            "layers.policy_changed",
            "ARCHITECTURE.toml: `pplx-space-old` moved from l40_api to l20_domain in \
             [rules.layers] unmoved.",
            &entry,
        )],
    );
}

/// Below its layer directory, a crate's path is its package name without
/// `pplx-space-`, split on `-`, optionally with one more directory without
/// `-`; and no crate is inside another, which is reported on the outer one.
#[test]
fn layers_layout() {
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [(&'a str, &'a str)]);
    let cases: &[Case] = &[
        (
            "the exact path",
            &[("crates/l20_domain/x/y", "pplx-space-x-y")],
            &[],
        ),
        (
            "the path and a leaf",
            &[("crates/l20_domain/x/y/server", "pplx-space-x-y")],
            &[],
        ),
        (
            "a wrong path",
            &[("crates/l20_domain/x/z", "pplx-space-x-y")],
            &[(
                "crates/l20_domain/x/z/Cargo.toml: pplx-space-x-y is at crates/l20_domain/x/z, but \
                 below crates/l20_domain a crate's directory is its package name without \
                 `pplx-space-`, split on `-`: crates/l20_domain/x/y, or one directory below that",
                "crates/l20_domain/x/z/Cargo.toml:2",
            )],
        ),
        (
            "a directory with a `-`",
            &[("crates/l20_domain/x-y", "pplx-space-x-y")],
            &[(
                "crates/l20_domain/x-y/Cargo.toml: pplx-space-x-y is at crates/l20_domain/x-y",
                "crates/l20_domain/x-y/Cargo.toml:2",
            )],
        ),
        (
            "a leaf with a `-`",
            &[("crates/l20_domain/x/y/grpc-server", "pplx-space-x-y")],
            &[(
                "crates/l20_domain/x/y/grpc-server/Cargo.toml: pplx-space-x-y is at",
                "crates/l20_domain/x/y/grpc-server/Cargo.toml:2",
            )],
        ),
        (
            "a crate inside another",
            &[
                ("crates/l20_domain/x", "pplx-space-x"),
                ("crates/l20_domain/x/y", "pplx-space-x-y"),
            ],
            &[(
                "crates/l20_domain/x/Cargo.toml: pplx-space-x at crates/l20_domain/x contains the \
                 crate pplx-space-x-y at crates/l20_domain/x/y, but no crate goes inside another \
                 crate's directory. Move pplx-space-x one directory down, to \
                 crates/l20_domain/x/<leaf>",
                "crates/l20_domain/x/Cargo.toml:2",
            )],
        ),
        (
            "a crate inside one that already has a leaf",
            &[
                ("crates/l20_domain/x/server", "pplx-space-x"),
                ("crates/l20_domain/x/server/y", "pplx-space-x-server-y"),
            ],
            &[(
                "crates/l20_domain/x/server/Cargo.toml: pplx-space-x at crates/l20_domain/x/server \
                 contains the crate pplx-space-x-server-y at crates/l20_domain/x/server/y, but no \
                 crate goes inside another crate's directory. pplx-space-x already sits in a leaf \
                 directory, so move one of them: pplx-space-x to another leaf, \
                 crates/l20_domain/x/<leaf>, or pplx-space-x-server-y out. See \
                 crates/tools/archcheck/README.md#layers.",
                "crates/l20_domain/x/server/Cargo.toml:2",
            )],
        ),
    ];
    for (name, extra, expected) in cases {
        let ws = Layered {
            extra,
            ..Layered::default()
        }
        .build();
        let expected: Vec<(&str, &str, &str)> = expected
            .iter()
            .map(|(message, at)| ("layers.layout", *message, *at))
            .collect();
        assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), &expected);
    }
}

/// Normal and build edges follow the layer matrix, whatever the manifest
/// calls the dependency and for whatever target; a dev-dependency that
/// duplicates a normal one is not counted again. The message names the
/// items the source uses through the edge and the dependents that keep its
/// crate from moving up.
#[test]
fn layers_direction() {
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str, &'a str)],
        &'a str,
        Vec<(&'a str, String)>,
        &'a [(&'a str, &'a str, &'a str)],
    );
    let crossing = "layers.direction.no_crossing";
    let cases: &[Case] = &[
        (
            "Foundation to Domain",
            &[("pplx-space-f", "dependencies", "pplx-space-d")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a normal dependency, but l10_foundation may depend \
                 only on l10_foundation. Fix one of: move the items it uses down into \
                 l10_foundation or below; move pplx-space-f up into crates/l20_domain/f; no \
                 dependent's layer blocks that; or invert the edge, with a trait that \
                 pplx-space-f defines and pplx-space-d implements. See \
                 crates/tools/archcheck/README.md#layers.",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "Foundation to Foundation",
            &[("pplx-space-f", "dependencies", "pplx-space-g")],
            "",
            vec![],
            &[],
        ),
        (
            "Storage to API",
            &[("pplx-space-s-store", "dependencies", "pplx-space-a")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store (l30_storage) depends \
                 on pplx-space-a (l40_api), a normal dependency, but l30_storage may depend only \
                 on the stores that list it, l20_domain and l10_foundation.",
                "crates/l30_storage/s/store/Cargo.toml:6",
            )],
        ),
        (
            "API to Domain",
            &[("pplx-space-a", "dependencies", "pplx-space-d")],
            "",
            vec![],
            &[],
        ),
        (
            "App to App, naming what it uses",
            &[("pplx-space-p", "dependencies", "pplx-space-q")],
            "",
            vec![(
                "crates/l50_app/p/src/lib.rs",
                "use pplx_space_q::{\n    config::{Config, self},\n    Run as Start,\n    \
                 serve,\n};\nfn f() { pplx_space_q::util::helper::<u8>(); other::pplx_space_q::x(); }\n"
                    .to_owned(),
            )],
            &[(
                crossing,
                "crates/l50_app/p/Cargo.toml: pplx-space-p (l50_app) depends on pplx-space-q \
                 (l50_app), a normal dependency, but l50_app may depend only on l40_api, \
                 l20_domain and l10_foundation. An app composes API crates but never another \
                 app: move what pplx-space-p uses from pplx-space-q (pplx_space_q::Run, \
                 pplx_space_q::config, pplx_space_q::config::Config, pplx_space_q::serve, \
                 pplx_space_q::util::helper) into an l40_api crate both can depend on.",
                "crates/l50_app/p/Cargo.toml:6",
            )],
        ),
        (
            "App to Storage",
            &[("pplx-space-p", "dependencies", "pplx-space-s-store")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l50_app/p/Cargo.toml: pplx-space-p (l50_app) depends on \
                 pplx-space-s-store (l30_storage), a normal dependency, but l50_app may depend \
                 only on l40_api, l20_domain and l10_foundation. An app reaches state only \
                 through API crates",
                "crates/l50_app/p/Cargo.toml:6",
            )],
        ),
        (
            "App to Storage, allowed by name",
            &[("pplx-space-p", "dependencies", "pplx-space-s-store")],
            "[rules.layers.allowed_edges]\npplx-space-p = [\"pplx-space-s-store\"]\n",
            vec![],
            &[],
        ),
        (
            "a build-dependency",
            &[("pplx-space-f", "build-dependencies", "pplx-space-d")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a build-dependency,",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "a renamed dependency",
            &[("pplx-space-f", "dependencies", "dom=pplx-space-d")],
            "",
            vec![(
                "crates/l10_foundation/f/src/lib.rs",
                "use dom::Id;\nuse pplx_space_d::Unseen;\n".to_owned(),
            )],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), renamed dom, a normal dependency, but l10_foundation \
                 may depend only on l10_foundation. Fix one of: move the items it uses (dom::Id) \
                 down",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "a target's dependency",
            &[("pplx-space-f", "target.'cfg(unix)'.dependencies", "pplx-space-d")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a normal dependency, for target cfg(unix),",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "a dev-dependency duplicating a normal one",
            &[
                ("pplx-space-f", "dependencies", "pplx-space-d"),
                ("pplx-space-f", "dev-dependencies", "pplx-space-d"),
            ],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a normal dependency,",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "blocking dependents",
            &[
                ("pplx-space-f", "dependencies", "pplx-space-d"),
                ("pplx-space-g", "dependencies", "pplx-space-f"),
                ("pplx-space-d", "dependencies", "pplx-space-f"),
                ("pplx-space-a", "dev-dependencies", "pplx-space-f"),
            ],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a normal dependency, but l10_foundation may depend \
                 only on l10_foundation. Fix one of: move the items it uses down into \
                 l10_foundation or below; move pplx-space-f up into crates/l20_domain/f, once its \
                 dependents whose layer can't depend on l20_domain have moved too \
                 (pplx-space-g); or invert the edge",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "a dev dependent below the target's layer",
            &[
                ("pplx-space-f", "dependencies", "pplx-space-d"),
                ("pplx-space-g", "dev-dependencies", "pplx-space-f"),
            ],
            "",
            vec![],
            &[(
                crossing,
                "crates/l10_foundation/f/Cargo.toml: pplx-space-f (l10_foundation) depends on \
                 pplx-space-d (l20_domain), a normal dependency, but l10_foundation may depend \
                 only on l10_foundation. Fix one of: move the items it uses down into \
                 l10_foundation or below; move pplx-space-f up into crates/l20_domain/f, once its \
                 dependents whose layer can't depend on l20_domain have moved too \
                 (pplx-space-g); or invert the edge",
                "crates/l10_foundation/f/Cargo.toml:6",
            )],
        ),
        (
            "Domain to Storage, where moving up makes it a store's user",
            &[("pplx-space-d", "dependencies", "pplx-space-s-store")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l20_domain/d/Cargo.toml: pplx-space-d (l20_domain) depends on \
                 pplx-space-s-store (l30_storage), a normal dependency, but l20_domain may depend \
                 only on l20_domain and l10_foundation. Fix one of: move the items it uses down \
                 into l20_domain or below; move pplx-space-d up into crates/l30_storage/d; no \
                 dependent's layer blocks that, and as a store, each store it uses must then \
                 list it in [rules.layers] store_users; or invert the edge",
                "crates/l20_domain/d/Cargo.toml:6",
            )],
        ),
        (
            "Domain to App, where moving up can't help",
            &[("pplx-space-d", "dependencies", "pplx-space-p")],
            "",
            vec![],
            &[(
                crossing,
                "crates/l20_domain/d/Cargo.toml: pplx-space-d (l20_domain) depends on \
                 pplx-space-p (l50_app), a normal dependency, but l20_domain may depend only on \
                 l20_domain and l10_foundation. Fix one of: move the items it uses down into \
                 l20_domain or below; or invert the edge, with a trait that pplx-space-d defines \
                 and pplx-space-p implements. See crates/tools/archcheck/README.md#layers.",
                "crates/l20_domain/d/Cargo.toml:6",
            )],
        ),
    ];
    for (name, dependencies, tables, files, expected) in cases {
        let ws = Layered {
            dependencies,
            tables,
            files: files.clone(),
            ..Layered::default()
        }
        .build();
        assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), expected);
    }
}

/// `[layers.direction]`'s edges are tolerated while they cross, reported once
/// they don't, and compared with the base branch's copy: an entry its table
/// lacks is new, unless the base has no layers rule yet, when the pull
/// request seeds the table and each entry is advisory. A base whose
/// `ARCHITECTURE.toml` has the rule, even one this branch can't read, but
/// whose baseline has no layers tables tolerates nothing.
#[test]
fn layers_baselined_checks() {
    const FD: (&str, &str) = ("pplx-space-f", "pplx-space-d");
    const CROSSING: [(&str, &str, &str); 1] = [("pplx-space-f", "dependencies", "pplx-space-d")];
    let with_rule = layers_config("", "required");
    let without_rule = CRATE_NAMES.to_owned();
    // Another schema of the rule, as a pull request that changes it sees the
    // base's: the rule is there, so it does not seed the tables.
    let other_shape = format!("{without_rule}[rules.layers]\nunmoved = 5\n");
    let no_tables = tables(&[]);
    let empty_tables = layers_baseline(&[], &[]);
    let dev_only = "[layers.dev_direction]\n[crate_names]\n".to_owned();
    let listed = layers_baseline(&[FD], &[]);
    let entry_line = "architecture-baseline.toml:3";
    let new = "pplx-space-f -> pplx-space-d: is in [layers.direction] in architecture-baseline.toml \
               but not in the base branch's copy, and layer violations can't be added to the \
               baseline.";
    let seeds = "pplx-space-f -> pplx-space-d: is in [layers.direction] in \
                 architecture-baseline.toml, and the base branch has no layers rule yet, so this \
                 pull request seeds the table. Review each entry.";
    let stale = |to: &str, reason: &str| {
        format!(
            "pplx-space-f -> {to}: is in [layers.direction] in architecture-baseline.toml, but \
             {reason}. Remove the entry (cargo arch --write-baseline=layers.direction)."
        )
    };
    /// Name, baseline edges, dependencies, base baseline, base architecture,
    /// and `(code, start of message, required)` of each finding, all at the
    /// entry's line.
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str, &'a str)],
        Option<&'a str>,
        Option<&'a str>,
        Vec<(&'a str, String, bool)>,
    );
    let cases: Vec<Case> = vec![
        ("a listed edge", &[FD], &CROSSING, None, None, vec![]),
        (
            "a listed edge whose dependency is gone",
            &[FD],
            &[],
            None,
            None,
            vec![(
                "layers.direction.stale_entries",
                stale(
                    "pplx-space-d",
                    "pplx-space-f has no normal or build dependency on pplx-space-d",
                ),
                true,
            )],
        ),
        (
            "a listed edge the layer order allows",
            &[("pplx-space-f", "pplx-space-g")],
            &[("pplx-space-f", "dependencies", "pplx-space-g")],
            None,
            None,
            vec![(
                "layers.direction.stale_entries",
                stale(
                    "pplx-space-g",
                    "the layer order allows that edge now, or another layers check reports it",
                ),
                true,
            )],
        ),
        (
            "a listed edge of a deleted package",
            &[("pplx-space-gone", "pplx-space-d")],
            &[],
            None,
            None,
            vec![(
                "layers.direction.stale_entries",
                "pplx-space-gone -> pplx-space-d: is in [layers.direction] in \
                 architecture-baseline.toml, but no workspace member is named pplx-space-gone."
                    .to_owned(),
                true,
            )],
        ),
        (
            "an entry the base's table has",
            &[FD],
            &CROSSING,
            Some(&listed),
            Some(&with_rule),
            vec![],
        ),
        (
            "an entry the base's table lacks",
            &[FD],
            &CROSSING,
            Some(&empty_tables),
            Some(&with_rule),
            vec![("layers.direction.no_new_entries", new.to_owned(), true)],
        ),
        (
            "a base without the table but with another layers table",
            &[FD],
            &CROSSING,
            Some(&dev_only),
            None,
            vec![("layers.direction.no_new_entries", new.to_owned(), true)],
        ),
        (
            "a base without the rule seeds the table",
            &[FD],
            &CROSSING,
            Some(&no_tables),
            Some(&without_rule),
            vec![("layers.direction.no_new_entries", seeds.to_owned(), false)],
        ),
        (
            "a base baseline without the rule, and no base architecture",
            &[FD],
            &CROSSING,
            Some(&no_tables),
            None,
            vec![("layers.direction.no_new_entries", seeds.to_owned(), false)],
        ),
        (
            "a base with the rule but no layers tables",
            &[FD],
            &CROSSING,
            Some(&no_tables),
            Some(&with_rule),
            vec![("layers.direction.no_new_entries", new.to_owned(), true)],
        ),
        (
            "a base whose rule can't be read, and no layers tables",
            &[FD],
            &CROSSING,
            Some(&no_tables),
            Some(&other_shape),
            vec![("layers.direction.no_new_entries", new.to_owned(), true)],
        ),
        (
            "a base architecture that is not TOML, and no layers tables",
            &[FD],
            &CROSSING,
            Some(&no_tables),
            Some("[rules\n"),
            vec![("layers.direction.no_new_entries", new.to_owned(), true)],
        ),
    ];
    for (name, edges, dependencies, base, architecture, expected) in cases {
        let ws = Layered {
            dependencies,
            files: vec![("architecture-baseline.toml", layers_baseline(edges, &[]))],
            ..Layered::default()
        }
        .build();
        let ctx = load_with(ws.path(), base, architecture);
        let found: Vec<_> = check(&ctx)
            .into_iter()
            .filter(|finding| finding.rule == "layers" && finding.behaviour != "policy_changed")
            .collect();
        assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
        for (finding, (code, message, required)) in found.iter().zip(&expected) {
            assert_eq!(finding.code(), *code, "{name}");
            assert!(
                finding.message().starts_with(message.as_str()),
                "{name}: {}",
                finding.message()
            );
            assert_eq!(finding.mode.is_required(), *required, "{name}");
            let at = format!("{}:{}", finding.location.path, finding.location.line);
            assert_eq!(at, entry_line, "{name}");
        }
        let skips = skipped(&ctx);
        assert_eq!(
            skips
                .iter()
                .any(|line| line.contains("layers.direction.no_new_entries")),
            base.is_none(),
            "{name}: {skips:?}"
        );
    }
}

/// A crate that moves into its layer directory leaves its `unmoved` entry
/// stale, and its baseline entries, keyed by package name, keep matching.
#[test]
fn layers_a_crate_moving_into_its_layer_directory() {
    let unmoved = "[rules.layers.unmoved]\nl10_foundation = [\"pplx-space-old\"]\n";
    let edges = [("pplx-space-old", "pplx-space-d")];
    let baseline = layers_baseline(&edges, &[]);
    let base_architecture = layers_config(unmoved, "required");
    for (member, expected) in [
        ("crates/libs/old", &[][..]),
        (
            "crates/l10_foundation/old",
            &[(
                "layers.stale_entries",
                "pplx-space-old: is in [rules.layers] unmoved in ARCHITECTURE.toml, but the crate \
                 is at crates/l10_foundation/old, whose directory gives its layer. Remove the \
                 entry.",
                "ARCHITECTURE.toml:",
            )][..],
        ),
    ] {
        let extra = [(member, "pplx-space-old")];
        let ws = Layered {
            extra: &extra,
            dependencies: &[("pplx-space-old", "dependencies", "pplx-space-d")],
            tables: unmoved,
            files: vec![("architecture-baseline.toml", baseline.clone())],
        }
        .build();
        let ctx = load_with(ws.path(), Some(&baseline), Some(&base_architecture));
        let found = layer_findings(&ctx);
        let line = format!(
            "ARCHITECTURE.toml:{}",
            line_with(&base_architecture, "\"pplx-space-old\"")
        );
        let expected: Vec<(&str, &str, &str)> = expected
            .iter()
            .map(|(code, message, _)| (*code, *message, line.as_str()))
            .collect();
        assert_layer_findings(member, &found, &expected);
    }
}

/// One row per edge: the dependencies, `[rules.layers]`' tables, the baseline's
/// `[layers.dev_direction]` edges, and each layers finding. Dev edges point
/// at the crate's own layer or a lower one, or at test support; normal and
/// build edges into test support, and any edge into tools, are `test_only`;
/// a client depends only on Domain, Foundation and other clients; an API or
/// Storage crate depends on a store only if the store lists it.
#[test]
fn layers_edge_checks() {
    const S: &str = "crates/l30_storage/s/store/Cargo.toml";
    const D: &str = "crates/l20_domain/d/Cargo.toml";
    const A: &str = "crates/l40_api/a/server/Cargo.toml";
    const CLIENT: &str = "crates/l40_api/a/client/Cargo.toml";
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str, &'a str)],
        &'a str,
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str, &'a str)],
    );
    let at = |manifest: &str| format!("{manifest}:6");
    let (s, d, a, client) = (at(S), at(D), at(A), at(CLIENT));
    fn dev<'a>(from: &'a str, to: &'a str) -> [(&'a str, &'a str, &'a str); 1] {
        [(from, "dev-dependencies", to)]
    }
    fn normal<'a>(from: &'a str, to: &'a str) -> [(&'a str, &'a str, &'a str); 1] {
        [(from, "dependencies", to)]
    }
    let s_dev_a = dev("pplx-space-s-store", "pplx-space-a");
    let s_dev_fixtures = dev("pplx-space-s-store", "pplx-space-fixtures");
    let f_dev_g = dev("pplx-space-f", "pplx-space-g");
    let a_dev_d = dev("pplx-space-a", "pplx-space-d");
    let d_fixtures = normal("pplx-space-d", "pplx-space-fixtures");
    let d_dev_fixtures = dev("pplx-space-d", "pplx-space-fixtures");
    let d_bench = normal("pplx-space-d", "pplx-space-bench");
    let d_dev_bench = dev("pplx-space-d", "pplx-space-bench");
    let bench_fixtures = normal("pplx-space-bench", "pplx-space-fixtures");
    let fixtures_a = normal("pplx-space-fixtures", "pplx-space-a");
    let client_a = normal("pplx-space-a-client", "pplx-space-a");
    let client_store = normal("pplx-space-a-client", "pplx-space-s-store");
    let client_client = normal("pplx-space-a-client", "pplx-space-b-client");
    let client_d = normal("pplx-space-a-client", "pplx-space-d");
    let a_store = normal("pplx-space-a", "pplx-space-s-store");
    let s_store = normal("pplx-space-s-store", "pplx-space-t-store");
    // Each lists only the user its case depends on: a user without the edge
    // is stale.
    let a_users = "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-a\"]\n";
    let s_users = "[rules.layers.store_users]\npplx-space-t-store = [\"pplx-space-s-store\"]\n";
    let a_t = normal("pplx-space-a", "pplx-space-t-store");
    // `t-store` provides every store's database handles, or `s-store` does.
    let t_handles = "[rules.layers]\nstorage_handles = [\"pplx-space-t-store\"]\n";
    let s_handles = "[rules.layers]\nstorage_handles = [\"pplx-space-s-store\"]\n";
    let a_t_users =
        format!("[rules.layers.store_users]\npplx-space-t-store = [\"pplx-space-a\"]\n{t_handles}");
    let dev_crossing = "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store (l30_storage) \
                        dev-depends on pplx-space-a (l40_api), a dev-dependency, but a \
                        dev-dependency may point only at the crate's own or a lower layer, or at \
                        test_support.";
    let fixtures = "crates/l20_domain/d/Cargo.toml: pplx-space-d (l20_domain) depends on \
                    pplx-space-fixtures, a test_support crate, a normal dependency, but test \
                    support is reachable only through [dev-dependencies].";
    let tools = "crates/l20_domain/d/Cargo.toml: pplx-space-d depends on pplx-space-bench, a \
                 tools crate,";
    let store = |from: &str, layer: &str, to: &str| {
        format!(
            "{}: {from} ({layer}) depends on the store {to}, a normal dependency, but {to} does \
             not list it in [rules.layers] store_users in ARCHITECTURE.toml.",
            if from == "pplx-space-a" { A } else { S }
        )
    };
    let api_unlisted = |to: &str| {
        format!(
            "{} A store is private to the crates that own its state: reach the state through its \
             owner's API (the crate root or its client), or, if pplx-space-a owns this state, add \
             it to {to}'s users, which layers.policy_changed reports. See \
             crates/tools/archcheck/README.md#layers.",
            store("pplx-space-a", "l40_api", to)
        )
    };
    let a_unlisted = api_unlisted("pplx-space-s-store");
    let a_t_unlisted = api_unlisted("pplx-space-t-store");
    // A store can't go through an API crate.
    let s_unlisted = format!(
        "{} A store reads another only as one of its users: if pplx-space-s-store owns this \
         state, add it to pplx-space-t-store's users, which layers.policy_changed reports; \
         otherwise move the read into pplx-space-t-store, the store that owns the state. See \
         crates/tools/archcheck/README.md#layers.",
        store("pplx-space-s-store", "l30_storage", "pplx-space-t-store")
    );
    let clients = |to: &str| {
        format!(
            "crates/l40_api/a/client/Cargo.toml: pplx-space-a-client is a client (an l40_api crate \
             named *-client), which depends only on l20_domain, l10_foundation and other \
             clients, but it depends on {to},"
        )
    };
    let (client_api, client_storage) = (
        clients("pplx-space-a (l40_api)"),
        clients("pplx-space-s-store (l30_storage)"),
    );
    let dev_stale = "pplx-space-s-store -> pplx-space-a: is in [layers.dev_direction] in \
                     architecture-baseline.toml, but pplx-space-s-store has no dev-dependency on \
                     pplx-space-a.";
    let s_a_normal = normal("pplx-space-s-store", "pplx-space-a");
    let both: Vec<_> = s_a_normal.iter().chain(&s_dev_a).copied().collect();
    let duplicate = "pplx-space-s-store -> pplx-space-a: is in [layers.dev_direction] in \
                     architecture-baseline.toml, but pplx-space-s-store's dev-dependency on \
                     pplx-space-a duplicates a normal or build one, which [layers.direction] \
                     covers.";
    let listed = [("pplx-space-s-store", "pplx-space-a")];
    let dev_entry = "architecture-baseline.toml:2";
    let cases: &[Case] = &[
        (
            "Storage dev to API",
            &s_dev_a,
            "",
            &[],
            &[("layers.dev_direction.no_crossing", dev_crossing, &s)],
        ),
        ("Storage dev to API, listed", &s_dev_a, "", &listed, &[]),
        (
            "Storage dev to API, listed but gone",
            &[],
            "",
            &listed,
            &[("layers.dev_direction.stale_entries", dev_stale, dev_entry)],
        ),
        (
            "listed dev edge duplicating a normal one",
            &both,
            "",
            &listed,
            &[
                (
                    "layers.direction.no_crossing",
                    "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store (l30_storage) \
                     depends on pplx-space-a (l40_api), a normal dependency,",
                    &s,
                ),
                ("layers.dev_direction.stale_entries", duplicate, dev_entry),
            ],
        ),
        ("dev to test support", &s_dev_fixtures, "", &[], &[]),
        ("dev within a layer", &f_dev_g, "", &[], &[]),
        ("dev to a lower layer", &a_dev_d, "", &[], &[]),
        (
            "normal into test support",
            &d_fixtures,
            "",
            &[],
            &[("layers.test_only", fixtures, &d)],
        ),
        ("dev into test support", &d_dev_fixtures, "", &[], &[]),
        (
            "normal into tools",
            &d_bench,
            "",
            &[],
            &[("layers.test_only", tools, &d)],
        ),
        (
            "dev into tools",
            &d_dev_bench,
            "",
            &[],
            &[("layers.test_only", tools, &d)],
        ),
        ("tools into test support", &bench_fixtures, "", &[], &[]),
        ("test support into API", &fixtures_a, "", &[], &[]),
        (
            "a client to an API crate",
            &client_a,
            "",
            &[],
            &[("layers.clients", &client_api, &client)],
        ),
        (
            "a client to a store",
            &client_store,
            "",
            &[],
            &[("layers.clients", &client_storage, &client)],
        ),
        ("a client to a client", &client_client, "", &[], &[]),
        ("a client to Domain", &client_d, "", &[], &[]),
        (
            "API to an unlisted store",
            &a_store,
            "",
            &[],
            &[("layers.store_edges", &a_unlisted, &a)],
        ),
        ("API to a store listing it", &a_store, a_users, &[], &[]),
        (
            "Storage to an unlisted store",
            &s_store,
            "",
            &[],
            &[("layers.store_edges", &s_unlisted, &s)],
        ),
        ("Storage to a store listing it", &s_store, s_users, &[], &[]),
        (
            "Storage to a storage handle crate",
            &s_store,
            t_handles,
            &[],
            &[],
        ),
        (
            "API to an unlisted storage handle crate",
            &a_t,
            t_handles,
            &[],
            &[("layers.store_edges", &a_t_unlisted, &a)],
        ),
        (
            "API to a storage handle crate listing it",
            &a_t,
            &a_t_users,
            &[],
            &[],
        ),
        (
            "Storage to an unlisted store beside a storage handle crate",
            &s_store,
            s_handles,
            &[],
            &[("layers.store_edges", &s_unlisted, &s)],
        ),
    ];
    // Each row runs `cargo metadata` over its own workspace, so the rows run
    // on threads of their own.
    std::thread::scope(|scope| {
        for (name, dependencies, tables, edges, expected) in cases {
            scope.spawn(move || {
                let ws = Layered {
                    dependencies,
                    tables,
                    files: vec![("architecture-baseline.toml", layers_baseline(&[], edges))],
                    ..Layered::default()
                }
                .build();
                assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), expected);
            });
        }
    });
}

/// Two test-fixtures crates beside [`LAYERED`]'s members: one in l30_storage
/// beside `s/store`, and one in l40_api beside `a/server`.
const TEST_FIXTURES: [(&str, &str); 2] = [
    (
        "crates/l30_storage/s/test/fixtures",
        "pplx-space-s-test-fixtures",
    ),
    (
        "crates/l40_api/a/test/fixtures",
        "pplx-space-a-test-fixtures",
    ),
];

/// A test-fixtures crate, a crate in a stack layer's directory named
/// `*-test-fixtures`, is test support: any other kind of crate in the stack
/// reaches it only through `[dev-dependencies]`, whatever `allowed_edges`
/// says, and it needs no
/// store's `store_users` entry. Its edges to the stack follow its
/// directory's layer, a test-fixtures crate's included, and it may use test
/// support. `layout` checks its path in its directory.
#[test]
fn layers_test_fixtures_crates() {
    const S_TEST_FIXTURES: &str = "crates/l30_storage/s/test/fixtures/Cargo.toml";
    const SF: &str = "pplx-space-s-test-fixtures";
    // A test-fixtures name outside the stack.
    const XF: &str = "pplx-space-x-test-fixtures";
    const A: &str = "crates/l40_api/a/server/Cargo.toml";
    const P: &str = "crates/l50_app/p/Cargo.toml";
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str)],
        &'a [(&'a str, &'a str, &'a str)],
        &'a str,
        Vec<(&'a str, String)>,
        Vec<(&'a str, String, String)>,
    );
    let at = |manifest: &str| format!("{manifest}:6");
    let test_only = |from: &str, manifest: &str, layer: &str, declared: &str| {
        format!(
            "{manifest}: {from} ({layer}) depends on pplx-space-s-test-fixtures, a test_support \
             crate (a test-fixtures crate: named *-test-fixtures in a stack layer's directory), \
             {declared}, but test support is reachable only through [dev-dependencies]."
        )
    };
    let fixtures_on = |to: &str| {
        format!(
            "{S_TEST_FIXTURES}: pplx-space-s-test-fixtures is a test-fixtures crate (named \
             *-test-fixtures in a stack layer's directory), so its edges to the stack follow its \
             directory's layer, but it depends on {to} (l40_api), a normal dependency, and a \
             test-fixtures crate in l30_storage may depend only on test_support crates, \
             l30_storage, l20_domain and l10_foundation. Fix: remove the dependency, or move \
             what pplx-space-s-test-fixtures uses out of {to} into a crate in l30_storage, \
             l20_domain or l10_foundation, which crates in crates/l30_storage may depend on. See \
             crates/tools/archcheck/README.md#layers."
        )
    };
    // An app's test-fixtures crate on a crate its directory's row forbids,
    // in the same or a lower layer.
    let app_fixtures_on = |to: &str, layer: &str| {
        format!(
            "crates/l50_app/r/test/fixtures/Cargo.toml: pplx-space-r-test-fixtures is a \
             test-fixtures crate (named *-test-fixtures in a stack layer's directory), so its \
             edges to the stack follow its directory's layer, but it depends on {to} ({layer}), a \
             normal dependency, and a test-fixtures crate in l50_app may depend only on \
             test_support crates, l40_api, l20_domain and l10_foundation. Fix: remove the \
             dependency, or move what pplx-space-r-test-fixtures uses out of {to} into a crate \
             in l40_api, l20_domain or l10_foundation, which crates in crates/l50_app may depend \
             on. See crates/tools/archcheck/README.md#layers."
        )
    };
    // The move-up hint for a store that depends on an API crate names the
    // test-fixtures crate in a lower directory that depends on it.
    let store_up = "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store (l30_storage) \
                    depends on pplx-space-a (l40_api), a normal dependency, but l30_storage may \
                    depend only on the stores that list it, l20_domain and l10_foundation. Fix \
                    one of: move the items it uses down into l30_storage or below; move \
                    pplx-space-s-store up into crates/l40_api/s/store, once its dependents whose \
                    layer can't depend on l40_api have moved too (pplx-space-s-test-fixtures); \
                    or invert the edge"
        .to_owned();
    // An app's binary, as a deployment builds it, that seeds through the
    // test-fixtures crate.
    let binary = "[package]\nname = \"pplx-space-p\"\n[[bin]]\nname = \"p\"\n[dependencies]\n\
                  pplx-space-s-test-fixtures = { path = \"../../l30_storage/s/test/fixtures\" }\n";
    let p_files = || {
        vec![
            (P, binary.to_owned()),
            (
                "crates/l50_app/p/src/main.rs",
                "fn main() {\n    pplx_space_s_test_fixtures::seed();\n}\n".to_owned(),
            ),
        ]
    };
    let p_allowed =
        "[rules.layers.allowed_edges]\npplx-space-p = [\"pplx-space-s-test-fixtures\"]\n";
    let cases: &[Case] = &[
        (
            "on test support, a store it is not a user of, and Domain",
            &TEST_FIXTURES,
            &[
                (SF, "dependencies", "pplx-space-fixtures"),
                (SF, "dependencies", "pplx-space-s-store"),
                (SF, "dependencies", "pplx-space-d"),
                (SF, "dev-dependencies", "pplx-space-t-store"),
            ],
            "",
            vec![],
            vec![],
        ),
        (
            "from test support, tools and a test-fixtures crate in a higher layer",
            &TEST_FIXTURES,
            &[
                ("pplx-space-fixtures", "dependencies", SF),
                ("pplx-space-bench", "dependencies", SF),
                ("pplx-space-a-test-fixtures", "dependencies", SF),
            ],
            "",
            vec![],
            vec![],
        ),
        (
            "from dev-dependencies in the stack, a lower layer's included",
            &TEST_FIXTURES,
            &[
                ("pplx-space-a", "dev-dependencies", SF),
                ("pplx-space-f", "dev-dependencies", SF),
            ],
            "",
            vec![],
            vec![],
        ),
        (
            "from an API crate's normal dependency",
            &TEST_FIXTURES,
            &[("pplx-space-a", "dependencies", SF)],
            "",
            vec![],
            vec![(
                "layers.test_only",
                at(A),
                test_only("pplx-space-a", A, "l40_api", "a normal dependency"),
            )],
        ),
        (
            "from a Domain crate's build dependency",
            &TEST_FIXTURES,
            &[("pplx-space-d", "build-dependencies", SF)],
            "",
            vec![],
            vec![(
                "layers.test_only",
                at("crates/l20_domain/d/Cargo.toml"),
                test_only(
                    "pplx-space-d",
                    "crates/l20_domain/d/Cargo.toml",
                    "l20_domain",
                    "a build-dependency",
                ),
            )],
        ),
        (
            "from an app's binary",
            &TEST_FIXTURES,
            &[],
            "",
            p_files(),
            vec![(
                "layers.test_only",
                at(P),
                format!(
                    "{} Make it a dev-dependency; if production code needs it, move what it uses \
                     (pplx_space_s_test_fixtures::seed) out of pplx-space-s-test-fixtures into a \
                     layer crate.",
                    test_only("pplx-space-p", P, "l50_app", "a normal dependency")
                ),
            )],
        ),
        (
            "from an app's binary, in allowed_edges",
            &TEST_FIXTURES,
            &[],
            p_allowed,
            p_files(),
            vec![
                (
                    "layers.test_only",
                    at(P),
                    test_only("pplx-space-p", P, "l50_app", "a normal dependency"),
                ),
                (
                    "layers.stale_entries",
                    format!(
                        "ARCHITECTURE.toml:{}",
                        line_with(&layers_config(p_allowed, "required"), "pplx-space-p =")
                    ),
                    "pplx-space-p: [rules.layers] allowed_edges in ARCHITECTURE.toml lets it \
                     depend on pplx-space-s-test-fixtures, but allowed_edges does not exempt an \
                     edge from layers.test_only, which reports it."
                        .to_owned(),
                ),
            ],
        ),
        (
            "on a higher layer",
            &TEST_FIXTURES,
            &[(SF, "dependencies", "pplx-space-a")],
            "",
            vec![],
            vec![(
                "layers.direction.no_crossing",
                at(S_TEST_FIXTURES),
                fixtures_on("pplx-space-a"),
            )],
        ),
        (
            "in l50_app, on another app and on a store",
            &[(
                "crates/l50_app/r/test/fixtures",
                "pplx-space-r-test-fixtures",
            )],
            &[
                ("pplx-space-r-test-fixtures", "dependencies", "pplx-space-q"),
                (
                    "pplx-space-r-test-fixtures",
                    "dependencies",
                    "pplx-space-s-store",
                ),
            ],
            "",
            vec![],
            vec![
                (
                    "layers.direction.no_crossing",
                    "crates/l50_app/r/test/fixtures/Cargo.toml:6".to_owned(),
                    app_fixtures_on("pplx-space-q", "l50_app"),
                ),
                (
                    "layers.direction.no_crossing",
                    "crates/l50_app/r/test/fixtures/Cargo.toml:7".to_owned(),
                    app_fixtures_on("pplx-space-s-store", "l30_storage"),
                ),
            ],
        ),
        (
            "in l20_domain, on a store",
            &[(
                "crates/l20_domain/e/test/fixtures",
                "pplx-space-e-test-fixtures",
            )],
            &[(
                "pplx-space-e-test-fixtures",
                "dependencies",
                "pplx-space-s-store",
            )],
            "",
            vec![],
            vec![(
                "layers.direction.no_crossing",
                "crates/l20_domain/e/test/fixtures/Cargo.toml:6".to_owned(),
                "crates/l20_domain/e/test/fixtures/Cargo.toml: pplx-space-e-test-fixtures is a \
                 test-fixtures crate (named *-test-fixtures in a stack layer's directory), so its \
                 edges to the stack follow its directory's layer, but it depends on \
                 pplx-space-s-store (l30_storage), a normal dependency, and a test-fixtures crate \
                 in l20_domain may depend only on test_support crates, l20_domain and \
                 l10_foundation. Fix: remove the dependency, or move what \
                 pplx-space-e-test-fixtures uses out of pplx-space-s-store into a crate in \
                 l20_domain or l10_foundation, which crates in crates/l20_domain may depend on. \
                 See crates/tools/archcheck/README.md#layers."
                    .to_owned(),
            )],
        ),
        (
            "on a test-fixtures crate in a higher layer",
            &TEST_FIXTURES,
            &[(SF, "dependencies", "pplx-space-a-test-fixtures")],
            "",
            vec![],
            vec![(
                "layers.direction.no_crossing",
                at(S_TEST_FIXTURES),
                fixtures_on("pplx-space-a-test-fixtures"),
            )],
        ),
        (
            "a store moving up, blocked by its test-fixtures crate's normal dependency",
            &TEST_FIXTURES,
            &[
                ("pplx-space-s-store", "dependencies", "pplx-space-a"),
                (SF, "dependencies", "pplx-space-s-store"),
            ],
            "",
            vec![],
            vec![(
                "layers.direction.no_crossing",
                at("crates/l30_storage/s/store/Cargo.toml"),
                store_up.clone(),
            )],
        ),
        (
            "a store moving up, blocked by its test-fixtures crate's dev-dependency",
            &TEST_FIXTURES,
            &[
                ("pplx-space-s-store", "dependencies", "pplx-space-a"),
                (SF, "dev-dependencies", "pplx-space-s-store"),
            ],
            "",
            vec![],
            vec![(
                "layers.direction.no_crossing",
                at("crates/l30_storage/s/store/Cargo.toml"),
                store_up.clone(),
            )],
        ),
        (
            "a dev-dependency on a higher layer",
            &TEST_FIXTURES,
            &[(SF, "dev-dependencies", "pplx-space-a")],
            "",
            vec![],
            vec![(
                "layers.dev_direction.no_crossing",
                at(S_TEST_FIXTURES),
                format!(
                    "{S_TEST_FIXTURES}: pplx-space-s-test-fixtures (l30_storage) dev-depends on \
                     pplx-space-a (l40_api), a dev-dependency, but a dev-dependency may point \
                     only at the crate's own or a lower layer, or at test_support. Fix: remove \
                     the dependency, or move what pplx-space-s-test-fixtures uses out of \
                     pplx-space-a into a crate in l30_storage, l20_domain or l10_foundation, \
                     which crates in crates/l30_storage may dev-depend on. See \
                     crates/tools/archcheck/README.md#layers."
                ),
            )],
        ),
        (
            "on tools",
            &TEST_FIXTURES,
            &[(SF, "dependencies", "pplx-space-bench")],
            "",
            vec![],
            vec![(
                "layers.test_only",
                at(S_TEST_FIXTURES),
                format!(
                    "{S_TEST_FIXTURES}: pplx-space-s-test-fixtures depends on pplx-space-bench, a \
                     tools crate,"
                ),
            )],
        ),
        (
            "at another path in its directory",
            &[("crates/l30_storage/s/fixtures", SF)],
            &[],
            "",
            vec![],
            vec![(
                "layers.layout",
                "crates/l30_storage/s/fixtures/Cargo.toml:2".to_owned(),
                "crates/l30_storage/s/fixtures/Cargo.toml: pplx-space-s-test-fixtures is at \
                 crates/l30_storage/s/fixtures, but below crates/l30_storage a crate's directory \
                 is its package name without `pplx-space-`, split on `-`: \
                 crates/l30_storage/s/test/fixtures,"
                    .to_owned(),
            )],
        ),
        (
            "named *-test-fixtures in test_support: what its directory says",
            &[("crates/test_support/x/test/fixtures", XF)],
            &[
                ("pplx-space-a", "dependencies", XF),
                (XF, "dependencies", "pplx-space-p"),
            ],
            "",
            vec![],
            vec![(
                "layers.test_only",
                at(A),
                format!(
                    "{A}: pplx-space-a (l40_api) depends on pplx-space-x-test-fixtures, a \
                     test_support crate, a normal dependency, but test support is reachable only \
                     through [dev-dependencies]."
                ),
            )],
        ),
        (
            "named *-test-fixtures in tools: what its directory says",
            &[("crates/tools/x/test/fixtures", XF)],
            &[("pplx-space-fixtures", "dependencies", XF)],
            "",
            vec![],
            vec![(
                "layers.test_only",
                at("crates/test_support/fixtures/Cargo.toml"),
                "crates/test_support/fixtures/Cargo.toml: pplx-space-fixtures depends on \
                 pplx-space-x-test-fixtures, a tools crate,"
                    .to_owned(),
            )],
        ),
        (
            "named *-fixtures alone in l30_storage: a store",
            &[("crates/l30_storage/s/fixtures", "pplx-space-s-fixtures")],
            &[("pplx-space-a", "dependencies", "pplx-space-s-fixtures")],
            "",
            vec![],
            vec![(
                "layers.store_edges",
                at(A),
                format!(
                    "{A}: pplx-space-a (l40_api) depends on the store pplx-space-s-fixtures, a \
                     normal dependency, but pplx-space-s-fixtures does not list it in \
                     [rules.layers] store_users in ARCHITECTURE.toml."
                ),
            )],
        ),
    ];
    std::thread::scope(|scope| {
        for (name, extra, dependencies, tables, files, expected) in cases {
            scope.spawn(move || {
                let ws = Layered {
                    extra,
                    dependencies,
                    tables,
                    files: files.clone(),
                }
                .build();
                let expected: Vec<(&str, &str, &str)> = expected
                    .iter()
                    .map(|(code, at, message)| (*code, message.as_str(), at.as_str()))
                    .collect();
                assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), &expected);
            });
        }
    });
}

/// A test-fixtures crate builds only a library: one with a binary, from
/// `[[bin]]`, `src/main.rs` or `src/bin/*.rs`, or a library whose
/// `crate-type` makes a loadable library, gets a `test_only` finding on its
/// `name =` line, in any stack directory, which names each such artifact but
/// not an `rlib`. Its build script, tests and examples build nothing a
/// deployment runs.
#[test]
fn layers_test_fixtures_crates_build_only_a_library() {
    const R: &str = "crates/l50_app/r/test/fixtures";
    const RF: &str = "pplx-space-r-test-fixtures";
    const R_MANIFEST: &str = "crates/l50_app/r/test/fixtures/Cargo.toml";
    const S: &str = "crates/l30_storage/s/test/fixtures";
    const SF: &str = "pplx-space-s-test-fixtures";
    const S_MANIFEST: &str = "crates/l30_storage/s/test/fixtures/Cargo.toml";
    type Case<'a> = (
        &'a str,
        (&'a str, &'a str),
        Vec<(&'a str, String)>,
        Option<(&'a str, String)>,
    );
    // Its manifest with `body` and, as [`Layered`] writes it, the normal
    // dependency on test support.
    let with = |name: &str, body: &str| {
        format!(
            "{}{body}[dependencies]\npplx-space-fixtures = {{ path = \
             \"../../../../../crates/test_support/fixtures\" }}\n",
            package(name)
        )
    };
    let binary = |name: &str| with(name, "[[bin]]\nname = \"seed\"\npath = \"seed.rs\"\n");
    let main = "fn main() {}\n".to_owned();
    let found = |manifest: &str, name: &str, layer: &str, builds: &str, fix: &str| {
        format!(
            "{manifest}: {name} is a test-fixtures crate (named *-test-fixtures in \
             crates/{layer}), which may use test support as a normal dependency, so it builds \
             only a library that tests link, but it builds {builds}. Fix: {fix}. See \
             crates/tools/archcheck/README.md#layers."
        )
    };
    let move_binary = "move each binary into a crate of its own, in crates/l50_app if a \
                       deployment runs it or in crates/tools if only development or CI does";
    let cases: Vec<Case> = vec![
        (
            "an explicit [[bin]] in l50_app",
            (R, RF),
            vec![
                (R_MANIFEST, binary(RF)),
                ("crates/l50_app/r/test/fixtures/seed.rs", main.clone()),
            ],
            Some((
                R_MANIFEST,
                found(R_MANIFEST, RF, "l50_app", "the binary seed", move_binary),
            )),
        ),
        (
            "an automatic src/main.rs in l50_app",
            (R, RF),
            vec![("crates/l50_app/r/test/fixtures/src/main.rs", main.clone())],
            Some((
                R_MANIFEST,
                found(
                    R_MANIFEST,
                    RF,
                    "l50_app",
                    "the binary pplx-space-r-test-fixtures",
                    move_binary,
                ),
            )),
        ),
        (
            "a cdylib library in l50_app",
            (R, RF),
            vec![(R_MANIFEST, with(RF, "crate-type = [\"cdylib\"]\n"))],
            Some((
                R_MANIFEST,
                found(
                    R_MANIFEST,
                    RF,
                    "l50_app",
                    "its library pplx_space_r_test_fixtures as a cdylib",
                    "remove the crate-type, or build that library from a crate in its layer \
                     that isn't named *-test-fixtures",
                ),
            )),
        ),
        (
            "a src/bin binary and a library built as a staticlib, a dylib and an rlib",
            (R, RF),
            vec![
                (
                    R_MANIFEST,
                    with(RF, "crate-type = [\"staticlib\", \"dylib\", \"rlib\"]\n"),
                ),
                (
                    "crates/l50_app/r/test/fixtures/src/bin/seed.rs",
                    main.clone(),
                ),
            ],
            Some((
                R_MANIFEST,
                found(
                    R_MANIFEST,
                    RF,
                    "l50_app",
                    "its library pplx_space_r_test_fixtures as a staticlib, its library \
                     pplx_space_r_test_fixtures as a dylib and the binary seed",
                    &format!(
                        "{move_binary}; and remove the crate-type, or build that library from \
                         a crate in its layer that isn't named *-test-fixtures"
                    ),
                ),
            )),
        ),
        (
            "an explicit [[bin]] in l30_storage",
            (S, SF),
            vec![
                (S_MANIFEST, binary(SF)),
                ("crates/l30_storage/s/test/fixtures/seed.rs", main.clone()),
            ],
            Some((
                S_MANIFEST,
                found(
                    S_MANIFEST,
                    SF,
                    "l30_storage",
                    "the binary seed",
                    move_binary,
                ),
            )),
        ),
        (
            "a library with a build script, tests and an example",
            (R, RF),
            vec![
                ("crates/l50_app/r/test/fixtures/build.rs", main.clone()),
                (
                    "crates/l50_app/r/test/fixtures/tests/seeds.rs",
                    String::new(),
                ),
                (
                    "crates/l50_app/r/test/fixtures/examples/seed.rs",
                    main.clone(),
                ),
            ],
            None,
        ),
    ];
    std::thread::scope(|scope| {
        for (name, member, files, expected) in &cases {
            scope.spawn(move || {
                // It uses test support as a normal dependency, which a
                // test-fixtures crate may.
                let dependencies = [(member.1, "dependencies", "pplx-space-fixtures")];
                let ws = Layered {
                    extra: std::slice::from_ref(member),
                    dependencies: &dependencies,
                    tables: "",
                    files: files.clone(),
                }
                .build();
                let at = expected
                    .as_ref()
                    .map(|(manifest, _)| format!("{manifest}:2"));
                let expected: Vec<(&str, &str, &str)> = expected
                    .iter()
                    .zip(&at)
                    .map(|((_, message), at)| ("layers.test_only", message.as_str(), at.as_str()))
                    .collect();
                assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), &expected);
            });
        }
    });
}

/// Two coordinators beside [`LAYERED`]'s members.
const COORDINATORS: [(&str, &str); 2] = [
    (
        "crates/l30_storage/c/coordinator",
        "pplx-space-c-coordinator",
    ),
    (
        "crates/l30_storage/e/coordinator",
        "pplx-space-e-coordinator",
    ),
];

/// A coordinator, a Storage crate named `*-coordinator`, depends only on
/// Domain, Foundation, the stores that list it and the `storage_handles`
/// crates, never on a driver or another coordinator, and declares no state;
/// an API crate uses one only if it lists the crate in `coordinator_users`,
/// and a store never does. No Storage crate's library root re-exports a
/// driver. Entries of `coordinator_users` that allow nothing are stale.
#[test]
fn layers_coordinators() {
    const C: &str = "crates/l30_storage/c/coordinator/Cargo.toml";
    const S: &str = "crates/l30_storage/s/store/Cargo.toml";
    const A: &str = "crates/l40_api/a/server/Cargo.toml";
    const D: &str = "crates/l20_domain/d/Cargo.toml";
    const S_LIB: &str = "crates/l30_storage/s/store/src/lib.rs";
    const C_LIB: &str = "crates/l30_storage/c/coordinator/src/lib.rs";
    /// Name, dependencies, `[rules.layers]` tables, files written over the
    /// workspace's, and each finding as `(code, start of message,
    /// location)`.
    type Case<'a> = (
        &'a str,
        Vec<(&'a str, &'a str, &'a str)>,
        String,
        Vec<(&'a str, String)>,
        Vec<(&'a str, String, String)>,
    );
    let normal = |from: &'static str, to: &'static str| (from, "dependencies", to);
    let at = |manifest: &str, line: usize| format!("{manifest}:{line}");
    // The line of `needle` in the ARCHITECTURE.toml of `tables`.
    let config_at = |tables: &str, needle: &str| {
        format!(
            "ARCHITECTURE.toml:{}",
            line_with(&layers_config(tables, "required"), needle)
        )
    };
    let store_users = |entries: &str| format!("[rules.layers.store_users]\n{entries}");
    let coordinator_users = |entries: &str| format!("[rules.layers.coordinator_users]\n{entries}");
    let passing_tables = format!(
        "{}{}",
        store_users(
            "pplx-space-s-store = [\"pplx-space-c-coordinator\"]\n\
             pplx-space-t-store = [\"pplx-space-c-coordinator\"]\n"
        ),
        coordinator_users("pplx-space-c-coordinator = [\"pplx-space-a\"]\n")
    );
    let store_lists_c = coordinator_users("pplx-space-c-coordinator = [\"pplx-space-s-store\"]\n");
    let not_a_coordinator = coordinator_users(
        "pplx-space-s-store = [\"pplx-space-a\"]\npplx-space-nobody = [\"pplx-space-a\"]\n",
    );
    let unused_users = coordinator_users(
        "pplx-space-c-coordinator = [\n  \"pplx-space-a\",\n  \"pplx-space-a-client\",\n  \
         \"pplx-space-nobody\",\n]\n",
    );
    let store_users_of_c = store_users("pplx-space-c-coordinator = [\"pplx-space-a\"]\n");
    let manifest = |name: &str, rest: &str| format!("[package]\nname = {name:?}\n{rest}");
    let reexports = "use sqlx::Row;\n\
                     pub(crate) use sqlx::Executor;\n\
                     pub use sqlx::PgPool;\n\
                     pub use {kv::Client, std::fmt};\n\
                     pub mod reexported {\n    pub use ::sqlx as driver;\n}\n\
                     mod private {\n    pub use sqlx::Postgres;\n}\n\
                     #[cfg(test)]\npub mod tests {\n    pub use sqlx::Pool;\n}\n\
                     #[cfg(all(test, unix))]\npub use sqlx::Column;\n\
                     #[cfg(any(test, unix))]\npub use sqlx::Transaction;\n\
                     pub fn pool() {}\n";
    let reexported = |item: &str, place: &str, driver: &str| {
        format!(
            "{S_LIB}: `{item}` {place} re-exports the driver {driver} from the library root of \
             pplx-space-s-store (l30_storage), which hands the store's users a driver."
        )
    };
    let cases: Vec<Case> = vec![
        (
            "a coordinator of two stores that list it, used by a service it lists",
            vec![
                normal("pplx-space-c-coordinator", "pplx-space-d"),
                normal("pplx-space-c-coordinator", "pplx-space-f"),
                normal("pplx-space-c-coordinator", "pplx-space-s-store"),
                normal("pplx-space-c-coordinator", "pplx-space-t-store"),
                normal("pplx-space-a", "pplx-space-c-coordinator"),
            ],
            passing_tables,
            vec![],
            vec![],
        ),
        (
            "a coordinator using a store that doesn't list it",
            vec![normal("pplx-space-c-coordinator", "pplx-space-s-store")],
            String::new(),
            vec![],
            vec![(
                "layers.store_edges",
                format!(
                    "{C}: pplx-space-c-coordinator (l30_storage) depends on the store \
                     pplx-space-s-store, a normal dependency, but pplx-space-s-store does not \
                     list it in [rules.layers] store_users in ARCHITECTURE.toml. A coordinator \
                     depends only on the stores that list it: if pplx-space-c-coordinator's \
                     transaction calls pplx-space-s-store, add it to pplx-space-s-store's users, \
                     which layers.policy_changed reports; otherwise remove the dependency. See \
                     crates/tools/archcheck/README.md#layers."
                ),
                at(C, 6),
            )],
        ),
        (
            "a coordinator using a storage handle crate that doesn't list it",
            vec![normal("pplx-space-c-coordinator", "pplx-space-s-store")],
            "[rules.layers]\nstorage_handles = [\"pplx-space-s-store\"]\n".to_owned(),
            vec![],
            vec![],
        ),
        (
            "a coordinator using another coordinator",
            vec![normal(
                "pplx-space-c-coordinator",
                "pplx-space-e-coordinator",
            )],
            String::new(),
            vec![],
            vec![(
                "layers.coordinators",
                format!(
                    "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate named \
                     *-coordinator), which depends only on l20_domain, l10_foundation and the \
                     stores that list it in [rules.layers] store_users, but it depends on the \
                     coordinator pplx-space-e-coordinator, a normal dependency. Coordinators \
                     don't nest:"
                ),
                at(C, 6),
            )],
        ),
        (
            "a service using a coordinator that doesn't list it",
            vec![normal("pplx-space-a", "pplx-space-c-coordinator")],
            String::new(),
            vec![],
            vec![(
                "layers.coordinator_edges",
                format!(
                    "{A}: pplx-space-a (l40_api) depends on the coordinator \
                     pplx-space-c-coordinator, a normal dependency, but pplx-space-c-coordinator \
                     does not list it in [rules.layers] coordinator_users in ARCHITECTURE.toml. \
                     A coordinator is used only by the services that list it: if pplx-space-a \
                     runs this transaction, add it to pplx-space-c-coordinator's users, which \
                     layers.policy_changed reports;"
                ),
                at(A, 6),
            )],
        ),
        (
            "a store using a coordinator that lists it",
            vec![normal("pplx-space-s-store", "pplx-space-c-coordinator")],
            store_lists_c.clone(),
            vec![],
            vec![
                (
                    "layers.coordinator_edges",
                    format!(
                        "{S}: pplx-space-s-store (l30_storage) depends on the coordinator \
                         pplx-space-c-coordinator, a normal dependency, but a store never uses \
                         a coordinator:"
                    ),
                    at(S, 6),
                ),
                (
                    "layers.stale_entries",
                    "pplx-space-c-coordinator: lists pplx-space-s-store in [rules.layers] \
                     coordinator_users in ARCHITECTURE.toml, but only l40_api crates use \
                     coordinators by their users lists, and its layer is l30_storage, so the \
                     entry allows nothing. Remove it from the list."
                        .to_owned(),
                    config_at(&store_lists_c, "pplx-space-c-coordinator = ["),
                ),
            ],
        ),
        (
            "a coordinator reaching a driver",
            vec![],
            String::new(),
            vec![
                (
                    C,
                    manifest("pplx-space-c-coordinator", "[dependencies]\nsqlx = \"1\"\n"),
                ),
                (C_LIB, String::new()),
            ],
            vec![(
                "layers.storage_access.no_crossing",
                format!(
                    "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate named \
                     *-coordinator) and depends on sqlx, a driver ([rules.layers.storage] drivers \
                     lists it), a normal dependency, but a coordinator holds no SQL and takes no \
                     driver, storage helper or codec facade: only stores and storage helpers \
                     reach a database or object storage."
                ),
                at(C, 4),
            )],
        ),
        (
            "a service enabling a coordinator's own driver feature",
            vec![],
            coordinator_users("pplx-space-c-coordinator = [\"pplx-space-a\"]\n"),
            vec![
                (
                    C,
                    format!(
                        "{}[features]\npg = [\"dep:sqlx\"]\n[dependencies]\n\
                         sqlx = {{ version = \"1\", optional = true }}\n",
                        package("pplx-space-c-coordinator")
                    ),
                ),
                (
                    A,
                    format!(
                        "{}[dependencies]\npplx-space-c-coordinator = {{ path = \
                         \"../../../l30_storage/c/coordinator\", features = [\"pg\"] }}\n",
                        package("pplx-space-a")
                    ),
                ),
            ],
            vec![
                (
                    "layers.storage_access.no_crossing",
                    format!(
                        "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate \
                         named *-coordinator) and depends on sqlx, a driver ([rules.layers.storage] \
                         drivers lists it), a normal dependency (optional, so a feature turns it \
                         on), but a coordinator holds no SQL"
                    ),
                    at(C, 8),
                ),
                (
                    "layers.codec_features.no_crossing",
                    format!(
                        "{A}: pplx-space-a (l40_api) enables the `pg` feature of \
                         pplx-space-c-coordinator, with features = [\"pg\"] on a normal \
                         dependency, which turns on its optional dependency on sqlx, but only \
                         stores and storage helpers may turn on a driver feature"
                    ),
                    at(A, 6),
                ),
            ],
        ),
        (
            "a coordinator enabling a Domain crate's driver feature",
            vec![],
            String::new(),
            vec![
                (
                    D,
                    format!(
                        "{}[features]\ndb = [\"dep:sqlx\"]\n[dependencies]\n\
                         sqlx = {{ version = \"1\", optional = true }}\n",
                        package("pplx-space-d")
                    ),
                ),
                (
                    C,
                    format!(
                        "{}[dependencies]\npplx-space-d = {{ path = \"../../../l20_domain/d\", \
                         features = [\"db\"] }}\n",
                        package("pplx-space-c-coordinator")
                    ),
                ),
            ],
            vec![
                (
                    "layers.storage_access.no_crossing",
                    format!("{D}: pplx-space-d (l20_domain) depends on sqlx,"),
                    at(D, 8),
                ),
                (
                    "layers.codec_features.no_crossing",
                    format!(
                        "{C}: pplx-space-c-coordinator (l30_storage) enables the `db` feature of \
                         pplx-space-d, with features = [\"db\"] on a normal dependency, which \
                         turns on its optional dependency on sqlx, but only stores and storage \
                         helpers may turn on a driver feature"
                    ),
                    at(C, 6),
                ),
            ],
        ),
        (
            "a coordinator using a storage helper",
            vec![normal("pplx-space-c-coordinator", "pplx-space-g")],
            "[rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n\
             helpers = [\"pplx-space-g\"]\n"
                .to_owned(),
            vec![],
            vec![(
                "layers.storage_access.no_crossing",
                format!(
                    "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate named \
                     *-coordinator) and depends on pplx-space-g, a storage helper \
                     ([rules.layers.storage] helpers lists it), a normal dependency, but a \
                     coordinator holds no SQL"
                ),
                at(C, 6),
            )],
        ),
        (
            "a coordinator declaring state",
            vec![],
            String::new(),
            vec![(
                C,
                format!(
                    "{}[package.metadata.space.state]\npostgres = []\n",
                    package("pplx-space-c-coordinator")
                ),
            )],
            vec![(
                "layers.coordinators",
                format!(
                    "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate named \
                     *-coordinator), which owns no tables, but its Cargo.toml has a \
                     [package.metadata.space.state]. Remove it:"
                ),
                at(C, 5),
            )],
        ),
        (
            "coordinator_users keys that are no coordinator",
            vec![],
            not_a_coordinator.clone(),
            vec![],
            vec![
                (
                    "layers.stale_entries",
                    "pplx-space-nobody: is in [rules.layers] coordinator_users in \
                     ARCHITECTURE.toml, but no workspace member has this name. Remove the entry."
                        .to_owned(),
                    config_at(&not_a_coordinator, "pplx-space-nobody = ["),
                ),
                (
                    "layers.stale_entries",
                    "pplx-space-s-store: is in [rules.layers] coordinator_users in \
                     ARCHITECTURE.toml, but it is not a coordinator, an l30_storage crate named \
                     *-coordinator. Remove the entry."
                        .to_owned(),
                    config_at(&not_a_coordinator, "pplx-space-s-store = ["),
                ),
            ],
        ),
        (
            "coordinator users that don't use it or can't",
            vec![],
            unused_users.clone(),
            vec![],
            vec![
                (
                    "layers.stale_entries",
                    "pplx-space-c-coordinator: lists pplx-space-a in [rules.layers] \
                     coordinator_users in ARCHITECTURE.toml, but pplx-space-a has no normal or \
                     build dependency on pplx-space-c-coordinator, and the list says who uses \
                     the coordinator today. Remove it from the list."
                        .to_owned(),
                    config_at(&unused_users, "\"pplx-space-a\","),
                ),
                (
                    "layers.stale_entries",
                    "pplx-space-c-coordinator: lists pplx-space-a-client in [rules.layers] \
                     coordinator_users in ARCHITECTURE.toml, but it is a client, which never \
                     depends on a coordinator, so the entry allows nothing."
                        .to_owned(),
                    config_at(&unused_users, "\"pplx-space-a-client\","),
                ),
                (
                    "layers.stale_entries",
                    "pplx-space-c-coordinator: lists pplx-space-nobody in [rules.layers] \
                     coordinator_users in ARCHITECTURE.toml, but no workspace member has this \
                     name, so the entry allows nothing."
                        .to_owned(),
                    config_at(&unused_users, "\"pplx-space-nobody\","),
                ),
            ],
        ),
        (
            "a coordinator listed in store_users as a store",
            vec![],
            store_users_of_c.clone(),
            vec![],
            vec![(
                "layers.stale_entries",
                "pplx-space-c-coordinator: is in [rules.layers] store_users in \
                 ARCHITECTURE.toml, but it is a coordinator, not a store, and [rules.layers] \
                 coordinator_users lists a coordinator's users. Remove the entry."
                    .to_owned(),
                config_at(&store_users_of_c, "pplx-space-c-coordinator = ["),
            )],
        ),
        (
            "a store's library root re-exporting drivers",
            vec![],
            String::new(),
            vec![
                (
                    S,
                    manifest(
                        "pplx-space-s-store",
                        "[dependencies]\nsqlx = \"1\"\nkv = { version = \"1\", package = \
                         \"redis\" }\n",
                    ),
                ),
                (S_LIB, reexports.to_owned()),
            ],
            vec![
                (
                    "layers.driver_reexports",
                    reexported("pub use sqlx::PgPool", "at the file's top level", "sqlx"),
                    at(S_LIB, 1),
                ),
                (
                    "layers.driver_reexports",
                    reexported("pub use kv::Client", "at the file's top level", "redis"),
                    at(S_LIB, 1),
                ),
                (
                    "layers.driver_reexports",
                    reexported("pub use ::sqlx as driver", "in `reexported`", "sqlx"),
                    at(S_LIB, 1),
                ),
                (
                    "layers.driver_reexports",
                    reexported(
                        "pub use sqlx::Transaction",
                        "at the file's top level",
                        "sqlx",
                    ),
                    at(S_LIB, 1),
                ),
            ],
        ),
        (
            "a coordinator's library root re-exporting its driver crate",
            vec![],
            String::new(),
            vec![
                (
                    C,
                    manifest("pplx-space-c-coordinator", "[dependencies]\nsqlx = \"1\"\n"),
                ),
                (C_LIB, "pub extern crate sqlx;\n".to_owned()),
            ],
            vec![
                (
                    "layers.storage_access.no_crossing",
                    format!(
                        "{C}: pplx-space-c-coordinator is a coordinator (an l30_storage crate \
                         named *-coordinator) and depends on sqlx,"
                    ),
                    at(C, 4),
                ),
                (
                    "layers.driver_reexports",
                    format!(
                        "{C_LIB}: `pub extern crate sqlx` at the file's top level re-exports the \
                         driver sqlx from the library root of pplx-space-c-coordinator \
                         (l30_storage), which hands the coordinator's users a driver."
                    ),
                    at(C_LIB, 1),
                ),
            ],
        ),
    ];
    std::thread::scope(|scope| {
        for (name, dependencies, tables, files, expected) in &cases {
            scope.spawn(move || {
                let ws = Layered {
                    extra: &COORDINATORS,
                    dependencies,
                    tables,
                    files: files.clone(),
                }
                .build();
                let expected: Vec<(&str, &str, &str)> = expected
                    .iter()
                    .map(|(code, message, at)| (*code, message.as_str(), at.as_str()))
                    .collect();
                assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), &expected);
            });
        }
    });
    // `layout`'s leaf rule accepts `c/coordinator` for `pplx-space-c`, so only
    // `coordinators` keeps a crate there from being checked as a store
    // unnoticed.
    let ws = Layered {
        extra: &[("crates/l30_storage/c/coordinator", "pplx-space-c")],
        ..Layered::default()
    }
    .build();
    assert_layer_findings(
        "a store in a coordinator's directory",
        &layer_findings(&load(ws.path(), None)),
        &[(
            "layers.coordinators",
            "crates/l30_storage/c/coordinator/Cargo.toml: pplx-space-c is at \
             crates/l30_storage/c/coordinator, a coordinator's directory, but its name doesn't \
             end in -coordinator, so archcheck checks it as a store. Rename it \
             pplx-space-<area>-coordinator, or move it out of the coordinator directory. See \
             crates/tools/archcheck/README.md#layers.",
            &format!("{C}:2"),
        )],
    );
    // The same leaf rule would accept `c/coordinator/server` for
    // `pplx-space-c-coordinator`, so `coordinators` reports a coordinator
    // below `<area>/coordinator`, and not one at it.
    let ws = Layered {
        extra: &[
            (
                "crates/l30_storage/c/coordinator/server",
                "pplx-space-c-coordinator",
            ),
            COORDINATORS[1],
        ],
        ..Layered::default()
    }
    .build();
    assert_layer_findings(
        "a coordinator in a leaf directory, beside one at its path",
        &layer_findings(&load(ws.path(), None)),
        &[(
            "layers.coordinators",
            "crates/l30_storage/c/coordinator/server/Cargo.toml: pplx-space-c-coordinator is a \
             coordinator (an l30_storage crate named *-coordinator) at \
             crates/l30_storage/c/coordinator/server, but a coordinator takes no leaf \
             directory: it sits exactly at crates/l30_storage/c/coordinator, its package name \
             without `pplx-space-`, split on `-`. Move it there. See \
             crates/tools/archcheck/README.md#layers.",
            "crates/l30_storage/c/coordinator/server/Cargo.toml:2",
        )],
    );
}

/// With the state checks, `state.declarations` asks no coordinator for a
/// state table and leaves one that has a table to `layers.coordinators`; a
/// coordinator's write statement naming a store's table is a `state.writes`
/// finding, which no co-writer grant lifts, and such a grant is stale.
#[test]
fn layers_coordinators_and_the_state_checks() {
    const C: &str = "crates/l30_storage/c/coordinator/Cargo.toml";
    let grant = "[rules.layers.state.co_writers.postgres]\na = [\"pplx-space-c-coordinator\"]\n";
    /// Name, co-writer grants, files written over the workspace's, and each
    /// finding as `(code, start of message, location)`.
    type Case<'a> = (
        &'a str,
        String,
        Vec<(&'a str, String)>,
        Vec<(&'a str, &'a str, String)>,
    );
    let cases: Vec<Case> = vec![
        (
            "a coordinator without a state table",
            String::new(),
            vec![],
            vec![],
        ),
        (
            "a coordinator with a state table",
            String::new(),
            vec![(
                C,
                format!(
                    "{}[package.metadata.space.state]\npostgres = []\n",
                    package("pplx-space-c-coordinator")
                ),
            )],
            vec![(
                "layers.coordinators",
                "crates/l30_storage/c/coordinator/Cargo.toml: pplx-space-c-coordinator is a \
                 coordinator",
                format!("{C}:5"),
            )],
        ),
        (
            "a co-writer grant to a coordinator",
            grant.to_owned(),
            vec![],
            vec![(
                "layers.stale_entries",
                "postgres.a: lists pplx-space-c-coordinator in \
                 [rules.layers.state.co_writers.postgres] in ARCHITECTURE.toml, but it is a \
                 coordinator, which owns and writes no tables, so the grant allows nothing.",
                format!(
                    "ARCHITECTURE.toml:{}",
                    line_with(
                        &layers_config(&format!("{STATE}{grant}"), "required"),
                        "a = [\"pplx-space-c-coordinator\"]"
                    )
                ),
            )],
        ),
    ];
    let writer = || {
        vec![
            (
                C,
                "[package]\nname = \"pplx-space-c-coordinator\"\n".to_owned(),
            ),
            (
                "crates/l30_storage/c/coordinator/src/lib.rs",
                "pub const SQL: &str = \"UPDATE a SET id = 1\";\n".to_owned(),
            ),
        ]
    };
    let write = (
        "layers.state.writes",
        "crates/l30_storage/c/coordinator/src/lib.rs: pplx-space-c-coordinator writes postgres.a \
         here (UPDATE a), but pplx-space-s-store owns that table, and a coordinator holds no \
         SQL. Move the statement into pplx-space-s-store as a verb, and call it from \
         pplx-space-c-coordinator's transaction. See crates/tools/archcheck/README.md#layers.",
        "crates/l30_storage/c/coordinator/src/lib.rs:1".to_owned(),
    );
    let mut cases = cases;
    // `b` is live and no store declares it: the coordinator's declaration
    // leaves it unowned.
    cases.push((
        "a coordinator declaring an unowned live table",
        String::new(),
        vec![
            (
                "architecture-baseline.toml",
                state_baseline(&[("sqlite.svc", "jobs")]),
            ),
            (
                C,
                format!(
                    "{}[package.metadata.space.state]\npostgres = [\"b\"]\n",
                    package("pplx-space-c-coordinator")
                ),
            ),
        ],
        vec![
            (
                "layers.coordinators",
                "crates/l30_storage/c/coordinator/Cargo.toml: pplx-space-c-coordinator is a \
                 coordinator",
                format!("{C}:5"),
            ),
            (
                "layers.unowned.no_crossing",
                "postgres.b: is created by db/postgres/1_baseline.up.sql, but no store declares \
                 it",
                "db/postgres/1_baseline.up.sql:2".to_owned(),
            ),
        ],
    ));
    cases.push((
        "a coordinator writing a store's table",
        String::new(),
        writer(),
        vec![write.clone()],
    ));
    cases.push((
        "a coordinator writing a store's table it is granted",
        grant.to_owned(),
        writer(),
        vec![
            write.clone(),
            (
                "layers.stale_entries",
                "postgres.a: lists pplx-space-c-coordinator in \
                 [rules.layers.state.co_writers.postgres] in ARCHITECTURE.toml, but it is a \
                 coordinator, which owns and writes no tables, so the grant allows nothing.",
                format!(
                    "ARCHITECTURE.toml:{}",
                    line_with(
                        &layers_config(&format!("{STATE}{grant}"), "required"),
                        "a = [\"pplx-space-c-coordinator\"]"
                    )
                ),
            ),
        ],
    ));
    for (name, grants, files, expected) in cases {
        let mut all = vec![
            (
                "architecture-baseline.toml",
                state_baseline(&[("postgres", "b"), ("sqlite.svc", "jobs")]),
            ),
            (
                S_STORE,
                stated_manifest("pplx-space-s-store", "postgres = [\"a\"]\n"),
            ),
            (
                T_STORE,
                stated_manifest("pplx-space-t-store", "sqlite.svc = [\"items\"]\n"),
            ),
        ];
        all.extend(
            CATALOGS
                .iter()
                .map(|(path, text)| (*path, (*text).to_owned())),
        );
        all.extend(files);
        let tables = format!("{STATE}{grants}");
        let ws = Layered {
            extra: &COORDINATORS,
            tables: &tables,
            files: all,
            ..Layered::default()
        }
        .build();
        let expected: Vec<(&str, &str, &str)> = expected
            .iter()
            .map(|(code, message, at)| (*code, *message, at.as_str()))
            .collect();
        assert_layer_findings(name, &layer_findings(&load(ws.path(), None)), &expected);
    }
}

/// `[rules.layers]` entries that no longer apply are stale, each shown on its
/// line in `ARCHITECTURE.toml`: an `unmoved` crate that is gone or in a layer
/// directory, a `storage_handles` crate that is not a Storage member, a
/// `store_users` store that is not a Storage member or a user that can't use
/// a store by its list, needs no entry or doesn't use it, and an
/// `allowed_edges` edge that does not exist or needs no exception.
#[test]
fn layers_stale_config_entries() {
    /// Name, the text of the finding's line, `[rules.layers]`' tables, the
    /// dependencies, extra members, and the finding's message.
    type Case<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a [(&'a str, &'a str, &'a str)],
        &'a [(&'a str, &'a str)],
        &'a str,
    );
    let d_fixtures = [("pplx-space-d", "dependencies", "pplx-space-fixtures")];
    let p_a = [("pplx-space-p", "dependencies", "pplx-space-a")];
    let a_s = [("pplx-space-a", "dependencies", "pplx-space-s-store")];
    let a_dev_s = [("pplx-space-a", "dev-dependencies", "pplx-space-s-store")];
    let a_s_t = [
        ("pplx-space-a", "dependencies", "pplx-space-t-store"),
        ("pplx-space-s-store", "dependencies", "pplx-space-t-store"),
    ];
    let cases: &[Case] = &[
        (
            "an unmoved entry for no member",
            "\"pplx-space-nobody\"",
            "[rules.layers.unmoved]\nl20_domain = [\"pplx-space-nobody\"]\n",
            &[],
            &[],
            "pplx-space-nobody: is in [rules.layers] unmoved in ARCHITECTURE.toml, but no \
             workspace member has this name. Remove the entry.",
        ),
        (
            "an unmoved entry for a crate in a layer directory",
            "\"pplx-space-f\"",
            "[rules.layers.unmoved]\nl20_domain = [\"pplx-space-f\"]\n",
            &[],
            &[],
            "pplx-space-f: is in [rules.layers] unmoved in ARCHITECTURE.toml, but the crate is \
             at crates/l10_foundation/f, whose directory gives its layer.",
        ),
        (
            "a storage handle crate that is no member",
            "storage_handles = ",
            "[rules.layers]\nstorage_handles = [\"pplx-space-nobody\"]\n",
            &[],
            &[],
            "pplx-space-nobody: is in [rules.layers] storage_handles in ARCHITECTURE.toml, but no \
             workspace member has this name. Remove it.",
        ),
        (
            "a storage handle crate that is not a Storage crate",
            "storage_handles = ",
            "[rules.layers]\nstorage_handles = [\"pplx-space-d\"]\n",
            &[],
            &[],
            "pplx-space-d: is in [rules.layers] storage_handles in ARCHITECTURE.toml, but a \
             storage handle crate is an l30_storage crate, and its layer is l20_domain. Remove it.",
        ),
        (
            "a storage handle crate that is a test-fixtures crate",
            "storage_handles = ",
            "[rules.layers]\nstorage_handles = [\"pplx-space-s-test-fixtures\"]\n",
            &[],
            &TEST_FIXTURES,
            "pplx-space-s-test-fixtures: is in [rules.layers] storage_handles in \
             ARCHITECTURE.toml, but a storage handle crate is an l30_storage crate, and it is a \
             test-fixtures crate (named *-test-fixtures in crates/l30_storage), which is test \
             support. Remove it.",
        ),
        (
            "a storage handle crate that is a coordinator",
            "storage_handles = ",
            "[rules.layers]\nstorage_handles = [\"pplx-space-c-coordinator\"]\n",
            &[],
            &[(
                "crates/l30_storage/c/coordinator",
                "pplx-space-c-coordinator",
            )],
            "pplx-space-c-coordinator: is in [rules.layers] storage_handles in ARCHITECTURE.toml, \
             but a storage handle crate is a store; pplx-space-c-coordinator is a coordinator. \
             Remove it.",
        ),
        (
            "a Storage user of a storage handle crate",
            "\"pplx-space-s-store\",",
            "[rules.layers.store_users]\npplx-space-t-store = [\n  \"pplx-space-a\",\n  \
             \"pplx-space-s-store\",\n]\n[rules.layers]\nstorage_handles = [\"pplx-space-t-store\"]\n",
            &a_s_t,
            &[],
            "pplx-space-t-store: lists pplx-space-s-store in [rules.layers] store_users in \
             ARCHITECTURE.toml, but pplx-space-t-store is in [rules.layers] storage_handles, \
             which lets every l30_storage crate depend on it, so the entry allows nothing. \
             Remove it from the list.",
        ),
        (
            "a store that is no member",
            "pplx-space-nobody = ",
            "[rules.layers.store_users]\npplx-space-nobody = [\"pplx-space-a\"]\n",
            &[],
            &[],
            "pplx-space-nobody: is in [rules.layers] store_users in ARCHITECTURE.toml, but no \
             workspace member has this name.",
        ),
        (
            "a store that is not a Storage crate",
            "pplx-space-d = ",
            "[rules.layers.store_users]\npplx-space-d = [\"pplx-space-a\"]\n",
            &[],
            &[],
            "pplx-space-d: is in [rules.layers] store_users in ARCHITECTURE.toml, but it is not \
             a store: its layer is l20_domain, not l30_storage.",
        ),
        (
            "a store that is a test-fixtures crate",
            "pplx-space-s-test-fixtures = ",
            "[rules.layers.store_users]\npplx-space-s-test-fixtures = [\"pplx-space-a\"]\n",
            &[],
            &TEST_FIXTURES,
            "pplx-space-s-test-fixtures: is in [rules.layers] store_users in ARCHITECTURE.toml, \
             but it is not a store: it is a test-fixtures crate (named *-test-fixtures in \
             crates/l30_storage), which users lists don't apply to. Remove the entry.",
        ),
        (
            "a user that is no member",
            "\"pplx-space-nobody\",",
            "[rules.layers.store_users]\npplx-space-s-store = [\n  \"pplx-space-a\",\n  \
             \"pplx-space-nobody\",\n]\n",
            &a_s,
            &[],
            "pplx-space-s-store: lists pplx-space-nobody in [rules.layers] store_users in \
             ARCHITECTURE.toml, but no workspace member has this name, so the entry allows \
             nothing.",
        ),
        (
            "a user that is an app",
            "[\"pplx-space-p\"]",
            "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-p\"]\n",
            &[],
            &[],
            "pplx-space-s-store: lists pplx-space-p in [rules.layers] store_users in \
             ARCHITECTURE.toml, but only l40_api and l30_storage crates use stores by their \
             users lists, and its layer is l50_app,",
        ),
        (
            "a user that is a test-fixtures crate",
            "[\"pplx-space-s-test-fixtures\"]",
            "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-s-test-fixtures\"]\n",
            &[(
                "pplx-space-s-test-fixtures",
                "dependencies",
                "pplx-space-s-store",
            )],
            &TEST_FIXTURES,
            "pplx-space-s-store: lists pplx-space-s-test-fixtures in [rules.layers] store_users \
             in ARCHITECTURE.toml, but only l40_api and l30_storage crates use stores by their \
             users lists, and it is a test-fixtures crate (named *-test-fixtures in \
             crates/l30_storage), which users lists don't apply to, so the entry allows nothing. \
             Remove it from the list.",
        ),
        (
            "a user that is a client",
            "[\"pplx-space-a-client\"]",
            "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-a-client\"]\n",
            &[],
            &[],
            "pplx-space-s-store: lists pplx-space-a-client in [rules.layers] store_users in \
             ARCHITECTURE.toml, but it is a client, which never depends on a store,",
        ),
        (
            "a user without a dependency on its store",
            "[\"pplx-space-a\"]",
            "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-a\"]\n",
            &[],
            &[],
            "pplx-space-s-store: lists pplx-space-a in [rules.layers] store_users in \
             ARCHITECTURE.toml, but pplx-space-a has no normal or build dependency on \
             pplx-space-s-store, and the list says who uses the store today. Remove it from the \
             list.",
        ),
        (
            "a user with only a dev-dependency on its store",
            "[\"pplx-space-a\"]",
            "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-a\"]\n",
            &a_dev_s,
            &[],
            "pplx-space-s-store: lists pplx-space-a in [rules.layers] store_users in \
             ARCHITECTURE.toml, but pplx-space-a has no normal or build dependency on \
             pplx-space-s-store,",
        ),
        (
            "an allowed edge that does not exist",
            "pplx-space-p = ",
            "[rules.layers.allowed_edges]\npplx-space-p = [\"pplx-space-s-store\"]\n",
            &[],
            &[],
            "pplx-space-p: [rules.layers] allowed_edges in ARCHITECTURE.toml lets it depend on \
             pplx-space-s-store, but pplx-space-p has no normal or build dependency on \
             pplx-space-s-store. Remove pplx-space-s-store from the list.",
        ),
        (
            "an allowed edge the layer order allows",
            "pplx-space-p = ",
            "[rules.layers.allowed_edges]\npplx-space-p = [\"pplx-space-a\"]\n",
            &p_a,
            &[],
            "pplx-space-p: [rules.layers] allowed_edges in ARCHITECTURE.toml lets it depend on \
             pplx-space-a, but the layer order already allows that edge.",
        ),
        (
            "an allowed edge into test support",
            "pplx-space-d = ",
            "[rules.layers.allowed_edges]\npplx-space-d = [\"pplx-space-fixtures\"]\n",
            &d_fixtures,
            &[],
            "pplx-space-d: [rules.layers] allowed_edges in ARCHITECTURE.toml lets it depend on \
             pplx-space-fixtures, but allowed_edges does not exempt an edge from \
             layers.test_only, which reports it.",
        ),
    ];
    for (name, at, tables, dependencies, extra, expected) in cases {
        let ws = Layered {
            extra,
            dependencies,
            tables,
            ..Layered::default()
        }
        .build();
        let line = line_with(&layers_config(tables, "required"), at);
        let found: Vec<_> = layer_findings(&load(ws.path(), None))
            .into_iter()
            .filter(|(code, _, _)| code == "layers.stale_entries")
            .collect();
        assert_layer_findings(
            name,
            &found,
            &[(
                "layers.stale_entries",
                expected,
                &format!("ARCHITECTURE.toml:{line}"),
            )],
        );
    }

    // A user reaching its store only through another crate doesn't use it.
    let tables = "[rules.layers.store_users]\npplx-space-t-store = [\"pplx-space-a\"]\n";
    let ws = Layered {
        dependencies: &[
            ("pplx-space-a", "dependencies", "pplx-space-f"),
            ("pplx-space-f", "dependencies", "pplx-space-t-store"),
        ],
        tables,
        ..Layered::default()
    }
    .build();
    let stale: Vec<String> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, _)| message)
        .collect();
    assert_eq!(stale.len(), 1, "{stale:#?}");
    assert!(
        stale[0].starts_with(
            "pplx-space-t-store: lists pplx-space-a in [rules.layers] store_users in \
             ARCHITECTURE.toml, but pplx-space-a has no normal or build dependency on \
             pplx-space-t-store,"
        ),
        "{stale:#?}"
    );

    // An entry naming a crate without a layer is not stale: the crate's
    // placement finding covers it.
    let tables = "[rules.layers.store_users]\npplx-space-old = [\"pplx-space-a\"]\n\
                  pplx-space-s-store = [\"pplx-space-old\"]\n\
                  [rules.layers.allowed_edges]\npplx-space-old = [\"pplx-space-d\"]\n\
                  pplx-space-p = [\"pplx-space-old\"]\n\
                  [rules.layers]\nstorage_handles = [\"pplx-space-old\"]\n";
    let ws = Layered {
        extra: &[("crates/libs/old", "pplx-space-old")],
        dependencies: &[
            ("pplx-space-old", "dependencies", "pplx-space-d"),
            ("pplx-space-p", "dependencies", "pplx-space-old"),
        ],
        tables,
        ..Layered::default()
    }
    .build();
    let codes: Vec<String> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(code, _, _)| code)
        .collect();
    assert_eq!(codes, ["layers.placement"]);
}

/// Every change to `[rules.layers]` from the base branch's copy is shown on
/// its line, except a removed `unmoved` entry. A base table of another shape
/// skips the comparison with a warning, and `crate_names.policy_changed`
/// still compares its own table.
#[test]
fn layers_policy_changed() {
    let unmoved =
        |layer: &str, packages: &str| format!("[rules.layers.unmoved]\n{layer} = [\n{packages}]\n");
    let old = "  \"pplx-space-old\",\n";
    let new = "  \"pplx-space-new\",\n";
    let users =
        |list: &str| format!("[rules.layers.store_users]\npplx-space-s-store = [\n{list}]\n");
    let a = "  \"pplx-space-a\",\n";
    let t = "  \"pplx-space-t-store\",\n";
    let coordinator_users = |list: &str| {
        format!("[rules.layers.coordinator_users]\npplx-space-c-coordinator = [\n{list}]\n")
    };
    let edges = |list: &str| format!("[rules.layers.allowed_edges]\npplx-space-p = [\n{list}]\n");
    let storage = |drivers: &str, helpers: &str| {
        format!("[rules.layers.storage]\ndrivers = [\n  {drivers},\n]\nhelpers = [{helpers}]\n")
    };
    let facade = |sqlx: &str| {
        format!(
            "{}[rules.layers.storage.codec_facades.\"pplx-space-g\".exports]\nsqlx = [\n{sqlx}]\n",
            storage("\"sqlx\"", "")
        )
    };
    // After another `[rules.layers…]` header, as in the repository's copy.
    let protocols = |list: &str| {
        format!("[rules.layers.unmoved]\nl20_domain = []\n[rules.layers]\nprotocols = [{list}]\n")
    };
    let handles = |list: &str| {
        format!(
            "[rules.layers.unmoved]\nl20_domain = []\n[rules.layers]\nstorage_handles = [{list}]\n"
        )
    };
    let fences = |runtime: &str, http: &str, kube: &str| {
        format!(
            "[rules.layers.domain_fences]\nruntime = [{runtime}]\nhttp = [\n  {http},\n]\n\
             kube = [{kube}]\n"
        )
    };
    let required = layers_config("", "required");
    let advisory_crossing = required.replace(
        "[rules.layers.direction.no_crossing]\nmode = \"required\"",
        "[rules.layers.direction.no_crossing]\nmode = \"advisory\"",
    );
    /// Name, the base's `ARCHITECTURE.toml`, this branch's, and each finding
    /// as the text of its line and its message.
    type Case<'a> = (&'a str, String, String, &'a [(&'a str, &'a str)]);
    let both = format!("{old}{new}");
    let cases: Vec<Case> = vec![
        ("unchanged", required.clone(), required.clone(), &[]),
        (
            "the whole table new",
            CRATE_NAMES.to_owned(),
            required.clone(),
            &[(
                "[rules.layers.storage]",
                "ARCHITECTURE.toml: [rules.layers] is not in the base branch's copy; the whole \
                 policy is new.",
            )],
        ),
        (
            "an unmoved entry added",
            layers_config(&unmoved("l20_domain", old), "required"),
            layers_config(&unmoved("l20_domain", &both), "required"),
            &[(
                "\"pplx-space-new\"",
                "ARCHITECTURE.toml: `pplx-space-new` was added to [rules.layers] unmoved, in \
                 l20_domain.",
            )],
        ),
        (
            "an unmoved entry's layer changed",
            layers_config(&unmoved("l20_domain", old), "required"),
            layers_config(&unmoved("l10_foundation", old), "required"),
            &[(
                "\"pplx-space-old\"",
                "ARCHITECTURE.toml: `pplx-space-old` moved from l20_domain to l10_foundation in \
                 [rules.layers] unmoved.",
            )],
        ),
        (
            "an unmoved entry removed",
            layers_config(&unmoved("l20_domain", &both), "required"),
            layers_config(&unmoved("l20_domain", old), "required"),
            &[],
        ),
        (
            "a store user added",
            layers_config(&users(a), "required"),
            layers_config(&users(&format!("{a}{t}")), "required"),
            &[(
                "\"pplx-space-t-store\"",
                "ARCHITECTURE.toml: `pplx-space-t-store` was added to the users of \
                 `pplx-space-s-store` in [rules.layers] store_users.",
            )],
        ),
        (
            "a store user removed",
            layers_config(&users(&format!("{a}{t}")), "required"),
            layers_config(&users(a), "required"),
            &[(
                "pplx-space-s-store = [",
                "ARCHITECTURE.toml: `pplx-space-t-store` was removed from the users of \
                 `pplx-space-s-store` in [rules.layers] store_users.",
            )],
        ),
        (
            "a coordinator user added",
            required.clone(),
            layers_config(&coordinator_users(a), "required"),
            &[(
                "\"pplx-space-a\"",
                "ARCHITECTURE.toml: `pplx-space-a` was added to the users of \
                 `pplx-space-c-coordinator` in [rules.layers] coordinator_users.",
            )],
        ),
        (
            "a coordinator user removed",
            layers_config(&coordinator_users(a), "required"),
            layers_config(&coordinator_users(""), "required"),
            &[(
                "pplx-space-c-coordinator = [",
                "ARCHITECTURE.toml: `pplx-space-a` was removed from the users of \
                 `pplx-space-c-coordinator` in [rules.layers] coordinator_users.",
            )],
        ),
        (
            "an allowed edge added",
            required.clone(),
            layers_config(&edges("  \"pplx-space-s-store\",\n"), "required"),
            &[(
                "\"pplx-space-s-store\"",
                "ARCHITECTURE.toml: `pplx-space-s-store` was added to the allowed edges of \
                 `pplx-space-p` in [rules.layers] allowed_edges.",
            )],
        ),
        (
            "storage lists changed",
            layers_config(&storage("\"sqlx\"", "\"pplx-space-g\""), "required"),
            layers_config(&storage("\"sqlx\",\n  \"redis\"", ""), "required"),
            &[
                (
                    "  \"redis\"",
                    "ARCHITECTURE.toml: `redis` was added to [rules.layers.storage] drivers.",
                ),
                (
                    "[rules.layers.storage]",
                    "ARCHITECTURE.toml: `pplx-space-g` was removed from [rules.layers.storage] \
                     helpers.",
                ),
            ],
        ),
        (
            "a codec facade added",
            layers_config(&storage("\"sqlx\"", ""), "required"),
            layers_config(&facade("  \"Type\",\n"), "required"),
            &[
                (
                    "[rules.layers.storage.codec_facades",
                    "ARCHITECTURE.toml: `pplx-space-g` was added to [rules.layers] \
                     storage.codec_facades.",
                ),
                (
                    "  \"Type\",",
                    "ARCHITECTURE.toml: `sqlx::Type` was added to the exports of `pplx-space-g` \
                     in [rules.layers] storage.codec_facades.",
                ),
            ],
        ),
        (
            "a codec facade's export removed",
            layers_config(&facade("  \"Pool\",\n  \"Type\",\n"), "required"),
            layers_config(&facade("  \"Type\",\n"), "required"),
            &[(
                "[rules.layers.storage.codec_facades",
                "ARCHITECTURE.toml: `sqlx::Pool` was removed from the exports of \
                 `pplx-space-g` in [rules.layers] storage.codec_facades.",
            )],
        ),
        (
            "protocols changed",
            layers_config(&protocols("\"pplx-space-old\""), "required"),
            layers_config(&protocols("\"pplx-space-new\""), "required"),
            &[
                (
                    "protocols = ",
                    "ARCHITECTURE.toml: `pplx-space-new` was added to [rules.layers] protocols.",
                ),
                (
                    "protocols = ",
                    "ARCHITECTURE.toml: `pplx-space-old` was removed from [rules.layers] \
                     protocols.",
                ),
            ],
        ),
        (
            "protocols removed",
            layers_config(&protocols("\"pplx-space-old\""), "required"),
            layers_config(
                "[rules.layers.unmoved]\nl20_domain = []\n[rules.layers]\n",
                "required",
            ),
            &[(
                "[rules.layers]",
                "ARCHITECTURE.toml: `pplx-space-old` was removed from [rules.layers] protocols.",
            )],
        ),
        (
            "storage_handles changed",
            layers_config(&handles("\"pplx-space-s-store\""), "required"),
            layers_config(&handles("\"pplx-space-t-store\""), "required"),
            &[
                (
                    "storage_handles = ",
                    "ARCHITECTURE.toml: `pplx-space-t-store` was added to [rules.layers] \
                     storage_handles.",
                ),
                (
                    "storage_handles = ",
                    "ARCHITECTURE.toml: `pplx-space-s-store` was removed from [rules.layers] \
                     storage_handles.",
                ),
            ],
        ),
        (
            "storage_handles removed",
            layers_config(&handles("\"pplx-space-s-store\""), "required"),
            layers_config(
                "[rules.layers.unmoved]\nl20_domain = []\n[rules.layers]\n",
                "required",
            ),
            &[(
                "[rules.layers]",
                "ARCHITECTURE.toml: `pplx-space-s-store` was removed from [rules.layers] \
                 storage_handles.",
            )],
        ),
        (
            "domain_fences changed",
            layers_config(
                &fences("\"async-std\", \"smol\", \"tokio\"", "\"hyper\"", ""),
                "required",
            ),
            layers_config(
                &fences("\"tokio\"", "\"hyper\",\n  \"reqwest\"", "\"smol\""),
                "required",
            ),
            &[
                (
                    "  \"reqwest\"",
                    "ARCHITECTURE.toml: `reqwest` was added to [rules.layers.domain_fences], in \
                     http.",
                ),
                (
                    "kube = ",
                    "ARCHITECTURE.toml: `smol` moved from runtime to kube in \
                     [rules.layers.domain_fences].",
                ),
                (
                    "[rules.layers.domain_fences]",
                    "ARCHITECTURE.toml: `async-std` was removed from [rules.layers.domain_fences], \
                     where it was in runtime.",
                ),
            ],
        ),
        (
            "a Domain check's mode changed",
            required.clone(),
            required.replace(
                "[rules.layers.model_protocol.no_crossing]\nmode = \"required\"",
                "[rules.layers.model_protocol.no_crossing]\nmode = \"advisory\"",
            ),
            &[(
                "[rules.layers.model_protocol.no_crossing]",
                "ARCHITECTURE.toml: layers.model_protocol.no_crossing mode changed from \
                 required to advisory.",
            )],
        ),
        (
            "a storage check's mode changed",
            required.clone(),
            required.replace(
                "[rules.layers.codec_features.stale_entries]\nmode = \"required\"",
                "[rules.layers.codec_features.stale_entries]\nmode = \"advisory\"",
            ),
            &[(
                "[rules.layers.codec_features.stale_entries]",
                "ARCHITECTURE.toml: layers.codec_features.stale_entries mode changed from \
                 required to advisory.",
            )],
        ),
        (
            "a mode changed",
            required.clone(),
            advisory_crossing.clone(),
            &[(
                "[rules.layers.direction.no_crossing]",
                "ARCHITECTURE.toml: layers.direction.no_crossing mode changed from required to \
                 advisory.",
            )],
        ),
    ];
    // Each row runs `cargo metadata` over its own workspace, so the rows run
    // on threads of their own.
    std::thread::scope(|scope| {
        for (name, base, policy, expected) in &cases {
            scope.spawn(move || {
                let ws = Layered {
                    files: vec![("ARCHITECTURE.toml", policy.clone())],
                    ..Layered::default()
                }
                .build();
                let ctx = load_with(ws.path(), None, Some(base));
                let found: Vec<_> = check(&ctx)
                    .into_iter()
                    .filter(|finding| finding.code() == "layers.policy_changed")
                    .collect();
                assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
                for (finding, (line, message)) in found.iter().zip(*expected) {
                    // A mode is on the line after its table's header.
                    let mut want = line_with(policy, line);
                    if line.starts_with("[rules.layers.direction")
                        || line.starts_with("[rules.layers.codec_features")
                        || line.starts_with("[rules.layers.model_protocol")
                    {
                        want += 1;
                    }
                    assert_eq!(finding.message(), *message, "{name}");
                    assert_eq!(finding.location.path, "ARCHITECTURE.toml", "{name}");
                    assert_eq!(finding.location.line, want, "{name}");
                    assert!(!finding.mode.is_required(), "{name}");
                }
                assert!(
                    !skipped(&ctx)
                        .iter()
                        .any(|line| line.contains("layers.policy_changed")),
                    "{name}: {:?}",
                    skipped(&ctx)
                );
            });
        }
    });

    // A crate whose unmoved entry is removed as it moves into another
    // layer's directory changes layer; one moving into its entry's layer
    // doesn't.
    let base = layers_config(&unmoved("l30_storage", old), "required");
    for (member, expected) in [
        (
            "crates/l40_api/old",
            &[
                "ARCHITECTURE.toml: `pplx-space-old` moved from l30_storage ([rules.layers] \
               unmoved) to l40_api, at crates/l40_api/old.",
            ][..],
        ),
        ("crates/l30_storage/old", &[][..]),
    ] {
        let extra = [(member, "pplx-space-old")];
        let ws = Layered {
            extra: &extra,
            ..Layered::default()
        }
        .build();
        let found: Vec<Finding> = check(&load_with(ws.path(), None, Some(&base)))
            .into_iter()
            .filter(|finding| finding.code() == "layers.policy_changed")
            .collect();
        let messages: Vec<String> = found.iter().map(Finding::message).collect();
        assert_eq!(messages, expected, "{member}");
        for finding in found {
            assert_eq!(
                finding.location.line,
                line_with(&required, "[rules.layers.storage]")
            );
            assert!(!finding.mode.is_required());
        }
    }

    // Removing the whole table is advisory, on the file's first line.
    let ws = Layered {
        files: vec![
            ("ARCHITECTURE.toml", CRATE_NAMES.to_owned()),
            ("architecture-baseline.toml", tables(&[])),
        ],
        ..Layered::default()
    }
    .build();
    let found: Vec<Finding> = check(&load_with(ws.path(), None, Some(&required)))
        .into_iter()
        .filter(|finding| finding.rule == "layers")
        .collect();
    assert_eq!(found.len(), 1, "{found:#?}");
    assert_eq!(found[0].code(), "layers.policy_changed");
    assert_eq!(
        found[0].message(),
        "ARCHITECTURE.toml: the base branch's copy has [rules.layers] and this one doesn't: the \
         whole layers rule was removed and no longer runs."
    );
    assert_eq!(
        (found[0].location.path.as_str(), found[0].location.line),
        ("ARCHITECTURE.toml", 1)
    );
    assert!(!found[0].mode.is_required());
    // Without the base, or against one without the rule, nothing is said.
    for base in [None, Some(CRATE_NAMES.to_owned())] {
        let ctx = load_with(ws.path(), None, base.as_deref());
        assert!(
            !check(&ctx).iter().any(|finding| finding.rule == "layers"),
            "{base:?}"
        );
        assert!(
            !skipped(&ctx).iter().any(|line| line.contains("layers.")),
            "{base:?}"
        );
    }
    // Against a base whose [rules.layers] can't be read, no finding says
    // whether the rule was removed, and a skip line says so.
    let base = format!("{CRATE_NAMES}[rules.layers]\nunmoved = 5\n");
    let ctx = load_with(ws.path(), None, Some(&base));
    assert!(!check(&ctx).iter().any(|finding| finding.rule == "layers"));
    let skips: Vec<String> = skipped(&ctx)
        .into_iter()
        .filter(|line| line.contains("layers."))
        .collect();
    assert_eq!(skips.len(), 1, "{skips:?}");
    assert!(
        skips[0].starts_with("warning: could not parse ")
            && skips[0].ends_with("; layers.policy_changed's check for the rule's removal skipped"),
        "{skips:?}"
    );

    // A base [rules.layers] of another shape: the layers comparisons are
    // skipped with a warning, and crate_names still compares its table.
    let ws = Layered::default().build();
    let base = format!(
        "{}[rules.layers]\nunmoved = 5\n",
        CRATE_NAMES.replace(", \"misc\"", "")
    );
    let ctx = load_with(ws.path(), None, Some(&base));
    let codes: Vec<String> = check(&ctx)
        .iter()
        .filter(|finding| finding.behaviour == "policy_changed")
        .map(|finding| format!("{}: {}", finding.code(), finding.message()))
        .collect();
    assert_eq!(
        codes,
        [
            "crate_names.policy_changed: ARCHITECTURE.toml: `misc` was added to [rules.crate_names] \
          banned_tokens."
        ]
    );
    let skips = skipped(&ctx);
    let warning = skips
        .iter()
        .find(|line| line.contains("layers.policy_changed"))
        .expect("a skip line for the layers comparisons");
    assert!(
        warning.starts_with("warning: could not parse ")
            && warning.ends_with(
                "; layers.policy_changed and layers.placement's check for new or changed unmoved \
                 entries skipped"
            ),
        "{warning}"
    );
    assert!(
        !skips
            .iter()
            .any(|line| line.contains("crate_names.policy_changed")),
        "{skips:?}"
    );
}

/// A `[rules.layers]` that can't be read as one layer per package, and a
/// baseline layers table that no layers check has, exit 2.
#[test]
fn layers_configuration_errors() {
    let tables = |text: &str| layers_config(text, "required");
    let unknown_table = "is not a table of the layers rule: with [rules.layers] in \
                         ARCHITECTURE.toml, its tables are layers.direction, \
                         layers.dev_direction, layers.storage_access, layers.codec_features, \
                         layers.domain_dependencies and layers.model_protocol, and without it \
                         there are none";
    let cases: &[(&str, &str, String, &str)] = &[
        (
            "an unknown layer",
            "ARCHITECTURE.toml",
            tables("[rules.layers.unmoved]\nl60_ui = [\"pplx-space-x\"]\n"),
            "unknown layer \"l60_ui\"; expected one of l10_foundation, l20_domain",
        ),
        (
            "a package in two layers",
            "ARCHITECTURE.toml",
            tables(
                "[rules.layers.unmoved]\nl10_foundation = [\"pplx-space-x\"]\n\
                 l20_domain = [\"pplx-space-x\"]\n",
            ),
            "unmoved lists \"pplx-space-x\" in both l10_foundation and l20_domain",
        ),
        (
            "a package twice in one layer",
            "ARCHITECTURE.toml",
            tables(
                "[rules.layers.unmoved]\nl10_foundation = [\"pplx-space-x\", \"pplx-space-x\"]\n",
            ),
            "\"pplx-space-x\" is listed twice",
        ),
        (
            "a package in two domain_fences families",
            "ARCHITECTURE.toml",
            tables("[rules.layers.domain_fences]\nhttp = [\"hyper\"]\nruntime = [\"hyper\"]\n"),
            "domain_fences lists \"hyper\" in both http and runtime",
        ),
        (
            "a package twice in one domain_fences family",
            "ARCHITECTURE.toml",
            tables("[rules.layers.domain_fences]\nhttp = [\"hyper\", \"hyper\"]\n"),
            "\"hyper\" is listed twice",
        ),
        (
            "a protocol listed twice",
            "ARCHITECTURE.toml",
            tables("[rules.layers]\nprotocols = [\"pplx-space-d\", \"pplx-space-d\"]\n"),
            "\"pplx-space-d\" is listed twice",
        ),
        (
            "a storage handle crate listed twice",
            "ARCHITECTURE.toml",
            tables(
                "[rules.layers]\nstorage_handles = [\"pplx-space-s-store\", \
                 \"pplx-space-s-store\"]\n",
            ),
            "\"pplx-space-s-store\" is listed twice",
        ),
        (
            "a store user listed twice",
            "ARCHITECTURE.toml",
            tables(
                "[rules.layers.store_users]\npplx-space-s-store = [\"pplx-space-a\", \
                 \"pplx-space-a\"]\n",
            ),
            "\"pplx-space-a\" is listed twice",
        ),
        (
            "an unknown layers behaviour",
            "ARCHITECTURE.toml",
            format!(
                "{}[rules.layers.module_names]\nmode = \"required\"\n",
                tables("")
            ),
            "could not parse",
        ),
        (
            "a baseline table of no check",
            "architecture-baseline.toml",
            format!("{}[layers.foo]\n", layers_baseline(&[], &[])),
            unknown_table,
        ),
        (
            "a baseline table without the rule",
            "ARCHITECTURE.toml",
            CRATE_NAMES.to_owned(),
            unknown_table,
        ),
        (
            "a baseline table of edges that is not a list",
            "architecture-baseline.toml",
            "[layers.direction]\npplx-space-f = \"pplx-space-d\"\n[crate_names]\n".to_owned(),
            "could not parse",
        ),
    ];
    for (name, path, text, error) in cases {
        let ws = Layered {
            files: vec![(path, text.clone())],
            ..Layered::default()
        }
        .build();
        let checked = run(ws.path(), &[]);
        assert_eq!(checked.code, 2, "{name}: {}", checked.stdout);
        assert!(checked.stderr.contains(error), "{name}: {}", checked.stderr);
        let write = run(ws.path(), &["--write-baseline"]);
        assert_eq!(write.code, 2, "{name}: {}", write.stdout);
        assert_eq!(
            fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap(),
            if *path == "architecture-baseline.toml" {
                text.clone()
            } else {
                layers_baseline(&[], &[])
            },
            "{name}: the baseline is left alone"
        );
    }
}

/// The `[<name>]` table of a generated baseline, up to the blank line
/// after it.
fn generated_table(text: &str, name: &str) -> String {
    let section = table_section(text, name);
    match section.split_once("\n\n") {
        Some((table, _)) => format!("{table}\n"),
        None => section,
    }
}

/// `--write-baseline` keeps each layers entry whose edge still has its
/// check's problem, removes the others, adds none, listing each as `not
/// added`, and writes both layers tables, even when empty; with
/// `=layers.direction`, it updates that table alone. The generated form is
/// written back byte-identical.
#[test]
fn layers_write_baseline() {
    const BASELINE: &str = "architecture-baseline.toml";
    let dependencies = [
        ("pplx-space-f", "dependencies", "pplx-space-d"),
        ("pplx-space-s-store", "dependencies", "pplx-space-a"),
        ("pplx-space-s-store", "dev-dependencies", "pplx-space-p"),
    ];
    let hand_written = "[layers.direction]\n\"pplx-space-f\" = [\"pplx-space-d\", \
                        \"pplx-space-g\"]\npplx-space-gone = [\"pplx-space-d\"]\n\
                        [crate_names]\npplx-space-gone-core = \"crates/gone\"\n";
    let ws = Layered {
        dependencies: &dependencies,
        files: vec![(BASELINE, hand_written.to_owned())],
        ..Layered::default()
    }
    .build();

    // Scoped: only [layers.direction] changes, and the stale [crate_names]
    // entry stays; the table the file lacks is not created.
    let scoped = run(ws.path(), &["--write-baseline=layers.direction"]);
    assert_eq!(scoped.code, 0, "{}", scoped.stderr);
    assert_eq!(
        scoped.stdout.lines().next(),
        Some(
            "not added: pplx-space-s-store (l30_storage) -> pplx-space-a (l40_api) in \
             [layers.direction]; fix the dependency (cargo arch says how): an entry added by \
             hand fails layers.direction.no_new_entries, and a reviewed, permanent exception \
             goes in [rules.layers] allowed_edges in ARCHITECTURE.toml, which \
             layers.policy_changed reports"
        ),
        "{}",
        scoped.stdout
    );
    assert!(
        !scoped.stdout.contains("dev_direction"),
        "{}",
        scoped.stdout
    );
    assert!(
        scoped
            .stdout
            .contains("archcheck: wrote 1 layers.direction entries to "),
        "{}",
        scoped.stdout
    );
    let text = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert!(
        text.contains("pplx-space-gone-core = \"crates/gone\""),
        "{text}"
    );
    assert_eq!(
        generated_table(&text, "layers.direction"),
        "[layers.direction]\npplx-space-f = [\n  \"pplx-space-d\",\n]\n",
        "{text}"
    );
    assert!(!text.contains("[layers.dev_direction]"), "{text}");

    // Unscoped: both tables, the dev one empty although its edge is not
    // added.
    let all = run(ws.path(), &["--write-baseline"]);
    assert_eq!(all.code, 0, "{}", all.stderr);
    let mut not_added: Vec<&str> = all
        .stdout
        .lines()
        .filter(|line| line.starts_with("not added: "))
        .collect();
    not_added.sort_unstable();
    assert_eq!(not_added.len(), 2, "{}", all.stdout);
    assert!(
        not_added[0].starts_with(
            "not added: pplx-space-s-store (l30_storage) -> pplx-space-a (l40_api) in \
             [layers.direction];"
        ) && not_added[1]
            == "not added: pplx-space-s-store (l30_storage) -> pplx-space-p (l50_app) in \
                [layers.dev_direction]; fix the dependency (cargo arch says how): an entry added \
                by hand fails layers.dev_direction.no_new_entries, and \
                layers.dev_direction has no exceptions",
        "{not_added:?}"
    );
    assert!(
        all.stdout
            .contains("0 layers.dev_direction, 1 layers.direction"),
        "{}",
        all.stdout
    );
    assert!(
        !all.stdout.contains("the entries not added"),
        "no entries to paste: {}",
        all.stdout
    );
    let generated = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert!(!generated.contains("pplx-space-gone-core"), "{generated}");
    assert_eq!(
        generated_table(&generated, "layers.dev_direction"),
        "[layers.dev_direction]\n",
        "{generated}"
    );
    assert!(
        generated.contains(
            "\n# [layers.<check>] maps each workspace package to what it depends on against\n"
        ),
        "{generated}"
    );
    let layers_at = generated.find("[layers.dev_direction]").unwrap();
    assert!(
        layers_at < generated.find("[crate_names]").unwrap(),
        "{generated}"
    );

    // The generated form loads and is written back byte-identical, by
    // either form of the write; and it checks clean of stale entries.
    for args in [
        &["--write-baseline"][..],
        &["--write-baseline=layers.direction"],
    ] {
        assert_eq!(run(ws.path(), args).code, 0);
        assert_eq!(
            fs::read_to_string(ws.path().join(BASELINE)).unwrap(),
            generated,
            "{args:?}"
        );
    }
    let codes: Vec<String> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(code, _, _)| code)
        .collect();
    assert_eq!(
        codes,
        [
            "layers.direction.no_crossing",
            "layers.dev_direction.no_crossing"
        ]
    );

    // A scoped write creates its table when the baseline lacks it, and only
    // that one.
    fs::write(ws.path().join(BASELINE), "[crate_names]\n").unwrap();
    let created = run(ws.path(), &["--write-baseline=layers.direction"]);
    assert_eq!(created.code, 0, "{}", created.stderr);
    let text = fs::read_to_string(ws.path().join(BASELINE)).unwrap();
    assert_eq!(
        generated_table(&text, "layers.direction"),
        "[layers.direction]\n",
        "{text}"
    );
    assert!(!text.contains("[layers.dev_direction]"), "{text}");
}

/// A required crossing is an `ERROR` at the manifest line that declares the
/// dependency and exits 1; advisory findings alone exit 0. Without the base
/// flags, a line after the summary says what is skipped; with them, nothing
/// is, and a base baseline that is not TOML gets one warning line naming
/// the layers comparisons with the others.
#[test]
fn layers_rdjson_and_exit_codes() {
    const MANIFEST: &str = "crates/l10_foundation/f/Cargo.toml";
    let dependencies = [("pplx-space-f", "dependencies", "pplx-space-d")];
    let skips = [
        "archcheck: layers.direction.no_new_entries, layers.dev_direction.no_new_entries, \
         layers.storage_access.no_new_entries, layers.codec_features.no_new_entries, \
         layers.domain_dependencies.no_new_entries and layers.model_protocol.no_new_entries \
         skipped (no --base-baseline given)",
        "archcheck: layers.policy_changed and layers.placement's check for new or changed \
         unmoved entries skipped (no --base-architecture given)",
    ];
    for (mode, code, severity) in [("required", 1, "ERROR"), ("advisory", 0, "WARNING")] {
        let ws = Layered {
            dependencies: &dependencies,
            files: vec![("ARCHITECTURE.toml", layers_config("", mode))],
            ..Layered::default()
        }
        .build();

        let found = run(ws.path(), &["--format", "rdjson"]);

        assert_eq!(found.code, code, "{mode}: {}", found.stderr);
        let document: Value = serde_json::from_str(&found.stdout).unwrap();
        let diagnostics: Vec<Value> = document["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| {
                json!([
                    d["code"]["value"],
                    d["severity"],
                    d["location"]["path"],
                    d["location"]["range"]["start"]["line"],
                ])
            })
            .collect();
        assert_eq!(
            diagnostics,
            [json!([
                "layers.direction.no_crossing",
                severity,
                MANIFEST,
                6
            ])],
            "{mode}"
        );
        for skip in skips {
            assert!(
                found.stderr.lines().any(|line| line == skip),
                "{mode}: {}",
                found.stderr
            );
        }
    }

    // With both bases, nothing of the rule is skipped.
    let ws = Layered {
        dependencies: &dependencies,
        files: vec![
            (
                "architecture-baseline.toml",
                layers_baseline(&[("pplx-space-f", "pplx-space-d")], &[]),
            ),
            (
                "base-baseline.toml",
                layers_baseline(&[("pplx-space-f", "pplx-space-d")], &[]),
            ),
            ("base-architecture.toml", layers_config("", "required")),
            ("not-toml.toml", "[layers\n".to_owned()),
            (
                "layers-not-a-table.toml",
                "layers = 5\n[crate_names]\n".to_owned(),
            ),
        ],
        ..Layered::default()
    }
    .build();
    let path = |name: &str| ws.path().join(name).to_str().unwrap().to_owned();
    let base_architecture = path("base-architecture.toml");
    let both = run(
        ws.path(),
        &[
            "--base-baseline",
            &path("base-baseline.toml"),
            "--base-architecture",
            &base_architecture,
        ],
    );
    assert_eq!(both.code, 0, "{}{}", both.stdout, both.stderr);
    assert!(
        !both.stdout.contains("archcheck: layers"),
        "{}",
        both.stdout
    );

    // A base baseline that is not TOML: one warning, naming every comparison.
    let not_toml = run(
        ws.path(),
        &[
            "--base-baseline",
            &path("not-toml.toml"),
            "--base-architecture",
            &base_architecture,
        ],
    );
    assert_eq!(not_toml.code, 0, "{}", not_toml.stderr);
    let warnings: Vec<&str> = not_toml
        .stdout
        .lines()
        .filter(|line| line.starts_with("archcheck: warning:"))
        .collect();
    assert_eq!(warnings.len(), 1, "{}", not_toml.stdout);
    assert!(
        warnings[0].starts_with(&format!(
            "archcheck: warning: could not parse {} at line 1: ",
            path("not-toml.toml")
        )) && warnings[0].ends_with(
            "layers.direction.no_new_entries, layers.dev_direction.no_new_entries, \
             layers.storage_access.no_new_entries, layers.codec_features.no_new_entries, \
             layers.domain_dependencies.no_new_entries and \
             layers.model_protocol.no_new_entries skipped"
        ),
        "{}",
        warnings[0]
    );

    // A base `layers` that is not a table of tables skips each check's
    // comparison, with a warning.
    let not_a_table = run(
        ws.path(),
        &[
            "--base-baseline",
            &path("layers-not-a-table.toml"),
            "--base-architecture",
            &base_architecture,
        ],
    );
    assert_eq!(not_a_table.code, 0, "{}", not_a_table.stdout);
    for check in [
        "direction",
        "dev_direction",
        "storage_access",
        "codec_features",
    ] {
        assert!(
            not_a_table.stdout.lines().any(|line| line
                .starts_with("archcheck: warning: could not parse ")
                && line.ends_with(&format!("; layers.{check}.no_new_entries skipped"))),
            "{check}: {}",
            not_a_table.stdout
        );
    }
}

/// The members, beyond [`LAYERED`]'s, of [`storage_workspace`]: a helper
/// that `helpers` lists, a codec crate whose default feature is a driver
/// feature, one that reaches drivers only through another codec crate, and
/// an unmoved crate.
const STORAGE_EXTRA: [(&str, &str); 4] = [
    ("crates/l10_foundation/conn", "pplx-space-conn"),
    ("crates/l10_foundation/h", "pplx-space-h"),
    ("crates/l10_foundation/k", "pplx-space-k"),
    ("crates/libs/old", "pplx-space-old"),
];

/// `[rules.layers]` tables for [`storage_workspace`].
const STORAGE_TABLES: &str = "[rules.layers.unmoved]\nl10_foundation = [\"pplx-space-old\"]\n\
                              [rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n\
                              helpers = [\"pplx-space-conn\", \"pplx-space-f\"]\n";

/// A layered workspace whose manifests reach drivers in every way the
/// storage checks tell apart, with `tables` as `[rules.layers]`'s and
/// `files` written over the rest:
///
/// - `f` and `conn` are the helpers `helpers` lists, `f` with a required
///   `sqlx` and `conn` without a driver dependency;
/// - `g` and `h` are Foundation crates with codec features: optional `sqlx`
///   behind a `sqlx` feature (`h`'s default), and `g`'s optional `redis`
///   behind Cargo's implicit feature, which `codec_facades` doesn't list, so
///   each optional driver dependency is a finding;
/// - `k`, a Foundation codec crate too, reaches drivers only through `g`:
///   its implicit `kv` turns on an optional dependency on `g` that requests
///   `redis`, its `pg` forwards to `kv/sqlx`, and its `json` forwards to
///   `kv/serde`, no driver feature, which reaches `redis` only by turning
///   on that dependency;
/// - `old` (Foundation, unmoved) has a required `sqlx`, which makes it a
///   helper `helpers` lacks, and it forwards its `codec` feature to `g`'s
///   `sqlx`;
/// - `d` (Domain) has an optional `sqlx`, enables `g`'s `sqlx`, and its
///   `hdb` turns on an optional dependency on `h` that requests `sqlx`,
///   behind a feature of its own;
/// - `a` (API) depends on `sqlx`, `f`, `conn` and `old`, enables `old`'s
///   `codec`, and forwards its own `pg` to `g?/sqlx`;
/// - `p` (App) depends on `redis` and enables `a`'s `pg`, `q` takes `h`'s
///   default features and enables `d`'s `hdb`, and `b-client` depends on
///   `f` and enables `g`'s implicit `redis` and `k`'s `kv` and `json`;
/// - the store, test support and tool depend on drivers and helpers freely,
///   and dev-dependencies are not checked.
fn storage_workspace(tables: &str, files: Vec<(&str, String)>) -> TempDir {
    let manifest = |name: &str, body: &str| format!("{}{body}", package(name));
    let mut all: Vec<(&str, String)> = vec![
        ("ARCHITECTURE.toml", layers_config(tables, "required")),
        (
            "crates/l10_foundation/f/Cargo.toml",
            manifest("pplx-space-f", "[dependencies]\nsqlx = \"1\"\n"),
        ),
        (
            "crates/l10_foundation/g/Cargo.toml",
            manifest(
                "pplx-space-g",
                "[features]\nserde = []\nsqlx = [\"dep:sqlx\"]\n[dependencies]\n\
                 sqlx = { version = \"1\", optional = true }\n\
                 redis = { version = \"1\", optional = true }\n",
            ),
        ),
        (
            "crates/l10_foundation/h/Cargo.toml",
            manifest(
                "pplx-space-h",
                "[features]\ndefault = [\"sqlx\"]\nsqlx = [\"dep:sqlx\"]\n[dependencies]\n\
                 sqlx = { version = \"1\", optional = true }\n",
            ),
        ),
        (
            "crates/l10_foundation/k/Cargo.toml",
            manifest(
                "pplx-space-k",
                "[features]\njson = [\"kv/serde\"]\npg = [\"kv/sqlx\"]\n[dependencies]\n\
                 kv = { package = \"pplx-space-g\", path = \"../g\", optional = true, \
                 features = [\"redis\"] }\n",
            ),
        ),
        (
            "crates/libs/old/Cargo.toml",
            manifest(
                "pplx-space-old",
                "[features]\ncodec = [\"pplx-space-g/sqlx\"]\n[dependencies]\nsqlx = \"1\"\n\
                 pplx-space-g = { path = \"../../l10_foundation/g\" }\n",
            ),
        ),
        (
            "crates/l20_domain/d/Cargo.toml",
            manifest(
                "pplx-space-d",
                "[features]\nsqlx = [\"dep:sqlx\"]\nhdb = [\"dep:pplx-space-h\"]\n\
                 [dependencies]\nsqlx = { version = \"1\", optional = true }\n\
                 pplx-space-g = { path = \"../../l10_foundation/g\", features = [\"sqlx\"] }\n\
                 pplx-space-h = { path = \"../../l10_foundation/h\", optional = true, \
                 default-features = false, features = [\"sqlx\"] }\n\
                 [dev-dependencies]\nredis = \"1\"\n",
            ),
        ),
        (
            "crates/l30_storage/s/store/Cargo.toml",
            manifest(
                "pplx-space-s-store",
                "[features]\nkubernetes = [\"dep:redis\"]\ndefault = [\"kubernetes\"]\n\
                 [dependencies]\nsqlx = \"1\"\nredis = { version = \"1\", optional = true }\n\
                 pplx-space-f = { path = \"../../../l10_foundation/f\" }\n\
                 pplx-space-g = { path = \"../../../l10_foundation/g\", features = [\"sqlx\"] }\n",
            ),
        ),
        (
            "crates/l40_api/a/server/Cargo.toml",
            manifest(
                "pplx-space-a",
                "[features]\npg = [\"pplx-space-g?/sqlx\"]\n[dependencies]\nsqlx = \"1\"\n\
                 pplx-space-f = { path = \"../../../l10_foundation/f\" }\n\
                 pplx-space-conn = { path = \"../../../l10_foundation/conn\" }\n\
                 pplx-space-g = { path = \"../../../l10_foundation/g\", optional = true }\n\
                 pplx-space-old = { path = \"../../../libs/old\", features = [\"codec\"] }\n\
                 [dev-dependencies]\n\
                 pplx-space-h = { path = \"../../../l10_foundation/h\" }\n",
            ),
        ),
        (
            "crates/l40_api/a/server/src/lib.rs",
            "use sqlx::PgPool;\n".to_owned(),
        ),
        (
            "crates/l40_api/b/client/Cargo.toml",
            manifest(
                "pplx-space-b-client",
                "[dependencies]\n\
                 pplx-space-f = { path = \"../../../l10_foundation/f\" }\n\
                 pplx-space-g = { path = \"../../../l10_foundation/g\", features = [\"redis\"] }\n\
                 pplx-space-k = { path = \"../../../l10_foundation/k\", features = [\"kv\", \
                 \"json\"] }\n",
            ),
        ),
        (
            "crates/l50_app/p/Cargo.toml",
            manifest(
                "pplx-space-p",
                "[dependencies]\nredis = \"1\"\n\
                 pplx-space-a = { path = \"../../l40_api/a/server\", features = [\"pg\"] }\n",
            ),
        ),
        (
            "crates/l50_app/q/Cargo.toml",
            manifest(
                "pplx-space-q",
                "[dependencies]\npplx-space-h = { path = \"../../l10_foundation/h\" }\n\
                 pplx-space-d = { path = \"../../l20_domain/d\", features = [\"hdb\"] }\n",
            ),
        ),
        (
            "crates/test_support/fixtures/Cargo.toml",
            manifest("pplx-space-fixtures", "[dependencies]\nsqlx = \"1\"\n"),
        ),
        (
            "crates/tools/bench/Cargo.toml",
            manifest(
                "pplx-space-bench",
                "[dependencies]\nredis = \"1\"\n\
                 pplx-space-h = { path = \"../../l10_foundation/h\" }\n",
            ),
        ),
    ];
    all.extend(files);
    Layered {
        extra: &STORAGE_EXTRA,
        tables,
        files: all,
        ..Layered::default()
    }
    .build()
}

/// A baseline of [`layers_baseline`] without edges, plus the storage
/// checks' tables with these `(from, to)` entries, each package's on one
/// line.
fn storage_baseline(access: &[(&str, &str)], codecs: &[(&str, &str)]) -> String {
    let table = |name: &str, edges: &[(&str, &str)]| {
        let mut grouped: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for (from, to) in edges {
            grouped.entry(from).or_default().push(format!("{to:?}"));
        }
        let mut text = format!("[layers.{name}]\n");
        for (from, to) in grouped {
            text.push_str(&format!("{from:?} = [{}]\n", to.join(", ")));
        }
        text
    };
    layers_baseline(&[], &[]).replace(
        "[crate_names]\n",
        &format!(
            "{}{}[crate_names]\n",
            table("storage_access", access),
            table("codec_features", codecs)
        ),
    )
}

/// The `storage_access` and `codec_features` findings, as `(code, message,
/// location)`.
fn storage_findings(ctx: &Context) -> Vec<(String, String, String)> {
    layer_findings(ctx)
        .into_iter()
        .filter(|(code, _, _)| {
            code.starts_with("layers.storage_access.") || code.starts_with("layers.codec_features.")
        })
        .collect()
}

/// Only stores and storage helpers depend on a driver or helper, or turn on
/// a driver feature; each finding is on the manifest line that declares it,
/// says what it reaches and how to fix it.
#[test]
fn layers_storage_checks() {
    let ws = storage_workspace(STORAGE_TABLES, Vec::new());
    let ctx = load(ws.path(), None);
    let a = "crates/l40_api/a/server/Cargo.toml";
    let manifest = |path: &str| fs::read_to_string(ws.path().join(path)).unwrap();
    let at = |path: &str, needle: &str| format!("{path}:{}", line_with(&manifest(path), needle));
    let d = "crates/l20_domain/d/Cargo.toml";
    let g = "crates/l10_foundation/g/Cargo.toml";
    let h = "crates/l10_foundation/h/Cargo.toml";
    let b = "crates/l40_api/b/client/Cargo.toml";
    let p = "crates/l50_app/p/Cargo.toml";
    let q = "crates/l50_app/q/Cargo.toml";
    let old = "crates/libs/old/Cargo.toml";
    let expected = [
        (
            "layers.storage_access.no_crossing",
            format!(
                "{a}: pplx-space-a (l40_api) depends on pplx-space-conn, a storage helper \
                 ([rules.layers.storage] helpers lists it), a normal dependency, but only \
                 stores and storage helpers may"
            ),
            at(a, "pplx-space-conn ="),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{a}: pplx-space-a (l40_api) depends on pplx-space-f, a storage helper (it has a \
                 required dependency on sqlx), a normal dependency"
            ),
            at(a, "pplx-space-f ="),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{a}: pplx-space-a (l40_api) depends on sqlx, a driver ([rules.layers.storage] \
                 drivers lists it), a normal dependency, but only stores and storage \
                 helpers may: nothing above l30_storage reaches a database or object storage \
                 directly, l10_foundation does only in a helper that names nothing \
                 SPACE-specific, and l20_domain and other l10_foundation crates hold at most a \
                 codec, behind an optional normal dependency on a codec facade. Fix one of: move \
                 the code that uses it (sqlx::PgPool) into a store in l30_storage that lists pplx-space-a in \
                 [rules.layers] store_users, and call the store; or, for a generic mechanism \
                 that names nothing SPACE-specific, into a storage helper in l10_foundation that \
                 such a store calls. Moving it into a new storage helper does not let \
                 pplx-space-a depend on that helper: layers.storage_access checks that edge too. \
                 See crates/tools/archcheck/README.md#layers."
            ),
            at(a, "sqlx = \"1\""),
        ),
        // A client never depends on a store, so it is not told to use one.
        (
            "layers.storage_access.no_crossing",
            format!(
                "{b}: pplx-space-b-client (l40_api) depends on pplx-space-f, a storage helper (it \
                 has a required dependency on sqlx), a normal dependency, but only stores \
                  and storage helpers may: nothing above l30_storage reaches a database or \
                 object storage directly, l10_foundation does only in a helper that names \
                 nothing SPACE-specific, and l20_domain and other l10_foundation crates hold at \
                 most a codec, behind an optional normal dependency on a codec facade. Fix: a \
                 client reaches state only \
                 through its server's protocol, and never depends on a store: move the code that \
                 uses it into the server, behind a store, and add a call for it to the protocol. \
                 Moving it into a new storage helper does not let pplx-space-b-client depend on \
                 that helper: layers.storage_access checks that edge too. See \
                 crates/tools/archcheck/README.md#layers."
            ),
            at(b, "pplx-space-f ="),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) depends on sqlx, a driver ([rules.layers.storage] \
                 drivers lists it), a normal dependency (optional, so a feature turns it on), but \
                 only stores and storage helpers may: nothing above l30_storage \
                 reaches a database or object storage directly, l10_foundation does only in a \
                 helper that names nothing SPACE-specific, and l20_domain and other \
                 l10_foundation crates hold at most a codec, behind an optional normal \
                 dependency on a codec facade. Fix: move the code that uses it, such as a \
                 codec's impls, into the store that persists these types"
            ),
            at(d, "sqlx = {"),
        ),
        // An optional driver dependency is no codec in l10_foundation either.
        (
            "layers.storage_access.no_crossing",
            format!(
                "{g}: pplx-space-g (l10_foundation) depends on redis, a driver \
                 ([rules.layers.storage] drivers lists it), a normal dependency (optional, so a \
                 feature turns it on), but only stores and storage helpers may"
            ),
            at(g, "redis = {"),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{g}: pplx-space-g (l10_foundation) depends on sqlx, a driver \
                 ([rules.layers.storage] drivers lists it), a normal dependency (optional, so a \
                 feature turns it on)"
            ),
            at(g, "sqlx = {"),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{h}: pplx-space-h (l10_foundation) depends on sqlx, a driver \
                 ([rules.layers.storage] drivers lists it), a normal dependency (optional, so a \
                 feature turns it on)"
            ),
            at(h, "sqlx = {"),
        ),
        (
            "layers.storage_access.no_crossing",
            format!(
                "{old}: pplx-space-old (l10_foundation) depends on sqlx, a driver \
                 ([rules.layers.storage] drivers lists it), a normal dependency, but only \
                 stores and storage helpers may: nothing above l30_storage reaches \
                 a database or object storage directly, l10_foundation does only in a helper \
                 that names nothing SPACE-specific, and l20_domain and other l10_foundation \
                 crates hold at most a codec, behind an optional normal dependency on a codec \
                 facade. Fix one of: [rules.layers.storage] helpers in ARCHITECTURE.toml lists \
                 every storage helper, and a required driver dependency makes pplx-space-old \
                 one, but the list lacks it: if pplx-space-old names nothing SPACE-specific, add \
                 it to helpers; layers.policy_changed reports the change for review. Otherwise \
                 move the code that uses it into a store or a storage helper. See \
                 crates/tools/archcheck/README.md#layers."
            ),
            at(old, "sqlx = \"1\""),
        ),
        // Nor does an app, which goes through an API crate.
        (
            "layers.storage_access.no_crossing",
            format!(
                "{p}: pplx-space-p (l50_app) depends on redis, a driver ([rules.layers.storage] \
                 drivers lists it), a normal dependency, but only stores and storage \
                 helpers may: nothing above l30_storage reaches a database or object storage \
                 directly, l10_foundation does only in a helper that names nothing \
                 SPACE-specific, and l20_domain and other l10_foundation crates hold at most a \
                 codec, behind an optional normal dependency on a codec facade. Fix: an app \
                 reaches state only through the \
                 l40_api crate that owns it: move the code that uses it into that crate, or a \
                 store it uses, and call the API crate. Moving it into a new storage helper does \
                 not let pplx-space-p depend on that helper: layers.storage_access checks that \
                 edge too. See crates/tools/archcheck/README.md#layers."
            ),
            at(p, "redis = \"1\""),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{a}: pplx-space-a (l40_api) enables the `sqlx` feature of pplx-space-g, by \
                 forwarding \"pplx-space-g?/sqlx\" from its own feature `pg`, which turns on its \
                 optional dependency on sqlx, but only stores and storage helpers may \
                 turn on a driver feature, directly or through a feature of an l10_foundation or \
                 l20_domain crate's own that forwards to it. Fix: drop the feature, move the code that needs it, \
                 such as a codec or a client, into a store in l30_storage (which may enable the \
                 feature itself) or a storage helper, and reach the data through that. See \
                 crates/tools/archcheck/README.md#layers."
            ),
            at(a, "pg = ["),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{a}: pplx-space-a (l40_api) enables the `codec` feature of pplx-space-old, \
                 with features = [\"codec\"] on a normal dependency, which reaches sqlx through \
                 pplx-space-g/sqlx"
            ),
            at(a, "pplx-space-old ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{b}: pplx-space-b-client (l40_api) enables the `redis` feature of pplx-space-g, \
                 with features = [\"redis\"] on a normal dependency, which turns on its optional \
                 dependency on redis"
            ),
            at(b, "pplx-space-g ="),
        ),
        // `json` is a driver feature only because turning on `kv` turns on
        // the `redis` it requests.
        (
            "layers.codec_features.no_crossing",
            format!(
                "{b}: pplx-space-b-client (l40_api) enables the `json` feature of pplx-space-k, \
                 with features = [\"json\"] on a normal dependency, which reaches redis through \
                 pplx-space-g/redis"
            ),
            at(b, "pplx-space-k ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{b}: pplx-space-b-client (l40_api) enables the `kv` feature of pplx-space-k, \
                 with features = [\"kv\"] on a normal dependency, which reaches redis through \
                 pplx-space-g/redis"
            ),
            at(b, "pplx-space-k ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) enables the `sqlx` feature of pplx-space-g, with \
                 features = [\"sqlx\"]"
            ),
            at(d, "pplx-space-g ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{p}: pplx-space-p (l50_app) enables the `pg` feature of pplx-space-a, with \
                 features = [\"pg\"] on a normal dependency, which reaches sqlx through \
                 pplx-space-g/sqlx"
            ),
            at(p, "pplx-space-a ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{q}: pplx-space-q (l50_app) enables the `hdb` feature of pplx-space-d, with \
                 features = [\"hdb\"] on a normal dependency, which reaches sqlx through \
                 pplx-space-h/sqlx"
            ),
            at(q, "pplx-space-d ="),
        ),
        (
            "layers.codec_features.no_crossing",
            format!(
                "{q}: pplx-space-q (l50_app) enables the `default` feature of pplx-space-h, \
                 through the default features of a normal dependency, which reaches sqlx through \
                 pplx-space-h/sqlx"
            ),
            at(q, "pplx-space-h ="),
        ),
    ];
    let found = storage_findings(&ctx);
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (*code, message.as_str(), at.as_str()))
        .collect();
    assert_layer_findings("storage", &found, &expected);
    assert!(
        layer_findings(&ctx)
            .iter()
            .all(|(code, _, _)| !code.ends_with("stale_entries")),
        "{:#?}",
        layer_findings(&ctx)
    );

    // A dependency declared in a table of its own is shown on that table's
    // header line.
    let a_client = "crates/l40_api/a/client/Cargo.toml";
    let ws = storage_workspace(
        STORAGE_TABLES,
        vec![(
            a_client,
            format!(
                "{}[dependencies.sqlx]\nversion = \"1\"\n",
                package("pplx-space-a-client")
            ),
        )],
    );
    let header = line_with(
        &fs::read_to_string(ws.path().join(a_client)).unwrap(),
        "[dependencies.sqlx]",
    );
    assert!(header > 1);
    let found: Vec<_> = storage_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(_, message, _)| message.starts_with(&format!("{a_client}: ")))
        .collect();
    assert_eq!(found.len(), 1, "{found:#?}");
    assert_eq!(found[0].0, "layers.storage_access.no_crossing");
    assert!(
        found[0].1.starts_with(&format!(
            "{a_client}: pplx-space-a-client (l40_api) depends on sqlx, a driver \
             ([rules.layers.storage] drivers lists it), a normal dependency,"
        )),
        "{}",
        found[0].1
    );
    assert_eq!(found[0].2, format!("{a_client}:{header}"));

    // Listed, they are tolerated.
    let access = [
        ("pplx-space-a", "pplx-space-conn"),
        ("pplx-space-a", "pplx-space-f"),
        ("pplx-space-a", "sqlx"),
        ("pplx-space-b-client", "pplx-space-f"),
        ("pplx-space-d", "sqlx"),
        ("pplx-space-g", "redis"),
        ("pplx-space-g", "sqlx"),
        ("pplx-space-h", "sqlx"),
        ("pplx-space-old", "sqlx"),
        ("pplx-space-p", "redis"),
    ];
    let codecs = [
        ("pplx-space-a", "pplx-space-g/sqlx"),
        ("pplx-space-a", "pplx-space-old/codec"),
        ("pplx-space-b-client", "pplx-space-g/redis"),
        ("pplx-space-b-client", "pplx-space-k/json"),
        ("pplx-space-b-client", "pplx-space-k/kv"),
        ("pplx-space-d", "pplx-space-g/sqlx"),
        ("pplx-space-p", "pplx-space-a/pg"),
        ("pplx-space-q", "pplx-space-d/hdb"),
        ("pplx-space-q", "pplx-space-h/default"),
    ];
    let ws = storage_workspace(
        STORAGE_TABLES,
        vec![(
            "architecture-baseline.toml",
            storage_baseline(&access, &codecs),
        )],
    );
    let found = storage_findings(&load(ws.path(), None));
    assert!(found.is_empty(), "{found:#?}");

    // Without `default-features` and `hdb`, `q` enables nothing; `d`'s
    // optional dependency on `h` requests no driver feature without
    // `features`, so `hdb` is none. Test support and tools are left out.
    let kept: Vec<(&str, &str)> = codecs
        .iter()
        .copied()
        .filter(|&(from, _)| from != "pplx-space-q")
        .collect();
    let ws = storage_workspace(
        STORAGE_TABLES,
        vec![
            (
                "architecture-baseline.toml",
                storage_baseline(&access, &kept),
            ),
            (
                "crates/l50_app/q/Cargo.toml",
                format!(
                    "{}[dependencies]\npplx-space-h = {{ path = \"../../l10_foundation/h\", \
                     default-features = false }}\n\
                     pplx-space-d = {{ path = \"../../l20_domain/d\", features = [\"hdb\"] }}\n",
                    package("pplx-space-q")
                ),
            ),
            (
                "crates/l20_domain/d/Cargo.toml",
                format!(
                    "{}[features]\nsqlx = [\"dep:sqlx\"]\nhdb = [\"dep:pplx-space-h\"]\n\
                     [dependencies]\nsqlx = {{ version = \"1\", optional = true }}\n\
                     pplx-space-g = {{ path = \"../../l10_foundation/g\", features = \
                     [\"sqlx\"] }}\n\
                     pplx-space-h = {{ path = \"../../l10_foundation/h\", optional = true, \
                     default-features = false }}\n",
                    package("pplx-space-d")
                ),
            ),
        ],
    );
    let found = storage_findings(&load(ws.path(), None));
    assert!(found.is_empty(), "{found:#?}");

    // `helpers` is the full list: with `f` left out, its required `sqlx`
    // makes it a helper the list lacks, and it is no helper, so depending on
    // it reaches no storage.
    let unlisted = STORAGE_TABLES.replace(", \"pplx-space-f\"", "");
    let without_f: Vec<(&str, &str)> = access
        .iter()
        .copied()
        .filter(|&(_, to)| to != "pplx-space-f")
        .collect();
    let ws = storage_workspace(
        &unlisted,
        vec![(
            "architecture-baseline.toml",
            storage_baseline(&without_f, &codecs),
        )],
    );
    let f = "crates/l10_foundation/f/Cargo.toml";
    let message = format!(
        "{f}: pplx-space-f (l10_foundation) depends on sqlx, a driver ([rules.layers.storage] \
         drivers lists it), a normal dependency, but only stores and storage helpers \
         may: nothing above l30_storage reaches a database or object storage directly, \
         l10_foundation does only in a helper that names nothing SPACE-specific, and l20_domain \
         and other l10_foundation crates hold at most a codec, behind an optional normal \
         dependency on a codec facade. Fix one of: [rules.layers.storage] helpers in ARCHITECTURE.toml lists \
         every storage helper, and a required driver dependency makes pplx-space-f one, but the \
         list lacks it: if pplx-space-f names nothing SPACE-specific, add it to helpers; \
         layers.policy_changed reports the change for review. Otherwise move the code that uses \
         it into a store or a storage helper. See crates/tools/archcheck/README.md#layers."
    );
    let ctx = load(ws.path(), None);
    let found = storage_findings(&ctx);
    assert_layer_findings(
        "an unlisted helper",
        &found,
        &[(
            "layers.storage_access.no_crossing",
            &message,
            &format!("{f}:{}", line_with(&manifest(f), "sqlx = \"1\"")),
        )],
    );
    let finding = check(&ctx)
        .into_iter()
        .find(|finding| finding.code() == "layers.storage_access.no_crossing")
        .expect("the finding");
    assert!(finding.mode.is_required());
}

/// An entry that no longer applies is stale, with the reason; so is a
/// `helpers` entry of `[rules.layers.storage]` that does nothing, but not
/// one for a crate without a layer, which `placement` reports.
#[test]
fn layers_storage_stale_entries() {
    let tables = "[rules.layers.unmoved]\nl10_foundation = [\"pplx-space-old\"]\n\
                  [rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n\
                  helpers = [\n  \"pplx-space-conn\",\n  \"pplx-space-d\",\n  \"pplx-space-f\",\n  \
                  \"pplx-space-gone\",\n]\n";
    let access = [
        ("pplx-space-a", "pplx-space-conn"),
        ("pplx-space-a", "pplx-space-f"),
        ("pplx-space-a", "pplx-space-x"),
        ("pplx-space-a", "redis"),
        ("pplx-space-a", "sqlx"),
        ("pplx-space-b-client", "pplx-space-f"),
        ("pplx-space-d", "sqlx"),
        ("pplx-space-g", "redis"),
        ("pplx-space-g", "sqlx"),
        ("pplx-space-gone", "sqlx"),
        ("pplx-space-h", "sqlx"),
        ("pplx-space-old", "sqlx"),
        ("pplx-space-p", "redis"),
        ("pplx-space-s-store", "sqlx"),
    ];
    let codecs = [
        ("pplx-space-a", "nofeature"),
        ("pplx-space-a", "pplx-space-g/sqlx"),
        ("pplx-space-a", "pplx-space-old/codec"),
        ("pplx-space-a", "pplx-space-s-store/kubernetes"),
        ("pplx-space-b-client", "pplx-space-g/redis"),
        ("pplx-space-b-client", "pplx-space-k/json"),
        ("pplx-space-b-client", "pplx-space-k/kv"),
        ("pplx-space-d", "pplx-space-g/serde"),
        ("pplx-space-d", "pplx-space-g/sqlx"),
        ("pplx-space-d", "pplx-space-h/sqlx"),
        ("pplx-space-k", "pplx-space-g/redis"),
        ("pplx-space-p", "pplx-space-a/pg"),
        ("pplx-space-p", "pplx-space-g/sqlx"),
        ("pplx-space-q", "pplx-space-d/hdb"),
        ("pplx-space-q", "pplx-space-h/default"),
    ];
    let baseline = storage_baseline(&access, &codecs);
    let ws = storage_workspace(
        tables,
        vec![("architecture-baseline.toml", baseline.clone())],
    );
    let ctx = load(ws.path(), None);
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let entry = |from: &str, to: &str| {
        let line = baseline
            .lines()
            .position(|line| {
                line.starts_with(&format!("{from:?} = ")) && line.contains(&format!("{to:?}"))
            })
            .expect("the entry is in the baseline");
        format!("architecture-baseline.toml:{}", line + 1)
    };
    let stale = |table: &str, from: &str, to: &str, reason: &str| {
        (
            format!("layers.{table}.stale_entries"),
            format!(
                "{from} -> {to}: is in [layers.{table}] in architecture-baseline.toml, but \
                 {reason}. Remove the entry (cargo arch --write-baseline=layers.{table})."
            ),
            entry(from, to),
        )
    };
    let config_at = |needle: &str| format!("ARCHITECTURE.toml:{}", line_with(&config, needle));
    let expected = vec![
        stale(
            "storage_access",
            "pplx-space-a",
            "pplx-space-x",
            "pplx-space-x is neither a driver in [rules.layers.storage], a storage helper nor a \
             codec facade",
        ),
        stale(
            "storage_access",
            "pplx-space-a",
            "redis",
            "pplx-space-a has no normal or build dependency on redis",
        ),
        stale(
            "storage_access",
            "pplx-space-gone",
            "sqlx",
            "no workspace member is named pplx-space-gone",
        ),
        stale(
            "storage_access",
            "pplx-space-s-store",
            "sqlx",
            "pplx-space-s-store is a store, which may reach storage",
        ),
        stale(
            "codec_features",
            "pplx-space-a",
            "nofeature",
            "nofeature is not <package>/<feature>",
        ),
        stale(
            "codec_features",
            "pplx-space-a",
            "pplx-space-s-store/kubernetes",
            "pplx-space-s-store is a store, whose features are not checked",
        ),
        stale(
            "codec_features",
            "pplx-space-d",
            "pplx-space-g/serde",
            "`serde` of pplx-space-g does not turn on a driver or storage helper",
        ),
        stale(
            "codec_features",
            "pplx-space-d",
            "pplx-space-h/sqlx",
            "pplx-space-d enables it only behind a feature of its own in an l20_domain crate, a \
             codec, whose enabling layers.codec_features checks",
        ),
        stale(
            "codec_features",
            "pplx-space-k",
            "pplx-space-g/redis",
            "pplx-space-k enables it only behind a feature of its own in an l10_foundation \
             crate, a codec, whose enabling layers.codec_features checks",
        ),
        stale(
            "codec_features",
            "pplx-space-p",
            "pplx-space-g/sqlx",
            "pplx-space-p does not enable it",
        ),
    ];
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (code.as_str(), message.as_str(), at.as_str()))
        .collect();
    assert_layer_findings("stale", &storage_findings(&ctx), &expected);

    let config_stale: Vec<(String, String, String)> = layer_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .collect();
    let helper = |package: &str, reason: &str| {
        (
            format!(
                "{package}: is in [rules.layers.storage] helpers in ARCHITECTURE.toml, but \
                 {reason}. Remove it."
            ),
            config_at(&format!("  \"{package}\",")),
        )
    };
    let expected = [
        helper(
            "pplx-space-d",
            "a storage helper is an l10_foundation crate, and its layer is l20_domain",
        ),
        helper("pplx-space-gone", "no workspace member has this name"),
    ];
    let found: Vec<(&str, &str)> = config_stale
        .iter()
        .map(|(_, message, at)| (message.as_str(), at.as_str()))
        .collect();
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(message, at)| (message.as_str(), at.as_str()))
        .collect();
    assert_eq!(found, expected);

    // Without its `unmoved` entry the unmoved crate has no layer: its
    // `helpers` entry is left to `placement`.
    let tables = "[rules.layers.storage]\ndrivers = [\"sqlx\"]\n\
                  helpers = [\"pplx-space-old\"]\n";
    let ctx = load(storage_workspace(tables, Vec::new()).path(), None);
    let codes: Vec<String> = layer_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code == "layers.placement" || code == "layers.stale_entries")
        .map(|(code, _, _)| code)
        .collect();
    assert_eq!(codes, ["layers.placement"], "{:#?}", layer_findings(&ctx));
}

/// The storage tables compare with the base branch's: a base whose layers
/// rule lacks the check is seeded, with advisory findings; one with the
/// check but without the table tolerates nothing; and an entry in the base's
/// table is no new one. `--write-baseline` keeps the entries still in
/// violation and lists the others.
#[test]
fn layers_storage_base_comparison_and_write_baseline() {
    let access = [("pplx-space-a", "sqlx"), ("pplx-space-d", "sqlx")];
    let ws = storage_workspace(
        STORAGE_TABLES,
        vec![("architecture-baseline.toml", storage_baseline(&access, &[]))],
    );
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let without_storage: String = {
        let mut kept = String::new();
        let mut skipping = false;
        for line in config.lines() {
            if line.starts_with('[') {
                skipping = line.starts_with("[rules.layers.storage")
                    || line.starts_with("[rules.layers.codec_features");
            }
            if !skipping {
                kept.push_str(line);
                kept.push('\n');
            }
        }
        kept
    };
    let base = layers_baseline(&[], &[]);
    let new_entries = |architecture: &str, base: &str| {
        let ctx = load_with(ws.path(), Some(base), Some(architecture));
        layer_findings(&ctx)
            .into_iter()
            .filter(|(code, _, _)| code == "layers.storage_access.no_new_entries")
            .map(|(_, message, _)| message)
            .zip(
                check(&ctx)
                    .into_iter()
                    .filter(|finding| finding.code() == "layers.storage_access.no_new_entries")
                    .map(|finding| finding.mode.is_required()),
            )
            .collect::<Vec<_>>()
    };

    let seeded = new_entries(&without_storage, &base);
    assert_eq!(seeded.len(), 2, "{seeded:#?}");
    assert_eq!(
        seeded[0].0,
        "pplx-space-a -> sqlx: is in [layers.storage_access] in architecture-baseline.toml, and \
         the base branch's layers rule has no storage_access check yet, so this pull request \
         seeds the table. Review each entry."
    );
    assert!(seeded.iter().all(|(_, required)| !required));

    let compared = new_entries(&config, &base);
    assert_eq!(compared.len(), 2, "{compared:#?}");
    assert!(
        compared[0].0.starts_with(
            "pplx-space-a -> sqlx: is in [layers.storage_access] in architecture-baseline.toml \
             but not in the base branch's copy"
        ),
        "{compared:#?}"
    );
    assert!(compared.iter().all(|(_, required)| *required));

    let listed = new_entries(&config, &storage_baseline(&access[..1], &[]));
    assert_eq!(listed.len(), 1, "{listed:#?}");
    assert!(
        listed[0].0.starts_with("pplx-space-d -> sqlx: "),
        "{listed:#?}"
    );

    let write = run(ws.path(), &["--write-baseline=layers.storage_access"]);
    assert_eq!(write.code, 0, "{}", write.stderr);
    let not_added: Vec<&str> = write
        .stdout
        .lines()
        .filter(|line| line.starts_with("not added: "))
        .collect();
    let line = |edge: &str| {
        format!(
            "not added: {edge} in [layers.storage_access]; fix the dependency (cargo arch says \
             how): an entry added by hand fails layers.storage_access.no_new_entries, and a \
             crate that has to reach storage for good becomes a store or a storage helper; \
             [rules.layers.storage] helpers lists every helper, and adding one is a policy \
             change, which layers.policy_changed reports"
        )
    };
    // `old`'s required driver dependency makes it a helper the list lacks.
    let lacks = |package: &str| {
        format!(
            "not added: {package} (l10_foundation) -> sqlx in [layers.storage_access]; \
             [rules.layers.storage] helpers lists every storage helper, and this required driver \
             dependency makes {package} one: if it names nothing SPACE-specific, add it to \
             helpers, which layers.policy_changed reports for review; otherwise fix the \
             dependency (cargo arch says how). An entry added by hand fails \
             layers.storage_access.no_new_entries"
        )
    };
    assert_eq!(
        not_added,
        [
            line("pplx-space-a (l40_api) -> pplx-space-conn"),
            line("pplx-space-a (l40_api) -> pplx-space-f"),
            line("pplx-space-b-client (l40_api) -> pplx-space-f"),
            line("pplx-space-g (l10_foundation) -> redis"),
            line("pplx-space-g (l10_foundation) -> sqlx"),
            line("pplx-space-h (l10_foundation) -> sqlx"),
            lacks("pplx-space-old"),
            line("pplx-space-p (l50_app) -> redis"),
        ],
        "{}",
        write.stdout
    );
    let text = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert_eq!(
        generated_table(&text, "layers.storage_access"),
        "[layers.storage_access]\npplx-space-a = [\n  \"sqlx\",\n]\npplx-space-d = [\n  \
         \"sqlx\",\n]\n",
        "{text}"
    );
    assert_eq!(
        generated_table(&text, "layers.codec_features"),
        "[layers.codec_features]\n",
        "{text}"
    );

    // A helper the list lacks is to be listed, not baselined; until it is,
    // depending on it reaches no storage.
    let ws = storage_workspace(
        &STORAGE_TABLES.replace(", \"pplx-space-f\"", ""),
        vec![("architecture-baseline.toml", storage_baseline(&access, &[]))],
    );
    let write = run(ws.path(), &["--write-baseline=layers.storage_access"]);
    assert_eq!(write.code, 0, "{}", write.stderr);
    let not_added: Vec<&str> = write
        .stdout
        .lines()
        .filter(|line| line.starts_with("not added: "))
        .collect();
    assert_eq!(
        not_added,
        [
            line("pplx-space-a (l40_api) -> pplx-space-conn").as_str(),
            "not added: pplx-space-f (l10_foundation) -> sqlx in [layers.storage_access]; \
             [rules.layers.storage] helpers lists every storage helper, and this required driver \
             dependency makes pplx-space-f one: if it names nothing SPACE-specific, add it to \
             helpers, which layers.policy_changed reports for review; otherwise fix the \
             dependency (cargo arch says how). An entry added by hand fails \
             layers.storage_access.no_new_entries",
            &line("pplx-space-g (l10_foundation) -> redis"),
            &line("pplx-space-g (l10_foundation) -> sqlx"),
            &line("pplx-space-h (l10_foundation) -> sqlx"),
            &lacks("pplx-space-old"),
            &line("pplx-space-p (l50_app) -> redis"),
        ],
        "{}",
        write.stdout
    );
}

/// `[rules.layers]` tables for [`layers_codec_facades`]: three drivers, a
/// helper, and a codec facade that may re-export two items of sqlx and one
/// of rusqlite.
const FACADE_TABLES: &str = "[rules.layers.storage]\n\
                             drivers = [\"redis\", \"rusqlite\", \"sqlx\"]\n\
                             helpers = [\"pplx-space-f\"]\n\
                             [rules.layers.storage.codec_facades.\"pplx-space-codec\".exports]\n\
                             rusqlite = [\"types::ToSql\"]\n\
                             sqlx = [\"Type\", \"postgres::PgTypeInfo\"]\n";

/// The shards [`layers_codec_facades`] deals its cases into, each about
/// eight; its `#[values]` lists one more, for the checks after the table.
const CODEC_FACADE_SHARDS: usize = 4;

/// The codec facade's manifest in [`layers_codec_facades`], with `extra`
/// after its dependencies: its library is `src/lib.rs`.
fn facade_manifest(extra: &str) -> String {
    format!(
        "[package]\nname = \"pplx-space-codec\"\n\
         [features]\npostgres = [\"dep:sqlx\"]\nsqlite = [\"dep:rusqlite\"]\n\
         [dependencies]\nsqlx = {{ version = \"1\", optional = true }}\n\
         rusqlite = {{ version = \"1\", optional = true }}\n{extra}"
    )
}

/// The facade's source in [`layers_codec_facades`]: only listed exports, in
/// every form the facade may write them.
const FACADE_LIB: &str = "//! Codec items.\n\n\
                          /* The Postgres ones. */\n\
                          #[cfg(feature = \"postgres\")]\n\
                          pub use sqlx::Type;\n\n\
                          /// sqlx's Postgres items.\n\
                          #[cfg(all(feature = \"postgres\", not(test)))]\n\
                          pub mod postgres {\n    \
                          pub use sqlx::{postgres::{PgTypeInfo,},};\n}\n\n\
                          #[cfg(feature = \"sqlite\")]\n\
                          #[doc = \"rusqlite's items.\"]\n\
                          pub mod sqlite {\n    \
                          pub use rusqlite::types::ToSql; // the trait\n}\n";

/// A Foundation or Domain crate reaches a driver only through an optional
/// normal dependency on a codec facade, a codec behind a feature whose
/// enabling `codec_features` checks; an optional driver dependency, a
/// required or build dependency on a facade, and an API crate's dependency
/// on one are `storage_access` findings. A facade may have optional normal
/// dependencies on drivers, nothing else, and its source may re-export only
/// its listed exports, with no baseline entry to tolerate anything more.
///
/// Each case loads its own workspace, which runs `cargo metadata`, so the
/// cases are dealt by position into [`CODEC_FACADE_SHARDS`] shards, each its
/// own test, and every case, a new one included, lands in exactly one of
/// them. The last shard runs the checks after the table instead.
#[rstest::rstest]
fn layers_codec_facades(#[values(0, 1, 2, 3, 4)] shard: usize) {
    const D: &str = "crates/l20_domain/d/Cargo.toml";
    const G: &str = "crates/l10_foundation/g/Cargo.toml";
    const A: &str = "crates/l40_api/a/server/Cargo.toml";
    const STORE: &str = "crates/l30_storage/s/store/Cargo.toml";
    const FACADE: &str = "crates/l10_foundation/codec/Cargo.toml";
    const LIB: &str = "crates/l10_foundation/codec/src/lib.rs";
    let manifest = |name: &str, body: &str| format!("{}{body}", package(name));
    let file = |path: &str, name: &str, body: &str| (path.to_owned(), manifest(name, body));
    let facade_dependency = |up: &str, extra: &str| {
        format!("pplx-space-codec = {{ path = \"{up}l10_foundation/codec\"{extra} }}\n")
    };
    let lib = |extra: &str| (LIB.to_owned(), format!("{FACADE_LIB}{extra}"));
    // `d`'s codec, against the facade.
    let codec = file(
        D,
        "pplx-space-d",
        &format!(
            "[features]\nsqlx = [\"dep:pplx-space-codec\", \"pplx-space-codec/postgres\"]\n\
             [dependencies]\n{}",
            facade_dependency("../../", ", optional = true")
        ),
    );
    let access = "layers.storage_access.no_crossing";
    let codecs = "layers.codec_features.no_crossing";
    let optional_only = "Fix: a codec facade is a codec's only behind a feature: make \
                         pplx-space-codec an optional normal dependency";
    let source = |reason: &str| {
        format!(
            "{LIB}: pplx-space-codec is a codec facade ([rules.layers.storage] codec_facades \
             lists it), whose source holds only `pub mod` blocks of re-exports and `pub use` \
             items of drivers it depends on, each an export that \
             [rules.layers.storage.codec_facades.\"pplx-space-codec\"] lists, with `cfg` and \
             `doc` attributes and comments, since what it re-exports every codec may use; \
             {reason}. No baseline entry tolerates this."
        )
    };
    // Each case: what it is, its files, and each storage finding as its
    // code, the parts of its message, joined by " … ", and the file it is
    // shown in.
    type Case<'a> = (
        &'a str,
        Vec<(String, String)>,
        Vec<(&'a str, String, &'a str)>,
    );
    let cases: Vec<Case> = vec![
        ("the facade itself", vec![], vec![]),
        (
            "a Domain codec on the facade, and a Domain crate forwarding to it",
            vec![
                codec.clone(),
                file(
                    "crates/l20_domain/e/Cargo.toml",
                    "pplx-space-e",
                    "[features]\nsqlx = [\"pplx-space-d/sqlx\"]\n[dependencies]\n\
                     pplx-space-d = { path = \"../d\" }\n",
                ),
            ],
            vec![],
        ),
        (
            "a Domain codec on the driver",
            vec![file(
                D,
                "pplx-space-d",
                "[features]\nsqlx = [\"dep:sqlx\"]\n[dependencies]\n\
                 sqlx = { version = \"1\", optional = true }\n",
            )],
            vec![(
                access,
                "Fix: depend on pplx-space-codec (optional, behind your codec feature) for \
                 encode/decode impls; anything else belongs in a store"
                    .to_owned(),
                D,
            )],
        ),
        (
            "a Foundation codec on the driver",
            vec![file(
                G,
                "pplx-space-g",
                "[features]\nsqlx = [\"dep:sqlx\"]\n[dependencies]\n\
                 sqlx = { version = \"1\", optional = true }\n",
            )],
            vec![(
                access,
                "Fix one of: depend on pplx-space-codec (optional, behind your codec feature) \
                 for encode/decode impls; if pplx-space-g names nothing SPACE-specific"
                    .to_owned(),
                G,
            )],
        ),
        // No facade exports redis, so none is offered.
        (
            "a Domain crate on a driver no facade exports",
            vec![file(
                D,
                "pplx-space-d",
                "[dependencies]\nredis = { version = \"1\", optional = true }\n",
            )],
            vec![(
                access,
                "Fix: move the code that uses it, such as a codec's impls, into the store"
                    .to_owned(),
                D,
            )],
        ),
        (
            "an optional build-dependency on the facade",
            vec![file(
                D,
                "pplx-space-d",
                &format!(
                    "[features]\nsqlx = [\"dep:pplx-space-codec\"]\n[build-dependencies]\n{}",
                    facade_dependency("../../", ", optional = true")
                ),
            )],
            vec![(access, optional_only.to_owned(), D)],
        ),
        (
            "an optional build-dependency on the driver",
            vec![file(
                G,
                "pplx-space-g",
                "[features]\nsqlx = [\"dep:sqlx\"]\n[build-dependencies]\n\
                 sqlx = { version = \"1\", optional = true }\n",
            )],
            vec![(
                access,
                "pplx-space-g (l10_foundation) depends on sqlx, a driver ([rules.layers.storage] \
                 drivers lists it), a build-dependency (optional"
                    .to_owned(),
                G,
            )],
        ),
        (
            "a required dependency on the facade",
            vec![file(
                D,
                "pplx-space-d",
                &format!("[dependencies]\n{}", facade_dependency("../../", "")),
            )],
            vec![(access, optional_only.to_owned(), D)],
        ),
        (
            "an API crate enabling the facade's driver feature and a Domain codec's",
            vec![
                codec.clone(),
                file(
                    A,
                    "pplx-space-a",
                    &format!(
                        "[dependencies]\n{}\
                         pplx-space-d = {{ path = \"../../../l20_domain/d\", features = \
                         [\"sqlx\"] }}\n",
                        facade_dependency("../../../", ", features = [\"postgres\"]")
                    ),
                ),
            ],
            vec![
                (
                    access,
                    "pplx-space-a (l40_api) depends on pplx-space-codec, a codec facade \
                     ([rules.layers.storage] codec_facades lists it), a normal dependency"
                        .to_owned(),
                    A,
                ),
                (
                    codecs,
                    "pplx-space-a (l40_api) enables the `postgres` feature of pplx-space-codec, \
                     with features = [\"postgres\"] on a normal dependency, which turns on its \
                     optional dependency on sqlx"
                        .to_owned(),
                    A,
                ),
                (
                    codecs,
                    "pplx-space-a (l40_api) enables the `sqlx` feature of pplx-space-d, with \
                     features = [\"sqlx\"] on a normal dependency, which reaches sqlx through \
                     pplx-space-codec/postgres"
                        .to_owned(),
                    A,
                ),
            ],
        ),
        (
            "a store enabling them",
            vec![
                codec.clone(),
                file(
                    STORE,
                    "pplx-space-s-store",
                    &format!(
                        "[dependencies]\n{}\
                         pplx-space-d = {{ path = \"../../../l20_domain/d\", features = \
                         [\"sqlx\"] }}\n",
                        facade_dependency("../../../", ", features = [\"postgres\"]")
                    ),
                ),
            ],
            vec![],
        ),
        (
            "the facade's build-dependency on a driver",
            vec![(
                FACADE.to_owned(),
                facade_manifest(
                    "[build-dependencies]\nredis = { version = \"1\", optional = true }\n",
                ),
            )],
            vec![(
                access,
                "pplx-space-codec (l10_foundation) depends on redis, a driver \
                 ([rules.layers.storage] drivers lists it), a build-dependency (optional … \
                 Fix: a codec facade reaches a driver only through an optional normal \
                 dependency behind its own features, and never becomes a store or a storage \
                 helper: if redis is a driver, make it an optional normal dependency behind \
                 the facade's features; otherwise drop it."
                    .to_owned(),
                FACADE,
            )],
        ),
        // A facade re-exports drivers' items; a helper's are no codec's.
        (
            "the facade's optional dependency on a helper",
            vec![(
                FACADE.to_owned(),
                facade_manifest("pplx-space-f = { path = \"../f\", optional = true }\n"),
            )],
            vec![(
                access,
                "pplx-space-codec (l10_foundation) depends on pplx-space-f, a storage helper \
                 ([rules.layers.storage] helpers lists it), a normal dependency (optional … \
                 Fix: a codec facade reaches a driver only through an optional normal \
                 dependency behind its own features, and never becomes a store or a storage \
                 helper: if pplx-space-f is a driver, make it an optional normal dependency \
                 behind the facade's features; otherwise drop it."
                    .to_owned(),
                FACADE,
            )],
        ),
        (
            "the facade's library elsewhere",
            vec![(
                FACADE.to_owned(),
                facade_manifest("[lib]\npath = \"lib.rs\"\n"),
            )],
            vec![(
                access,
                format!(
                    "{FACADE}: pplx-space-codec is a codec facade ([rules.layers.storage] \
                     codec_facades lists it)"
                ),
                FACADE,
            )],
        ),
        (
            "an unlisted re-export",
            vec![lib("pub use rusqlite::Connection;\n")],
            vec![(
                access,
                source(
                    "it re-exports rusqlite::Connection, which its exports do not list for \
                     rusqlite",
                ),
                LIB,
            )],
        ),
        (
            "an unlisted item in a group",
            vec![lib("pub use sqlx::{Type, Pool};\n")],
            vec![(
                access,
                source("it re-exports sqlx::Pool, which its exports do not list for sqlx"),
                LIB,
            )],
        ),
        (
            "a function",
            vec![lib("pub fn pool() {}\n")],
            vec![(
                access,
                source(
                    "`pub fn pool` at the file's top level is neither a `pub mod` block nor a \
                     `pub use` item",
                ),
                LIB,
            )],
        ),
        (
            "a rename",
            vec![lib("pub use sqlx::Pool as Type;\n")],
            vec![(
                access,
                source("it re-exports sqlx::Pool as `Type`, and a re-export doesn't rename"),
                LIB,
            )],
        ),
        (
            "a glob",
            vec![lib("pub mod all {\n    pub use sqlx::postgres::*;\n}\n")],
            vec![(
                access,
                source("it re-exports sqlx::postgres::*, and a re-export doesn't glob"),
                LIB,
            )],
        ),
        (
            "a `self` in a group",
            vec![lib("pub use sqlx::postgres::{self, PgTypeInfo};\n")],
            vec![(
                access,
                source(
                    "it re-exports sqlx::postgres::self, and a re-export names an item, not \
                     `self`",
                ),
                LIB,
            )],
        ),
        (
            "a re-export of another crate",
            vec![lib("pub use uuid::Uuid;\n")],
            vec![(
                access,
                source("it re-exports from `uuid`, which is no driver it depends on"),
                LIB,
            )],
        ),
        (
            "a re-export of the driver itself",
            vec![lib("pub use sqlx;\n")],
            vec![(
                access,
                source("`pub use sqlx` at the file's top level does not start with `<driver>::`"),
                LIB,
            )],
        ),
        (
            "a re-export from the extern prelude",
            vec![lib("pub use ::sqlx::Type;\n")],
            vec![(
                access,
                source(
                    "`pub use ::sqlx::…` at the file's top level does not start with \
                     `<driver>::`",
                ),
                LIB,
            )],
        ),
        (
            "a renamed driver",
            vec![lib("pub use sqlx as db;\n")],
            vec![(
                access,
                source(
                    "`pub use sqlx as db` at the file's top level does not start with \
                     `<driver>::`",
                ),
                LIB,
            )],
        ),
        (
            "a module in another file",
            vec![lib("pub mod more;\n")],
            vec![(
                access,
                source("`pub mod more;` at the file's top level is no `pub mod` block"),
                LIB,
            )],
        ),
        (
            "a `pub(crate)` re-export in a module",
            vec![lib("pub mod inner {\n    pub(crate) use sqlx::Type;\n}\n")],
            vec![(
                access,
                source(
                    "`pub(crate) use sqlx::…` in `inner` is neither a `pub mod` block nor a \
                     `pub use` item",
                ),
                LIB,
            )],
        ),
        (
            "a macro",
            vec![lib("macro_rules! query {\n    () => {};\n}\n")],
            vec![(
                access,
                source(
                    "`macro_rules! query` at the file's top level is neither a `pub mod` block \
                     nor a `pub use` item",
                ),
                LIB,
            )],
        ),
        (
            "a `cfg_attr`",
            vec![lib("#[cfg_attr(test, doc = \"x\")]\npub use sqlx::Type;\n")],
            vec![(
                access,
                source(
                    "`pub use sqlx::…` at the file's top level has a `cfg_attr` attribute that is \
                     neither `cfg(…)` nor `doc = \"…\"`",
                ),
                LIB,
            )],
        ),
        (
            "a doc that is no string",
            vec![lib(
                "#[doc = include_str!(\"README.md\")]\npub use sqlx::Type;\n",
            )],
            vec![(
                access,
                source(
                    "`pub use sqlx::…` at the file's top level has a `doc` attribute that is neither \
                     `cfg(…)` nor `doc = \"…\"`",
                ),
                LIB,
            )],
        ),
        // rustc ends the raw string at its `"`, so the `pub use sqlx::query`
        // after it is code, and syn reads it as rustc does: a reader that
        // took `\"` for an escape would see it inside a string that ends on
        // the `//` line.
        (
            "a raw string in a cfg",
            vec![lib(
                "#[cfg(all(feature = \"postgres\", not(hide = r\"\\\")))]\n\
                 pub use sqlx::query;\n// \")))]\n#[cfg(feature = \"postgres\")]\n\
                 pub use sqlx::Type;\n",
            )],
            vec![(
                access,
                source("it re-exports sqlx::query, which its exports do not list for sqlx"),
                LIB,
            )],
        ),
        // Its code can name a normal dependency only.
        (
            "a re-export of a build-dependency",
            vec![
                (
                    FACADE.to_owned(),
                    facade_manifest("[build-dependencies]\nredis = \"1\"\n"),
                ),
                lib("pub use redis::Thing;\n"),
            ],
            vec![
                (
                    access,
                    "pplx-space-codec (l10_foundation) depends on redis, a driver \
                     ([rules.layers.storage] drivers lists it), a build-dependency"
                        .to_owned(),
                    FACADE,
                ),
                (
                    access,
                    source("it re-exports from `redis`, which is no driver it depends on"),
                    LIB,
                ),
            ],
        ),
        (
            "a file that doesn't parse",
            vec![lib("pub use sqlx::Type<u8>;\n")],
            vec![(
                access,
                source("it can't be read as Rust: expected `;`"),
                LIB,
            )],
        ),
    ];
    let build = |files: &[(String, String)], tables: &str, baseline: Option<String>| {
        let mut all = vec![
            (FACADE.to_owned(), facade_manifest("")),
            (LIB.to_owned(), FACADE_LIB.to_owned()),
        ];
        all.extend(files.iter().cloned());
        all.extend(baseline.map(|text| ("architecture-baseline.toml".to_owned(), text)));
        Layered {
            extra: &[
                ("crates/l10_foundation/codec", "pplx-space-codec"),
                ("crates/l20_domain/e", "pplx-space-e"),
            ],
            tables,
            files: all
                .iter()
                .map(|(path, text)| (path.as_str(), text.clone()))
                .collect(),
            ..Layered::default()
        }
        .build()
    };
    if shard < CODEC_FACADE_SHARDS {
        let cases = cases.into_iter().skip(shard).step_by(CODEC_FACADE_SHARDS);
        for (name, files, expected) in cases {
            let ws = build(&files, FACADE_TABLES, None);
            let found = storage_findings(&load(ws.path(), None));
            assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
            for ((code, message, at), (want_code, want, path)) in found.iter().zip(&expected) {
                assert_eq!(code, want_code, "{name}: {message}");
                assert!(
                    want.split(" … ").all(|part| message.contains(part)),
                    "{name}: {message}"
                );
                assert!(at.starts_with(&format!("{path}:")), "{name}: {at}");
            }
        }
        return;
    }

    // A source finding takes no baseline entry: one for the facade, as for
    // an edge, leaves it reported, and is stale.
    let baseline = storage_baseline(&[("pplx-space-codec", "sqlx")], &[]);
    let ws = build(
        &[lib("pub fn pool() {}\n")],
        FACADE_TABLES,
        Some(baseline.clone()),
    );
    let codes: Vec<String> = storage_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(code, _, at)| format!("{code} {at}"))
        .collect();
    assert_eq!(
        codes,
        [
            format!(
                "layers.storage_access.stale_entries architecture-baseline.toml:{}",
                line_with(&baseline, "\"pplx-space-codec\" = ")
            ),
            format!("layers.storage_access.no_crossing {LIB}:1"),
        ]
    );

    // An entry for a codec is stale, with the reason.
    let ws = build(
        std::slice::from_ref(&codec),
        FACADE_TABLES,
        Some(storage_baseline(
            &[
                ("pplx-space-codec", "sqlx"),
                ("pplx-space-d", "pplx-space-codec"),
            ],
            &[],
        )),
    );
    let stale: Vec<String> = storage_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(code, message, _)| format!("{code} {message}"))
        .collect();
    assert_eq!(
        stale,
        [
            "layers.storage_access.stale_entries pplx-space-codec -> sqlx: is in \
             [layers.storage_access] in architecture-baseline.toml, but pplx-space-codec is a \
             codec facade, and its dependency on sqlx is optional and normal: a driver \
             feature, whose enabling layers.codec_features checks. Remove the entry (cargo \
             arch --write-baseline=layers.storage_access).",
            "layers.storage_access.stale_entries pplx-space-d -> pplx-space-codec: is in \
             [layers.storage_access] in architecture-baseline.toml, but pplx-space-d's \
             dependency on pplx-space-codec, a codec facade, is optional and normal in an \
             l20_domain crate: a codec behind a feature, whose enabling \
             layers.codec_features checks. Remove the entry (cargo arch \
             --write-baseline=layers.storage_access).",
        ]
    );

    // An export that allows nothing is stale, so the lists only shrink: a
    // path no file re-exports, an empty list and a key for no driver the
    // facade depends on. A driver with an empty list gets no hint to use the
    // facade.
    let tables = "[rules.layers.storage]\ndrivers = [\"redis\", \"rusqlite\", \"sqlx\"]\n\
                  [rules.layers.storage.codec_facades.\"pplx-space-codec\".exports]\n\
                  nodb = [\"Thing\"]\nredis = []\nrusqlite = [\"types::ToSql\"]\n\
                  sqlx = [\n  \"Pool\",\n  \"Type\",\n  \"postgres::PgTypeInfo\",\n]\n";
    let ws = build(
        &[
            (
                FACADE.to_owned(),
                facade_manifest("redis = { version = \"1\", optional = true }\n"),
            ),
            file(
                D,
                "pplx-space-d",
                "[dependencies]\nredis = { version = \"1\", optional = true }\n",
            ),
        ],
        tables,
        None,
    );
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let ctx = load(ws.path(), None);
    let table = "[rules.layers.storage.codec_facades.\"pplx-space-codec\"] exports in \
                 ARCHITECTURE.toml";
    let stale: Vec<(String, String)> = layer_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, at)| (message, at))
        .collect();
    let at = |needle: &str| format!("ARCHITECTURE.toml:{}", line_with(&config, needle));
    assert_eq!(
        stale,
        [
            (
                format!(
                    "pplx-space-codec: {table} has an entry for nodb, but pplx-space-codec has no \
                     normal dependency on nodb that [rules.layers.storage] drivers lists, so it \
                     allows nothing. Remove the entry."
                ),
                at("nodb = "),
            ),
            (
                format!(
                    "pplx-space-codec: {table} lists nothing for redis, which allows nothing. \
                     Remove the entry."
                ),
                at("codec_facades.\"pplx-space-codec\""),
            ),
            (
                format!(
                    "pplx-space-codec: {table} lists sqlx::Pool, but no file of \
                     pplx-space-codec's src/ re-exports it. Remove it."
                ),
                at("  \"Pool\","),
            ),
        ]
    );
    let hint: Vec<String> = storage_findings(&ctx)
        .into_iter()
        .map(|(_, message, _)| message)
        .collect();
    assert_eq!(hint.len(), 1, "{hint:#?}");
    assert!(
        hint[0].starts_with(&format!("{D}: pplx-space-d (l20_domain) depends on redis"))
            && !hint[0].contains("pplx-space-codec"),
        "{}",
        hint[0]
    );

    // With a file it can't read, it can't tell which listed paths no file
    // re-exports, so only the other two are stale.
    let ws = build(
        &[
            (
                FACADE.to_owned(),
                facade_manifest("redis = { version = \"1\", optional = true }\n"),
            ),
            lib("pub fn pool() {}\n"),
        ],
        tables,
        None,
    );
    let unread: Vec<String> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, _)| message)
        .collect();
    assert_eq!(
        unread,
        [stale[0].0.clone(), stale[1].0.clone()],
        "{unread:#?}"
    );

    // Nor does a driver the facade lists but has no normal dependency on.
    let tables = FACADE_TABLES.replace("rusqlite = ", "redis = [\"Thing\"]\nrusqlite = ");
    let ws = build(
        &[file(
            D,
            "pplx-space-d",
            "[dependencies]\nredis = { version = \"1\", optional = true }\n",
        )],
        &tables,
        None,
    );
    let hint: Vec<String> = storage_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(_, message, _)| message)
        .collect();
    assert_eq!(hint.len(), 1, "{hint:#?}");
    assert!(!hint[0].contains("pplx-space-codec"), "{}", hint[0]);

    // --write-baseline's advice keeps a facade a facade: a required driver
    // dependency is no reason to list it in helpers.
    let ws = build(
        &[(FACADE.to_owned(), facade_manifest("redis = \"1\"\n"))],
        FACADE_TABLES,
        None,
    );
    let write = run(ws.path(), &["--write-baseline=layers.storage_access"]);
    assert_eq!(write.code, 0, "{}", write.stderr);
    let not_added: Vec<&str> = write
        .stdout
        .lines()
        .filter(|line| line.starts_with("not added: "))
        .collect();
    assert_eq!(
        not_added,
        [
            "not added: pplx-space-codec (l10_foundation) -> redis in [layers.storage_access]; a \
             codec facade reaches a driver only through an optional normal dependency behind its \
             own features, and never becomes a store or a storage helper: fix the dependency \
             (cargo arch says how). An entry added by hand fails \
             layers.storage_access.no_new_entries"
        ],
        "{}",
        write.stdout
    );

    // A codec_facades entry outside l10_foundation, for a helper or for no
    // crate does nothing.
    let entry_table = |package: &str| {
        format!("[rules.layers.storage.codec_facades.\"{package}\".exports]\nsqlx = []\n")
    };
    let tables = format!(
        "[rules.layers.storage]\ndrivers = [\"sqlx\"]\nhelpers = [\"pplx-space-f\"]\n{}{}{}",
        entry_table("pplx-space-d"),
        entry_table("pplx-space-f"),
        entry_table("pplx-space-gone"),
    );
    let ws = Layered {
        tables: &tables,
        ..Layered::default()
    }
    .build();
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let stale: Vec<(String, String)> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, at)| (message, at))
        .collect();
    let entry = |package: &str, reason: &str| {
        (
            format!(
                "{package}: is in [rules.layers.storage] codec_facades in ARCHITECTURE.toml, but \
                 {reason}. Remove it."
            ),
            format!(
                "ARCHITECTURE.toml:{}",
                line_with(&config, &format!("codec_facades.\"{package}\""))
            ),
        )
    };
    assert_eq!(
        stale,
        [
            entry(
                "pplx-space-d",
                "a codec facade is an l10_foundation crate, and its layer is l20_domain"
            ),
            entry(
                "pplx-space-f",
                "helpers lists it too, and a storage helper may reach storage already"
            ),
            entry("pplx-space-gone", "no workspace member has this name"),
        ]
    );
}

/// `[rules.layers.storage]` needs at least one driver, and lists each
/// package once.
#[test]
fn layers_storage_configuration_errors() {
    for (storage, error) in [
        (
            "[rules.layers.storage]\ndrivers = []\n",
            "drivers must list at least one package",
        ),
        (
            "[rules.layers.storage]\ndrivers = [\"sqlx\", \"sqlx\"]\n",
            "\"sqlx\" is listed twice",
        ),
        (
            "[rules.layers.storage]\ndrivers = [\"sqlx\"]\nhelpers = [\"x\", \"x\"]\n",
            "\"x\" is listed twice",
        ),
        (
            "[rules.layers.storage]\ndrivers = [\"sqlx\"]\nowners = []\n",
            "unknown field `owners`",
        ),
    ] {
        let ws = Layered {
            files: vec![("ARCHITECTURE.toml", layers_config(storage, "required"))],
            ..Layered::default()
        }
        .build();
        let checked = run(ws.path(), &[]);
        assert_eq!(checked.code, 2, "{storage}: {}", checked.stdout);
        assert!(
            checked.stderr.contains(error),
            "{storage}: {}",
            checked.stderr
        );
    }
    // Without the table, the layers rule's configuration is incomplete.
    let ws = Layered {
        files: vec![(
            "ARCHITECTURE.toml",
            layers_config("", "required").replace(STORAGE, ""),
        )],
        ..Layered::default()
    }
    .build();
    let checked = run(ws.path(), &[]);
    assert_eq!(checked.code, 2, "{}", checked.stdout);
    assert!(
        checked.stderr.contains("missing field `storage`"),
        "{}",
        checked.stderr
    );
}

const DOMAIN_EXTRA: [(&str, &str); 4] = [
    ("crates/l20_domain/m", "pplx-space-m"),
    ("crates/l20_domain/w/protocol", "pplx-space-w-protocol"),
    ("crates/l20_domain/wire", "pplx-space-wire"),
    ("crates/libs/old", "pplx-space-old"),
];

/// `[rules.layers]` tables for [`domain_workspace`].
const DOMAIN_TABLES: &str = "[rules.layers]\nprotocols = [\"pplx-space-wire\"]\n\
                             [rules.layers.unmoved]\nl20_domain = [\"pplx-space-old\"]\n\
                             [rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n\
                             [rules.layers.domain_fences]\nruntime = [\"tokio\"]\n\
                             http = [\"hyper\", \"reqwest\"]\nkube = [\"kube\"]\n";

/// A layered workspace whose Domain manifests reach fenced packages and
/// protocols in every way the Domain checks tell apart, with `tables` as
/// `[rules.layers]`'s and `files` written over the rest:
///
/// - `d`, a model, depends on `tokio`, on `hyper` (optional) and `reqwest`
///   (a build-dependency), and on `sqlx`, a driver, and `aws-lc-rs`, which
///   no family lists; and on the protocols `w-protocol`, by its name, and
///   `wire` (a build-dependency), which `protocols` lists;
/// - `m`, a model, dev-depends on `tokio` and `w-protocol`, and depends on
///   the model `d`;
/// - `w-protocol` depends on `tokio` for one target, and on `d` and `wire`;
/// - `old`, an unmoved model, depends on `kube` (optional) and `wire`;
/// - `a` (API) depends on `tokio` and `w-protocol`.
fn domain_workspace(tables: &str, files: Vec<(&str, String)>) -> TempDir {
    let manifest = |name: &str, body: &str| format!("{}{body}", package(name));
    let mut all: Vec<(&str, String)> = vec![
        ("ARCHITECTURE.toml", layers_config(tables, "required")),
        (
            "crates/l20_domain/d/Cargo.toml",
            manifest(
                "pplx-space-d",
                "[dependencies]\ntokio = \"1\"\nhyper = { version = \"1\", optional = true }\n\
                 sqlx = \"1\"\naws-lc-rs = \"1\"\n\
                 pplx-space-w-protocol = { path = \"../w/protocol\" }\n\
                 [build-dependencies]\nreqwest = \"1\"\n\
                 pplx-space-wire = { path = \"../wire\" }\n",
            ),
        ),
        (
            "crates/l20_domain/d/src/lib.rs",
            "use tokio::sync::Mutex;\nuse pplx_space_w_protocol::v1::Thing;\n".to_owned(),
        ),
        (
            "crates/l20_domain/m/Cargo.toml",
            manifest(
                "pplx-space-m",
                "[dependencies]\npplx-space-d = { path = \"../d\" }\n\
                 [dev-dependencies]\ntokio = \"1\"\n\
                 pplx-space-w-protocol = { path = \"../w/protocol\" }\n",
            ),
        ),
        (
            "crates/l20_domain/w/protocol/Cargo.toml",
            manifest(
                "pplx-space-w-protocol",
                "[dependencies]\npplx-space-d = { path = \"../../d\" }\n\
                 pplx-space-wire = { path = \"../../wire\" }\n\
                 [target.'cfg(unix)'.dependencies]\ntokio = \"1\"\n",
            ),
        ),
        (
            "crates/libs/old/Cargo.toml",
            manifest(
                "pplx-space-old",
                "[dependencies]\nkube = { version = \"1\", optional = true }\n\
                 pplx-space-wire = { path = \"../../l20_domain/wire\" }\n",
            ),
        ),
        (
            "crates/l40_api/a/server/Cargo.toml",
            manifest(
                "pplx-space-a",
                "[dependencies]\ntokio = \"1\"\n\
                 pplx-space-w-protocol = { path = \"../../../l20_domain/w/protocol\" }\n",
            ),
        ),
    ];
    all.extend(files);
    Layered {
        extra: &DOMAIN_EXTRA,
        tables,
        files: all,
        ..Layered::default()
    }
    .build()
}

/// A baseline of [`layers_baseline`] without edges, plus the Domain checks'
/// tables with these `(from, to)` entries, each package's on one line.
fn domain_baseline(dependencies: &[(&str, &str)], model_protocol: &[(&str, &str)]) -> String {
    let table = |name: &str, edges: &[(&str, &str)]| {
        let mut grouped: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for (from, to) in edges {
            grouped.entry(from).or_default().push(format!("{to:?}"));
        }
        let mut text = format!("[layers.{name}]\n");
        for (from, to) in grouped {
            text.push_str(&format!("{from:?} = [{}]\n", to.join(", ")));
        }
        text
    };
    layers_baseline(&[], &[]).replace(
        "[crate_names]\n",
        &format!(
            "{}{}[crate_names]\n",
            table("domain_dependencies", dependencies),
            table("model_protocol", model_protocol)
        ),
    )
}

/// The `domain_dependencies` and `model_protocol` findings, as `(code,
/// message, location)`.
fn domain_findings(ctx: &Context) -> Vec<(String, String, String)> {
    layer_findings(ctx)
        .into_iter()
        .filter(|(code, _, _)| {
            code.starts_with("layers.domain_dependencies.")
                || code.starts_with("layers.model_protocol.")
        })
        .collect()
}

/// The edges [`domain_workspace`] has against the Domain checks.
const DOMAIN_DEPENDENCIES: [(&str, &str); 5] = [
    ("pplx-space-d", "hyper"),
    ("pplx-space-d", "reqwest"),
    ("pplx-space-d", "tokio"),
    ("pplx-space-old", "kube"),
    ("pplx-space-w-protocol", "tokio"),
];
const MODEL_PROTOCOL: [(&str, &str); 3] = [
    ("pplx-space-d", "pplx-space-w-protocol"),
    ("pplx-space-d", "pplx-space-wire"),
    ("pplx-space-old", "pplx-space-wire"),
];

/// No Domain crate has a normal or build dependency on a fenced package,
/// and no model one on a protocol; each finding is on the manifest line
/// that declares it, says why and how to fix it. Drivers are left to
/// storage_access, unmoved crates are checked, and dev-dependencies and
/// crates outside Domain are not.
#[test]
fn layers_domain_checks() {
    let ws = domain_workspace(DOMAIN_TABLES, Vec::new());
    let ctx = load(ws.path(), None);
    let manifest = |path: &str| fs::read_to_string(ws.path().join(path)).unwrap();
    let at = |path: &str, needle: &str| format!("{path}:{}", line_with(&manifest(path), needle));
    let d = "crates/l20_domain/d/Cargo.toml";
    let old = "crates/libs/old/Cargo.toml";
    let w = "crates/l20_domain/w/protocol/Cargo.toml";
    let expected = [
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) depends on hyper, which \
                 [rules.layers.domain_fences] http lists, a normal dependency (optional, so a \
                 feature turns it on), but l20_domain crates do no I/O"
            ),
            at(d, "hyper ="),
        ),
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) depends on reqwest, which \
                 [rules.layers.domain_fences] http lists, a build-dependency, but"
            ),
            at(d, "reqwest ="),
        ),
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) depends on tokio, which \
                 [rules.layers.domain_fences] runtime lists, a normal dependency, but l20_domain \
                 crates do no I/O, and domain_fences lists the packages that do it, such as async \
                 runtimes, HTTP clients, cloud SDKs and Kubernetes clients. Fix one of: move the \
                 code that uses it (tokio::sync::Mutex) into the l40_api crate that does the \
                 I/O, or into an l10_foundation mechanism that names nothing SPACE-specific, and \
                 have pplx-space-d take plain values or define a trait for it; or, if \
                 pplx-space-d is not Domain code, move it to its layer. See \
                 crates/tools/archcheck/README.md#layers."
            ),
            at(d, "tokio ="),
        ),
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{old}: pplx-space-old (l20_domain) depends on kube, which \
                 [rules.layers.domain_fences] kube lists, a normal dependency (optional"
            ),
            at(old, "kube ="),
        ),
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{w}: pplx-space-w-protocol (l20_domain) depends on tokio, which \
                 [rules.layers.domain_fences] runtime lists, a normal dependency, for target \
                 cfg(unix), but"
            ),
            at(w, "tokio ="),
        ),
        (
            "layers.model_protocol.no_crossing",
            format!(
                "{d}: pplx-space-d (a model in l20_domain) depends on pplx-space-w-protocol (a \
                 protocol: its name ends in -protocol), a normal dependency, but a model never \
                 depends on a protocol: protocols hold wire schemas and convert between them and \
                 the models, so the edge goes the other way. Fix one of: move what pplx-space-d \
                 uses (pplx_space_w_protocol::v1::Thing) into a model, and have \
                 pplx-space-w-protocol convert to it; or, if pplx-space-d holds wire code too, \
                 split that into a protocol crate (named *-protocol), which may depend on both. \
                 See crates/tools/archcheck/README.md#layers."
            ),
            at(d, "pplx-space-w-protocol ="),
        ),
        (
            "layers.model_protocol.no_crossing",
            format!(
                "{d}: pplx-space-d (a model in l20_domain) depends on pplx-space-wire (a \
                 protocol: [rules.layers] protocols lists it), a build-dependency, but"
            ),
            at(d, "pplx-space-wire ="),
        ),
        (
            "layers.model_protocol.no_crossing",
            format!("{old}: pplx-space-old (a model in l20_domain) depends on pplx-space-wire"),
            at(old, "pplx-space-wire ="),
        ),
    ];
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (*code, message.as_str(), at.as_str()))
        .collect();
    assert_layer_findings("domain", &domain_findings(&ctx), &expected);
    // The driver is storage_access's, not domain_dependencies'.
    assert!(
        layer_findings(&ctx).iter().any(|(code, message, _)| {
            code == "layers.storage_access.no_crossing" && message.contains("depends on sqlx")
        }),
        "{:#?}",
        layer_findings(&ctx)
    );

    // Listed, they are tolerated.
    let ws = domain_workspace(
        DOMAIN_TABLES,
        vec![(
            "architecture-baseline.toml",
            domain_baseline(&DOMAIN_DEPENDENCIES, &MODEL_PROTOCOL),
        )],
    );
    let found = domain_findings(&load(ws.path(), None));
    assert!(found.is_empty(), "{found:#?}");

    // Without its `protocols` entry, `wire` is a model, and depending on it
    // is no finding.
    let ws = domain_workspace(
        &DOMAIN_TABLES.replace("[\"pplx-space-wire\"]", "[]"),
        vec![(
            "architecture-baseline.toml",
            domain_baseline(&DOMAIN_DEPENDENCIES, &[]),
        )],
    );
    let found: Vec<String> = domain_findings(&load(ws.path(), None))
        .into_iter()
        .map(|(code, _, _)| code)
        .collect();
    assert_eq!(found, ["layers.model_protocol.no_crossing"], "{found:#?}");
}

/// A crate whose name ends in `-proto` is a protocol.
#[test]
fn layers_domain_proto_names() {
    let extra = [
        ("crates/l20_domain/m", "pplx-space-m"),
        ("crates/l20_domain/x/proto", "pplx-space-x-proto"),
    ];
    let dependencies = [
        ("pplx-space-m", "dependencies", "pplx-space-x-proto"),
        ("pplx-space-x-proto", "dependencies", "pplx-space-d"),
    ];
    let ws = Layered {
        extra: &extra,
        dependencies: &dependencies,
        ..Layered::default()
    }
    .build();
    let found = domain_findings(&load(ws.path(), None));
    assert_layer_findings(
        "proto",
        &found,
        &[(
            "layers.model_protocol.no_crossing",
            "crates/l20_domain/m/Cargo.toml: pplx-space-m (a model in l20_domain) depends on \
             pplx-space-x-proto (a protocol: its name ends in -proto), a normal dependency",
            "crates/l20_domain/m/Cargo.toml:6",
        )],
    );
}

/// An entry that no longer applies is stale, with the reason; so is a
/// `protocols` entry that is no Domain crate or a protocol by its name, and
/// a `domain_fences` package that storage_access checks.
#[test]
fn layers_domain_stale_entries() {
    let tables = "[rules.layers]\nprotocols = [\n  \"pplx-space-a\",\n  \"pplx-space-gone\",\n  \
                  \"pplx-space-w-protocol\",\n  \"pplx-space-wire\",\n]\n\
                  [rules.layers.unmoved]\nl20_domain = [\"pplx-space-old\"]\n\
                  [rules.layers.storage]\ndrivers = [\"redis\", \"sqlx\"]\n\
                  [rules.layers.domain_fences]\nruntime = [\"tokio\"]\n\
                  http = [\"hyper\", \"reqwest\"]\nkube = [\"kube\"]\ndb = [\"sqlx\"]\n";
    let dependencies = [
        ("pplx-space-a", "tokio"),
        ("pplx-space-d", "aws-lc-rs"),
        ("pplx-space-d", "sqlx"),
        ("pplx-space-gone", "tokio"),
        ("pplx-space-m", "tokio"),
    ];
    let model_protocol = [
        ("pplx-space-m", "pplx-space-d"),
        ("pplx-space-m", "pplx-space-gone"),
        ("pplx-space-m", "pplx-space-w-protocol"),
        ("pplx-space-w-protocol", "pplx-space-wire"),
    ];
    let baseline = domain_baseline(&dependencies, &model_protocol);
    let ws = domain_workspace(
        tables,
        vec![("architecture-baseline.toml", baseline.clone())],
    );
    let ctx = load(ws.path(), None);
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let entry = |from: &str, to: &str| {
        let line = baseline
            .lines()
            .position(|line| {
                line.starts_with(&format!("{from:?} = ")) && line.contains(&format!("{to:?}"))
            })
            .expect("the entry is in the baseline");
        format!("architecture-baseline.toml:{}", line + 1)
    };
    let stale = |table: &str, from: &str, to: &str, reason: &str| {
        (
            format!("layers.{table}.stale_entries"),
            format!(
                "{from} -> {to}: is in [layers.{table}] in architecture-baseline.toml, but \
                 {reason}. Remove the entry (cargo arch --write-baseline=layers.{table})."
            ),
            entry(from, to),
        )
    };
    let expected = vec![
        stale(
            "domain_dependencies",
            "pplx-space-a",
            "tokio",
            "pplx-space-a is not in l20_domain",
        ),
        stale(
            "domain_dependencies",
            "pplx-space-d",
            "aws-lc-rs",
            "aws-lc-rs is not fenced: no [rules.layers.domain_fences] family lists it, and it \
             is no l10_foundation crate with a required dependency on a fenced package",
        ),
        stale(
            "domain_dependencies",
            "pplx-space-d",
            "sqlx",
            "sqlx is a driver or a storage helper, which layers.storage_access checks instead",
        ),
        stale(
            "domain_dependencies",
            "pplx-space-gone",
            "tokio",
            "no workspace member is named pplx-space-gone",
        ),
        stale(
            "domain_dependencies",
            "pplx-space-m",
            "tokio",
            "pplx-space-m has no normal or build dependency on tokio",
        ),
        stale(
            "model_protocol",
            "pplx-space-m",
            "pplx-space-d",
            "pplx-space-d is not a protocol",
        ),
        stale(
            "model_protocol",
            "pplx-space-m",
            "pplx-space-gone",
            "no workspace member is named pplx-space-gone",
        ),
        stale(
            "model_protocol",
            "pplx-space-m",
            "pplx-space-w-protocol",
            "pplx-space-m has no normal or build dependency on pplx-space-w-protocol",
        ),
        stale(
            "model_protocol",
            "pplx-space-w-protocol",
            "pplx-space-wire",
            "pplx-space-w-protocol is a protocol, which may depend on protocols",
        ),
    ];
    let found: Vec<_> = domain_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code.ends_with(".stale_entries"))
        .collect();
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (code.as_str(), message.as_str(), at.as_str()))
        .collect();
    assert_layer_findings("stale", &found, &expected);

    let config_at = |needle: &str| format!("ARCHITECTURE.toml:{}", line_with(&config, needle));
    let protocol = |package: &str, reason: &str| {
        (
            format!(
                "{package}: is in [rules.layers] protocols in ARCHITECTURE.toml, but {reason}. \
                 Remove it."
            ),
            config_at(&format!("  \"{package}\",")),
        )
    };
    let expected = [
        protocol(
            "pplx-space-a",
            "a protocol is an l20_domain crate, and its layer is l40_api",
        ),
        protocol("pplx-space-gone", "no workspace member has this name"),
        protocol(
            "pplx-space-w-protocol",
            "its name ends in -protocol, which makes it a protocol",
        ),
        (
            "sqlx: is in [rules.layers.domain_fences] in ARCHITECTURE.toml, but it is a driver \
             or a storage helper, whose dependents in l20_domain layers.storage_access reports. \
             Remove it."
                .to_owned(),
            config_at("db = "),
        ),
    ];
    let found: Vec<(String, String)> = layer_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, at)| (message, at))
        .collect();
    assert_eq!(found, expected);
}

/// A Domain checks' baseline entry from a test-fixtures crate in l20_domain
/// is stale: the Domain checks leave it out, as test support.
#[test]
fn layers_domain_stale_entry_from_a_test_fixtures_crate() {
    const DF: &str = "pplx-space-d-test-fixtures";
    let baseline = domain_baseline(&[(DF, "tokio")], &[(DF, "pplx-space-d")]);
    let ws = Layered {
        extra: &[("crates/l20_domain/d/test/fixtures", DF)],
        dependencies: &[(DF, "dependencies", "pplx-space-d")],
        tables: DOMAIN_TABLES,
        files: vec![("architecture-baseline.toml", baseline.clone())],
    }
    .build();
    let entry = |table: &str| {
        let line = baseline
            .lines()
            .skip_while(|line| *line != format!("[layers.{table}]"))
            .position(|line| line.starts_with(&format!("{DF:?} = ")))
            .expect("the entry is in the baseline");
        let header = line_with(&baseline, &format!("[layers.{table}]"));
        format!("architecture-baseline.toml:{}", header + line)
    };
    let stale = |table: &str| {
        (
            format!("layers.{table}.stale_entries"),
            format!(
                "{DF} -> {}: is in [layers.{table}] in architecture-baseline.toml, but the Domain \
                 checks leave {DF} out: it is a test-fixtures crate (named *-test-fixtures in \
                 crates/l20_domain), which is test support. Remove the entry (cargo arch \
                 --write-baseline=layers.{table}).",
                if table == "model_protocol" {
                    "pplx-space-d"
                } else {
                    "tokio"
                }
            ),
            entry(table),
        )
    };
    let found: Vec<_> = domain_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(code, _, _)| code.ends_with(".stale_entries"))
        .collect();
    let expected = [stale("domain_dependencies"), stale("model_protocol")];
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (code.as_str(), message.as_str(), at.as_str()))
        .collect();
    assert_layer_findings("stale", &found, &expected);
}

/// An l10_foundation crate with a required dependency on a fenced package
/// is fenced under its family, to a fixpoint, and the
/// finding names the dependency; one with an optional dependency only is
/// not, but can be listed. A listed crate that its dependencies fence is a
/// stale entry; a `protocols` entry for a crate without a layer is not,
/// since placement reports the crate.
#[test]
fn layers_domain_fences_derive_foundation_crates() {
    let extra = [
        ("crates/l10_foundation/o", "pplx-space-o"),
        ("crates/libs/old", "pplx-space-old"),
        ("crates/libs/stray", "pplx-space-stray"),
    ];
    let tables = "[rules.layers]\nprotocols = [\"pplx-space-stray\"]\n\
                  [rules.layers.unmoved]\nl10_foundation = [\"pplx-space-old\"]\n\
                  [rules.layers.storage]\ndrivers = [\"sqlx\"]\n\
                  [rules.layers.domain_fences]\nruntime = [\"tokio\"]\n\
                  http = [\"hyper\", \"pplx-space-g\", \"pplx-space-o\", \"reqwest\"]\n";
    let manifest = |name: &str, body: &str| format!("{}{body}", package(name));
    let ws = Layered {
        extra: &extra,
        tables,
        files: vec![
            (
                "crates/l10_foundation/f/Cargo.toml",
                manifest(
                    "pplx-space-f",
                    "[dependencies]\ntokio = \"1\"\nhyper = \"1\"\n",
                ),
            ),
            (
                "crates/l10_foundation/g/Cargo.toml",
                manifest(
                    "pplx-space-g",
                    "[dependencies]\nreqwest = { version = \"1\", optional = true }\n\
                     pplx-space-f = { path = \"../f\" }\n",
                ),
            ),
            (
                "crates/l10_foundation/o/Cargo.toml",
                manifest(
                    "pplx-space-o",
                    "[dependencies]\ntokio = { version = \"1\", optional = true }\n",
                ),
            ),
            (
                "crates/libs/old/Cargo.toml",
                manifest("pplx-space-old", "[dependencies]\ntokio = \"1\"\n"),
            ),
            (
                "crates/l20_domain/d/Cargo.toml",
                manifest(
                    "pplx-space-d",
                    "[dependencies]\npplx-space-f = { path = \"../../l10_foundation/f\" }\n\
                     pplx-space-g = { path = \"../../l10_foundation/g\" }\n\
                     pplx-space-o = { path = \"../../l10_foundation/o\" }\n\
                     pplx-space-old = { path = \"../../libs/old\" }\n",
                ),
            ),
            (
                "crates/l20_domain/d/src/lib.rs",
                "use pplx_space_g::Pool;\n".to_owned(),
            ),
        ],
        ..Layered::default()
    }
    .build();
    let ctx = load(ws.path(), None);
    let d = "crates/l20_domain/d/Cargo.toml";
    let text = fs::read_to_string(ws.path().join(d)).unwrap();
    let at = |needle: &str| format!("{d}:{}", line_with(&text, needle));
    let fenced = |to: &str, why: &str| {
        (
            "layers.domain_dependencies.no_crossing",
            format!(
                "{d}: pplx-space-d (l20_domain) depends on {to}, {why}, a normal dependency, but"
            ),
            at(&format!("{to} =")),
        )
    };
    let expected = [
        fenced(
            "pplx-space-f",
            "an l10_foundation crate whose required dependency on tokio fences it under \
             [rules.layers.domain_fences] runtime",
        ),
        fenced(
            "pplx-space-g",
            "an l10_foundation crate whose required dependency on pplx-space-f fences it under \
             [rules.layers.domain_fences] runtime",
        ),
        fenced(
            "pplx-space-o",
            "which [rules.layers.domain_fences] http lists",
        ),
        fenced(
            "pplx-space-old",
            "an l10_foundation crate whose required dependency on tokio fences it under \
             [rules.layers.domain_fences] runtime",
        ),
    ];
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(code, message, at)| (*code, message.as_str(), at.as_str()))
        .collect();
    let found = domain_findings(&ctx);
    assert_layer_findings("derived", &found, &expected);
    assert!(found[1].1.contains("(pplx_space_g::Pool)"), "{found:#?}");

    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let stale: Vec<(String, String)> = layer_findings(&ctx)
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries")
        .map(|(_, message, at)| (message, at))
        .collect();
    assert_eq!(
        stale,
        [(
            "pplx-space-g: is in [rules.layers.domain_fences] in ARCHITECTURE.toml, but its \
             required dependency on pplx-space-f fences it already, under runtime. Remove it."
                .to_owned(),
            format!("ARCHITECTURE.toml:{}", line_with(&config, "http = ")),
        )]
    );
    assert!(
        layer_findings(&ctx).iter().any(|(code, message, _)| {
            code == "layers.placement" && message.contains("pplx-space-stray")
        }),
        "{:#?}",
        layer_findings(&ctx)
    );
}

/// The Domain tables compare with the base branch's: a base whose layers
/// rule lacks the check is seeded, with advisory findings, and one with the
/// check but without the table tolerates nothing. `--write-baseline` keeps
/// the entries still in violation and lists the others.
#[test]
fn layers_domain_base_comparison_and_write_baseline() {
    let listed = [("pplx-space-d", "tokio"), ("pplx-space-m", "tokio")];
    let ws = domain_workspace(
        DOMAIN_TABLES,
        vec![(
            "architecture-baseline.toml",
            domain_baseline(&listed, &MODEL_PROTOCOL[..1]),
        )],
    );
    let config = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let mut without_domain = String::new();
    let mut skipping = false;
    for line in config.lines() {
        if line.starts_with('[') {
            skipping = line.starts_with("[rules.layers.domain_dependencies")
                || line.starts_with("[rules.layers.model_protocol");
        }
        if !skipping {
            without_domain.push_str(line);
            without_domain.push('\n');
        }
    }
    let base = layers_baseline(&[], &[]);
    let new_entries = |architecture: &str| {
        let ctx = load_with(ws.path(), Some(&base), Some(architecture));
        check(&ctx)
            .into_iter()
            .filter(|finding| finding.behaviour == "no_new_entries")
            .map(|finding| (finding.message(), finding.mode.is_required()))
            .collect::<Vec<_>>()
    };

    let seeded = new_entries(&without_domain);
    assert_eq!(seeded.len(), 3, "{seeded:#?}");
    assert_eq!(
        seeded[0].0,
        "pplx-space-d -> tokio: is in [layers.domain_dependencies] in \
         architecture-baseline.toml, and the base branch's layers rule has no \
         domain_dependencies check yet, so this pull request seeds the table. Review each entry."
    );
    assert!(
        seeded[2].0.starts_with(
            "pplx-space-d -> pplx-space-w-protocol: is in [layers.model_protocol] in \
             architecture-baseline.toml, and the base branch's layers rule has no model_protocol \
             check yet"
        ),
        "{seeded:#?}"
    );
    assert!(seeded.iter().all(|(_, required)| !required));

    let compared = new_entries(&config);
    assert_eq!(compared.len(), 3, "{compared:#?}");
    assert!(
        compared[0].0.starts_with(
            "pplx-space-d -> tokio: is in [layers.domain_dependencies] in \
             architecture-baseline.toml but not in the base branch's copy"
        ),
        "{compared:#?}"
    );
    assert!(compared.iter().all(|(_, required)| *required));

    let write = run(ws.path(), &["--write-baseline=layers.domain_dependencies"]);
    assert_eq!(write.code, 0, "{}", write.stderr);
    let not_added: Vec<&str> = write
        .stdout
        .lines()
        .filter(|line| line.starts_with("not added: "))
        .collect();
    assert_eq!(
        not_added,
        [
            "not added: pplx-space-d (l20_domain) -> hyper (http) in \
             [layers.domain_dependencies]; fix the dependency (cargo arch says how): an entry \
             added by hand fails layers.domain_dependencies.no_new_entries, and a Domain crate \
             that needs the package for good is not Domain code and moves to its layer's \
             directory, a move reviewed in the diff",
            "not added: pplx-space-d (l20_domain) -> reqwest (http) in \
             [layers.domain_dependencies]; fix the dependency (cargo arch says how): an entry \
             added by hand fails layers.domain_dependencies.no_new_entries, and a Domain crate \
             that needs the package for good is not Domain code and moves to its layer's \
             directory, a move reviewed in the diff",
            "not added: pplx-space-old (l20_domain) -> kube (kube) in \
             [layers.domain_dependencies]; fix the dependency (cargo arch says how): an entry \
             added by hand fails layers.domain_dependencies.no_new_entries, and a Domain crate \
             that needs the package for good is not Domain code and moves to its layer's \
             directory, a move reviewed in the diff",
            "not added: pplx-space-w-protocol (l20_domain) -> tokio (runtime) in \
             [layers.domain_dependencies]; fix the dependency (cargo arch says how): an entry \
             added by hand fails layers.domain_dependencies.no_new_entries, and a Domain crate \
             that needs the package for good is not Domain code and moves to its layer's \
             directory, a move reviewed in the diff",
        ],
        "{}",
        write.stdout
    );
    let text = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert_eq!(
        generated_table(&text, "layers.domain_dependencies"),
        "[layers.domain_dependencies]\npplx-space-d = [\n  \"tokio\",\n]\n",
        "{text}"
    );
    assert_eq!(
        generated_table(&text, "layers.model_protocol"),
        "[layers.model_protocol]\npplx-space-d = [\n  \"pplx-space-w-protocol\",\n]\n",
        "{text}"
    );
}

/// `[rules.layers.state]` and `[rules.layers.unowned]`: `db/common` applied
/// to `svc`, every check required except `pending`, which is advisory.
const STATE: &str = "[rules.layers.state.shared_catalogs]\ncommon = [\"svc\"]\n\
                     [rules.layers.state.declarations]\nmode = \"required\"\n\
                     [rules.layers.state.owners]\nmode = \"required\"\n\
                     [rules.layers.state.writes]\nmode = \"required\"\n\
                     [rules.layers.state.pending]\nmode = \"advisory\"\n\
                     [rules.layers.unowned.no_crossing]\nmode = \"required\"\n\
                     [rules.layers.unowned.no_new_entries]\nmode = \"required\"\n\
                     [rules.layers.unowned.stale_entries]\nmode = \"required\"\n";

/// The catalogs of a workspace with the state checks: `postgres` leaves `a`
/// and `b`, and `svc` `items` and, from `common`, `jobs`. Down files and
/// `history/` are not read.
const CATALOGS: [(&str, &str); 6] = [
    (
        "db/postgres/1_baseline.up.sql",
        "CREATE TABLE public.a (id int);\nCREATE TABLE b ();\nCREATE TABLE gone ();\n",
    ),
    ("db/postgres/1_baseline.down.sql", "CREATE TABLE down ();\n"),
    ("db/postgres/2_drop.up.sql", "DROP TABLE gone;\n"),
    ("db/postgres/history/0_old.up.sql", "CREATE TABLE old ();\n"),
    ("db/svc/1_baseline.up.sql", "\nCREATE TABLE items ();\n"),
    ("db/common/1_baseline.up.sql", "CREATE TABLE \"jobs\" ();\n"),
];

/// The manifests of the two stores of [`LAYERED`].
const S_STORE: &str = "crates/l30_storage/s/store/Cargo.toml";
const T_STORE: &str = "crates/l30_storage/t/store/Cargo.toml";

/// A baseline with these `(namespace, table)` entries in `[layers.unowned]`,
/// each table on its own line from line 5,
/// the other layers tables empty, and an empty `[crate_names]`.
fn state_baseline(unowned: &[(&str, &str)]) -> String {
    let mut namespaces: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (namespace, table) in unowned {
        namespaces.entry(namespace).or_default().push(table);
    }
    let mut text = "[layers.dev_direction]\n[layers.direction]\n[layers.unowned]\n".to_owned();
    for (namespace, tables) in namespaces {
        text.push_str(&format!("{namespace:?} = [\n"));
        for table in tables {
            text.push_str(&format!("  {table:?},\n"));
        }
        text.push_str("]\n");
    }
    text.push_str(
        "[layers.codec_features]\n[layers.domain_dependencies]\n\
         [layers.model_protocol]\n[layers.storage_access]\n[crate_names]\n",
    );
    text
}

/// `name`'s manifest with `state` as its `[package.metadata.space.state]`,
/// whose first entry is on line 6.
fn stated_manifest(name: &str, state: &str) -> String {
    format!("{}[package.metadata.space.state]\n{state}", package(name))
}

/// A workspace of [`LAYERED`]'s members with the state checks and
/// [`CATALOGS`]: `pplx-space-s-store` owns `postgres.a` and
/// `pplx-space-t-store` `sqlite.svc.items`, the other two live tables are in
/// `[layers.unowned]`, and `files` are written over that.
fn stated(files: Vec<(&str, String)>) -> TempDir {
    stated_with(&[], files)
}

/// [`stated`], with `extra` members as `(member, package)`.
fn stated_with<'a>(extra: &'a [(&'a str, &'a str)], files: Vec<(&'a str, String)>) -> TempDir {
    let mut all = vec![
        ("ARCHITECTURE.toml", layers_config(STATE, "required")),
        (
            "architecture-baseline.toml",
            state_baseline(&[("postgres", "b"), ("sqlite.svc", "jobs")]),
        ),
        (
            S_STORE,
            stated_manifest("pplx-space-s-store", "postgres = [\"a\"]\n"),
        ),
        (
            T_STORE,
            stated_manifest("pplx-space-t-store", "sqlite.svc = [\"items\"]\n"),
        ),
    ];
    all.extend(
        CATALOGS
            .iter()
            .map(|(path, text)| (*path, (*text).to_owned())),
    );
    all.extend(files);
    Layered {
        extra,
        files: all,
        ..Layered::default()
    }
    .build()
}

/// `(code, message, location)` of each state finding, in reporting order.
fn state_findings(ctx: &Context) -> Vec<(String, String, String)> {
    layer_findings(ctx)
        .into_iter()
        .filter(|(code, _, _)| {
            code.starts_with("layers.state.") || code.starts_with("layers.unowned.")
        })
        .collect()
}

/// Name, files written over [`stated`]'s, and `(code, start of message,
/// location)` of each state finding.
type StateCase<'a> = (
    &'a str,
    Vec<(&'a str, String)>,
    Vec<(&'a str, &'a str, &'a str)>,
);

/// Every store declares its databases and only stores declare state; each
/// live table has one owner or a baseline entry; a declared table no
/// migration creates yet is advisory.
#[test]
fn layers_state_declarations_and_owners() {
    const API: &str = "crates/l40_api/a/server/Cargo.toml";
    let declarations = "layers.state.declarations";
    let cases: Vec<StateCase> = vec![
        ("declared and baselined", vec![], vec![]),
        (
            "a live table neither declared nor listed",
            vec![(
                "architecture-baseline.toml",
                state_baseline(&[("postgres", "b")]),
            )],
            vec![(
                "layers.unowned.no_crossing",
                "sqlite.svc.jobs: is created by db/common/1_baseline.up.sql, but no store \
                 declares it in [package.metadata.space.state], and [layers.unowned] in \
                 architecture-baseline.toml doesn't list it. Declare it in the l30_storage crate \
                 that owns it, as `sqlite.svc = [\"jobs\"]` in that store's state table.",
                "db/common/1_baseline.up.sql:1",
            )],
        ),
        (
            "a store without a state table",
            vec![(S_STORE, package("pplx-space-s-store"))],
            vec![
                (
                    declarations,
                    "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store is a store \
                     (l30_storage), but its Cargo.toml has no [package.metadata.space.state]. \
                     Add one naming each database the store reaches and the tables it owns \
                     there, as `postgres = [\"<table>\"]` or `sqlite.<database> = \
                     [\"<table>\"]`: an empty list for a database whose tables it doesn't own, \
                     or an empty table for a store without a database. See",
                    "crates/l30_storage/s/store/Cargo.toml:2",
                ),
                (
                    "layers.unowned.no_crossing",
                    "postgres.a: is created by db/postgres/1_baseline.up.sql",
                    "db/postgres/1_baseline.up.sql:1",
                ),
            ],
        ),
        (
            "an empty state table, for a store without a database",
            vec![(S_STORE, stated_manifest("pplx-space-s-store", "# S3\n"))],
            vec![(
                "layers.unowned.no_crossing",
                "postgres.a: is created by",
                "db/postgres/1_baseline.up.sql:1",
            )],
        ),
        (
            "a crate outside Storage with a state table",
            vec![(API, stated_manifest("pplx-space-a", "postgres = []\n"))],
            vec![(
                declarations,
                "crates/l40_api/a/server/Cargo.toml: pplx-space-a (l40_api) has a \
                 [package.metadata.space.state], but only l30_storage crates own tables.",
                "crates/l40_api/a/server/Cargo.toml:5",
            )],
        ),
        (
            "namespaces that are no database",
            vec![(
                T_STORE,
                stated_manifest(
                    "pplx-space-t-store",
                    "sqlite.svc = [\"items\"]\nsqlite.common = []\nsqlite.nope = []\n",
                ),
            )],
            vec![
                (
                    declarations,
                    "crates/l30_storage/t/store/Cargo.toml: pplx-space-t-store declares \
                     `sqlite.common`, which is no database. The namespaces are postgres, \
                     sqlite.svc:",
                    "crates/l30_storage/t/store/Cargo.toml:7",
                ),
                (
                    declarations,
                    "crates/l30_storage/t/store/Cargo.toml: pplx-space-t-store declares \
                     `sqlite.nope`, which is no database.",
                    "crates/l30_storage/t/store/Cargo.toml:8",
                ),
            ],
        ),
        (
            "two owners",
            vec![(
                T_STORE,
                stated_manifest(
                    "pplx-space-t-store",
                    "sqlite.svc = [\"items\"]\npostgres = [\n  \"a\",\n]\n",
                ),
            )],
            vec![
                (
                    "layers.state.owners",
                    "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store declares \
                     postgres.a, which pplx-space-t-store also declares, but a table has one \
                     owner.",
                    "crates/l30_storage/s/store/Cargo.toml:6",
                ),
                (
                    "layers.state.owners",
                    "crates/l30_storage/t/store/Cargo.toml: pplx-space-t-store declares \
                     postgres.a, which pplx-space-s-store also declares",
                    "crates/l30_storage/t/store/Cargo.toml:8",
                ),
            ],
        ),
        (
            "declared names keyed as live ones: public. dropped, other schemas kept",
            vec![
                (
                    "db/postgres/3_audit.up.sql",
                    "CREATE TABLE audit.events ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"public.a\", \"audit.events\"]\n",
                    ),
                ),
            ],
            vec![],
        ),
        (
            "declared names as each database stores them: Postgres keeps case, and its \
             default schema is public, not main",
            vec![
                (
                    S_STORE,
                    stated_manifest("pplx-space-s-store", "postgres = [\"A\", \"main.b\"]\n"),
                ),
                (
                    T_STORE,
                    stated_manifest("pplx-space-t-store", "sqlite.svc = [\"Main.ITEMS\"]\n"),
                ),
            ],
            vec![
                (
                    "layers.state.pending",
                    "postgres.A: pplx-space-s-store declares it",
                    "crates/l30_storage/s/store/Cargo.toml:6",
                ),
                (
                    "layers.state.pending",
                    "postgres.main.b: pplx-space-s-store declares it",
                    "crates/l30_storage/s/store/Cargo.toml:6",
                ),
                (
                    "layers.unowned.no_crossing",
                    "postgres.a: is created by db/postgres/1_baseline.up.sql",
                    "db/postgres/1_baseline.up.sql:1",
                ),
            ],
        ),
        (
            "a declared table no migration creates yet",
            vec![(
                S_STORE,
                stated_manifest(
                    "pplx-space-s-store",
                    "postgres = [\"a\", \"later\"]\nsqlite.nope = [\"x\"]\n",
                ),
            )],
            vec![
                (
                    declarations,
                    "crates/l30_storage/s/store/Cargo.toml: pplx-space-s-store declares \
                     `sqlite.nope`",
                    "crates/l30_storage/s/store/Cargo.toml:7",
                ),
                (
                    "layers.state.pending",
                    "postgres.later: pplx-space-s-store declares it in \
                     [package.metadata.space.state], but no migration in db/postgres creates it \
                     yet. A new table lands that way: the declaration first, then the migration \
                     in a pull request of its own.",
                    "crates/l30_storage/s/store/Cargo.toml:6",
                ),
            ],
        ),
    ];
    for (name, files, expected) in cases {
        let ws = stated(files);
        let ctx = load(ws.path(), None);
        let found = state_findings(&ctx);
        assert_layer_findings(name, &found, &expected);
        let pending = check(&ctx)
            .into_iter()
            .filter(|finding| finding.behaviour == "pending")
            .all(|finding| !finding.mode.is_required());
        assert!(pending, "{name}: pending is advisory");
    }
}

/// A test-fixtures crate in l30_storage is no store: it declares no state,
/// and the state checks don't read its SQL, as for a crate in
/// `test_support`. Another crate there, whatever its name, is a store, one
/// named `*-fixtures` alone included.
#[test]
fn layers_state_and_test_fixtures_crates() {
    let writes = "fn f() {\n    q(\"UPDATE a SET x = 1\");\n    q(\"DELETE FROM items\");\n}\n";
    type Case<'a> = (
        &'a str,
        &'a [(&'a str, &'a str)],
        Vec<(&'a str, String)>,
        Vec<(&'a str, &'a str, &'a str)>,
    );
    let cases: Vec<Case> = vec![
        (
            "a test-fixtures crate that writes stores' tables, without a state table",
            &[(
                "crates/l30_storage/s/test/fixtures",
                "pplx-space-s-test-fixtures",
            )],
            vec![(
                "crates/l30_storage/s/test/fixtures/src/lib.rs",
                writes.to_owned(),
            )],
            vec![],
        ),
        (
            "a test-fixtures crate with a state table",
            &[(
                "crates/l30_storage/s/test/fixtures",
                "pplx-space-s-test-fixtures",
            )],
            vec![(
                "crates/l30_storage/s/test/fixtures/Cargo.toml",
                stated_manifest("pplx-space-s-test-fixtures", "postgres = []\n"),
            )],
            vec![(
                "layers.state.declarations",
                "crates/l30_storage/s/test/fixtures/Cargo.toml: pplx-space-s-test-fixtures has a \
                 [package.metadata.space.state], but it is a test-fixtures crate (named \
                 *-test-fixtures in crates/l30_storage), which declares no state. Remove it. \
                 See crates/tools/archcheck/README.md#layers.",
                "crates/l30_storage/s/test/fixtures/Cargo.toml:5",
            )],
        ),
        (
            "a crate there named *-fixtures alone, without a state table",
            &[("crates/l30_storage/s/fixtures", "pplx-space-s-fixtures")],
            vec![],
            vec![(
                "layers.state.declarations",
                "crates/l30_storage/s/fixtures/Cargo.toml: pplx-space-s-fixtures is a store \
                 (l30_storage), but its Cargo.toml has no [package.metadata.space.state]. Add one \
                 naming each database the store reaches and the tables it owns there, as \
                 `postgres = [\"<table>\"]` or `sqlite.<database> = [\"<table>\"]`: an empty list \
                 for a database whose tables it doesn't own, or an empty table for a store \
                 without a database. If it holds only test fixtures, rename it \
                 pplx-space-<area>-test-fixtures, at <area>/test/fixtures, and archcheck checks it \
                 as test support. See",
                "crates/l30_storage/s/fixtures/Cargo.toml:2",
            )],
        ),
        (
            "a crate there named *-fixtures alone, writing a store's table",
            &[("crates/l30_storage/s/fixtures", "pplx-space-s-fixtures")],
            vec![
                (
                    "crates/l30_storage/s/fixtures/Cargo.toml",
                    stated_manifest("pplx-space-s-fixtures", "postgres = []\n"),
                ),
                (
                    "crates/l30_storage/s/fixtures/src/lib.rs",
                    writes.to_owned(),
                ),
            ],
            vec![
                (
                    "layers.state.writes",
                    "crates/l30_storage/s/fixtures/src/lib.rs: pplx-space-s-fixtures writes \
                     postgres.a here (UPDATE a), but pplx-space-s-store owns that table,",
                    "crates/l30_storage/s/fixtures/src/lib.rs:2",
                ),
                (
                    "layers.state.writes",
                    "crates/l30_storage/s/fixtures/src/lib.rs: pplx-space-s-fixtures writes \
                     sqlite.svc.items here (DELETE FROM items), a table pplx-space-t-store owns",
                    "crates/l30_storage/s/fixtures/src/lib.rs:3",
                ),
            ],
        ),
    ];
    for (name, extra, files, expected) in cases {
        let ws = stated_with(extra, files);
        assert_layer_findings(name, &state_findings(&load(ws.path(), None)), &expected);
    }
}

/// `[rules.layers.state.co_writers]` with `grants`, as TOML, after
/// [`STATE`].
fn granted(grants: &str) -> (&'static str, String) {
    (
        "ARCHITECTURE.toml",
        layers_config(&format!("{STATE}{grants}"), "required"),
    )
}

/// Among the stores, only a table's owner and its co-writers have a write
/// head naming it, in a Rust string literal or a `.sql` file under `src/`:
/// a store is checked against every database, so one that doesn't declare
/// a table's database is too. Test files and crates outside Storage are not
/// read.
#[test]
fn layers_state_writes() {
    const LIB: &str = "crates/l30_storage/t/store/src/lib.rs";
    let writes = "fn f() {\n    q(\"UPDATE a SET x = 1\");\n    q(r#\"\n        delete from \
                  b\"#);\n    q(\"UPDATE items SET y = 2\");\n}\n";
    let t_store = |state: &str| (T_STORE, stated_manifest("pplx-space-t-store", state));
    let in_both = "sqlite.svc = [\"items\"]\npostgres = []\n";
    let finding = "crates/l30_storage/t/store/src/lib.rs: pplx-space-t-store writes postgres.a \
                   here (UPDATE a), but pplx-space-s-store owns that table, and \
                   pplx-space-t-store is neither its owner nor a co-writer. Move the statement \
                   into pplx-space-s-store and call it from there; or, for an approved \
                   co-writer, add \"pplx-space-t-store\" to a in \
                   [rules.layers.state.co_writers.postgres] in ARCHITECTURE.toml, a policy \
                   change that layers.policy_changed reports for review.";
    let undeclared = "crates/l30_storage/t/store/src/lib.rs: pplx-space-t-store writes \
                      postgres.a here (UPDATE a), a table pplx-space-s-store owns in a database \
                      pplx-space-t-store doesn't declare, and pplx-space-t-store is not its \
                      co-writer. Move the statement into pplx-space-s-store";
    let cases: Vec<StateCase> = vec![
        (
            "a write to another store's table",
            vec![
                t_store(in_both),
                (LIB, writes.to_owned()),
                (
                    "crates/l30_storage/t/store/src/claim.sql",
                    "-- UPDATE a\nINSERT INTO public.a VALUES (1);\n".to_owned(),
                ),
                (
                    "crates/l30_storage/t/store/src/tests.rs",
                    "q(\"UPDATE a\");\n".to_owned(),
                ),
                (
                    "crates/l30_storage/t/store/src/tests/x.sql",
                    "UPDATE a;\n".to_owned(),
                ),
            ],
            vec![
                (
                    "layers.state.writes",
                    finding,
                    "crates/l30_storage/t/store/src/lib.rs:2",
                ),
                (
                    "layers.state.writes",
                    "crates/l30_storage/t/store/src/claim.sql: pplx-space-t-store writes \
                     postgres.a here (INSERT INTO a)",
                    "crates/l30_storage/t/store/src/claim.sql:2",
                ),
            ],
        ),
        (
            "a co-writer",
            vec![
                granted("[rules.layers.state.co_writers.postgres]\na = [\"pplx-space-t-store\"]\n"),
                t_store(in_both),
                (LIB, writes.to_owned()),
            ],
            vec![],
        ),
        (
            "a store that does not declare the database",
            vec![
                t_store("sqlite.svc = [\"items\"]\n"),
                (LIB, writes.to_owned()),
            ],
            vec![(
                "layers.state.writes",
                undeclared,
                "crates/l30_storage/t/store/src/lib.rs:2",
            )],
        ),
        (
            "a store without a database",
            vec![
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\"]\nsqlite.svc = [\"items\"]\n",
                    ),
                ),
                t_store("# S3\n"),
                (LIB, writes.to_owned()),
            ],
            vec![
                (
                    "layers.state.writes",
                    undeclared,
                    "crates/l30_storage/t/store/src/lib.rs:2",
                ),
                (
                    "layers.state.writes",
                    "crates/l30_storage/t/store/src/lib.rs: pplx-space-t-store writes \
                     sqlite.svc.items here (UPDATE items), a table pplx-space-s-store owns in a \
                     database pplx-space-t-store doesn't declare",
                    "crates/l30_storage/t/store/src/lib.rs:5",
                ),
            ],
        ),
        (
            "a granted store that does not declare the database",
            vec![
                granted("[rules.layers.state.co_writers.postgres]\na = [\"pplx-space-t-store\"]\n"),
                t_store("sqlite.svc = [\"items\"]\n"),
                (LIB, writes.to_owned()),
            ],
            vec![],
        ),
        (
            "a crate outside Storage",
            vec![("crates/l40_api/a/server/src/lib.rs", writes.to_owned())],
            vec![],
        ),
        (
            "a name in two of the store's databases, one of them its own",
            vec![
                (
                    "db/postgres/3_items.up.sql",
                    "CREATE TABLE items ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest("pplx-space-s-store", "postgres = [\"a\", \"items\"]\n"),
                ),
                t_store(in_both),
                (LIB, "q(\"UPDATE items SET y = 2\");\n".to_owned()),
            ],
            vec![],
        ),
        (
            "a name in two of the store's databases, owned in one and unowned in the other",
            vec![
                (
                    "db/postgres/3_jobs.up.sql",
                    "CREATE TABLE jobs ();\n".to_owned(),
                ),
                (
                    "architecture-baseline.toml",
                    state_baseline(&[("postgres", "b"), ("postgres", "jobs")]),
                ),
                t_store("sqlite.svc = [\"items\", \"jobs\"]\n"),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\"]\nsqlite.svc = []\n",
                    ),
                ),
                (
                    "crates/l30_storage/s/store/src/lib.rs",
                    "q(\"DELETE FROM jobs\");\nq(\"DELETE FROM items\");\n".to_owned(),
                ),
            ],
            vec![(
                "layers.state.writes",
                "crates/l30_storage/s/store/src/lib.rs: pplx-space-s-store writes \
                 sqlite.svc.items here (DELETE FROM items), but pplx-space-t-store owns that \
                 table",
                "crates/l30_storage/s/store/src/lib.rs:2",
            )],
        ),
        (
            "names keyed as each database reads them",
            vec![
                t_store(in_both),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\"]\nsqlite.svc = []\n",
                    ),
                ),
                (
                    "crates/l30_storage/s/store/src/lib.rs",
                    "q(\"UPDATE \\\"ITEMS\\\" SET y = 2\");\n".to_owned(),
                ),
                (
                    LIB,
                    r#"q("UPDATE \"A\" SET x = 1");
q("UPDATE A SET x = 1");
q("UPDATE space.public.a SET x = 1");
q("UPDATE main.a SET x = 1");
"#
                    .to_owned(),
                ),
            ],
            vec![
                (
                    "layers.state.writes",
                    "crates/l30_storage/s/store/src/lib.rs: pplx-space-s-store writes \
                     sqlite.svc.items here (UPDATE items), but pplx-space-t-store owns that \
                     table",
                    "crates/l30_storage/s/store/src/lib.rs:1",
                ),
                (
                    "layers.state.writes",
                    finding,
                    "crates/l30_storage/t/store/src/lib.rs:2",
                ),
                (
                    "layers.state.writes",
                    finding,
                    "crates/l30_storage/t/store/src/lib.rs:3",
                ),
            ],
        ),
        (
            "a quoted name with a dot, declared and written",
            vec![
                (
                    "db/postgres/3_audit.up.sql",
                    "CREATE TABLE audit.\"events.v1\" ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\", 'audit.\"events.v1\"']\n",
                    ),
                ),
                t_store(in_both),
                (
                    LIB,
                    "q(\"INSERT INTO audit.\\\"events.v1\\\" VALUES (1)\");\n".to_owned(),
                ),
            ],
            vec![(
                "layers.state.writes",
                "crates/l30_storage/t/store/src/lib.rs: pplx-space-t-store writes \
                 postgres.audit.events.v1 here (INSERT INTO audit.events.v1), but \
                 pplx-space-s-store owns that table",
                "crates/l30_storage/t/store/src/lib.rs:1",
            )],
        ),
        (
            "a quoted name with a dot, granted",
            vec![
                granted(
                    "[rules.layers.state.co_writers.postgres]\n\
                     'audit.\"events.v1\"' = [\"pplx-space-t-store\"]\n",
                ),
                (
                    "db/postgres/3_audit.up.sql",
                    "CREATE TABLE audit.\"events.v1\" ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\", 'audit.\"events.v1\"']\n",
                    ),
                ),
                t_store(in_both),
                (
                    LIB,
                    "q(\"INSERT INTO audit.\\\"events.v1\\\" VALUES (1)\");\n".to_owned(),
                ),
            ],
            vec![],
        ),
        (
            "schema-qualified writes, and strings that are values",
            vec![
                (
                    "db/postgres/3_audit.up.sql",
                    "CREATE TABLE audit.events ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest(
                        "pplx-space-s-store",
                        "postgres = [\"a\", \"audit.events\"]\n",
                    ),
                ),
                t_store(in_both),
                (
                    LIB,
                    "q(\"INSERT INTO audit.events VALUES (1)\");\n\
                     q(\"INSERT INTO items (note) VALUES ('UPDATE a SET x = 1')\");\n\
                     q(\"UPDATE events SET x = 1\");\n"
                        .to_owned(),
                ),
            ],
            vec![(
                "layers.state.writes",
                "crates/l30_storage/t/store/src/lib.rs: pplx-space-t-store writes \
                 postgres.audit.events here (INSERT INTO audit.events), but \
                 pplx-space-s-store owns that table",
                "crates/l30_storage/t/store/src/lib.rs:1",
            )],
        ),
    ];
    for (name, files, expected) in cases {
        let ws = stated(files);
        let found = state_findings(&load(ws.path(), None));
        assert_layer_findings(name, &found, &expected);
    }
}

/// A storage helper's SQL is scanned too: it may write a declared table only
/// where a shared catalog creates it, acting for the store that declares it,
/// and an undeclared table freely. A Foundation crate `helpers` doesn't list
/// is not scanned.
#[test]
fn layers_state_helper_writes() {
    const LIB: &str = "crates/l10_foundation/f/src/lib.rs";
    let architecture = (
        "ARCHITECTURE.toml",
        layers_config(
            &format!(
                "{STATE}[rules.layers.storage]\ndrivers = [\"sqlx\"]\n\
                 helpers = [\"pplx-space-f\"]\n"
            ),
            "required",
        ),
    );
    let writes = "q(\"UPDATE a SET x = 1\");\nq(\"DELETE FROM jobs\");\nq(\"UPDATE b SET y = 2\");\n\
                  q(\"INSERT INTO items VALUES (1)\");\n";
    let owns_jobs = (
        T_STORE,
        stated_manifest("pplx-space-t-store", "sqlite.svc = [\"items\", \"jobs\"]\n"),
    );
    let baseline = (
        "architecture-baseline.toml",
        state_baseline(&[("postgres", "b")]),
    );
    let finding = |table: &str, head: &str, owner: &str| {
        format!(
            "{LIB}: pplx-space-f writes {table} here ({head}), but {owner} owns that table, and \
             pplx-space-f is a storage helper, which may write a declared table only where a \
             shared catalog ([rules.layers.state] shared_catalogs in ARCHITECTURE.toml) creates \
             it, acting there for the store that declares it. Move the statement into {owner} \
             and call it from there. See crates/tools/archcheck/README.md#layers."
        )
    };
    let a = finding("postgres.a", "UPDATE a", "pplx-space-s-store");
    let items = finding(
        "sqlite.svc.items",
        "INSERT INTO items",
        "pplx-space-t-store",
    );
    let jobs = finding("postgres.jobs", "DELETE FROM jobs", "pplx-space-s-store");
    let cases: Vec<StateCase> = vec![
        (
            "a helper's writes",
            vec![
                architecture.clone(),
                owns_jobs.clone(),
                baseline.clone(),
                (LIB, writes.to_owned()),
            ],
            vec![
                (
                    "layers.state.writes",
                    &a,
                    "crates/l10_foundation/f/src/lib.rs:1",
                ),
                (
                    "layers.state.writes",
                    &items,
                    "crates/l10_foundation/f/src/lib.rs:4",
                ),
            ],
        ),
        (
            "a Foundation crate helpers doesn't list",
            vec![
                architecture.clone(),
                owns_jobs.clone(),
                baseline.clone(),
                ("crates/l10_foundation/g/src/lib.rs", writes.to_owned()),
            ],
            vec![],
        ),
        // Only the shared catalog's table is the helper's to write: a
        // `jobs` a database creates itself is its store's.
        (
            "a table of the same name that no shared catalog creates",
            vec![
                architecture.clone(),
                (
                    "db/postgres/3_jobs.up.sql",
                    "CREATE TABLE jobs ();\n".to_owned(),
                ),
                (
                    S_STORE,
                    stated_manifest("pplx-space-s-store", "postgres = [\"a\", \"jobs\"]\n"),
                ),
                (LIB, "q(\"DELETE FROM jobs\");\n".to_owned()),
            ],
            vec![(
                "layers.state.writes",
                &jobs,
                "crates/l10_foundation/f/src/lib.rs:1",
            )],
        ),
    ];
    for (name, files, expected) in cases {
        let ws = stated(files);
        let found = state_findings(&load(ws.path(), None));
        assert_layer_findings(name, &found, &expected);
    }
}

/// A `[rules.layers.state.co_writers]` grant that allows nothing is a
/// `layers.stale_entries` finding on its line.
#[test]
fn layers_state_co_writer_grants() {
    let grants = "[rules.layers.state.co_writers.postgres]\n\
                  a = [\"pplx-space-t-store\", \"pplx-space-a\", \"pplx-space-nope\"]\n\
                  \"public.b\" = [\"pplx-space-t-store\"]\n\
                  [rules.layers.state.co_writers.sqlite.svc]\nitems = [\"pplx-space-t-store\"]\n\
                  [rules.layers.state.co_writers.sqlite.nope]\nx = [\"pplx-space-t-store\"]\n";
    let ws = stated(vec![granted(grants)]);
    let architecture = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let at = |needle: &str| format!("ARCHITECTURE.toml:{}", line_with(&architecture, needle));
    let found: Vec<(String, String, String)> = layer_findings(&load(ws.path(), None))
        .into_iter()
        .filter(|(code, _, _)| code == "layers.stale_entries" || code.starts_with("layers.state."))
        .collect();
    let a = at("a = [\"pplx-space-t-store\"");
    let expected = [
        (
            "postgres.a: lists pplx-space-a in [rules.layers.state.co_writers.postgres] in \
             ARCHITECTURE.toml, but it is not a store: its layer is l40_api, not l30_storage, so \
             the grant allows nothing. Remove it from the list.",
            a.clone(),
        ),
        (
            "postgres.a: lists pplx-space-nope in [rules.layers.state.co_writers.postgres] in \
             ARCHITECTURE.toml, but no workspace member has this name",
            a.clone(),
        ),
        (
            "postgres.a: lists pplx-space-t-store in [rules.layers.state.co_writers.postgres] in \
             ARCHITECTURE.toml, but no write statement in its production code names a, so it \
             needs no grant",
            a,
        ),
        (
            "postgres.b: lists pplx-space-t-store in [rules.layers.state.co_writers.postgres] in \
             ARCHITECTURE.toml, but no store owns postgres.b",
            at("\"public.b\""),
        ),
        (
            "sqlite.nope.x: lists pplx-space-t-store in \
             [rules.layers.state.co_writers.sqlite.nope] in ARCHITECTURE.toml, but sqlite.nope \
             is no database; the namespaces are postgres, sqlite.svc",
            at("x = [\"pplx-space-t-store\"]"),
        ),
        (
            "sqlite.svc.items: lists pplx-space-t-store in \
             [rules.layers.state.co_writers.sqlite.svc] in ARCHITECTURE.toml, but \
             pplx-space-t-store owns that table",
            at("items = [\"pplx-space-t-store\"]"),
        ),
    ];
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .map(|(message, at)| ("layers.stale_entries", *message, at.as_str()))
        .collect();
    assert_layer_findings("stale grants", &found, &expected);
}

/// `[layers.unowned]`'s entries are compared with the base branch's copy,
/// which seeds the table while the base has no state checks, and are stale
/// once their table is declared, dropped or in no database.
#[test]
fn layers_unowned_baseline() {
    const ENTRIES: [(&str, &str); 2] = [("postgres", "b"), ("sqlite.svc", "jobs")];
    let with_state = layers_config(STATE, "required");
    let without_state = layers_config("", "required");
    let listed = state_baseline(&ENTRIES);
    let empty = state_baseline(&[]);
    let edges_only = layers_baseline(&[], &[]);
    let new = "postgres.b: is in [layers.unowned] in architecture-baseline.toml but not in the \
               base branch's copy, and a table can't be added to it.";
    let seeds = "postgres.b: is in [layers.unowned] in architecture-baseline.toml, and the base \
                 branch has no state checks yet, so this pull request seeds the table.";
    let at_b = "architecture-baseline.toml:5";
    let at_jobs = "architecture-baseline.toml:8";
    /// Name, base baseline, base architecture, and `(code, start of
    /// message, location, required)` of each finding.
    type Case<'a> = (
        &'a str,
        Option<&'a str>,
        Option<&'a str>,
        Vec<(&'a str, &'a str, &'a str, bool)>,
    );
    let jobs_new = "sqlite.svc.jobs: is in [layers.unowned]";
    let cases: Vec<Case> = vec![
        ("no base", None, None, vec![]),
        (
            "the base lists them",
            Some(&listed),
            Some(&with_state),
            vec![],
        ),
        (
            "the base's table lacks them",
            Some(&empty),
            None,
            vec![
                ("layers.unowned.no_new_entries", new, at_b, true),
                ("layers.unowned.no_new_entries", jobs_new, at_jobs, true),
            ],
        ),
        (
            "a base with the state checks but without the table",
            Some(&edges_only),
            Some(&with_state),
            vec![
                ("layers.unowned.no_new_entries", new, at_b, true),
                ("layers.unowned.no_new_entries", jobs_new, at_jobs, true),
            ],
        ),
        (
            "a base without the state checks seeds the table",
            Some(&edges_only),
            Some(&without_state),
            vec![
                ("layers.unowned.no_new_entries", seeds, at_b, false),
                ("layers.unowned.no_new_entries", jobs_new, at_jobs, false),
            ],
        ),
        (
            "a base baseline without the table, and no base architecture",
            Some(&edges_only),
            None,
            vec![
                ("layers.unowned.no_new_entries", seeds, at_b, false),
                ("layers.unowned.no_new_entries", jobs_new, at_jobs, false),
            ],
        ),
        (
            "a base without any layers table",
            Some("[crate_names]\n"),
            None,
            vec![
                ("layers.unowned.no_new_entries", seeds, at_b, false),
                ("layers.unowned.no_new_entries", jobs_new, at_jobs, false),
            ],
        ),
    ];
    for (name, base, architecture, expected) in cases {
        let ws = stated(vec![]);
        let ctx = load_with(ws.path(), base, architecture);
        let found: Vec<_> = check(&ctx)
            .into_iter()
            .filter(|finding| finding.instance.as_deref() == Some("unowned"))
            .collect();
        assert_eq!(found.len(), expected.len(), "{name}: {found:#?}");
        for (finding, (code, message, at, required)) in found.iter().zip(&expected) {
            assert_eq!(finding.code(), *code, "{name}");
            assert!(
                finding.message().starts_with(message),
                "{name}: {}",
                finding.message()
            );
            let location = format!("{}:{}", finding.location.path, finding.location.line);
            assert_eq!(location, *at, "{name}");
            assert_eq!(finding.mode.is_required(), *required, "{name}");
        }
        let skips = skipped(&ctx);
        assert_eq!(
            skips
                .iter()
                .any(|line| line.contains("layers.unowned.no_new_entries")),
            base.is_none(),
            "{name}: {skips:?}"
        );
    }

    let stale = |table: &str, reason: &str| {
        format!(
            "{table}: is in [layers.unowned] in architecture-baseline.toml, but {reason}. Remove \
             the entry (cargo arch --write-baseline=layers.unowned)."
        )
    };
    let ws = stated(vec![(
        "architecture-baseline.toml",
        state_baseline(&[
            ("postgres", "a"),
            ("postgres", "b"),
            ("postgres", "gone"),
            ("sqlite.nope", "x"),
            ("sqlite.svc", "jobs"),
        ]),
    )]);
    let found = state_findings(&load(ws.path(), None));
    let expected = [
        stale("postgres.a", "pplx-space-s-store declares it now"),
        stale(
            "postgres.gone",
            "no migration in db/postgres leaves a table gone",
        ),
        stale(
            "sqlite.nope.x",
            "sqlite.nope is no database; the namespaces are postgres, sqlite.svc",
        ),
    ];
    let lines = ["5", "7", "10"].map(|line| format!("architecture-baseline.toml:{line}"));
    let expected: Vec<(&str, &str, &str)> = expected
        .iter()
        .zip(&lines)
        .map(|(message, at)| {
            (
                "layers.unowned.stale_entries",
                message.as_str(),
                at.as_str(),
            )
        })
        .collect();
    assert_layer_findings("stale entries", &found, &expected);
}

/// `--write-baseline=layers.unowned` keeps each entry whose table is still
/// live without an owner, removes the others, and lists each such table
/// without an entry as `not added`.
#[test]
fn layers_unowned_write_baseline() {
    let ws = stated(vec![(
        "architecture-baseline.toml",
        state_baseline(&[("postgres", "b"), ("postgres", "gone")]),
    )]);
    let written = run(ws.path(), &["--write-baseline=layers.unowned"]);
    assert_eq!(written.code, 0, "{}", written.stderr);
    assert!(
        written.stdout.contains(
            "not added: sqlite.svc.jobs (created by db/common/1_baseline.up.sql) in \
             [layers.unowned], which only shrinks (layers.unowned.no_new_entries); declare it in \
             the store that owns it, before its migration lands (layers.state.pending), as cargo \
             arch says"
        ),
        "{}",
        written.stdout
    );
    let text = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert_eq!(
        generated_table(&text, "layers.unowned"),
        "[layers.unowned]\npostgres = [\n  \"b\",\n]\n"
    );
    assert!(text.contains("[layers.direction]"), "{text}");
    // The generated form is written back byte-identical.
    let again = run(ws.path(), &["--write-baseline"]);
    assert_eq!(again.code, 0, "{}", again.stderr);
    let rewritten = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert_eq!(rewritten, text);

    // Without the state checks, the unscoped write has no such table.
    let ws = Layered::default().build();
    assert_eq!(run(ws.path(), &["--write-baseline"]).code, 0);
    let text = fs::read_to_string(ws.path().join("architecture-baseline.toml")).unwrap();
    assert!(
        !text.lines().any(|line| line == "[layers.unowned]"),
        "{text}"
    );
}

/// The state checks' configuration and declarations, read strictly, exit 2.
#[test]
fn layers_state_configuration_errors() {
    let state = |text: &str| layers_config(&STATE.replace("common = [\"svc\"]", text), "required");
    let cases: Vec<(&str, &str, String, &str)> = vec![
        (
            "state without unowned",
            "ARCHITECTURE.toml",
            layers_config(
                STATE.split("[rules.layers.unowned").next().unwrap(),
                "required",
            ),
            "[rules.layers.state] and [rules.layers.unowned] in ARCHITECTURE.toml go together",
        ),
        (
            "unowned without state",
            "ARCHITECTURE.toml",
            layers_config(
                &format!(
                    "[rules.layers.unowned{}",
                    STATE.split_once("[rules.layers.unowned").unwrap().1
                ),
                "required",
            ),
            "[rules.layers.state] and [rules.layers.unowned] in ARCHITECTURE.toml go together",
        ),
        (
            "an unknown shared catalog",
            "ARCHITECTURE.toml",
            state("commons = [\"svc\"]"),
            "[rules.layers.state.shared_catalogs] commons in ARCHITECTURE.toml names \
             \"commons\", which is not a directory under db/",
        ),
        (
            "an unknown database",
            "ARCHITECTURE.toml",
            state("common = [\"svc\", \"nope\"]"),
            "names \"nope\", which is not a directory under db/",
        ),
        (
            "a shared catalog as a database",
            "ARCHITECTURE.toml",
            state("common = [\"svc\"]\npostgres = [\"common\"]"),
            "[rules.layers.state.shared_catalogs] postgres in ARCHITECTURE.toml lists \"common\", \
             which is a shared catalog, not a database",
        ),
        (
            "a database listed twice",
            "ARCHITECTURE.toml",
            state("common = [\"svc\", \"svc\"]"),
            "\"svc\" is listed twice",
        ),
        (
            "an unowned table without the state checks",
            "ARCHITECTURE.toml",
            layers_config("", "required"),
            "[layers.unowned] is not a table of the layers rule",
        ),
        (
            "a misspelled namespace",
            S_STORE,
            stated_manifest("pplx-space-s-store", "postgress = [\"a\"]\n"),
            "unknown field `postgress`",
        ),
        (
            "tables that are not a list",
            T_STORE,
            stated_manifest("pplx-space-t-store", "sqlite.svc = \"items\"\n"),
            "invalid type: string \"items\", expected a sequence",
        ),
        (
            "a co-writer granted in a manifest",
            T_STORE,
            stated_manifest(
                "pplx-space-t-store",
                "sqlite.svc = [\"items\"]\nco_writer.postgres = [\"a\"]\n",
            ),
            "unknown field `co_writer`, expected `postgres` or `sqlite`",
        ),
        (
            "a grant in a misspelled namespace",
            "ARCHITECTURE.toml",
            layers_config(
                &format!("{STATE}[rules.layers.state.co_writers.postgress]\na = [\"x\"]\n"),
                "required",
            ),
            "unknown field `postgress`",
        ),
        (
            "a store granted a table twice",
            "ARCHITECTURE.toml",
            layers_config(
                &format!("{STATE}[rules.layers.state.co_writers.postgres]\na = [\"x\", \"x\"]\n"),
                "required",
            ),
            "\"x\" is listed twice",
        ),
        (
            "two grant keys that name one table",
            "ARCHITECTURE.toml",
            layers_config(
                &format!(
                    "{STATE}[rules.layers.state.co_writers.postgres]\n\
                     a = [\"pplx-space-t-store\"]\n\"public.a\" = [\"pplx-space-x\"]\n"
                ),
                "required",
            ),
            "[rules.layers.state.co_writers.postgres] names the table a twice, as \"a\" and \
             \"public.a\"; merge their stores into one key",
        ),
        (
            "two SQLite grant keys that differ in case",
            "ARCHITECTURE.toml",
            layers_config(
                &format!(
                    "{STATE}[rules.layers.state.co_writers.sqlite.svc]\n\
                     items = [\"pplx-space-s-store\"]\nITEMS = [\"pplx-space-x\"]\n"
                ),
                "required",
            ),
            "[rules.layers.state.co_writers.sqlite.svc] names the table items twice, as \
             \"ITEMS\" and \"items\"",
        ),
        (
            "two declarations that name one table",
            S_STORE,
            stated_manifest("pplx-space-s-store", "postgres = [\"a\", \"public.a\"]\n"),
            "[package.metadata.space.state] postgres names the table a twice, as \"a\" and \
             \"public.a\"; keep one",
        ),
        (
            "two SQLite declarations that differ in case",
            T_STORE,
            stated_manifest(
                "pplx-space-t-store",
                "sqlite.svc = [\"items\", \"main.ITEMS\"]\n",
            ),
            "[package.metadata.space.state] sqlite.svc names the table items twice, as \
             \"items\" and \"main.ITEMS\"",
        ),
        (
            "a table declared twice",
            S_STORE,
            stated_manifest("pplx-space-s-store", "postgres = [\"a\", \"a\"]\n"),
            "postgres names the table a twice, as \"a\" and \"a\"",
        ),
    ];
    for (name, path, text, error) in cases {
        let ws = stated(vec![(path, text)]);
        let checked = run(ws.path(), &[]);
        assert_eq!(checked.code, 2, "{name}: {}", checked.stdout);
        assert!(checked.stderr.contains(error), "{name}: {}", checked.stderr);
    }
}

/// Changes to the shared catalogs, including one added or removed without
/// databases, the co-writer grants and the state checks' modes are policy
/// changes; a required state finding fails the run.
#[test]
fn layers_state_policy_changed_and_exit_codes() {
    let grants = |grants: &str| format!("[rules.layers.state.co_writers.postgres]\n{grants}");
    let ws = stated(vec![
        granted(&grants("a = [\"pplx-space-t-store\"]\n")),
        (
            "base-architecture.toml",
            layers_config(
                &format!(
                    "{}{}",
                    STATE
                        .replace("common = [\"svc\"]", "common = [\"old\"]")
                        .replace(
                            "[rules.layers.state.pending]\nmode = \"advisory\"",
                            "[rules.layers.state.pending]\nmode = \"required\"",
                        ),
                    grants("a = [\"pplx-space-old\"]\nb = [\"pplx-space-t-store\"]\n"),
                ),
                "required",
            ),
        ),
    ]);
    let architecture = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let base = fs::read_to_string(ws.path().join("base-architecture.toml")).unwrap();
    let ctx = load_with(ws.path(), None, Some(&base));
    let changed: Vec<(String, usize)> = check(&ctx)
        .into_iter()
        .filter(|finding| finding.behaviour == "policy_changed")
        .map(|finding| (finding.message(), finding.location.line))
        .collect();
    let catalogs = line_with(&architecture, "common = [\"svc\"]");
    let pending = line_with(&architecture, "[rules.layers.state.pending]") + 1;
    let granted = line_with(&architecture, "a = [\"pplx-space-t-store\"]");
    let grants_header = line_with(&architecture, "[rules.layers.state.co_writers.postgres]");
    assert_eq!(
        changed,
        [
            (
                "ARCHITECTURE.toml: `svc` was added to the databases of `common` in \
                 [rules.layers] state.shared_catalogs."
                    .to_owned(),
                catalogs
            ),
            (
                "ARCHITECTURE.toml: `old` was removed from the databases of `common` in \
                 [rules.layers] state.shared_catalogs."
                    .to_owned(),
                catalogs
            ),
            (
                "ARCHITECTURE.toml: `pplx-space-t-store` was added to the co-writers of \
                 `postgres.a` in [rules.layers] state.co_writers."
                    .to_owned(),
                granted
            ),
            (
                "ARCHITECTURE.toml: `pplx-space-old` was removed from the co-writers of \
                 `postgres.a` in [rules.layers] state.co_writers."
                    .to_owned(),
                granted
            ),
            (
                "ARCHITECTURE.toml: `pplx-space-t-store` was removed from the co-writers of \
                 `postgres.b` in [rules.layers] state.co_writers."
                    .to_owned(),
                grants_header
            ),
            (
                "ARCHITECTURE.toml: layers.state.pending mode changed from required to \
                 advisory."
                    .to_owned(),
                pending
            ),
        ]
    );
    let without = layers_config("", "required");
    let ctx = load_with(ws.path(), None, Some(&without));
    let modes = check(&ctx)
        .into_iter()
        .filter(|finding| {
            finding.behaviour == "policy_changed" && finding.message().contains("from unset to")
        })
        .count();
    assert_eq!(modes, 7, "each state check's mode is new");

    // A shared catalog with no database is still no database of its own.
    let catalogs = |extra: &str| {
        layers_config(
            &STATE.replace(
                "common = [\"svc\"]",
                &format!("common = [\"svc\"]\n{extra}"),
            ),
            "required",
        )
    };
    let ws = stated(vec![
        ("db/scratch/1_baseline.up.sql", String::new()),
        ("db/retired/1_baseline.up.sql", String::new()),
        ("ARCHITECTURE.toml", catalogs("scratch = []")),
    ]);
    let architecture = fs::read_to_string(ws.path().join("ARCHITECTURE.toml")).unwrap();
    let ctx = load_with(ws.path(), None, Some(&catalogs("retired = []")));
    let changed: Vec<(String, usize)> = check(&ctx)
        .into_iter()
        .filter(|finding| finding.behaviour == "policy_changed")
        .map(|finding| (finding.message(), finding.location.line))
        .collect();
    assert_eq!(
        changed,
        [
            (
                "ARCHITECTURE.toml: `retired` was removed from [rules.layers] \
                 state.shared_catalogs, so db/retired is a database of its own."
                    .to_owned(),
                line_with(&architecture, "[rules.layers.state.shared_catalogs]")
            ),
            (
                "ARCHITECTURE.toml: `scratch` was added to [rules.layers] state.shared_catalogs, \
                 so db/scratch is no database of its own."
                    .to_owned(),
                line_with(&architecture, "scratch = []")
            ),
        ]
    );

    let failing = stated(vec![(S_STORE, package("pplx-space-s-store"))]);
    let found = run(failing.path(), &["--format", "rdjson"]);
    assert_eq!(found.code, 1, "{}", found.stderr);
    let document: Value = serde_json::from_str(&found.stdout).unwrap();
    let codes: Vec<&str> = document["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|d| d["code"]["value"].as_str())
        .collect();
    assert_eq!(
        codes,
        ["layers.state.declarations", "layers.unowned.no_crossing"]
    );
    assert!(
        found.stderr.contains(
            "archcheck: layers.direction.no_new_entries, layers.dev_direction.no_new_entries, \
             layers.storage_access.no_new_entries, layers.codec_features.no_new_entries, \
             layers.domain_dependencies.no_new_entries, layers.model_protocol.no_new_entries \
             and layers.unowned.no_new_entries skipped (no --base-baseline given)"
        ),
        "{}",
        found.stderr
    );
}

/// [`CRATE_NAMES`], followed by `[rules.test_features]` with
/// `normal_edges` in `mode`.
fn test_features_config(mode: &str) -> String {
    format!("{CRATE_NAMES}[rules.test_features.normal_edges]\nmode = \"{mode}\"\n")
}

/// A workspace of members `a` and `b`, where `b` has the test-only features
/// and `fixture` and `testing` features that are not, `a`'s manifest is
/// [`package`]`("a")` followed by `a_tables`, and `files` are written over
/// that.
fn test_features_workspace(a_tables: &str, files: &[(&str, String)]) -> TempDir {
    let b = format!(
        "{}[features]\ntest-support = []\ntest-hooks = []\ntest-capture = []\ntest-util = []\n\
         fixture = []\ntesting = []\n",
        package("b")
    );
    let mut all = vec![
        ("ARCHITECTURE.toml", test_features_config("required")),
        ("crates/a/Cargo.toml", format!("{}{a_tables}", package("a"))),
        ("crates/b/Cargo.toml", b),
    ];
    all.extend(files.iter().cloned());
    workspace(&all)
}

/// `(code, message, location)` of each `test_features` finding.
fn test_features_findings(ctx: &Context) -> Vec<(String, String, String)> {
    check(ctx)
        .into_iter()
        .filter(|finding| finding.rule == "test_features")
        .map(|finding| {
            let at = format!("{}:{}", finding.location.path, finding.location.line);
            (finding.code(), finding.message(), at)
        })
        .collect()
}

/// One fixture that passes and one that fails for each kind of edge: a
/// normal or build dependency on a workspace crate, in `[dependencies]`,
/// `[build-dependencies]` or a target's table, may not enable a test-only
/// feature; a dev-dependency may, and so may a crate's own feature that
/// forwards one, or an edge to a package outside the workspace.
#[test]
fn test_features_normal_edges() {
    const A: &str = "crates/a/Cargo.toml";
    let edge = |table: &str, features: &str| {
        format!("[{table}]\nb = {{ path = \"../b\", features = [{features}] }}\n")
    };
    let fails = |declared: &str, features: &str, reaches: &str| {
        format!(
            "{A}: a enables {features} of b, a workspace crate, on {declared}, but only \
             [dev-dependencies] may enable a test-only feature: a build from the workspace root, \
             as the release images run, can build it into {reaches}. Remove it from this entry, or \
             from the [workspace.dependencies] entry this one inherits it from, and enable it on \
             a [dev-dependencies] entry for b. If this crate's own test-only code needs it, gate \
             that code behind a feature of this crate that forwards it, as the archcheck README's \
             Test features section shows; if production code needs what it gates, take that code \
             out from behind the feature."
        )
    };
    let normal = "a normal dependency";
    let one = "the test-only feature test-support";
    let binary = "every binary that links b";
    let build_script = "the copy of b that build scripts use";
    let unix = "target.'cfg(unix)'";
    // `[package]`, `name`, `[lib]` and `path` come first: an edge's table
    // header is on line 5.
    type Case<'a> = (&'a str, String, Option<String>);
    let cases: Vec<Case> = vec![
        (
            "a normal dependency without a test feature",
            edge("dependencies", "\"fixture\""),
            None,
        ),
        (
            "a normal dependency",
            edge("dependencies", "\"test-support\""),
            Some(fails(normal, one, binary)),
        ),
        (
            "a build dependency without a test feature",
            edge("build-dependencies", "\"fixture\""),
            None,
        ),
        (
            "a build dependency",
            edge("build-dependencies", "\"test-hooks\""),
            Some(fails(
                "a build-dependency",
                "the test-only feature test-hooks",
                build_script,
            )),
        ),
        (
            "a target's normal dependency without a test feature",
            edge(&format!("{unix}.dependencies"), "\"fixture\""),
            None,
        ),
        (
            "a target's normal dependency",
            edge(&format!("{unix}.dependencies"), "\"test-capture\""),
            Some(fails(
                "a normal dependency, for target cfg(unix)",
                "the test-only feature test-capture",
                binary,
            )),
        ),
        (
            "a target's build dependency without a test feature",
            edge(&format!("{unix}.build-dependencies"), ""),
            None,
        ),
        (
            "a target's build dependency",
            edge(&format!("{unix}.build-dependencies"), "\"test-support\""),
            Some(fails(
                "a build-dependency, for target cfg(unix)",
                one,
                build_script,
            )),
        ),
        (
            "any feature named test-*",
            edge("dependencies", "\"test-util\""),
            Some(fails(normal, "the test-only feature test-util", binary)),
        ),
        (
            "a feature named test without the dash",
            edge("dependencies", "\"testing\""),
            None,
        ),
        (
            "a dev-dependency",
            edge("dev-dependencies", "\"test-support\", \"test-hooks\""),
            None,
        ),
        (
            "a target's dev-dependency",
            edge(&format!("{unix}.dev-dependencies"), "\"test-capture\""),
            None,
        ),
        (
            "a normal dependency beside a dev-dependency that enables it",
            format!(
                "[dependencies]\nb = {{ path = \"../b\" }}\n{}",
                edge("dev-dependencies", "\"test-support\"")
            ),
            None,
        ),
        (
            "several test features on one edge are one finding",
            edge(
                "dependencies",
                "\"fixture\", \"test-hooks\", \"test-support\"",
            ),
            Some(fails(
                normal,
                "the test-only features test-hooks, test-support",
                binary,
            )),
        ),
        (
            "a renamed normal dependency",
            "[dependencies]\nbee = { path = \"../b\", package = \"b\", features = \
             [\"test-support\"] }\n"
                .to_owned(),
            Some(fails("renamed bee, a normal dependency", one, binary)),
        ),
        (
            "a feature that forwards a test feature is no edge",
            "[dependencies]\nb = { path = \"../b\" }\n\
             [features]\ntest-support = [\"b/test-support\"]\n"
                .to_owned(),
            None,
        ),
        (
            "a package outside the workspace",
            "[dependencies]\nserde = { version = \"1\", features = [\"test-support\"] }\n"
                .to_owned(),
            None,
        ),
    ];
    // Each row runs `cargo metadata` over its own workspace, so the rows run
    // on threads of their own; a failed row fails the test when its thread
    // is joined.
    std::thread::scope(|scope| {
        for (name, tables, expected) in cases {
            scope.spawn(move || {
                let ws = test_features_workspace(&tables, &[]);
                let found = test_features_findings(&load(ws.path(), None));
                let expected: Vec<(String, String, String)> = expected
                    .into_iter()
                    .map(|message| {
                        (
                            "test_features.normal_edges".to_owned(),
                            message,
                            format!("{A}:6"),
                        )
                    })
                    .collect();
                assert_eq!(found, expected, "{name}");
            });
        }
    });

    // A feature the workspace's entry adds is the edge's own, shown on the
    // member's line, and so is one the member adds to an entry without
    // features; a dev-dependency inheriting one is still fine.
    let inherited: Vec<(&str, &str, &str, Vec<String>)> = vec![
        (
            "a normal dependency inheriting the workspace's feature",
            ", features = [\"test-capture\"]",
            "[dependencies]\nb.workspace = true\n",
            vec![fails(normal, "the test-only feature test-capture", binary)],
        ),
        (
            "a dev-dependency inheriting the workspace's feature",
            ", features = [\"test-capture\"]",
            "[dev-dependencies]\nb.workspace = true\n",
            vec![],
        ),
        (
            "a normal dependency adding a feature to the workspace's entry",
            "",
            "[dependencies]\nb = { workspace = true, features = [\"test-support\"] }\n",
            vec![fails(normal, one, binary)],
        ),
    ];
    std::thread::scope(|scope| {
        for (name, workspace_features, tables, expected) in inherited {
            scope.spawn(move || {
                let root = format!(
                    "[workspace]\nmembers = [\"crates/a\", \"crates/b\"]\n\
                     [workspace.dependencies]\n\
                     b = {{ path = \"crates/b\"{workspace_features} }}\n"
                );
                let ws = test_features_workspace(tables, &[("Cargo.toml", root)]);
                let found: Vec<String> = test_features_findings(&load(ws.path(), None))
                    .into_iter()
                    .map(|(_, message, at)| {
                        assert_eq!(at, format!("{A}:6"), "{name}");
                        message
                    })
                    .collect();
                assert_eq!(found, expected, "{name}");
            });
        }
    });
}

/// The finding fails the check only in required mode, and without
/// `[rules.test_features]` the rule checks nothing.
#[test]
fn test_features_modes_and_exit_codes() {
    let tables = "[dependencies]\nb = { path = \"../b\", features = [\"test-support\"] }\n";
    for (mode, code, summary) in [
        ("required", 1, "1 finding (0 advisory, 1 required;"),
        ("advisory", 0, "1 finding (1 advisory, 0 required;"),
    ] {
        let ws =
            test_features_workspace(tables, &[("ARCHITECTURE.toml", test_features_config(mode))]);
        let found = run(ws.path(), &[]);
        assert_eq!(found.code, code, "{mode}: {}", found.stderr);
        assert!(
            found
                .stdout
                .contains(&format!("test_features.normal_edges ({mode}):")),
            "{mode}: {}",
            found.stdout
        );
        assert!(found.stdout.contains(summary), "{mode}: {}", found.stdout);
    }

    let ws = test_features_workspace(tables, &[("ARCHITECTURE.toml", CRATE_NAMES.to_owned())]);
    assert_eq!(test_features_findings(&load(ws.path(), None)), []);
    assert_eq!(run(ws.path(), &[]).code, 0);
}

/// A `[rules.test_features]` table without its behaviour, or with an unknown
/// key, exits 2.
#[test]
fn test_features_configuration_errors() {
    for (name, contents, problem) in [
        (
            "without normal_edges",
            format!("{CRATE_NAMES}[rules.test_features]\n"),
            "missing field `normal_edges`",
        ),
        (
            "unknown behaviour",
            format!(
                "{}[rules.test_features.dev_edges]\nmode = \"required\"\n",
                test_features_config("required")
            ),
            "unknown field `dev_edges`",
        ),
    ] {
        let ws = test_features_workspace("", &[("ARCHITECTURE.toml", contents)]);
        let found = run(ws.path(), &[]);
        assert_eq!(found.code, 2, "{name}: {}", found.stderr);
        assert!(found.stderr.contains(problem), "{name}: {}", found.stderr);
    }
}

/// `--base-must-finish` is what stops the list from growing.
#[test]
fn must_finish_fails_an_entry_the_base_list_lacks() {
    let table = "[rules.must_finish]\n\
                 guarded_calls = { mode = \"required\" }\n\
                 drop_sweeps = { mode = \"required\" }\n\
                 caller_drops = { mode = \"required\" }\n\
                 stale_entries = { mode = \"required\" }\n\
                 no_new_entries = { mode = \"required\" }\n";
    let list = "[[allow]]\nfile = \"crates/a/src/lib.rs\"\nfunction = \"Device::stop\"\n\
                line = 2\ncrate = \"a\"\nresource = \"a device\"\nowner = \"a\"\n\
                fix_by = \"2027-01-01\"\n";
    let dir = workspace(&[
        ("ARCHITECTURE.toml", format!("{CRATE_NAMES}{table}")),
        (
            "crates/a/src/lib.rs",
            "pub struct Device;\nimpl Device { pub async fn stop(self) {} }\n".to_owned(),
        ),
        ("must-finish-allowlist.toml", list.to_owned()),
        ("base-architecture.toml", table.to_owned()),
        ("base-list.toml", String::new()),
    ]);
    let without = run(dir.path(), &[]);
    assert_eq!(without.code, 0, "{}", without.stdout);
    assert!(
        without.stdout.contains(
            "archcheck: must_finish.no_new_entries skipped (no --base-must-finish given)\n"
        )
    );
    let path = |name: &str| dir.path().join(name).display().to_string();
    let grown = run(
        dir.path(),
        &[
            "--base-architecture",
            &path("base-architecture.toml"),
            "--base-must-finish",
            &path("base-list.toml"),
        ],
    );
    assert_eq!(grown.code, 1, "{}", grown.stdout);
    assert!(grown.stdout.contains("must_finish.no_new_entries"));
}
