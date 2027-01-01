//! The shapes `clippy::allow_attributes_without_reason` or a text search
//! miss, the wrappers and test code that must stay quiet, and the identity
//! ratchet, which only this rule uses.

use std::fs;

use super::*;
use crate::{
    baseline::BaseBaseline,
    config::{BaseArchitecture, CrateNamesPolicy, LayersPolicy},
    context::{Manifest, ProductionFile},
};

const CONFIG: &str = r#"
[rules.crate_names]
banned_tokens = ["common"]
allow = []
[rules.crate_names.no_new]
mode = "advisory"
[rules.crate_names.stale_entries]
mode = "advisory"
[rules.crate_names.policy_changed]
mode = "advisory"
[rules.lint_suppressions]
test_support = ["support/**"]
owner = "the owners"
expires = "2027-03-31"
[rules.lint_suppressions.reason]
mode = "required"
[rules.lint_suppressions.lints_opt_in]
mode = "required"
[rules.lint_suppressions.no_crossing]
mode = "required"
[rules.lint_suppressions.no_new_entries]
mode = "required"
[rules.lint_suppressions.stale_entries]
mode = "required"
"#;

fn source(path: &str, text: &str) -> ProductionFile {
    ProductionFile {
        path: path.to_owned(),
        text: text.to_owned(),
    }
}

fn baseline(text: &str) -> Baseline {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("baseline.toml");
    fs::write(&path, text).expect("write the baseline");
    Baseline::load(&path).expect("the baseline loads")
}

fn base(text: &str) -> BaseBaseline {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("base.toml");
    fs::write(&path, text).expect("write the base baseline");
    Baseline::load_base(&path).expect("the base baseline loads")
}

/// A context whose `sources` are all production files too.
fn context(listed: &str, sources: &[(&str, &str)]) -> Context {
    let mut sources: Vec<ProductionFile> = sources
        .iter()
        .map(|(path, text)| source(path, text))
        .collect();
    sources.sort_by(|a, b| a.path.cmp(&b.path));
    Context {
        early_return_reasons: None,
        config: toml::from_str(CONFIG).expect("the configuration parses"),
        baseline: baseline(listed),
        base_baseline: BaseBaseline::NotGiven,
        renames: None,
        crate_names_policy: CrateNamesPolicy::default(),
        layers_policy: LayersPolicy::default(),
        base_architecture: BaseArchitecture::NotGiven,
        files: sources.clone(),
        sources,
        manifests: Vec::new(),
        build_files: Vec::new(),
        crates: Vec::new(),
        catalogs: Vec::new(),
        sql_files: Vec::new(),
    }
}

/// `(behaviour, path, line)` of each finding.
fn found(ctx: &Context) -> Vec<(&'static str, String, usize)> {
    LintSuppressions
        .check(ctx)
        .into_iter()
        .map(|finding| {
            (
                finding.behaviour,
                finding.location.path,
                finding.location.line,
            )
        })
        .collect()
}

#[test]
fn a_suppression_without_a_reason_is_found_where_clippy_cannot_look() {
    for (shape, text) in [
        (
            "a macro body in a test",
            "#[cfg(test)]\nmod t {\n    m! { #[allow(clippy::needless_update)] let x = y; }\n}\n",
        ),
        (
            "a cfg_attr in test code",
            "#[cfg(test)]\nmod t {\n    #[cfg_attr(unix, expect(dead_code))]\n    fn f() {}\n}\n",
        ),
        (
            "code no build of this machine compiles",
            "#[cfg(all(test, target_os = \"none\"))]\nmod t {\n    #[allow(dead_code)]\n    fn f() {}\n}\n",
        ),
        (
            "an empty reason",
            "#[cfg(test)]\nmod t {\n    #[allow(dead_code, reason = \" \")]\n    fn f() {}\n}\n",
        ),
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        assert_eq!(
            found(&ctx),
            [("reason", "a/src/lib.rs".to_owned(), 3)],
            "{shape}"
        );
    }
}

#[test]
fn production_code_gains_no_suppression_even_with_a_reason() {
    for text in [
        "#[allow(clippy::too_many_arguments, reason = \"r\")]\nfn f() {}\n",
        "#[cfg_attr(unix, expect(dead_code, reason = \"r\"))]\nfn f() {}\n",
        "#[cfg(any(test, unix))]\n#[allow(dead_code, reason = \"r\")]\nfn f() {}\n",
        "#[cfg(not(test))]\n#[allow(dead_code, reason = \"r\")]\nfn f() {}\n",
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        let behaviours: Vec<_> = found(&ctx).into_iter().map(|found| found.0).collect();
        assert_eq!(behaviours, ["no_crossing"], "{text}");
    }
}

#[test]
fn tests_test_support_and_generated_wrappers_need_only_the_reason() {
    let ctx = context(
        "",
        &[
            (
                "support/src/lib.rs",
                "#[allow(clippy::panic, reason = \"a fixture fails the test\")]\nfn f() {}\n",
            ),
            (
                "a/src/lib.rs",
                "// #[allow(dead_code)]\nconst S: &str = \"#[allow(dead_code)]\";\n\
                 #[cfg(test)]\nmod t {\n    #[expect(dead_code, reason = \"r\")]\n    fn f() {}\n}\n\
                 #[cfg(any(test, feature = \"test-support\"))]\n\
                 #[allow(dead_code, reason = \"r\")]\nfn g() {}\n",
            ),
            (
                "a/src/proto.rs",
                "pub mod proto {\n    #![allow(clippy::all, reason = \"generated\")]\n    \
                 tonic::include_proto!(\"a.v1\");\n}\n",
            ),
        ],
    );
    assert_eq!(found(&ctx), []);
}

const TWO: &str = "#[allow(dead_code, reason = \"r\")]\nfn f() {}\n\
                   mod m {\n    #[allow(dead_code, reason = \"r\")]\n    fn f() {}\n}\n\
                   #[allow(dead_code, reason = \"r\")]\nfn f() {}\n";

fn listed(identities: &[&str]) -> String {
    format!("[lint_suppressions]\n\"a.rs\" = {identities:?}\n")
}

#[test]
fn each_listed_identity_tolerates_one_suppression() {
    let ctx = context(
        &listed(&["f: allow(dead_code)", "m::f: allow(dead_code)", "gone"]),
        &[("a.rs", TWO)],
    );
    let codes: Vec<_> = LintSuppressions
        .check(&ctx)
        .into_iter()
        .map(|finding| (finding.behaviour, finding.message()))
        .collect();
    assert_eq!(codes.len(), 2, "{codes:#?}");
    assert!(codes[0].0 == "no_crossing" && codes[0].1.contains("`f: allow(dead_code) #2`"));
    assert!(codes[1].0 == "stale_entries" && codes[1].1.contains("`gone`"));

    // `--write-baseline` drops the stale entry and adds none.
    let mut written = Baseline::default();
    LintSuppressions.update_baseline(&ctx, &mut written);
    let kept: Vec<_> = written
        .identities(RULE)
        .expect("the table")
        .iter()
        .map(|(_, identity)| identity.to_owned())
        .collect();
    assert_eq!(kept, ["f: allow(dead_code)", "m::f: allow(dead_code)"]);
}

#[test]
fn an_entry_the_base_lacks_is_new_unless_the_rule_is_new() {
    let entries = listed(&["f: allow(dead_code)"]);
    let text = "#[allow(dead_code, reason = \"r\")]\nfn f() {}\n";
    let mut ctx = context(&entries, &[("a.rs", text)]);
    let new = |ctx: &Context| {
        LintSuppressions
            .check(ctx)
            .into_iter()
            .map(|finding| (finding.behaviour, finding.mode))
            .collect::<Vec<_>>()
    };

    ctx.base_baseline = base(&entries);
    assert_eq!(new(&ctx), []);
    ctx.base_baseline = base("[lint_suppressions]\n");
    assert_eq!(new(&ctx), [("no_new_entries", Mode::Required)]);

    // A base without the table and without the rule: this change seeds it.
    ctx.base_baseline = base("");
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("ARCHITECTURE.toml");
    let architecture = CONFIG.split("[rules.lint_suppressions]").next();
    fs::write(&path, architecture.expect("a first part")).expect("write it");
    ctx.base_architecture = BaseArchitecture::load(&path).expect("it loads");
    assert_eq!(new(&ctx), [("no_new_entries", Mode::Advisory)]);

    // Deleting the base's table does not seed again.
    fs::write(&path, CONFIG).expect("write it");
    ctx.base_architecture = BaseArchitecture::load(&path).expect("it loads");
    assert_eq!(new(&ctx), [("no_new_entries", Mode::Required)]);
}

#[test]
fn a_member_or_target_outside_the_workspace_lints_is_found() {
    let mut ctx = context("", &[]);
    ctx.manifests = vec![
        Manifest {
            path: "a/Cargo.toml".to_owned(),
            workspace_lints: false,
        },
        Manifest {
            path: "b/Cargo.toml".to_owned(),
            workspace_lints: true,
        },
    ];
    ctx.build_files = vec![source(
        "b/BUILD.bazel",
        "load(\"//bazel:rust.bzl\", \"space_rust_test\")\nspace_rust_test(\n)\nrust_test(\n)\n",
    )];
    assert_eq!(
        found(&ctx),
        [
            ("lints_opt_in", "a/Cargo.toml".to_owned(), 1),
            ("lints_opt_in", "b/BUILD.bazel".to_owned(), 4),
        ]
    );
}

#[test]
fn a_generated_module_does_not_exempt_the_code_beside_it() {
    let ctx = context(
        "",
        &[(
            "a/src/lib.rs",
            "mod proto {\n\
                 #![allow(clippy::all, reason = \"generated\")]\n\
                 tonic::include_proto!(\"p\");\n\
                 #[allow(dead_code, reason = \"beside generated code\")]\n\
                 impl Message {}\n\
             }\n\
             #[allow(dead_code, reason = \"r\")]\n\
             fn f() {}\n",
        )],
    );
    assert_eq!(found(&ctx), [("no_crossing", "a/src/lib.rs".to_owned(), 7)]);
}

#[test]
fn an_attribute_above_the_test_attribute_is_test_code_too() {
    for text in [
        "#[allow(dead_code, reason = \"r\")]\n#[cfg(test)]\nfn f() {}\n",
        "#[expect(dead_code, reason = \"r\")]\n#[must_use]\n#[test]\nfn f() {}\n",
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        assert_eq!(found(&ctx), [], "{text}");
    }
}

#[test]
fn a_test_attribute_ends_at_the_comma_after_what_it_marks() {
    for text in [
        "struct S {\n    #[cfg(test)]\n    a: u8,\n    #[allow(dead_code, reason = \"r\")]\n    b: u8,\n}\n",
        "struct S {\n    #[cfg(test)]\n    a: fn(),\n    #[allow(dead_code, reason = \"r\")]\n    b: *const u8,\n}\n",
        "struct S {\n    #[cfg(test)]\n    a: *const u8,\n    #[allow(dead_code, reason = \"r\")]\n    b: u8,\n}\n",
        "enum E {\n    #[cfg(test)]\n    A,\n    #[allow(dead_code, reason = \"r\")]\n    B,\n}\n",
        "fn f(x: u8) -> u8 {\n    match x {\n        #[cfg(test)]\n        0 => 1,\n        #[allow(clippy::identity_op, reason = \"r\")]\n        _ => x + 0,\n    }\n}\n",
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        let behaviours: Vec<_> = found(&ctx).into_iter().map(|found| found.0).collect();
        assert_eq!(behaviours, ["no_crossing"], "{text}");
    }
}

#[test]
fn a_less_than_or_a_shift_does_not_carry_the_test_attribute_past_its_comma() {
    for text in [
        "fn f(x: u8) -> bool {\n    match x {\n        #[cfg(test)]\n        0 => x < 1,\n        #[allow(clippy::no_effect, reason = \"r\")]\n        _ => false,\n    }\n}\n",
        "fn f(x: u8) -> u8 {\n    match x {\n        #[cfg(test)]\n        0 => 1 << x,\n        #[allow(clippy::identity_op, reason = \"r\")]\n        _ => x + 0,\n    }\n}\n",
        "fn f(x: u8) -> bool {\n    match x {\n        #[cfg(test)]\n        0 => x <= 1,\n        #[allow(clippy::no_effect, reason = \"r\")]\n        1 => x > 0,\n        _ => false,\n    }\n}\n",
        "fn f(x: u8) -> bool {\n    match x {\n        #[cfg(test)]\n        0 => x < 1,\n        n if n > 3 => {\n            #[allow(clippy::no_effect, reason = \"r\")]\n            let y = n == 4;\n            y\n        }\n        _ => false,\n    }\n}\n",
        "fn f(x: u8, y: u8) -> S {\n    S {\n        #[cfg(test)]\n        a: x < y,\n        #[allow(clippy::identity_op, reason = \"r\")]\n        b: y + 0,\n    }\n}\n",
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        let behaviours: Vec<_> = found(&ctx).into_iter().map(|found| found.0).collect();
        assert_eq!(behaviours, ["no_crossing"], "{text}");
    }
}

#[test]
fn the_comma_between_generic_arguments_does_not_end_the_test_attribute() {
    for text in [
        "fn f(x: u8) -> u8 {\n    match x {\n        #[cfg(test)]\n        0 => g::<u8, Vec<u8>>({\n            #[allow(dead_code, reason = \"r\")]\n            let y = 1;\n            y\n        }),\n        _ => x,\n    }\n}\n",
        "struct S {\n    #[cfg(test)]\n    a: Map<u8, Box<dyn Fn() -> u8>, [u8; {\n        #[allow(dead_code, reason = \"r\")]\n        const N: usize = 1;\n        N\n    }]>,\n}\n",
    ] {
        let ctx = context("", &[("a/src/lib.rs", text)]);
        assert_eq!(found(&ctx), [], "{text}");
    }
}

#[test]
fn a_reason_of_only_escaped_whitespace_is_no_reason() {
    let findings = |reason: &str| {
        let text = format!(
            "#[cfg(test)]\nmod t {{\n    #[allow(dead_code, reason = {reason})]\n    fn f() {{}}\n}}\n"
        );
        found(&context("", &[("a/src/lib.rs", &text)])).len()
    };
    for blank in [
        r#""\n\t\r""#,
        r#""\x20\x09""#,
        r#""\u{20}\u{2_003}""#,
        "\" \\\n      \"",
    ] {
        assert_eq!(findings(blank), 1, "{blank}");
    }
    // An escaped backslash, and anything in a raw string, is text.
    for reason in [r#""\\n""#, r##"r"\n""##, r###"r#"\x20"#"###, r#""\u{41}""#] {
        assert_eq!(findings(reason), 0, "{reason}");
    }
}

#[test]
fn a_raw_rule_loaded_under_another_name_is_still_a_raw_target() {
    let targets = |text: &str| {
        let mut ctx = context("", &[]);
        ctx.build_files = vec![source("b/BUILD.bazel", text)];
        found(&ctx).len()
    };
    assert_eq!(
        targets("load(\"@rules_rs//rs:rust_test.bzl\", raw_test = \"rust_test\")\nraw_test(\n)\n"),
        1
    );
    assert_eq!(
        targets(
            "load(\n    \"@r//:defs.bzl\",\n    # the (plain) one\n    lib = \"rust_library\",\n)\nlib(\n)\n"
        ),
        1
    );
    assert_eq!(
        targets("load(\"//bazel:rust.bzl\", lib = \"space_rust_library\")\nlib(\n)\n"),
        0
    );
}
