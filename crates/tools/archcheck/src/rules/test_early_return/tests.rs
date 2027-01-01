use super::early_returns;
use crate::config::{BehaviourConfig, Mode, TestEarlyReturnConfig};

fn config() -> TestEarlyReturnConfig {
    let gates = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    let required = BehaviourConfig {
        mode: Mode::Required,
    };
    TestEarlyReturnConfig {
        unless: gates(&["env::enter_test_process", "env::root_or_skip"]),
        when: gates(&["env::ran_as_another_user"]),
        fixtures: gates(&["db::try_db"]),
        reports: gates(&["db::report"]),
        reasons: None,
        owner: "owner".to_owned(),
        expires: "2027-03-31".to_owned(),
        no_crossing: required,
        no_new_entries: required,
        stale_entries: required,
    }
}

/// The identities found in `files`, each a module path and its source.
fn found(files: &[(&str, &str)]) -> Vec<String> {
    let files = files
        .iter()
        .map(|&(module, source)| {
            let parts = module.split("::").map(str::to_owned).collect();
            (module, parts, source)
        })
        .collect();
    early_returns(files, &config())
        .into_iter()
        .map(|violation| violation.identity)
        .collect()
}

#[test]
fn a_test_that_returns_on_a_probe_is_reported() {
    let source = r#"
        #[test]
        fn mode_is_refused() {
            if File::open(&path).is_ok() {
                return;
            }
            assert!(refused());
        }

        #[tokio::test]
        async fn shared_tmp_is_refused() {
            if metadata("/tmp").unwrap().uid() == own_uid() {
                return;
            }
            let Some(root) = std::env::var_os("ROOT") else {
                return;
            };
            match probe() {
                Err(_) => return,
                Ok(()) => {}
            }
            assert!(refused(root));
        }
    "#;

    assert_eq!(
        found(&[("m", source)]),
        [
            "mode_is_refused: return under `if File::open(&path).is_ok()`",
            "shared_tmp_is_refused: return under \
             `if metadata(\"/tmp\").unwrap().uid()==own_uid()`",
            "shared_tmp_is_refused: return in the else of \
             `let Some(root)=std::env::var_os(\"ROOT\")`",
            "shared_tmp_is_refused: return in the `Err(_)` arm of `match probe()`",
        ]
    );
}

#[test]
fn a_return_that_cannot_pass_a_test_early_is_quiet() {
    let source = r#"
        use env::{enter_test_process, ran_as_another_user};

        fn helper(found: bool) {
            if found {
                return;
            }
        }

        #[test]
        fn gated() {
            if ran_as_another_user() {
                return;
            }
            if !enter_test_process(&[]) {
                return;
            }
            if !env::root_or_skip("mount") || !enter_test_process(&[]) {
                return;
            }
            let Some(db) = db::try_db().await.unwrap() else {
                return;
            };
            let only = items().filter(|item| { if item.is_none() { return false; } true });
            spawn(async move { if done() { return; } });
            assert!(only.count() > 0);
        }

        #[test]
        #[should_panic]
        fn refuses() {
            if probe() {
                return;
            }
            refuse();
        }

        #[test]
        fn ends_in_a_return() -> Result<(), Error> {
            if broken() {
                return Err(Error);
            }
            assert!(works());
            return Ok(());
        }
    "#;

    assert_eq!(found(&[("m", source)]), Vec::<String>::new());
}

#[test]
fn a_gate_answers_only_in_its_own_direction_and_name() {
    let source = r#"
        fn enter_test_process() -> bool {
            true
        }

        #[test]
        fn inverted() {
            if env::enter_test_process(&[]) {
                return;
            }
            if !env::ran_as_another_user() {
                return;
            }
            assert!(works());
        }

        #[test]
        fn another_function_of_the_name() {
            if !enter_test_process() {
                return;
            }
            if !env::root_or_skip("mount") && flag() || probe() {
                return;
            }
            assert!(works());
        }
    "#;

    assert_eq!(found(&[("m", source)]).len(), 4);
}

#[test]
fn a_block_that_block_on_runs_is_the_test() {
    let source = r#"
        #[test]
        fn blocks() {
            runtime().block_on(async {
                if probe() {
                    return;
                }
                assert!(works());
            });
        }
    "#;

    assert_eq!(
        found(&[("m", source)]),
        ["blocks: return under `if probe()`"]
    );
}

#[test]
fn a_wrapper_is_a_gate_when_it_can_only_pass_one_on() {
    let support = r"
        pub fn isolated() -> bool {
            let mut vars = Vec::new();
            for name in NAMES {
                vars.push(name);
            }
            env::enter_test_process(&vars)
        }

        pub async fn fixture() -> Result<Option<Fixture>, Error> {
            let Some(db) = db::try_db().await? else {
                return Ok(None);
            };
            seeded(db).await
        }

        async fn seeded(db: Db) -> Result<Option<Fixture>, Error> {
            Ok(Some(Fixture { db, extra: None }))
        }

        pub async fn started() -> Result<Option<Fixture>, Error> {
            let server = match start().await {
                Ok(server) => server,
                Err(error) => {
                    db::report(&error)?;
                    return Ok(None);
                }
            };
            Ok(Some(Fixture::from(server)))
        }
    ";
    let source = r"
        use crate::support::{fixture, isolated, started};

        #[test]
        fn wrapped() {
            if !isolated() {
                return;
            }
            let Some(fixture) = fixture().await? else {
                return;
            };
            let Some(server) = started().await? else {
                return;
            };
            assert!(works(fixture, server));
        }
    ";

    assert_eq!(
        found(&[("x::support", support), ("x::tests", source)]),
        Vec::<String>::new()
    );
}

#[test]
fn a_wrapper_that_can_skip_on_its_own_is_not_a_gate() {
    let source = r#"
        fn isolated() -> bool {
            if std::env::var_os("SKIP").is_some() {
                return false;
            }
            env::enter_test_process(&[])
        }

        async fn fixture() -> Result<Option<Fixture>, Error> {
            if std::env::var_os("SKIP").is_some() {
                return Ok(None);
            }
            let Some(db) = db::try_db().await? else {
                return Ok(None);
            };
            Ok(Some(Fixture { db }))
        }

        fn directory() -> Option<Fixture> {
            let root = fixture_dir()?;
            Some(Fixture { root })
        }

        #[test]
        fn wrapped() {
            if !isolated() {
                return;
            }
            let Some(fixture) = fixture().await? else {
                return;
            };
            let Some(directory) = directory() else {
                return;
            };
            assert!(works(fixture, directory));
        }
    "#;

    assert_eq!(found(&[("m", source)]).len(), 3);
}

#[test]
fn a_raw_identifier_is_not_a_keyword() {
    let named_return = r#"
        #[test]
        fn f() {
            let r#return = false;
            assert!(!r#return);
        }
    "#;
    assert_eq!(found(&[("m", named_return)]), Vec::<String>::new());
    let named_fn = r#"
        #[test]
        fn f() {
            let r#fn = 0;
            if true {
                return;
            }
            assert_eq!(r#fn, 0);
        }
    "#;
    assert_eq!(found(&[("m", named_fn)]).len(), 1);
}

#[test]
fn a_match_wrapper_must_answer_for_the_fixture_in_every_arm() {
    let source = r#"
        fn unproven() -> Option<()> {
            match db::try_db() {
                Some(_) => probe(),
                None => None,
            }
        }

        fn proven() -> Option<()> {
            match db::try_db() {
                Some(found) => {
                    check(&found);
                    Some(found)
                }
                None => None,
            }
        }

        #[test]
        fn skips_on_a_probe() {
            let Some(x) = unproven() else {
                return;
            };
            assert!(works(x));
        }

        #[test]
        fn skips_without_the_fixture() {
            let Some(x) = proven() else {
                return;
            };
            assert!(works(x));
        }
    "#;
    let found = found(&[("m", source)]);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].starts_with("skips_on_a_probe"), "{found:?}");
}

#[test]
fn a_spawned_future_inside_block_on_returns_from_itself() {
    let source = r#"
        #[test]
        fn f() {
            runtime.block_on(async {
                spawn(async {
                    if probe() {
                        return;
                    }
                });
                assert!(works());
            });
        }
    "#;
    assert_eq!(found(&[("m", source)]), Vec::<String>::new());
}

#[test]
fn a_return_taken_when_the_fixture_is_there_is_reported() {
    let source = r#"
        #[test]
        fn inverted_let() {
            let None = db::try_db() else {
                return;
            };
            assert!(false);
        }

        #[test]
        fn inverted_if_let() {
            if let None = db::try_db() {
                assert!(true);
            } else {
                return;
            }
            assert!(false);
        }

        #[test]
        fn either_arm() {
            match db::try_db() {
                Some(_) | None => return,
            }
            assert!(false);
        }
    "#;
    let found = found(&[("m", source)]);
    assert_eq!(found.len(), 3, "{found:?}");
}

#[test]
fn a_return_in_a_closure_with_a_return_type_stays_in_the_closure() {
    let source = r#"
        #[test]
        fn closures() {
            let one = |x: u8| -> u8 { return x; };
            let none = move || -> Option<u8> { return None; };
            assert_eq!(one(1), 1);
            assert!(none().is_none());
        }
    "#;
    assert_eq!(found(&[("m", source)]), Vec::<String>::new());

    let source = r#"
        #[test]
        fn the_test_still_returns() {
            let one = || -> u8 { 1 };
            if probe() {
                return;
            }
            assert_eq!(one(), 1);
        }
    "#;
    assert_eq!(found(&[("m", source)]).len(), 1);
}

/// The findings of a test that returns when `fixture`, made of `returns` and
/// `body`, gives nothing: none where `fixture` passes for a gated fixture.
fn behind(returns: &str, body: &str) -> usize {
    // A `Result` is unwrapped before the `let … else`.
    let call = if returns.starts_with("Result") {
        "fixture().unwrap()"
    } else {
        "fixture()"
    };
    let source = format!(
        "fn fixture() -> {returns} {{\n    {body}\n}}\n#[test]\nfn wrapped() {{\n    let Some(x) = {call} else {{ return; }};\n    assert!(works(x));\n}}\n"
    );
    found(&[("m", &source)]).len()
}

#[test]
fn a_filtered_some_is_not_a_fixture_answer() {
    let option = "let Some(db) = db::try_db() else { return None; };\n    ";
    let result = "let Some(db) = db::try_db() else { return Ok(None); };\n    ";
    let either = "Result<Option<Db>, Error>";
    for tail in [
        "Some(db).filter(|_| false)",
        "if flag() { return Some(db).filter(|_| false); }\n    Some(db)",
    ] {
        assert_eq!(
            behind("Option<Db>", &format!("{option}{tail}")),
            1,
            "{tail}"
        );
    }
    for tail in [
        "Ok(Some(db).filter(|_| false))",
        "if flag() { return Ok(Some(db).filter(|_| false)); }\n    Ok(Some(db))",
    ] {
        assert_eq!(behind(either, &format!("{result}{tail}")), 1, "{tail}");
    }
    // Filtered out, this one returns an error, never `Ok(None)`.
    let tail = "if flag() { return Some(db).filter(|_| false).ok_or(error()).map(Some); }\n    Ok(Some(db))";
    assert_eq!(behind(either, &format!("{result}{tail}")), 0, "{tail}");
    // A `Some` that ends its statement, its arm or its block stays one.
    for tail in [
        "if flag() { return Some(db); }\n    Some(db)",
        "match kind() {\n        Kind::A => return Some(db),\n        Kind::B => {}\n    }\n    Some(db)",
    ] {
        assert_eq!(
            behind("Option<Db>", &format!("{option}{tail}")),
            0,
            "{tail}"
        );
    }
}

#[test]
fn a_pathed_option_return_type_passes_no_none_on_through_a_question_mark() {
    let body = "let Some(db) = db::try_db() else { return None; };\n    probe()?;\n    Some(db)";
    for returns in [
        "Option<Db>",
        "std::option::Option<Db>",
        "core::option::Option<Db>",
        "::std::option::Option<Db>",
    ] {
        assert_eq!(behind(returns, body), 1, "{returns}");
    }
}

#[test]
fn a_block_after_a_binary_or_is_walked() {
    let findings = |before: &str| {
        let source = format!(
            "#[test]\nfn t() {{\n    let ready = {before} {{\n        if unavailable() {{\n            return;\n        }}\n        false\n    }};\n    assert!(ready);\n}}\n"
        );
        found(&[("m", &source)]).len()
    };
    for operand in ["probe()", "ready", "probe()?", "name == \"a\"", "(a | b)"] {
        for operator in ["||", "|"] {
            assert_eq!(
                findings(&format!("{operand} {operator}")),
                1,
                "{operand} {operator}"
            );
        }
    }
    // A closure's body returns from the closure.
    for opening in [
        "run(||",
        "run(move ||",
        "run(async ||",
        "run(async move ||",
        "run(name, |a, b|",
    ] {
        let source = format!(
            "#[test]\nfn t() {{\n    {opening} {{\n        if unavailable() {{\n            return;\n        }}\n    }});\n    assert!(works());\n}}\n"
        );
        assert_eq!(found(&[("m", &source)]).len(), 0, "{opening}");
    }
}

#[test]
fn an_earlier_closure_does_not_hide_a_block_after_a_binary_or() {
    let findings = |before: &str, after: &str| {
        let source = format!(
            "#[test]\nfn t() {{\n    {before} {{\n        if unavailable() {{\n            return;\n        }}\n        false\n    }}{after};\n    assert!(ready);\n}}\n"
        );
        found(&[("m", &source)]).len()
    };
    for (before, after) in [
        ("let one = || 1;\n    let ready = probe() |", ""),
        ("let ready = pair(|| 1, probe() |", ")"),
        ("let ready = ready || probe() |", ""),
    ] {
        assert_eq!(findings(before, after), 1, "{before}");
    }
    // A closure that returns a closure is still one.
    assert_eq!(findings("let ready = run(|| |x|", ")"), 0);
}
