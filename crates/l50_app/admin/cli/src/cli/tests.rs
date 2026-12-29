use super::*;
use clap::CommandFactory;

fn list_nodes_args(argv: &[&str]) -> ListNodesArgs {
    let cli = Cli::try_parse_from(argv).expect("argv should parse");
    match cli.command {
        Commands::ListNodes(args) => args,
        _ => panic!("expected list-nodes"),
    }
}

/// `--sort` is parsed by [`AdminNodeSort`]'s `FromStr` rather than a
/// CLI-local mirror of the vocabulary, so this pins the `value_parser` wiring:
/// an accepted value lands as the shared enum and a rejected one fails at
/// parse time instead of reaching the server.
#[test]
fn list_nodes_parses_the_sort_flag_into_the_shared_enum() {
    let args = list_nodes_args(&[
        "space-admin-cli",
        "list-nodes",
        "--sort",
        "drainability",
        "--role",
        "worker",
    ]);
    assert_eq!(args.sort, Some(AdminNodeSort::Drainability));

    let args = list_nodes_args(&["space-admin-cli", "list-nodes", "--sort", "name"]);
    assert_eq!(args.sort, Some(AdminNodeSort::Name));

    assert!(
        Cli::try_parse_from(["space-admin-cli", "list-nodes", "--sort", "Drainability"]).is_err(),
        "an unknown ordering must fail at parse time"
    );
}

/// The ranking has no role term and builders and cluster nodes host no
/// sandboxes, so they win every count and would lead an unfiltered ranked
/// listing. Handing that first row to `drain-node` drains a builder, so the
/// role has to be named rather than defaulted — a default would silently
/// answer a different question than the one asked.
///
/// Scoped to `drainability`: `--sort name` is the existing ordering and carries
/// no such hazard, so requiring a role there would be friction for nothing.
#[test]
fn list_nodes_requires_a_role_only_when_ranking() {
    // `.map(|_| ())` because `expect_err` would need `Cli: Debug` to render the
    // unexpected success, and deriving it on the whole command tree to satisfy
    // one test is the wrong trade.
    let err = Cli::try_parse_from(["space-admin-cli", "list-nodes", "--sort", "drainability"])
        .map(|_| ())
        .expect_err("ranking without a role must not parse");
    let message = err.to_string();
    assert!(message.contains("--role"), "{message}");

    for argv in [
        vec!["space-admin-cli", "list-nodes"],
        vec!["space-admin-cli", "list-nodes", "--sort", "name"],
        vec![
            "space-admin-cli",
            "list-nodes",
            "--long-runner-age-hours",
            "168",
        ],
    ] {
        Cli::try_parse_from(&argv).unwrap_or_else(|err| panic!("{argv:?} should parse: {err}"));
    }

    for role in ["worker", "builder", "cluster"] {
        let args = list_nodes_args(&[
            "space-admin-cli",
            "list-nodes",
            "--sort",
            "drainability",
            "--role",
            role,
        ]);
        assert_eq!(args.sort, Some(AdminNodeSort::Drainability));
    }
}

#[test]
fn list_nodes_defaults_leave_the_drainability_knobs_unset() {
    let args = list_nodes_args(&["space-admin-cli", "list-nodes"]);

    assert!(args.sort.is_none());
    assert!(args.long_runner_age_hours.is_none());
    assert!(!args.verbose);
    assert!(!args.json);
}

#[test]
fn list_nodes_parses_the_long_runner_age_and_existing_filters() {
    let args = list_nodes_args(&[
        "space-admin-cli",
        "list-nodes",
        "--role",
        "worker",
        "--drain-phase",
        "none",
        "--long-runner-age-hours",
        "168",
        "--include-deleted",
        "-v",
    ]);

    assert_eq!(args.long_runner_age_hours, Some(168));
    assert!(matches!(args.role, Some(RoleFilter::Worker)));
    assert!(matches!(args.drain_phase, Some(DrainPhaseFilter::None)));
    assert!(args.include_deleted);
    assert!(args.verbose);
}

/// The threshold is an hour count, so a fractional or unit-suffixed value is
/// not a threshold at all and has to fail before any request is built. `-1` is
/// in the list for completeness, but note it is rejected as an unknown flag
/// rather than by the `u32` — it would fail here even if the field were signed.
/// `0` does parse; what the server makes of it is the server's call.
#[test]
fn list_nodes_rejects_a_non_integer_long_runner_age() {
    for value in ["-1", "1.5", "24h"] {
        assert!(
            Cli::try_parse_from([
                "space-admin-cli",
                "list-nodes",
                "--long-runner-age-hours",
                value
            ])
            .is_err(),
            "{value} should not parse as an hour count"
        );
    }
}

/// The clap constraint names the string `"drainability"`, but the property that
/// makes a role necessary is `AdminNodeSort::needs_drainability()`. Nothing in
/// the type system ties those together, so a variant added to the shared enum
/// could rank unfiltered while the constraint stays silent — the exact failure
/// the constraint exists to prevent, reintroduced by growing the vocabulary.
///
/// Walking `ALL` makes that a CI failure rather than a latent hazard: every
/// ranking variant must require `--role`, and every non-ranking one must not.
#[test]
fn list_nodes_requires_a_role_for_every_ranking_variant() {
    for sort in AdminNodeSort::ALL {
        let bare = Cli::try_parse_from(["space-admin-cli", "list-nodes", "--sort", sort.as_str()])
            .map(|_| ());
        if sort.needs_drainability() {
            assert!(
                bare.is_err(),
                "--sort {} ranks, so it must require --role; give it an arm in \
                 `required_if_eq` on `role`",
                sort.as_str()
            );
            let args = list_nodes_args(&[
                "space-admin-cli",
                "list-nodes",
                "--sort",
                sort.as_str(),
                "--role",
                "worker",
            ]);
            assert_eq!(args.sort.as_ref(), Some(sort));
        } else {
            assert!(
                bare.is_ok(),
                "--sort {} does not rank, so it must parse without --role",
                sort.as_str()
            );
        }
    }
}

/// `sort_parser`'s whole contribution is the surface an operator discovers
/// values through — `--help`'s `[possible values]` and shell completion — and
/// none of that shows up in parse results. Swapping it back for a plain
/// `value_parser = AdminNodeSort::from_str` leaves every other test green while
/// silently emptying that surface, so assert clap actually holds the set, and
/// that it is the shared enum's rather than a copy.
#[test]
fn list_nodes_offers_the_shared_sort_vocabulary_in_help() {
    let sort = Cli::command()
        .find_subcommand("list-nodes")
        .expect("list-nodes subcommand")
        .get_arguments()
        .find(|arg| arg.get_id() == "sort")
        .expect("--sort argument")
        .clone();

    let offered: Vec<String> = sort
        .get_possible_values()
        .iter()
        .map(|value| value.get_name().to_string())
        .collect();
    let expected: Vec<String> = AdminNodeSort::ALL
        .iter()
        .map(|sort| sort.as_str().to_string())
        .collect();

    assert_eq!(
        offered, expected,
        "--sort must offer exactly AdminNodeSort::ALL"
    );
}

#[test]
fn warm_pool_cli_parses_retire_and_full_config_fields() {
    let cli = Cli::try_parse_from([
        "space-admin-cli",
        "warm-pool",
        "retire",
        "11111111-1111-1111-1111-111111111111",
        "--json",
    ])
    .expect("warm-pool retire should parse");
    match cli.command {
        Commands::WarmPool {
            command: WarmPoolCommands::Retire { pool, json },
        } => {
            assert_eq!(pool, "11111111-1111-1111-1111-111111111111");
            assert!(json);
        }
        _ => panic!("expected warm-pool retire"),
    }

    let release_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let create = Cli::try_parse_from([
        "space-admin-cli",
        "warm-pool",
        "create",
        "--template",
        "app-runtime",
        "--template-release-id",
        &release_id.to_string(),
        "--vcpu",
        "4",
        "--memory-mib",
        "8192",
        "--disk-mib",
        "32768",
        "--target-ready-slots",
        "6",
        "--refill-per-tick",
        "2",
        "--max-warming-slots",
        "4",
        "--namespace",
        "sandboxes",
        "--encryptable",
    ])
    .expect("warm-pool create with full fields should parse");
    let Commands::WarmPool {
        command: WarmPoolCommands::Create(create_args),
    } = create.command
    else {
        panic!("expected warm-pool create");
    };
    let request = crate::warm_pool_config_request(create_args);
    assert_eq!(request.template_release_id, Some(release_id));
    assert_eq!(request.disk_mib, Some(32768));
    assert!(!request.reset_disk_to_template_default);
    assert_eq!(request.namespace.as_deref(), Some("sandboxes"));
    assert!(request.encryptable);

    assert!(
        Cli::try_parse_from([
            "space-admin-cli",
            "warm-pool",
            "create",
            "--template",
            "app-runtime",
            "--vcpu",
            "4",
            "--memory-mib",
            "8192",
            "--disk-mib",
            "32768",
            "--reset-disk-to-template-default",
            "--target-ready-slots",
            "6",
            "--refill-per-tick",
            "2",
            "--max-warming-slots",
            "4",
        ])
        .is_err(),
        "--disk-mib and --reset-disk-to-template-default must conflict"
    );

    let update = Cli::try_parse_from([
        "space-admin-cli",
        "warm-pool",
        "update",
        "--template",
        "app-runtime",
        "--template-release-id",
        &release_id.to_string(),
        "--vcpu",
        "4",
        "--memory-mib",
        "8192",
        "--reset-disk-to-template-default",
        "--target-ready-slots",
        "6",
        "--refill-per-tick",
        "2",
        "--max-warming-slots",
        "4",
    ])
    .expect("warm-pool update with bare template + --template-release-id should parse");
    let Commands::WarmPool {
        command: WarmPoolCommands::Update(update_args),
    } = update.command
    else {
        panic!("expected warm-pool update");
    };
    let update_req = crate::warm_pool_update_request(&update_args).unwrap();
    assert_eq!(update_req.template_name, "app-runtime");
    assert_eq!(update_req.content_hash, None);
    assert_eq!(update_req.template_release_id, Some(release_id));
    assert!(update_req.reset_disk_to_template_default);

    for (template, target_release) in [
        ("app-runtime", None),
        ("app-runtime:latest", Some(release_id)),
        ("app-runtime@sha256:0123456789ab", Some(release_id)),
    ] {
        let mut rejected_args = update_args_for(template);
        rejected_args.template_release_id = target_release;
        assert!(
            crate::warm_pool_update_request(&rejected_args).is_err(),
            "{template} with release={target_release:?} must fail"
        );
    }
}

fn update_args_for(template: &str) -> WarmPoolUpdateArgs {
    WarmPoolUpdateArgs {
        template: template.to_string(),
        template_release_id: None,
        vcpu: 2,
        memory_mib: 4096,
        disk_mib: None,
        reset_disk_to_template_default: false,
        target_ready_slots: 1,
        refill_per_tick: 1,
        max_warming_slots: 1,
        namespace: None,
        disabled: false,
        encryptable: false,
        json: false,
    }
}

fn parse_drain(args: &[&str]) -> Result<Cli, clap::Error> {
    let argv = ["space-admin-cli", "drain-node"]
        .into_iter()
        .chain(args.iter().copied());
    Cli::try_parse_from(argv)
}

#[test]
fn drain_node_parses_legacy_v1_and_explicit_v2_requests() {
    use pplx_space_admin_protocol::{DrainRequest, NodeDrainEngine};
    use pplx_space_node_model::NodeDrainMode;

    let uuid = "11111111-2222-3333-4444-555555555555";
    let max_hold = MAX_V2_HOLD_SECONDS.to_string();

    for (args, expected) in [
        (&["11111111"][..], DrainRequest::default()),
        (
            &[uuid, "--forced", "--no-replace-after-terminate"],
            DrainRequest {
                replace_after_terminate: Some(false),
                mode: NodeDrainMode::Forced,
                ..DrainRequest::default()
            },
        ),
        (
            &[
                uuid,
                "--engine",
                "v2",
                "--hold-seconds",
                "0",
                "--no-replace-after-terminate",
            ],
            DrainRequest {
                replace_after_terminate: Some(false),
                require_undrained: true,
                engine: Some(NodeDrainEngine::V2),
                hold_seconds: Some(0),
                ..DrainRequest::default()
            },
        ),
        (
            &[uuid, "--engine", "v2", "--hold-seconds", &max_hold],
            DrainRequest {
                require_undrained: true,
                engine: Some(NodeDrainEngine::V2),
                hold_seconds: Some(MAX_V2_HOLD_SECONDS),
                ..DrainRequest::default()
            },
        ),
    ] {
        let Commands::Drain {
            no_replace_after_terminate,
            forced,
            engine,
            hold_seconds,
            ..
        } = parse_drain(args)
            .unwrap_or_else(|e| panic!("{args:?}: {e}"))
            .command
        else {
            panic!("expected drain-node");
        };
        let actual =
            crate::build_drain_request(engine, hold_seconds, forced, no_replace_after_terminate);
        assert_eq!(actual.engine, expected.engine, "{args:?}");
        assert_eq!(actual.hold_seconds, expected.hold_seconds, "{args:?}");
        assert_eq!(actual.mode, expected.mode, "{args:?}");
        assert_eq!(
            actual.require_undrained, expected.require_undrained,
            "{args:?}"
        );
        assert_eq!(
            actual.replace_after_terminate, expected.replace_after_terminate,
            "{args:?}"
        );
    }
}

#[test]
fn drain_node_rejects_invalid_v2_flag_combinations_and_holds() {
    let uuid = "11111111-2222-3333-4444-555555555555";
    let over_max = (MAX_V2_HOLD_SECONDS + 1).to_string();

    for args in [
        &[uuid, "--engine", "v2"][..],
        &[uuid, "--hold-seconds", "0"],
        &[uuid, "--engine", "v2", "--hold-seconds", "0", "--forced"],
        &[uuid, "--engine", "v2", "--forced"],
        &[uuid, "--hold-seconds", "0", "--forced"],
        &[uuid, "--engine", "v1"],
        &[uuid, "--engine", "v1", "--hold-seconds", "0"],
        &[uuid, "--engine", "V2", "--hold-seconds", "0"],
        &[uuid, "--engine", "v2", "--hold-seconds", "-1"],
        &[uuid, "--engine", "v2", "--hold-seconds", "abc"],
        &[uuid, "--engine", "v2", "--hold-seconds", &over_max],
        &[
            uuid,
            "--engine",
            "v2",
            "--hold-seconds",
            "18446744073709551616",
        ],
        &[
            uuid,
            "22222222-3333-4444-5555-666666666666",
            "--engine",
            "v2",
            "--hold-seconds",
            "0",
        ],
    ] {
        assert!(parse_drain(args).is_err(), "args must fail parse: {args:?}");
    }
}
