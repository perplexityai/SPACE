use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use super::*;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use clap::Parser;
use serde_json::{Value, json};
use tokio::{io::AsyncReadExt, sync::mpsc};

use crate::{
    cli::{Cli, Commands},
    runtime::tests::{if_match, with_server},
};

const REV: &str = "01900000-0000-7000-8000-0000000000e1";
const BASE: &str = "01900000-0000-7000-8000-0000000000e0";
const R1: &str = "01900000-0000-7000-8000-0000000000f1";
const R2: &str = "01900000-0000-7000-8000-0000000000f2";
const R3: &str = "01900000-0000-7000-8000-0000000000f3";
const N1: &str = "01900000-0000-7000-8000-0000000000a1";
const N2: &str = "01900000-0000-7000-8000-0000000000a2";
const N3: &str = "01900000-0000-7000-8000-0000000000a3";
const USER: &str = "01900000-0000-7000-8000-0000000000aa";

/// `space-admin-cli firewall <args>`, parsed.
fn firewall(args: &[&str]) -> FirewallCommands {
    let cli = Cli::try_parse_from(["space-admin-cli", "firewall"].iter().chain(args))
        .expect("argv should parse");
    let Commands::Firewall { command } = cli.command else {
        panic!("expected a firewall command");
    };
    command
}

/// Whether `space-admin-cli firewall <args>` parses.
fn firewall_parses(args: &[&str]) -> bool {
    Cli::try_parse_from(["space-admin-cli", "firewall"].iter().chain(args)).is_ok()
}

fn document() -> Value {
    json!({"schema_version": 1, "rules": [{"id": "allow-dns", "all_of": [
        {"left": {"payload": {"protocol": "udp", "field": "dport"}}, "op": "==", "right": 53}
    ]}]})
}

fn rollout_json(id: &str, phase: &str) -> Value {
    json!({
        "id": id,
        "to_revision_id": REV,
        "phase": phase,
        "generation": 2,
        "reason": "allow dns",
        "created_at": "2026-11-01T00:00:00Z",
        "created_by_user_id": USER,
        "updated_at": "2026-11-01T01:00:00Z",
        "updated_by_user_id": null,
        "finished_at": null,
        "targets": 10,
        "items": {"unissued": 4, "awaiting_proof": 3, "in_flight": 2, "done": 1, "failed": 0},
        "skipped": 0,
        "skips": {"node_offline": 0, "node_unregistered": 0, "node_fenced": 0, "unrecorded": 0},
        "adopted": false,
        "awaiting_promotion": true,
    })
}

fn item_json(node: &str) -> Value {
    json!({
        "node_id": node, "phase": "failed", "attempts": 3, "last_error": "proof timed out",
        "issued": {"assignment_generation": 4242, "issued_at": "2026-11-01T00:30:00Z"},
        "next_check_at": null, "lease_expires_at": null, "updated_at": "2026-11-01T00:40:00Z",
        "current_assignment": null, "assignment_changed_since_issue": null, "evidence": null,
    })
}

/// The cells of the table row that contains `key`.
fn row(table: &str, key: &str) -> Vec<String> {
    let line = table
        .lines()
        .find(|line| line.contains(key))
        .unwrap_or_else(|| panic!("no row for {key}: {table}"));
    line.split(['│', '┆'])
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
        .map(String::from)
        .collect()
}

/// Catches a revision written in a shape push doesn't send back as the same
/// document, an edited file overwritten, and an empty default that fails to
/// decode.
#[tokio::test]
async fn rules_show_and_revision_render_the_document_and_out_writes_it() {
    let (sender, mut pushed) = mpsc::channel(1);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("revision.json");
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rules",
            get(|| async { Json(json!({"adopted_revision_id": REV, "revision": document()})) }),
        )
        .route(
            "/admin/api/v1/firewall-rules/revisions/{id}",
            get(|Path(id): Path<String>| async move {
                Json(json!({"revision_id": id, "created_at": "2026-11-01T00:00:00Z", "revision": document()}))
            }),
        )
        .route(
            "/admin/api/v1/firewall-rollouts",
            post(|State(sender): State<mpsc::Sender<Value>>, Json(body): Json<Value>| async move {
                sender.send(body).await.unwrap();
                StatusCode::CONFLICT
            }),
        )
        .with_state(sender);
    with_server(app, |client| async move {
        let shown = client
            .firewall_command(firewall(&["rules", "show"]))
            .await
            .unwrap();
        assert_eq!(
            shown,
            format!(
                "Adopted revision: {REV}\n{}",
                serde_json::to_string_pretty(&document()).unwrap()
            )
        );
        let raw = client
            .firewall_command(firewall(&["rules", "show", "--json"]))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["adopted_revision_id"],
            REV
        );

        let shown = client
            .firewall_command(firewall(&["rules", "revision", REV]))
            .await
            .unwrap();
        assert!(
            shown.starts_with(&format!(
                "Revision {REV}, created 2026-11-01T00:00:00Z:\n{{"
            )),
            "{shown}"
        );
        let raw = client
            .firewall_command(firewall(&["rules", "revision", REV, "--json"]))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["revision_id"],
            REV
        );

        let written = client
            .firewall_command(firewall(&[
                "rules",
                "revision",
                REV,
                "--out",
                out.to_str().unwrap(),
            ]))
            .await
            .unwrap();
        assert_eq!(
            written,
            format!("Wrote revision {REV} to {}.", out.display())
        );
        let again = client
            .firewall_command(firewall(&[
                "rules",
                "revision",
                REV,
                "--out",
                out.to_str().unwrap(),
            ]))
            .await
            .unwrap_err();
        assert!(again.to_string().contains("could not write"), "{again}");
        // Fetch, then push the file as it is: the server gets the same document.
        client
            .firewall_command(firewall(&[
                "rollout",
                "push",
                "--file",
                out.to_str().unwrap(),
                "--expected-default",
                REV,
                "--reason",
                "r",
            ]))
            .await
            .unwrap_err();
        assert_eq!(pushed.try_recv().unwrap()["revision"], document());
    })
    .await;

    let app = Router::new().route(
        "/admin/api/v1/firewall-rules",
        get(|| async { Json(json!({"adopted_revision_id": null, "revision": null})) }),
    );
    with_server(app, |client| async move {
        let shown = client
            .firewall_command(firewall(&["rules", "show"]))
            .await
            .unwrap();
        assert_eq!(shown, "Nothing is adopted.");
    })
    .await;
}

/// Catches a show that drops the targets denominator, a count, adoption or
/// promotion readiness.
#[tokio::test]
async fn rollout_show_renders_phase_targets_counts_adoption_and_promotion() {
    let app = Router::new().route(
        "/admin/api/v1/firewall-rollouts/{spec}",
        get(|Path(spec): Path<String>| async move { Json(rollout_json(&spec, "canary")) }),
    );
    with_server(app, |client| async move {
        let rendered = client
            .firewall_command(firewall(&["rollout", "show", R3]))
            .await
            .unwrap();
        assert_eq!(
            rendered,
            format!(
                "Rollout: {R3}\nRevision: {REV}\nPhase: canary (generation 2)\n\
                 Items: 10 targets: 4 unissued, 3 awaiting proof, 2 in flight, 1 done, 0 failed\n\
                 Adopted: no\nPromotion ready: yes\nReason: allow dns\n\
                 Created: 2026-11-01T00:00:00Z by {USER}\n\
                 Updated: 2026-11-01T01:00:00Z by the controller"
            )
        );
        let raw = client
            .firewall_command(firewall(&["rollout", "show", R3, "--json"]))
            .await
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&raw).unwrap()["targets"], 10);
    })
    .await;
}

/// Catches a completed rollout shown without its skipped targets, their
/// reasons or the way to list them, looking like a clean one; a server that
/// doesn't report them shown as having none; and a rolling rollout's offline
/// skips not shown. The show test above catches a line added to a rollout
/// with no skips.
#[tokio::test]
async fn rollout_show_renders_a_completed_rollouts_skipped_targets() {
    let app = Router::new().route(
        "/admin/api/v1/firewall-rollouts/{spec}",
        get(|Path(spec): Path<String>| async move {
            let mut rollout = rollout_json(&spec, "completed");
            rollout["finished_at"] = json!("2026-11-01T02:00:00Z");
            match spec.as_str() {
                R1 => {
                    rollout["skipped"] = json!(2);
                    rollout["skips"] = json!({"node_offline": 1, "node_unregistered": 0, "node_fenced": 0, "unrecorded": 1});
                }
                R2 => {}
                N1 => {
                    rollout = rollout_json(&spec, "rolling");
                    rollout["skips"]["node_offline"] = json!(1);
                }
                // A server from before the count.
                _ => {
                    if let Some(fields) = rollout.as_object_mut() {
                        fields.remove("skipped");
                        fields.remove("skips");
                    }
                }
            }
            Json(rollout)
        }),
    );
    with_server(app, |client| async move {
        let r1 = format!(
            "2 (node_offline 1, node_unregistered 0, node_fenced 0, unrecorded 1)\n\
             Skipped targets proved nothing: list them with \
             `firewall rollout items {R1} --phase pending`, then re-roll as the README says."
        );
        for (id, skipped) in [(R1, r1.as_str()), (R2, "0"), (R3, "unknown")] {
            let rendered = client
                .firewall_command(firewall(&["rollout", "show", id]))
                .await
                .unwrap();
            assert!(
                rendered.ends_with(&format!(
                    "\nFinished: 2026-11-01T02:00:00Z\nSkipped: {skipped}"
                )),
                "{id}: {rendered}"
            );
        }
        let rendered = client
            .firewall_command(firewall(&["rollout", "show", N1]))
            .await
            .unwrap();
        assert!(
            rendered.ends_with(
                "\nSkipped offline: 1 (never leased again; completion counts them as skipped)"
            ),
            "{rendered}"
        );
    })
    .await;
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default)]
    unfinished: bool,
    phase: Option<String>,
    after: Option<String>,
}

/// Catches newest-first rollout pages refused as a cursor that went
/// backwards, node-order item pages refused the other way, a repeated or
/// rising cursor followed, a lost filter, a column out of place, a skip count
/// missing from the list, and an item's blocker, skip, node state, current
/// revision or evidence age dropped or required of an older server.
#[tokio::test]
async fn list_and_items_follow_every_page() {
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rollouts",
            get(|Query(query): Query<PageQuery>| async move {
                let page = |id, next: Option<&str>| json!({"rollouts": [rollout_json(id, "completed")], "next_after": next});
                // Three pages, so the second cursor is compared with the first;
                // unfinished repeats a cursor.
                Json(match (query.unfinished, query.after.as_deref()) {
                    (false, None) => page(R3, Some(R3)),
                    (false, Some(R3)) => page(R2, Some(R2)),
                    (false, Some(R2)) => page(R1, None),
                    (true, _) => page(R3, Some(R3)),
                    other => panic!("unexpected query {other:?}"),
                })
            }),
        )
        .route(
            "/admin/api/v1/firewall-rollouts/{id}/items",
            get(|Path(id): Path<String>, Query(query): Query<PageQuery>| async move {
                assert_eq!(id, R3);
                Json(match (query.phase.as_deref(), query.after.as_deref()) {
                    (Some("in_flight"), None) => json!({"items": [], "next_after": null}),
                    (None, None) => json!({"items": [item_json(N1)], "next_after": N1}),
                    (None, Some(N1)) => {
                        let mut offline = item_json(N2);
                        offline["phase"] = json!("pending");
                        offline["blocker"] = json!("skipped");
                        offline["skip"] = json!({"reason": "node_offline", "skipped_at": "2026-11-01T00:20:00Z", "offline_since": "2026-11-01T00:05:00Z"});
                        offline["node"] = json!({"registered": true, "fenced": false, "online": false, "offline_since": "2026-11-01T00:05:00Z"});
                        offline["current_assignment"] = json!({"assignment_generation": 4242, "revision_id": REV});
                        offline["evidence"] = json!({"accepted_round": 3, "round_issued_at": "2026-11-01T00:00:00Z", "age_seconds": 700, "within_report_window": false});
                        json!({"items": [offline], "next_after": N2})
                    }
                    (None, Some(N2)) => json!({"items": [item_json(N3)], "next_after": null}),
                    other => panic!("unexpected query {other:?}"),
                })
            }),
        );
    with_server(app, |client| async move {
        let rendered = client
            .firewall_command(firewall(&["rollout", "list"]))
            .await
            .unwrap();
        for id in [R3, R2] {
            assert!(rendered.contains(id), "{id}: {rendered}");
        }
        assert_eq!(
            row(&rendered, R1),
            [
                R1,
                REV,
                "completed",
                "2",
                "10",
                "4",
                "3",
                "2",
                "1",
                "0",
                "0",
                "no",
                "2026-11-01T00:00:00Z",
                USER,
                "allow dns"
            ]
        );
        let raw = client
            .firewall_command(firewall(&["rollout", "list", "--json"]))
            .await
            .unwrap();
        let raw: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(raw["rollouts"][2]["id"], R1);
        assert_eq!(raw["next_after"], Value::Null);
        let error = client
            .firewall_command(firewall(&["rollout", "list", "--unfinished"]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("didn't advance"), "{error}");

        let rendered = client
            .firewall_command(firewall(&["rollout", "items", R3]))
            .await
            .unwrap();
        assert!(rendered.contains(N2) && rendered.contains(N3), "{rendered}");
        // N1 has no blocker, skip or node field, as an older server sends.
        assert_eq!(
            row(&rendered, N1),
            [
                N1,
                "failed",
                "-",
                "-",
                "-",
                "-",
                "-",
                "3",
                "4242",
                "proof timed out"
            ]
        );
        assert_eq!(
            row(&rendered, N2),
            [
                N2,
                "pending",
                "skipped",
                "node_offline",
                "offline since 2026-11-01T00:05:00Z",
                REV,
                "700s",
                "3",
                "4242",
                "proof timed out"
            ]
        );
        let raw = client
            .firewall_command(firewall(&["rollout", "items", R3, "--json"]))
            .await
            .unwrap();
        let raw: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(raw["items"][2]["node_id"], N3);
        let none = client
            .firewall_command(firewall(&["rollout", "items", R3, "--phase", "in_flight"]))
            .await
            .unwrap();
        assert_eq!(none, "No items.");
    })
    .await;

    let rising = Router::new().route(
        "/admin/api/v1/firewall-rollouts",
        get(|Query(query): Query<PageQuery>| async move {
            // Ends after the rise, so only the direction check refuses it.
            let next = match query.after.as_deref() {
                None => Some(R2),
                Some(R2) => Some(R3),
                _ => None,
            };
            Json(json!({"rollouts": [], "next_after": next}))
        }),
    );
    with_server(rising, |client| async move {
        let error = client
            .firewall_command(firewall(&["rollout", "list"]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("didn't advance"), "{error}");
    })
    .await;
}

/// Catches a push that parses and re-serializes the file (dropping a
/// duplicate key or its layout), a `none` default sent as anything but
/// null, and a review rendered without its changes.
#[tokio::test]
async fn push_sends_the_files_bytes_and_the_expected_default() {
    let (sender, mut requests) = mpsc::channel(4);
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rollouts",
            post(|State(sender): State<mpsc::Sender<String>>, body: String| async move {
                let first = body.contains(r#""expected_adopted_revision_id":null"#);
                sender.send(body).await.unwrap();
                let review = if first {
                    json!({"kind": "first_push"})
                } else {
                    json!({"kind": "against", "base_revision_id": BASE, "reordered": true,
                           "changes": [{"change": "added", "rule_id": "allow-dns"},
                                       {"change": "removed", "rule_id": "allow-ntp"}]})
                };
                (
                    StatusCode::CREATED,
                    Json(json!({"revision_id": REV, "rollout_id": R3, "generation": 0, "review": review})),
                )
            }),
        )
        .with_state(sender);
    // The server's decoder refuses this; the CLI must not repair it.
    let duplicate = r#"{"schema_version":1,"rules":[],"rules":[]}"#;
    let edited = "{\n  \"rules\": [],\n  \"schema_version\": 1\n}";
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("duplicate.json");
    let second = dir.path().join("edited.json");
    std::fs::write(&first, format!("{duplicate}\n")).unwrap();
    std::fs::write(&second, edited).unwrap();
    let (first_file, second_file) = (&first, &second);
    with_server(app, |client| async move {
        let push = |file: &std::path::Path, expected: &str| {
            firewall(&[
                "rollout", "push", "--file", file.to_str().unwrap(),
                "--expected-default", expected, "--reason", "allow dns",
            ])
        };
        let rendered = client.firewall_command(push(first_file, "none")).await.unwrap();
        assert_eq!(
            requests.try_recv().unwrap(),
            format!(r#"{{"expected_adopted_revision_id":null,"reason":"allow dns","revision":{duplicate}}}"#)
        );
        assert_eq!(
            rendered,
            format!(
                "Started rollout {R3} (generation 0) for revision {REV}.\n\
                 Review: first push, with no adopted revision to compare.\n\
                 Next: once `firewall rollout show {R3}` says \"Promotion ready: yes\", run \
                 `firewall rollout promote {R3} --if-generation 0 --reason TEXT`."
            )
        );

        let rendered = client.firewall_command(push(second_file, BASE)).await.unwrap();
        assert_eq!(
            requests.try_recv().unwrap(),
            format!(r#"{{"expected_adopted_revision_id":"{BASE}","reason":"allow dns","revision":{edited}}}"#)
        );
        assert!(
            rendered.contains(&format!(
                "\nReview against {BASE}: added allow-dns, removed allow-ntp, rule order changed.\n"
            )),
            "{rendered}"
        );

        let raw = client
            .firewall_command(firewall(&[
                "rollout",
                "push",
                "--file",
                second_file.to_str().unwrap(),
                "--expected-default",
                BASE,
                "--reason",
                "allow dns",
                "--json",
            ]))
            .await
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&raw).unwrap()["rollout_id"], R3);
    })
    .await;
}

/// Catches a rollback sent anywhere but `:rollback`, a `--to` that doesn't
/// name the target (or a target named without one), a `none` default sent as
/// anything but null, and a review with no changes rendered as nothing.
#[tokio::test]
async fn rollback_names_its_target_only_with_to() {
    let (sender, mut requests) = mpsc::channel(2);
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rollouts:rollback",
            post(
                |State(sender): State<mpsc::Sender<Value>>, Json(body): Json<Value>| async move {
                    sender.send(body).await.unwrap();
                    let review = json!({"kind": "against", "base_revision_id": BASE,
                                        "changes": [], "reordered": false});
                    (
                        StatusCode::CREATED,
                        Json(json!({"revision_id": REV, "rollout_id": R3, "generation": 0, "review": review})),
                    )
                },
            ),
        )
        .with_state(sender);
    with_server(app, |client| async move {
        let rendered = client
            .firewall_command(firewall(&[
                "rollout",
                "rollback",
                "--to",
                REV,
                "--expected-default",
                BASE,
                "--reason",
                "undo",
            ]))
            .await
            .unwrap();
        assert_eq!(
            requests.try_recv().unwrap(),
            json!({"expected_adopted_revision_id": BASE, "reason": "undo", "revision_id": REV})
        );
        assert!(
            rendered.starts_with(&format!(
                "Started rollout {R3} (generation 0) for revision {REV}.\n\
                 Review against {BASE}: no rule changes.\n"
            )),
            "{rendered}"
        );

        let raw = client
            .firewall_command(firewall(&[
                "rollout",
                "rollback",
                "--expected-default",
                "none",
                "--reason",
                "undo",
                "--json",
            ]))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["rollout_id"],
            R3
        );
        // Absent or null: either leaves the target to the server.
        let sent = requests.try_recv().unwrap();
        // Required though null: the server refuses a body without it.
        assert_eq!(sent.get("expected_adopted_revision_id"), Some(&Value::Null));
        assert_eq!(sent["revision_id"], Value::Null);
    })
    .await;
}

type Recorded = (String, Value, Option<String>);

/// Catches a verb sent to the wrong path, without `If-Match` or the reason, an
/// abort that doesn't point to the items or to rollback, and a
/// resume to canary without the promote-again hint (or a resume to rolling
/// with it).
#[tokio::test]
async fn phase_changes_send_the_generation_and_the_reason() {
    let (sender, mut requests) = mpsc::channel(4);
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rollouts/{spec}",
            post(
                |State(sender): State<mpsc::Sender<Recorded>>,
                 Path(spec): Path<String>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    let (id, verb) = spec.rsplit_once(':').unwrap();
                    let phase = match verb {
                        "pause" => "paused",
                        "resume" if body["reason"] == "rolling" => "rolling",
                        "resume" => "canary",
                        "promote" => "rolling",
                        _ => "aborted",
                    };
                    let response = json!({"id": id, "phase": phase, "generation": 5});
                    sender
                        .send((spec.clone(), body, if_match(&headers)))
                        .await
                        .unwrap();
                    Json(response)
                },
            ),
        )
        .with_state(sender);
    with_server(app, |client| async move {
        let promote_again = format!(
            "\nIf it had been promoted, promote it again once `firewall rollout show {R3}` \
             says \"Promotion ready: yes\"."
        );
        let abort_note = format!(
            "\nNodes may still be assigned its revision: `firewall rollout items {R3} --json` \
             shows each node's current_assignment. Only `firewall rollout rollback` proves a \
             former default is enforced."
        );
        for (verb, reason, phase, note) in [
            ("pause", "pause", "paused", ""),
            ("resume", "canary", "canary", promote_again.as_str()),
            ("resume", "rolling", "rolling", ""),
            ("promote", "promote", "rolling", ""),
            ("abort", "abort", "aborted", abort_note.as_str()),
        ] {
            let rendered = client
                .firewall_command(firewall(&[
                    "rollout",
                    verb,
                    R3,
                    "--reason",
                    reason,
                    "--if-generation",
                    "4",
                ]))
                .await
                .unwrap();
            assert_eq!(
                rendered,
                format!("Rollout {R3} is now {phase} (generation 5).{note}")
            );
            assert_eq!(
                requests.try_recv().unwrap(),
                (
                    format!("{R3}:{verb}"),
                    json!({"reason": reason}),
                    Some("4".into())
                )
            );
        }
        let raw = client
            .firewall_command(firewall(&[
                "rollout",
                "pause",
                R3,
                "--reason",
                "r",
                "--if-generation",
                "4",
                "--json",
            ]))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["phase"],
            "paused"
        );
    })
    .await;
}

/// Catches a refusal reworded or swallowed: the stale push's current
/// default and the 412's generation reach the operator.
#[tokio::test]
async fn refusals_come_back_with_the_servers_status_and_body() {
    let app = Router::new()
        .route(
            "/admin/api/v1/firewall-rollouts",
            post(|| async {
                (
                    StatusCode::CONFLICT,
                    Json(json!({"error": "the adopted revision changed", "adopted_revision_id": BASE})),
                )
            }),
        )
        .route(
            "/admin/api/v1/firewall-rollouts/{spec}",
            post(|| async {
                (
                    StatusCode::PRECONDITION_FAILED,
                    Json(json!({"error": "stale", "refusal": "stale", "phase": "canary", "generation": 7})),
                )
            }),
        );
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("refused.json");
    std::fs::write(&file, r#"{"schema_version":1,"rules":[]}"#).unwrap();
    let path = file.to_str().unwrap();
    with_server(app, |client| async move {
        let cases = [
            (
                firewall(&[
                    "rollout",
                    "push",
                    "--file",
                    path,
                    "--expected-default",
                    "none",
                    "--reason",
                    "r",
                ]),
                409,
                BASE.to_string(),
            ),
            (
                firewall(&[
                    "rollout",
                    "pause",
                    R3,
                    "--reason",
                    "r",
                    "--if-generation",
                    "6",
                ]),
                412,
                r#""generation": 7"#.to_string(),
            ),
        ];
        for (command, want_status, want_body) in cases {
            let error = client.firewall_command(command).await.unwrap_err();
            let CliError::Api { status, body } = &error else {
                panic!("expected an API error, got {error:?}");
            };
            assert_eq!(*status, want_status);
            assert!(body.contains(&want_body), "{body}");
        }
    })
    .await;
}

/// Catches a retried write, one whose transport failure doesn't name the
/// command that shows whether it landed, and a rollback's that doesn't say
/// to retry only with `--to`.
#[tokio::test]
async fn a_write_that_fails_in_transport_is_sent_once_and_names_the_check() {
    // Each connection reads the request and closes without answering. A
    // fresh connection is never retried by hyper, and reqwest re-sends only
    // HTTP/2 refusals, so a count above one is the CLI's own retry.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&requests);
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut [0; 4096]).await;
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let client = AdminClient::new(&format!("http://{addr}"), "synthetic-token").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("lost.json");
    std::fs::write(&file, r#"{"schema_version":1,"rules":[]}"#).unwrap();
    let push = [
        "rollout",
        "push",
        "--file",
        file.to_str().unwrap(),
        "--expected-default",
        "none",
        "--reason",
        "r",
    ];
    let pause = [
        "rollout",
        "pause",
        R3,
        "--reason",
        "r",
        "--if-generation",
        "1",
    ];
    let rollback = [
        "rollout",
        "rollback",
        "--expected-default",
        BASE,
        "--reason",
        "r",
    ];
    let push_check = "check with `firewall rollout list` before retrying";
    let pause_check = format!("check with `firewall rollout show {R3}` before retrying");
    let rollback_check = "check with `firewall rollout list` before retrying. Finished \
                          rollouts count: an aborted rollback is one. Retry only with \
                          `--to <revision>`; without it, the target can change.";
    for (sent, args, check) in [
        (1, &push[..], push_check),
        (2, &pause[..], pause_check.as_str()),
        (3, &rollback[..], rollback_check),
    ] {
        let error = client.firewall_command(firewall(args)).await.unwrap_err();
        assert!(matches!(error, CliError::Transport(_)), "{error:?}");
        assert!(error.to_string().ends_with(check), "{error}");
        assert_eq!(requests.load(Ordering::SeqCst), sent);
    }
    server.abort();
}

/// Catches a phase change without its generation, or a push or rollback
/// without its default, reaching the server, and a file that isn't one JSON
/// value.
#[tokio::test]
async fn arguments_are_checked_before_anything_is_sent() {
    assert!(!firewall_parses(&["rollout", "pause", R3, "--reason", "r"]));
    assert!(!firewall_parses(&["rollout", "rollback", "--reason", "r"]));
    let push = |extra: &[&'static str]| {
        let mut args = vec!["rollout", "push", "--file", "f", "--reason", "r"];
        args.extend_from_slice(extra);
        firewall_parses(&args)
    };
    assert!(!push(&[]));
    assert!(!push(&["--expected-default", "null"]));
    assert!(!firewall_parses(&[
        "rules", "revision", REV, "--out", "f", "--json"
    ]));

    // Nothing listens here, so reaching the server would be a transport error.
    let addr = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let client = AdminClient::new(&format!("http://{addr}"), "synthetic-token").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let truncated = dir.path().join("truncated.json");
    std::fs::write(&truncated, r#"{"schema_version":1,"rules":["#).unwrap();
    let missing = dir.path().join("missing.json");
    for (file, want) in [
        (&truncated, "is not one JSON value"),
        (&missing, "could not read"),
    ] {
        let error = client
            .firewall_command(firewall(&[
                "rollout",
                "push",
                "--file",
                file.to_str().unwrap(),
                "--expected-default",
                "none",
                "--reason",
                "r",
            ]))
            .await
            .unwrap_err();
        assert!(matches!(error, CliError::Argument(_)), "{error:?}");
        assert!(error.to_string().contains(want), "{error}");
    }
}
