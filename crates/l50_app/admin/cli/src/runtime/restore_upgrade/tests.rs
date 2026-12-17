use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use clap::Parser;
use serde_json::{Value, json};

use super::*;
use crate::{
    cli::{Cli, Commands, RuntimeCommands},
    runtime::tests::{if_match, with_server},
};

const PATH: &str = "/admin/api/v1/runtime-environments/restore-upgrade";

/// `space-admin-cli runtime restore-upgrade <args>`, parsed.
fn restore_upgrade(args: &[&str]) -> RuntimeCommands {
    let argv = ["space-admin-cli", "runtime", "restore-upgrade"]
        .iter()
        .chain(args);
    let cli = Cli::try_parse_from(argv).expect("argv should parse");
    let Commands::Runtime { command } = cli.command else {
        panic!("expected a runtime command");
    };
    command
}

fn parses(args: &[&str]) -> bool {
    Cli::try_parse_from(
        ["space-admin-cli", "runtime", "restore-upgrade"]
            .iter()
            .chain(args),
    )
    .is_ok()
}

/// The switch and policy generation the stub serves, plus every write body it
/// accepted and the `If-Match` it came with.
#[derive(Default)]
struct Stub {
    enabled: bool,
    generation: u64,
    writes: Vec<(Value, Option<String>)>,
}

type Shared = Arc<Mutex<Stub>>;

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"error": message}))).into_response()
}

fn state_name(enabled: bool) -> &'static str {
    if enabled { "enabled" } else { "paused" }
}

/// A stub of `GET`/`PUT .../restore-upgrade` that applies the contract's
/// authentication, `If-Match` and idempotency rules.
fn stub(shared: Shared) -> Router {
    async fn read(State(shared): State<Shared>, headers: HeaderMap) -> Response {
        if headers.get("authorization").is_none() {
            return error(StatusCode::UNAUTHORIZED, "Unauthorized");
        }
        let stub = shared.lock().unwrap();
        let last_change = (stub.generation > 1).then(|| {
            json!({"updated_at": "2026-12-16T19:30:00Z", "updated_by_user_id": "01900000-0000-7000-8000-0000000000aa", "reason": "synthetic change"})
        });
        Json(json!({
            "state": state_name(stub.enabled),
            "enabled": stub.enabled,
            "generation": stub.generation,
            "policy_last_change": last_change,
        }))
        .into_response()
    }

    async fn write(
        State(shared): State<Shared>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Response {
        assert_eq!(headers["authorization"], "Bearer synthetic-token");
        let mut stub = shared.lock().unwrap();
        let expected = if_match(&headers);
        let enable = match body["action"].as_str() {
            Some("enable") => true,
            Some("pause") => false,
            _ => return error(StatusCode::BAD_REQUEST, "unknown action"),
        };
        match &expected {
            None if enable => {
                return error(StatusCode::PRECONDITION_REQUIRED, "If-Match is required");
            }
            Some(generation) if *generation != stub.generation.to_string() => {
                let current = stub.generation;
                return error(
                    StatusCode::PRECONDITION_FAILED,
                    &format!("the policy is at generation {current}"),
                );
            }
            _ => {}
        }
        // Every accepted write advances the generation, a repeat included.
        stub.enabled = enable;
        stub.generation += 1;
        stub.writes.push((body, expected));
        Json(json!({
            "state": state_name(stub.enabled),
            "enabled": stub.enabled,
            "generation": stub.generation,
        }))
        .into_response()
    }

    Router::new()
        .route(PATH, get(read).put(write))
        .with_state(shared)
}

fn shared(enabled: bool, generation: u64) -> Shared {
    Arc::new(Mutex::new(Stub {
        enabled,
        generation,
        writes: Vec::new(),
    }))
}

#[test]
fn enable_requires_reason_and_generation_and_pause_only_reason() {
    assert!(parses(&["status"]));
    assert!(parses(&["enable", "--reason", "r", "--if-generation", "4"]));
    assert!(!parses(&["enable", "--reason", "r"]));
    assert!(!parses(&["enable", "--if-generation", "4"]));
    assert!(parses(&["pause", "--reason", "r"]));
    assert!(parses(&["pause", "--reason", "r", "--if-generation", "4"]));
    assert!(!parses(&["pause"]));
}

#[tokio::test]
async fn status_shows_state_generation_and_last_policy_change() {
    let shared = shared(false, 7);
    with_server(stub(shared), |client| async move {
        let rendered = client
            .runtime_command(restore_upgrade(&["status"]))
            .await
            .unwrap();
        for expected in [
            format!("Endpoint: {}", client.base_url),
            "Restore upgrades: paused (enabled: no)".to_string(),
            "Policy generation: 7".to_string(),
            "Last policy change: 2026-12-16T19:30:00Z by 01900000-0000-7000-8000-0000000000aa: synthetic change".to_string(),
        ] {
            assert!(rendered.contains(&expected), "{expected}: {rendered}");
        }

        let raw = client
            .runtime_command(restore_upgrade(&["status", "--json"]))
            .await
            .unwrap();
        let raw: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(raw["generation"], 7);
        assert_eq!(raw["state"], "paused");
    })
    .await;
}

#[tokio::test]
async fn status_at_the_bootstrap_generation_has_no_last_change() {
    with_server(stub(shared(false, 1)), |client| async move {
        let rendered = client
            .runtime_command(restore_upgrade(&["status"]))
            .await
            .unwrap();
        assert!(
            rendered.contains("Last policy change: - by -: -"),
            "{rendered}"
        );
    })
    .await;
}

#[tokio::test]
async fn enable_sends_reason_and_generation_then_pause_repeats_idempotently() {
    let state = shared(false, 4);
    with_server(stub(state.clone()), |client| async move {
        let enabled = client
            .runtime_command(restore_upgrade(&[
                "enable",
                "--reason",
                "qualified on testing",
                "--if-generation",
                "4",
            ]))
            .await
            .unwrap();
        assert!(enabled.contains("now enabled"), "{enabled}");
        assert!(enabled.contains("policy generation 5"), "{enabled}");

        // An urgent pause without a fresh read, then the same pause again:
        // both succeed and each advances the generation.
        for generation in [6, 7] {
            let paused = client
                .runtime_command(restore_upgrade(&["pause", "--reason", "hold"]))
                .await
                .unwrap();
            assert!(paused.contains("now paused"), "{paused}");
            assert!(
                paused.contains(&format!("policy generation {generation}")),
                "{paused}"
            );
        }
    })
    .await;

    let stub = state.lock().unwrap();
    assert!(!stub.enabled);
    assert_eq!(
        stub.writes,
        vec![
            (
                json!({"action": "enable", "reason": "qualified on testing"}),
                Some("4".to_string())
            ),
            (json!({"action": "pause", "reason": "hold"}), None),
            (json!({"action": "pause", "reason": "hold"}), None),
        ]
    );
}

#[tokio::test]
async fn a_stale_generation_is_refused_and_writes_nothing() {
    let state = shared(true, 9);
    with_server(stub(state.clone()), |client| async move {
        for args in [
            vec!["enable", "--reason", "r", "--if-generation", "8"],
            vec!["pause", "--reason", "r", "--if-generation", "8"],
        ] {
            let err = client
                .runtime_command(restore_upgrade(&args))
                .await
                .unwrap_err();
            let CliError::Api { status, body } = &err else {
                panic!("expected an API error, got {err:?}");
            };
            assert_eq!(*status, 412);
            assert!(body.contains("the policy is at generation 9"), "{body}");
            assert!(body.contains(STATUS_CHECK), "{body}");
        }
    })
    .await;
    let stub = state.lock().unwrap();
    assert!(stub.enabled);
    assert_eq!(stub.generation, 9);
    assert!(stub.writes.is_empty());
}

#[tokio::test]
async fn refusals_keep_the_server_error_and_add_the_next_step() {
    for (status, hint) in [
        (StatusCode::PRECONDITION_REQUIRED, "--if-generation"),
        (StatusCode::PRECONDITION_FAILED, "so nothing was written"),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "otherwise the write may have landed",
        ),
        (StatusCode::CONFLICT, "so nothing was written"),
        (StatusCode::INTERNAL_SERVER_ERROR, "may have landed"),
        (StatusCode::BAD_GATEWAY, "may have landed"),
        (StatusCode::GATEWAY_TIMEOUT, "may have landed"),
        (StatusCode::BAD_REQUEST, ""),
        (StatusCode::FORBIDDEN, ""),
        (StatusCode::UNAUTHORIZED, ""),
    ] {
        let app = Router::new().route(
            PATH,
            axum::routing::put(move || async move { error(status, "synthetic refusal") }),
        );
        with_server(app, |client| async move {
            let err = client
                .runtime_command(restore_upgrade(&[
                    "enable",
                    "--reason",
                    "r",
                    "--if-generation",
                    "1",
                ]))
                .await
                .unwrap_err();
            let CliError::Api { status: got, body } = &err else {
                panic!("expected an API error, got {err:?}");
            };
            assert_eq!(*got, status.as_u16());
            assert!(body.contains("synthetic refusal"), "{body}");
            if hint.is_empty() {
                // No hint appended: the body is still the server's JSON alone.
                assert!(
                    serde_json::from_str::<Value>(body).is_ok(),
                    "{status}: {body}"
                );
            } else {
                assert!(body.contains(hint), "{status}: {body}");
                // Only the server's own 412 and 409 can promise no write; a
                // gateway can send the others after the server committed.
                let promises_no_write = matches!(status.as_u16(), 412 | 409);
                assert_eq!(
                    body.contains("nothing was written"),
                    promises_no_write,
                    "{status}: {body}"
                );
            }
        })
        .await;
    }
}

#[tokio::test]
async fn a_pause_that_fails_in_transport_says_it_may_have_landed() {
    // Bind and drop a listener, so the port is closed and nothing answers.
    let addr = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let client = AdminClient::new(&format!("http://{addr}"), "synthetic-token").unwrap();
    let error = client
        .runtime_command(restore_upgrade(&["pause", "--reason", "r"]))
        .await
        .unwrap_err();
    assert!(matches!(error, CliError::Transport(_)), "{error:?}");
    let message = error.to_string();
    assert!(message.contains("may have landed"), "{message}");
    assert!(message.contains(STATUS_CHECK), "{message}");
}
