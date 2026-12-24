use super::*;

use pplx_space_bearer_token::{SPACE_INTERNAL_TOKEN_ENV, SPACE_NODE_API_TOKEN_PATH_ENV};

const OWNED_TOKEN: &str = "node-request-test-token";
const CALLER_ENTRY: &str = "x-space-api-route-token-ed25519";
const CALLER_VALUE: &str = "route-token";

/// What the `authorization` entry of a request held. It keeps no value, so a
/// compare that fails cannot print one.
#[derive(Debug, Eq, PartialEq)]
enum Authorization {
    TestToken,
    Other,
    Absent,
}

fn authorization_of<T>(request: &tonic::Request<T>) -> Authorization {
    let expected = format!("Bearer {OWNED_TOKEN}");
    match request.metadata().get("authorization") {
        Some(value) if value.as_bytes() == expected.as_bytes() => Authorization::TestToken,
        Some(_) => Authorization::Other,
        None => Authorization::Absent,
    }
}

/// What the entry that the caller set held. Like `Authorization`, it keeps no
/// value.
#[derive(Debug, Eq, PartialEq)]
enum CallerEntry {
    Kept,
    Other,
    Absent,
}

fn caller_entry_of<T>(request: &tonic::Request<T>) -> CallerEntry {
    match request.metadata().get(CALLER_ENTRY) {
        Some(value) if value.as_bytes() == CALLER_VALUE.as_bytes() => CallerEntry::Kept,
        Some(_) => CallerEntry::Other,
        None => CallerEntry::Absent,
    }
}

/// Run the calling test in a process whose token path names a file of this
/// test, holding `token` or absent, and whose fallback variable is removed, so
/// no token of the host is read. The parent keeps the directory until its
/// child exits. Returns true in the child, once both pins are checked.
fn enter_token_process(token: Option<&str>) -> bool {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let node_api = tokens.path().join("node-api.token");
    if let Some(token) = token {
        std::fs::write(&node_api, token).expect("write node-api token");
    }
    if !pplx_space_test_env::enter_test_process(&[
        (SPACE_INTERNAL_TOKEN_ENV, None),
        (SPACE_NODE_API_TOKEN_PATH_ENV, Some(node_api.as_os_str())),
    ]) {
        return false;
    }
    // Checked before anything resolves a token, and no message holds a value.
    let path = std::env::var_os(SPACE_NODE_API_TOKEN_PATH_ENV).map(std::path::PathBuf::from);
    let file_is_pinned = path.is_some_and(|path| match token {
        Some(token) => std::fs::read_to_string(path).is_ok_and(|found| found == token),
        None => !path.exists(),
    });
    assert!(
        file_is_pinned,
        "the token path does not name the file of this test"
    );
    assert!(
        std::env::var_os(SPACE_INTERNAL_TOKEN_ENV).is_none(),
        "the fallback token variable is set"
    );
    true
}

#[test]
fn node_request_attaches_the_bearer_of_its_token_file() {
    if !enter_token_process(Some(OWNED_TOKEN)) {
        return;
    }

    let Ok(request) = node_request_with_metadata(
        (),
        tonic::metadata::MetadataMap::new(),
        SpaceBearerToken::NodeApi,
    ) else {
        panic!("no bearer token was attached");
    };
    assert_eq!(
        authorization_of(&request),
        Authorization::TestToken,
        "the authorization entry"
    );
}

#[test]
fn node_request_preserves_caller_metadata() {
    if !enter_token_process(Some(OWNED_TOKEN)) {
        return;
    }

    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        CALLER_ENTRY,
        tonic::metadata::MetadataValue::from_static(CALLER_VALUE),
    );

    let Ok(request) = node_request_with_metadata((), metadata, SpaceBearerToken::NodeApi) else {
        panic!("no bearer token was attached");
    };

    assert_eq!(
        caller_entry_of(&request),
        CallerEntry::Kept,
        "the caller's {CALLER_ENTRY} entry"
    );
    assert_eq!(
        authorization_of(&request),
        Authorization::TestToken,
        "the authorization entry"
    );
}

#[test]
fn node_request_fails_loud_without_token() {
    if !enter_token_process(None) {
        return;
    }

    let result = node_request_with_metadata(
        (),
        tonic::metadata::MetadataMap::new(),
        SpaceBearerToken::NodeApi,
    );
    // No token file and no static fallback: deny with a retryable
    // UNAVAILABLE (mirrors SpaceBearerInterceptor) rather than sending a
    // header-less request the node would reject as UNAUTHENTICATED.
    match result {
        Ok(_) => panic!("a request was built with no token to attach"),
        Err(status) => assert_eq!(status.code(), tonic::Code::Unavailable),
    }
}
