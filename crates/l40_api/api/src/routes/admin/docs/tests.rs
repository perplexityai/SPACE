use super::{ADMIN_LLMS_TXT, admin_openapi_value};
use std::collections::BTreeMap;

#[test]
fn admin_openapi_stub_is_admin_only() {
    let spec = admin_openapi_value();

    assert_eq!(spec["openapi"], "3.1.0");
    assert_eq!(spec["servers"][0]["url"], "/v1");
    let paths = spec["paths"]
        .as_object()
        .expect("paths should be an object");

    // The admin mount never republishes the public-API-prefixed path.
    assert!(!paths.contains_key("/v1/sandboxes"));

    // Pin the full sorted path -> HTTP-method set. A superset of every
    // `contains_key`/`get(method).is_some()` check the old ladder ran: an
    // unexpected route (or a route missing an expected method) shows up as a
    // snapshot diff instead of silently compiling.
    let paths_by_method: BTreeMap<&str, Vec<&str>> = paths
        .iter()
        .map(|(path, item)| {
            let mut methods: Vec<&str> = item
                .as_object()
                .expect("path item should be an object")
                .keys()
                .map(String::as_str)
                .collect();
            methods.sort_unstable();
            (path.as_str(), methods)
        })
        .collect();
    insta::assert_json_snapshot!(paths_by_method);
}

#[test]
fn admin_llms_txt_advertises_admin_roots() {
    assert!(ADMIN_LLMS_TXT.contains("SPACE Admin API"));
    assert!(ADMIN_LLMS_TXT.contains("/openapi.json on admin.api.space hosts"));
    assert!(ADMIN_LLMS_TXT.contains("/admin/api/openapi.json on shared hosts"));
    assert!(ADMIN_LLMS_TXT.contains("/v1 on admin.api.space hosts"));
    assert!(ADMIN_LLMS_TXT.contains("/admin/api/v1 on shared hosts"));
    assert!(ADMIN_LLMS_TXT.contains("/e2b/api on shared hosts"));
}

/// The `:drain` stub carries operator guidance an operator acts on, and the
/// path→method snapshot does not look at descriptions at all — so before this
/// test the wording was unpinned.
///
/// Asserts the *facts*, not the wording: that the destructive consequence of
/// `forced` is stated as unrecoverable, that its lack of a grace period is
/// stated, that both pre-flight gauges are named (neither is a superset of what
/// the sweep destroys, so naming one is worse than naming none), and that the
/// four ways `:drain` can 409 are all reachable from the response description.
/// Phrase-level assertions rather than a snapshot, so rewording is free and
/// dropping a fact is not.
#[test]
fn the_drain_stub_states_what_forced_mode_destroys() {
    let spec = admin_openapi_value();
    let drain = &spec["paths"]["/nodes/{node_id}:drain"]["post"];

    let mode = drain["requestBody"]["content"]["application/json"]["schema"]["properties"]["mode"]
        ["description"]
        .as_str()
        .expect("mode description");
    for fact in [
        "unrecoverabl",
        "no grace period",
        "node_drain.sandboxes_remaining",
        "node_drain.drain_blockers",
    ] {
        assert!(
            mode.contains(fact),
            "the mode description must state {fact:?}; got {mode:?}"
        );
    }

    let conflict = drain["responses"]["409"]["description"]
        .as_str()
        .expect("409 description");
    for cause in [
        "drain_phase",
        "downgrade",
        "replace_after_terminate",
        "require_undrained",
    ] {
        assert!(
            conflict.contains(cause),
            "the 409 must name the {cause:?} cause; got {conflict:?}"
        );
    }

    // The in-flight edge's contract, which is what makes an omitted field
    // different from an explicit one.
    let body = drain["requestBody"]["description"]
        .as_str()
        .expect("body description");
    assert!(
        body.contains("already draining"),
        "the body description must cover the already-draining edge; got {body:?}"
    );
}

/// The `:drain` stub declares the v2 drain's fields: `engine`'s values,
/// `hold_seconds`'s type and bounds, and no `deadline`, and its `409` names
/// the two stable codes callers match on.
#[test]
fn the_drain_stub_declares_the_v2_fields() {
    let spec = admin_openapi_value();
    let drain = &spec["paths"]["/nodes/{node_id}:drain"]["post"];
    let properties = &drain["requestBody"]["content"]["application/json"]["schema"]["properties"];
    assert_eq!(
        properties["engine"]["enum"],
        serde_json::json!(["v1", "v2"])
    );
    assert!(properties.get("deadline").is_none());
    let hold = &properties["hold_seconds"];
    assert_eq!(hold["type"], "integer");
    assert_eq!(hold["minimum"], 0);
    assert_eq!(hold["maximum"], 31_536_000);
    let conflict = drain["responses"]["409"]["description"]
        .as_str()
        .expect("the 409 description");
    for code in ["drain_v2_node_heartbeat_stale", "drain_v2_evacuation_cap"] {
        assert!(conflict.contains(code), "{code:?}: {conflict:?}");
    }
}

/// The node routes that can answer a 5xx declare it, and never a 502 or 504:
/// an edge proxy in front of the console may replace those with its own page.
/// The node actions' 503 names the post-commit body's fields, which a caller
/// reads to tell what committed.
#[test]
fn the_node_routes_declare_their_5xx_and_never_502_or_504() {
    let spec = admin_openapi_value();
    let paths = &spec["paths"];
    let actions = [":drain", ":undrain", ":cordon", ":uncordon"]
        .map(|action| (format!("/nodes/{{node_id}}{action}"), "post", &["503"][..]));
    let maintenance = [
        ("/nodes".to_string(), "post", &["500", "501", "503"][..]),
        (
            "/nodes/{node_id}".to_string(),
            "patch",
            &["500", "501", "503"][..],
        ),
        (
            "/nodes/{node_id}/template-pulls".to_string(),
            "post",
            &["500", "501", "503"][..],
        ),
        (
            "/nodes/{node_id}/templates/{template_name}".to_string(),
            "delete",
            &["500", "501", "503"][..],
        ),
    ];
    for (path, method, statuses) in actions.into_iter().chain(maintenance) {
        let responses = &paths[&path][method]["responses"];
        for status in statuses {
            assert!(
                responses[*status]["description"].is_string(),
                "{method} {path} must declare {status}"
            );
        }
        for status in ["502", "504"] {
            assert!(
                responses.get(status).is_none(),
                "{method} {path} must not declare {status}"
            );
        }
    }
    for action in [":drain", ":undrain", ":cordon", ":uncordon"] {
        let unavailable = paths[format!("/nodes/{{node_id}}{action}")]["post"]["responses"]["503"]
            ["description"]
            .as_str()
            .unwrap_or_default();
        for field in ["db_state", "reconciler_will_retry"] {
            assert!(unavailable.contains(field), "{action}: {unavailable:?}");
        }
    }
}
