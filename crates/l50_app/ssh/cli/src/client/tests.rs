use super::*;

#[test]
fn sandbox_ids_are_canonical_because_they_become_file_and_host_names() {
    const ID: &str = "sbx_00000000-0000-7000-8000-00000000000a";
    for text in [ID.to_owned(), format!("{ID}.space")] {
        assert_eq!(text.parse::<HostId>().expect("valid").to_string(), ID);
    }
    for text in [
        "00000000-0000-7000-8000-00000000000a",
        "sbx_00000000-0000-7000-8000-00000000000A",
        "sbx_0000000000007000800000000000000a",
        "sbx_../../x",
        "sbx_$(id).space",
        "",
    ] {
        assert!(text.parse::<HostId>().is_err(), "{text}");
    }
}

#[test]
fn durations_are_read_in_their_units() {
    for (text, seconds) in [("45s", 45), ("30m", 1800), ("8h", 28_800)] {
        assert_eq!(text.parse(), Ok(Timeout::Seconds(seconds)));
    }
    assert_eq!("none".parse(), Ok(Timeout::None));
    for text in ["", "8", "0h", "-1h", "h", "1d", "99999999999999999999h"] {
        assert!(text.parse::<Timeout>().is_err(), "{text}");
    }
}

#[test]
fn the_listed_window_is_the_one_that_was_applied() {
    let applied = |expires_at: serde_json::Value| -> GuestConfig {
        serde_json::from_value(serde_json::json!({
            "generation": 2,
            "applied_generation": 2,
            "effective": {"access": {"ssh": {
                "value": {"state": "enabled"},
                "expires_at": expires_at,
            }}},
        }))
        .expect("valid")
    };
    let ends = applied("1970-01-01T00:02:00Z".into());
    let (closes_at, window) = open_window(&ends);
    assert_eq!(closes_at, Some(120));
    assert_eq!(window, "until 1970-01-01 00:02:00 UTC");
    let open = applied(serde_json::Value::Null);
    assert_eq!(open_window(&open).0, None);
}
