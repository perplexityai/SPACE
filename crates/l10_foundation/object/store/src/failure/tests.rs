use std::fmt;

use super::*;

/// One error of a chain: its own text and the error it came from.
#[derive(Debug)]
struct Link {
    text: String,
    source: Option<Box<Link>>,
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for Link {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

/// A chain whose first error has the first text.
fn chain(texts: &[&str]) -> Link {
    let mut next = None;
    for text in texts.iter().rev() {
        next = Some(Box::new(Link {
            text: (*text).to_string(),
            source: next,
        }));
    }
    *next.expect("a chain has an error")
}

#[test]
fn only_a_listed_code_is_shown() {
    for code in ["AccessDenied", "http_4xx", "KMS.DisabledException"] {
        assert_eq!(shown_error_code(code), code);
    }
    let long = "C".repeat(65);
    for code in [
        "",
        "Made-Up.C_7",
        "MADEUPKEYID7731QXZ4",
        "accessdenied",
        long.as_str(),
        "Invalid Token",
        "made+up/secret=",
    ] {
        assert_eq!(shown_error_code(code), "other", "{code:?}");
    }
}

#[test]
fn a_request_id_is_shown_only_in_the_form_of_a_request_id() {
    let longest = "7".repeat(128);
    for id in ["4B1D6E2A9C3F5071", "tx-9f3a.made_up", longest.as_str()] {
        assert_eq!(shown_request_id(id), id);
    }
    let too_long = "7".repeat(129);
    for id in [
        "",
        too_long.as_str(),
        "4B1D6E2A9C3F5071,made-up",
        "4B1D\t6E2A",
        "made+up/token==",
    ] {
        assert_eq!(shown_request_id(id), "not-shown", "{id:?}");
    }
}

#[test]
fn an_upload_id_is_shown_only_in_the_form_of_an_upload_id() {
    let longest = "u".repeat(256);
    for id in ["2~made-up.Upload_Id7", longest.as_str()] {
        assert_eq!(shown_upload_id(id), id);
    }
    let too_long = "u".repeat(257);
    for id in [
        "",
        too_long.as_str(),
        "made up",
        "made+up/token==",
        "made&up",
        "made\nup",
    ] {
        assert_eq!(shown_upload_id(id), "not-shown", "{id:?}");
    }
}

#[test]
fn an_entity_tag_is_shown_only_in_the_form_of_an_entity_tag() {
    let longest = "e".repeat(128);
    for etag in ["\"9b2cf535f27731c974343645a3985328-2\"", longest.as_str()] {
        assert_eq!(shown_etag(etag), etag);
    }
    let too_long = "e".repeat(129);
    for etag in ["", too_long.as_str(), "W/\"made-up\"", "made+up/token=="] {
        assert_eq!(shown_etag(etag), "not-shown", "{etag:?}");
    }
}

#[test]
fn an_answer_reads_as_its_status_its_code_and_its_request_id() {
    let failure = StoreFailure::answered(403, Some("AccessDenied"), Some("4B1D6E2A9C3F5071"));
    assert_eq!(
        failure.to_string(),
        "status 403, code AccessDenied, request id 4B1D6E2A9C3F5071"
    );
    assert_eq!(failure.http_status(), Some(403));
    assert_eq!(failure.error_code(), Some("AccessDenied"));
    assert_eq!(failure.request_id(), Some("4B1D6E2A9C3F5071"));
}

#[test]
fn an_answer_with_no_code_and_no_request_id_says_so() {
    let failure = StoreFailure::answered(500, None, None);
    assert_eq!(
        failure.to_string(),
        "status 500, code none, request id none"
    );
    assert_eq!(failure.error_code(), None);
    assert_eq!(failure.request_id(), None);
}

#[test]
fn a_value_that_is_not_shown_is_replaced_as_a_whole() {
    let token = "made+up/session=token/Zm9vYmFyYmF6cXV4==";
    let failure = StoreFailure::answered(400, Some(token), Some(token));
    assert_eq!(
        failure.to_string(),
        format!(
            "status 400, code other ({} bytes), request id not-shown",
            token.len()
        )
    );
    let debug = format!("{failure:?}");
    assert!(!debug.contains("made+up"), "{debug}");
    assert_eq!(failure.error_code(), Some("other"));
    assert_eq!(failure.request_id(), Some("not-shown"));
}

#[test]
fn a_call_with_no_answer_reads_as_its_cause() {
    let failure = StoreFailure::unanswered("dispatch failure: io error".to_string());
    assert_eq!(failure.to_string(), "dispatch failure: io error");
    assert_eq!(failure.http_status(), None);
    assert_eq!(failure.error_code(), None);
    assert_eq!(failure.request_id(), None);
}

#[test]
fn a_cause_of_plain_words_is_kept() {
    let error = chain(&[
        "dispatch failure",
        "io error",
        "client error (Connect)",
        "tcp connect error",
        "Connection refused (os error 111)",
    ]);
    assert_eq!(
        cause_chain(&error),
        "dispatch failure: io error: client error (Connect): tcp connect error: \
         Connection refused (os error 111)"
    );
    let stalled = chain(&[
        "streaming error",
        "minimum throughput was specified at 1 B/s, but throughput of 0 B/s was observed",
    ]);
    assert!(cause_chain(&stalled).ends_with("0 B/s was observed"));
}

#[test]
fn a_cause_that_is_not_plain_words_is_not_shown() {
    let long_word = "g".repeat(33);
    for hidden in [
        "failed to apply endpoint http://made-up:made-up-password@198.51.100.7:9000",
        "no host in //made-up:made-up-password@198.51.100.7",
        "failed to apply endpoint http://store.example/data",
        "authorization: AWS4-HMAC-SHA256 Credential=MADEUPKEYID7731",
        "x-amz-security-token: made+up/session=token",
        "query ?X-Amz-Signature=5f1c9e77ab",
        "first line\nsecond line",
        "caf\u{e9}",
        "",
        long_word.as_str(),
    ] {
        let error = chain(&["dispatch failure", hidden, "Connection refused"]);
        assert_eq!(
            cause_chain(&error),
            "dispatch failure: (not shown): Connection refused",
            "{hidden:?}"
        );
    }
    let longest_word = "g".repeat(32);
    assert_eq!(cause_chain(&chain(&[longest_word.as_str()])), longest_word);
    let long_text = "word ".repeat(25);
    assert_eq!(cause_chain(&chain(&[long_text.as_str()])), "(not shown)");
}

#[test]
fn hex_digits_of_any_length_are_not_shown() {
    let long = "4d".repeat(16);
    for hidden in [
        "ff",
        "a1b",
        "deadbeef",
        "DEADBEEF",
        "value 0x1f",
        "digest (0123456789abcdef)",
        "id_cafe",
        long.as_str(),
    ] {
        let error = chain(&["streaming error", hidden]);
        assert_eq!(
            cause_chain(&error),
            "streaming error: (not shown)",
            "{hidden:?}"
        );
    }
    for kept in [
        "Bad file descriptor (os error 9)",
        "could not be read",
        "Connection reset by peer (os error 104)",
    ] {
        assert_eq!(cause_chain(&chain(&[kept])), kept);
    }
}

#[test]
fn a_checksum_mismatch_reads_as_damaged_data_with_no_value() {
    // Decimal digits only, so no other rule of a cause hides them.
    let error = chain(&[
        "streaming error",
        "body checksum mismatch. expected body checksum to be 1234 but it was 5678",
        "under the mismatch",
    ]);
    assert_eq!(
        cause_chain(&error),
        "streaming error: body checksum mismatch: the data read is damaged"
    );
}

#[test]
fn a_cause_reads_at_most_eight_errors() {
    let error = chain(&["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]);
    assert_eq!(cause_chain(&error), "a: b: c: d: e: f: g: h");
}
