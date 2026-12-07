use super::*;

#[test]
fn query_text_joins_words_as_sent() {
    assert_eq!(
        redis_query_text(&[&"ZREM", &"bucket", &"member-1"]),
        "ZREM bucket member-1"
    );
    let script = redis::Script::new("return 1");
    assert_eq!(
        evalsha_query_text(&script, "bucket", &[&6.0_f64, &60_u64, &"m"]),
        format!("EVALSHA {} 1 bucket 6 60 m", script.get_hash()),
    );
}

#[test]
fn query_text_is_bounded_on_a_char_boundary() {
    let long = "é".repeat(MAX_QUERY_TEXT_BYTES);
    let text = redis_query_text(&[&"EVALSHA", &long]);
    assert!(text.len() <= MAX_QUERY_TEXT_BYTES, "{}", text.len());
    assert!(text.ends_with(TRUNCATED_MARKER), "{text}");
    assert!(text.starts_with("EVALSHA é"), "{text}");
}
