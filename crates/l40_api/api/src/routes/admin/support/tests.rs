use axum::http::{HeaderMap, HeaderValue, header};

use super::parse_if_match_generation;

#[test]
fn if_match_is_digits_bare_or_in_one_balanced_pair_of_quotes() {
    let cases = [
        ("7", Ok(Some(7))),
        ("\"7\"", Ok(Some(7))),
        (" \"7\" ", Ok(Some(7))),
        ("\"7", Err(())),
        ("7\"", Err(())),
        ("\"\"7\"\"", Err(())),
        ("\"\"", Err(())),
        ("+7", Err(())),
    ];
    for (value, expected) in cases {
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_MATCH, HeaderValue::from_static(value));
        let parsed = parse_if_match_generation(&headers).map_err(|_| ());
        assert_eq!(parsed, expected, "If-Match: {value}");
    }
    assert_eq!(parse_if_match_generation(&HeaderMap::new()), Ok(None));
}
