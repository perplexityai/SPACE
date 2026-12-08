use super::*;

#[test]
fn wildcard_domain_matches_normalized_subdomains_only() {
    let wildcard = "*.example.com".parse::<WildcardDomainName>().unwrap();
    assert!(wildcard.matches("api.example.com"));
    assert!(wildcard.matches("API.EXAMPLE.COM."));
    assert!(!wildcard.matches("example.com"));
    assert!(!wildcard.matches("foo..example.com"));
    assert!(!wildcard.matches("bad*.example.com"));
}

#[test]
fn parse_errors_name_the_input_and_the_rule() {
    assert_eq!(
        "localhost".parse::<DomainName>().unwrap_err().to_string(),
        "domain 'localhost' must be a valid DNS name"
    );
    for (input, expected) in [
        (
            "example.com",
            "wildcard domain 'example.com' must be in the form *.example.com",
        ),
        (
            "*.bad*.com",
            "wildcard domain '*.bad*.com' must be in the form *.example.com",
        ),
    ] {
        assert_eq!(
            input.parse::<WildcardDomainName>().unwrap_err().to_string(),
            expected,
            "{input}"
        );
    }
}
