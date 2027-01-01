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
fn two_label_wildcard_matches_only_names_two_or_more_labels_below() {
    let wildcard = "*.*.example.com".parse::<WildcardDomainName>().unwrap();
    assert!(wildcard.requires_two_labels());
    assert_eq!(wildcard.to_string(), "*.*.example.com");
    assert!(wildcard.matches("a.b.example.com"));
    assert!(wildcard.matches("A.B.C.EXAMPLE.COM."));
    assert!(!wildcard.matches("b.example.com"));
    assert!(!wildcard.matches("example.com"));
    assert!(!wildcard.matches("a.bexample.com"));

    let one_label = "*.example.com".parse::<WildcardDomainName>().unwrap();
    assert!(!one_label.requires_two_labels());
    assert_ne!(one_label, wildcard);
}

#[test]
fn other_star_placements_are_rejected() {
    for input in [
        "*.*.*.example.com",
        "*.*",
        "*.*.com",
        "*.a.*.example.com",
        "*a.example.com",
        "a.*.example.com",
        "**.example.com",
        "*.*a.example.com",
    ] {
        assert!(input.parse::<WildcardDomainName>().is_err(), "{input}");
    }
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
            "wildcard domain 'example.com' must be in the form *.example.com or *.*.example.com",
        ),
        (
            "*.bad*.com",
            "wildcard domain '*.bad*.com' must be in the form *.example.com or *.*.example.com",
        ),
    ] {
        assert_eq!(
            input.parse::<WildcardDomainName>().unwrap_err().to_string(),
            expected,
            "{input}"
        );
    }
}
