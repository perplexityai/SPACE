use super::*;

#[test]
fn storage_uri_display_round_trips_every_parseable_shape() {
    for wire in [
        "s3://bucket?region=us-east-1",
        "s3://bucket/objects/seed/sha256:ab?region=us-east-1",
        "s3://bucket/p?region=us-east-1&path_style=true",
        "s3://bucket/p?region=us-east-1&endpoint=http://object-store:8333",
        "s3://bucket/p?region=us-east-1&endpoint=http://object-store:8333&path_style=false",
        // Redundant relative to the endpoint-implied default, so Display
        // drops it; the parsed value is what has to survive.
        "s3://bucket/p?region=us-east-1&endpoint=http://object-store:8333&path_style=true",
    ] {
        let parsed = StorageUri::parse(wire).expect("fixture should parse");
        let rendered = parsed.to_string();
        assert_eq!(
            StorageUri::parse(&rendered).expect("rendered uri should parse"),
            parsed,
            "wire={wire} rendered={rendered}",
        );
    }
}

#[test]
fn storage_uri_handles_bucket_only() {
    let parts = StorageUri::parse("s3://my-bucket?region=us-east-2").unwrap();
    assert_eq!(parts.bucket, "my-bucket");
    assert_eq!(parts.key_prefix, "");
    assert_eq!(parts.region, "us-east-2");
    assert_eq!(parts.endpoint, None);
    assert!(!parts.path_style);
}

#[test]
fn exact_storage_uri_preserves_validated_wire_representation() {
    let wire = "s3://my-bucket/path?endpoint=http://minio:9000&region=us-east-2&path_style=false";
    let exact = ExactStorageUri::parse(wire).unwrap();

    assert_eq!(exact.as_wire(), wire);
    assert_eq!(exact.parsed().bucket, "my-bucket");
    assert_eq!(
        exact,
        ExactStorageUri::parse(
            "s3://my-bucket/path?region=us-east-2&path_style=false&endpoint=http://minio:9000"
        )
        .unwrap()
    );
}

#[test]
fn storage_uri_handles_bucket_and_prefix() {
    let parts =
        StorageUri::parse("s3://my-bucket/objects/seed/sha256:abc?region=us-east-2").unwrap();
    assert_eq!(parts.bucket, "my-bucket");
    assert_eq!(parts.key_prefix, "objects/seed/sha256:abc");
    assert_eq!(parts.region, "us-east-2");
}

#[test]
fn storage_uri_strips_trailing_slash() {
    let parts = StorageUri::parse("s3://my-bucket/path/?region=us-east-2").unwrap();
    assert_eq!(parts.key_prefix, "path");
}

#[test]
fn storage_uri_extracts_endpoint_and_defaults_path_style() {
    let parts =
        StorageUri::parse("s3://my-bucket/path?region=us-east-2&endpoint=http://minio:9000")
            .unwrap();
    assert_eq!(parts.endpoint.as_deref(), Some("http://minio:9000"));
    assert!(parts.path_style, "endpoint should default path_style=true");
}

#[test]
fn storage_uri_explicit_path_style_overrides_default() {
    let parts = StorageUri::parse(
        "s3://my-bucket/path?region=us-east-2&endpoint=http://minio:9000&path_style=false",
    )
    .unwrap();
    assert!(!parts.path_style);

    let parts = StorageUri::parse("s3://my-bucket/path?region=us-east-2&path_style=true").unwrap();
    assert!(parts.path_style);
}

#[test]
fn storage_uri_requires_region() {
    assert!(matches!(
        StorageUri::parse("s3://my-bucket/path"),
        Err(StorageUriParseError::MissingRegion(_)),
    ));
    assert!(matches!(
        StorageUri::parse("s3://my-bucket/path?endpoint=http://minio:9000"),
        Err(StorageUriParseError::MissingRegion(_)),
    ));
}

#[test]
fn storage_uri_rejects_non_s3_scheme() {
    assert!(matches!(
        StorageUri::parse("https://example.com/foo"),
        Err(StorageUriParseError::NotS3(_)),
    ));
    assert!(matches!(
        StorageUri::parse(""),
        Err(StorageUriParseError::NotS3(_)),
    ));
    assert!(matches!(
        StorageUri::parse("s3://"),
        Err(StorageUriParseError::Empty(_)),
    ));
    assert!(matches!(
        StorageUri::parse("s3:///path?region=us-east-2"),
        Err(StorageUriParseError::MissingBucket(_)),
    ));
}

#[test]
fn storage_uri_rejects_empty_bucket_with_query_only() {
    // Regression: the None arm of split_once on an empty path used
    // to fall through with bucket = "", silently accepting a URI
    // with no bucket at all.
    assert!(matches!(
        StorageUri::parse("s3://?region=us-east-2"),
        Err(StorageUriParseError::MissingBucket(_)),
    ));
    assert!(matches!(
        StorageUri::parse("s3://?region=us-east-2&endpoint=http://minio:9000"),
        Err(StorageUriParseError::MissingBucket(_)),
    ));
}

#[test]
fn storage_uri_rejects_unknown_query_params() {
    assert!(matches!(
        StorageUri::parse("s3://my-bucket/path?region=us-east-2&extra=oops"),
        Err(StorageUriParseError::UnsupportedQuery { .. }),
    ));
    assert!(matches!(
        StorageUri::parse("s3://my-bucket/path?region=us-east-2&path_style=maybe"),
        Err(StorageUriParseError::InvalidPathStyle { .. }),
    ));
}
