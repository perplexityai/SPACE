use super::inherited_guest_lags_builder;
use rstest::rstest;

#[rstest]
#[case::older_minor("0.1.4", "0.8.2", true)]
#[case::older_patch("0.8.0", "0.8.2", true)]
#[case::previous_patch("0.8.1", "0.8.2", true)]
#[case::equal("0.8.2", "0.8.2", false)]
#[case::newer_base("0.8.3", "0.8.2", false)]
#[case::build_metadata_only("0.8.2+abc", "0.8.2", false)]
#[case::prerelease_base("0.8.2-rc.1", "0.8.2", true)]
#[case::whitespace(" 0.8.1 ", "0.8.2\n", true)]
#[case::unparseable_inherited("unknown", "0.8.2", false)]
#[case::unparseable_builder("0.8.1", "", false)]
fn inherited_guest_lag_uses_semver_precedence(
    #[case] inherited: &str,
    #[case] builder: &str,
    #[case] lags: bool,
) {
    assert_eq!(inherited_guest_lags_builder(inherited, builder), lags);
}
