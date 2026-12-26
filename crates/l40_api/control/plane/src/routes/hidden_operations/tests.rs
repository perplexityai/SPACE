use super::*;
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_feature_flags::{
    AttributeValue, FeatureFlagProvider, ProviderState, UnavailableProvider, Unresolved,
};
use pplx_space_public_api::routes as native;
use serde_json::Value;
use uuid::Uuid;

#[test]
fn the_env_override_names_every_org_or_a_list_of_them() {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let other = OrgId::from_uuid(Uuid::from_u128(2));
    for (raw, expected) in [
        (None, Ok(EnabledOrgs::None)),
        (Some(""), Ok(EnabledOrgs::None)),
        (Some(" "), Ok(EnabledOrgs::None)),
        (Some("*"), Ok(EnabledOrgs::All)),
        (
            Some(&format!("{org}, {other}")),
            Ok(EnabledOrgs::Listed(BTreeSet::from([org, other]))),
        ),
        (
            Some(&format!("{org},*")),
            Err("SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS: `*` must stand alone, not in a list of org ids".to_owned()),
        ),
        (
            Some(&format!("{org},")),
            Err(r#"SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS must be `*` or comma-separated org ids; "" is not an org id"#.to_owned()),
        ),
        (
            Some("not-an-org"),
            Err(r#"SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS must be `*` or comma-separated org ids; "not-an-org" is not an org id"#.to_owned()),
        ),
    ] {
        let orgs = raw.map_or(Err(VarError::NotPresent), |raw| Ok(raw.to_owned()));
        let parsed = HiddenOperationsGate::from_vars(orgs, Err(VarError::NotPresent))
            .map(|gate| gate.orgs)
            .map_err(|error| error.to_string());
        assert_eq!(parsed, expected, "{raw:?}");
    }
}

#[test]
fn the_flag_master_is_on_unless_set_off_and_refuses_anything_else() {
    for (raw, expected) in [
        (None, Some(true)),
        (Some(""), Some(true)),
        (Some("true"), Some(true)),
        (Some("1"), Some(true)),
        (Some("on"), Some(true)),
        (Some("enabled"), Some(true)),
        (Some("FALSE"), Some(false)),
        (Some(" 0 "), Some(false)),
        (Some("off"), Some(false)),
        (Some("Off"), Some(false)),
        (Some("no"), Some(false)),
        (Some("disabled"), Some(false)),
        (Some("off-ish"), None),
    ] {
        let master = raw.map_or(Err(VarError::NotPresent), |raw| Ok(raw.to_owned()));
        let parsed = HiddenOperationsGate::from_vars(Err(VarError::NotPresent), master)
            .ok()
            .map(|gate| gate.flag_enabled);
        assert_eq!(parsed, expected, "{raw:?}");
    }
}

#[test]
fn a_value_that_is_not_unicode_fails_startup_rather_than_reading_as_unset() {
    use std::os::unix::ffi::OsStringExt;
    let not_unicode = || {
        Err(VarError::NotUnicode(std::ffi::OsString::from_vec(vec![
            0xff,
        ])))
    };
    for (orgs, master, name) in [
        (
            not_unicode(),
            Err(VarError::NotPresent),
            HIDDEN_OPERATIONS_ORGS_ENV,
        ),
        (
            Err(VarError::NotPresent),
            not_unicode(),
            HIDDEN_OPERATIONS_FLAG_ENV,
        ),
    ] {
        assert!(
            matches!(
                HiddenOperationsGate::from_vars(orgs, master),
                Err(HiddenOperationsConfigError::NotUnicode(failed)) if failed == name
            ),
            "{name}"
        );
    }
}

/// With its env master off the flag opens nothing, even for an org it
/// targets; the env list still opens the orgs it names.
#[test]
fn the_flag_master_closes_every_org_the_flag_opened_and_none_the_list_did() {
    let listed = OrgId::from_uuid(SEED_ORG_ID);
    let flagged = OrgId::from_uuid(Uuid::from_u128(2));
    let flags = FeatureFlagClient::fixed_bools([(SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(), true)]);
    let gate = |flag_enabled| HiddenOperationsGate {
        orgs: EnabledOrgs::Listed(BTreeSet::from([listed])),
        flag_enabled,
    };
    for (flag_enabled, case, org, expected) in [
        (true, "flagged org", flagged, true),
        (false, "flagged org", flagged, false),
        (true, "listed org", listed, true),
        (false, "listed org", listed, true),
    ] {
        assert_eq!(
            gate(flag_enabled).allows(&flags, org, native::LIST_SNAPSHOTS),
            expected,
            "master {flag_enabled}, {case}"
        );
        assert!(gate(flag_enabled).allows(&flags, org, native::LIST_PROCESSES));
    }
}

/// A provider that is ready and has the flag of the hidden operations on for
/// one operation id, for every org, and off for every other.
struct OnlyOperation(&'static str);

impl FeatureFlagProvider for OnlyOperation {
    fn state(&self) -> ProviderState {
        ProviderState::Ready
    }

    fn bool_value(&self, key: &str, _: &str, attributes: &Attributes) -> Result<bool, Unresolved> {
        let named = AttributeValue::String(self.0.to_owned());
        Ok(key == SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key()
            && attributes.get("operation_id") == Some(&named))
    }

    fn integer_value(&self, _: &str, _: &str, _: &Attributes) -> Result<i64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn float_value(&self, _: &str, _: &str, _: &Attributes) -> Result<f64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn string_value(&self, _: &str, _: &str, _: &Attributes) -> Result<String, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn json_value(&self, _: &str, _: &str, _: &Attributes) -> Result<Value, Unresolved> {
        Err(Unresolved::NoAssignment)
    }
}

/// The volume operations of the manifest, in its order.
fn volume_operations() -> Vec<NativeOperation> {
    native::NATIVE_V1_OPERATIONS
        .iter()
        .copied()
        .filter(|operation| is_volume_operation(*operation))
        .collect()
}

/// The names of an operation decide whether it is a volume operation. These
/// are the ones the manifest has, and each is hidden, so each asks the gate.
#[test]
fn the_volume_operations_are_the_hidden_ones_that_name_a_volume() {
    assert_eq!(
        volume_operations(),
        [
            native::CREATE_VOLUME,
            native::GET_VOLUME,
            native::DELETE_VOLUME
        ]
    );
    for operation in volume_operations() {
        assert!(operation.status().is_hidden_by_default(), "{operation:?}");
    }
}

/// Where a flag provider is installed, the env list opens no volume
/// operation: not for an org it names, not when it names every org, and not
/// for an org that the flag opens for another hidden operation. A provider
/// that is installed and cannot answer closes them too. The same list still
/// opens the other hidden operations.
#[test]
fn with_a_flag_provider_the_env_list_opens_no_volume_operation() {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let off = FeatureFlagClient::fixed_bools([(SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(), false)]);
    let other = OnlyOperation(native::LIST_SNAPSHOTS.operation_id());
    let providers = [
        ("the flag off", off),
        (
            "the flag on for another operation",
            FeatureFlagClient::from_provider(other),
        ),
        (
            "a provider that cannot answer",
            FeatureFlagClient::from_provider(UnavailableProvider),
        ),
    ];
    let lists = [EnabledOrgs::All, EnabledOrgs::Listed(BTreeSet::from([org]))];
    for (case, flags) in &providers {
        for orgs in &lists {
            let gate = HiddenOperationsGate::listing(orgs.clone());
            for operation in volume_operations() {
                assert!(
                    !gate.allows(flags, org, operation),
                    "{case}, {orgs:?}: {operation:?}"
                );
            }
            assert!(
                gate.allows(flags, org, native::LIST_SNAPSHOTS),
                "{case}, {orgs:?}"
            );
        }
    }
}

/// A deployment with no flag provider has no flag that could open a volume
/// operation. There the env list opens it, as it opens the other hidden
/// operations: for an org it names and for no other.
#[test]
fn with_no_flag_provider_the_env_list_opens_a_volume_operation() {
    let listed = OrgId::from_uuid(SEED_ORG_ID);
    let unlisted = OrgId::from_uuid(Uuid::from_u128(2));
    let flags = FeatureFlagClient::disabled();
    let gate = HiddenOperationsGate::listing(EnabledOrgs::Listed(BTreeSet::from([listed])));
    for operation in volume_operations() {
        assert!(gate.allows(&flags, listed, operation), "{operation:?}");
        assert!(!gate.allows(&flags, unlisted, operation), "{operation:?}");
    }
}

/// The flag opens each volume operation apart, by the operation id that the
/// gate sends as an attribute: on for one, it opens that one and no other,
/// also for an org on the env list. So a flag that is turned off for the
/// create of a volume takes away neither the read nor the delete of one.
#[test]
fn the_flag_opens_each_volume_operation_apart() {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let gate = HiddenOperationsGate::listing(EnabledOrgs::All);
    for open in volume_operations() {
        let flags = FeatureFlagClient::from_provider(OnlyOperation(open.operation_id()));
        for operation in volume_operations() {
            assert_eq!(
                gate.allows(&flags, org, operation),
                operation == open,
                "{open:?} is on: {operation:?}"
            );
        }
    }
}
