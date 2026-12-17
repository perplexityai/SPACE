use uuid::Uuid;

use super::*;

const TENANT: &str = "7d444840-9dc0-11d1-b245-5ffdce74fad2";
const NIL: &str = "00000000-0000-0000-0000-000000000000";

fn tenant(values: &[&str]) -> Result<Tenant, InvalidTenant> {
    Tenant::from_header_values(values.iter().map(|value| value.as_bytes()))
}

#[test]
fn no_header_is_unset() {
    assert!(matches!(tenant(&[]), Ok(Tenant::Unset)));
}

#[test]
fn a_hyphenated_uuid_is_named_in_canonical_form() {
    for value in [
        TENANT,
        "7D444840-9DC0-11D1-B245-5FFDCE74FAD2",
        " 7d444840-9dc0-11d1-b245-5ffdce74fad2 ",
    ] {
        let Ok(Tenant::Named(id)) = tenant(&[value]) else {
            panic!("{value:?} should name a tenant");
        };
        assert_eq!(id.to_string(), TENANT);
    }
}

#[test]
fn refusals() {
    let cases: &[(&[&str], InvalidTenant)] = &[
        (&[""], InvalidTenant::Empty),
        (&["   "], InvalidTenant::Empty),
        (&[TENANT, TENANT], InvalidTenant::Repeated),
        (&["acme"], InvalidTenant::NotUuid),
        (&["7d444840-9dc0-11d1-b245"], InvalidTenant::NotUuid),
        (
            &["7d4448409dc011d1b2455ffdce74fad2"],
            InvalidTenant::NotUuid,
        ),
        (
            &["{7d444840-9dc0-11d1-b245-5ffdce74fad2}"],
            InvalidTenant::NotUuid,
        ),
        (
            &["urn:uuid:7d444840-9dc0-11d1-b245-5ffdce74fad2"],
            InvalidTenant::NotUuid,
        ),
        (
            &["7d444840-9dc0-11d1-b245-5ffdce74fadz"],
            InvalidTenant::NotUuid,
        ),
        (&[NIL], InvalidTenant::Nil),
    ];
    for (values, expected) in cases {
        assert_eq!(tenant(values).unwrap_err(), *expected, "{values:?}");
    }
}

#[test]
fn non_utf8_is_not_a_uuid() {
    assert_eq!(
        Tenant::from_header_values([&[0xff, 0xfe][..]]).unwrap_err(),
        InvalidTenant::NotUuid
    );
}

#[test]
fn tenant_id_rejects_nil_uuid() {
    assert_eq!(TenantId::try_from(Uuid::nil()), Err(InvalidTenant::Nil));
}

#[test]
fn stored_round_trips() {
    let id: TenantId = TENANT.parse().unwrap();
    assert_eq!(Tenant::Named(id).stored(), Some(id.as_uuid()));
    assert_eq!(Tenant::Unset.stored(), None);
    assert_eq!(Tenant::from_stored(Some(id.as_uuid())).named(), Some(id));
    assert!(matches!(Tenant::from_stored(None), Tenant::Unset));
    assert!(matches!(
        Tenant::from_stored(Some(Uuid::nil())),
        Tenant::Unset
    ));
}

#[cfg(feature = "serde")]
#[test]
fn tenant_serde_preserves_the_optional_uuid_wire_format() {
    let named = Tenant::Named(TENANT.parse().unwrap());
    let value = serde_json::to_value(named).unwrap();
    assert_eq!(value, TENANT);
    assert_eq!(
        serde_json::from_value::<Tenant>(value).unwrap().named(),
        named.named()
    );
    assert!(!named.is_unset());
    assert!(Tenant::Unset.is_unset());
    assert!(serde_json::to_value(Tenant::Unset).unwrap().is_null());
    assert!(serde_json::from_str::<Tenant>("null").unwrap().is_unset());
    serde_json::from_value::<Tenant>(serde_json::json!(NIL)).unwrap_err();
}

#[cfg(feature = "serde")]
#[test]
fn serde_is_the_hyphenated_string() {
    let id: TenantId = TENANT.parse().unwrap();
    assert_eq!(serde_json::to_string(&id).unwrap(), format!("\"{TENANT}\""));
    assert_eq!(
        serde_json::from_str::<TenantId>(&format!("\"{TENANT}\"")).unwrap(),
        id
    );
    serde_json::from_str::<TenantId>(&format!("\"{NIL}\"")).unwrap_err();
    serde_json::from_str::<TenantId>("\"acme\"").unwrap_err();
}
