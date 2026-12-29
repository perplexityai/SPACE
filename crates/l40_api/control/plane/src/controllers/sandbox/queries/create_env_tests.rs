use super::*;

#[test]
fn confined_create_qualifies_the_build_independently_of_boot_mode() {
    use RuntimeKind::*;
    let hash = "a".repeat(64);
    let allowed = format!("other@sha256:{hash}, base@sha256:{hash}");
    let wrong_name = format!("other@sha256:{hash}");
    let wrong_digest = format!("base@sha256:{}", "b".repeat(64));
    for runtime in [Firecracker, CloudHypervisor] {
        check_confinement_build("base", &hash, &allowed, runtime, false).unwrap();
    }
    for (list, runtime, restore) in [
        ("", Firecracker, false),
        ("*", Firecracker, false),
        (&wrong_name, Firecracker, false),
        (&wrong_digest, Firecracker, false),
        (&allowed, Firecracker, true),
        (&allowed, Gvisor, false),
        (&allowed, CloudHypervisor, true),
    ] {
        let result = check_confinement_build("base", &hash, list, runtime, restore);
        assert_eq!(result.unwrap_err().status(), StatusCode::BAD_REQUEST);
    }
}

#[test]
fn confinement_checks_the_selected_guest_and_alternate_placements() {
    use RuntimeKind::*;
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    use pplx_space_execution_spec::GuestOperatingSystem;
    let catalog =
        CompiledEnvironment::cached_for_architecture(pplx_space_cpu_arch::Arch::X86_64).unwrap();
    check_confinement_guest(Firecracker, None, &[]).unwrap();
    check_confinement_guest(CloudHypervisor, None, &[]).unwrap_err();
    let execution = |os| {
        catalog
            .iter()
            .map(|e| e.definition().execution_requirements().unwrap())
            .find(|e| e.runtime().kind == CloudHypervisor && e.guest().os == os)
            .unwrap()
    };
    let linux = execution(GuestOperatingSystem::Linux);
    let windows = execution(GuestOperatingSystem::Windows);
    let binding = linux.environment().unwrap().to_string();
    check_confinement_guest(
        CloudHypervisor,
        Some(&linux),
        std::slice::from_ref(&binding),
    )
    .unwrap();
    check_confinement_guest(CloudHypervisor, Some(&windows), &[]).unwrap_err();
    check_confinement_guest(Firecracker, Some(&linux), &[]).unwrap_err();
    for other in [windows.environment().unwrap().to_string(), "unknown".into()] {
        check_confinement_guest(CloudHypervisor, Some(&linux), &[binding.clone(), other])
            .unwrap_err();
    }
}

#[test]
fn sanitize_create_env_keeps_valid_entries_and_drops_invalid_entries() {
    let env = BTreeMap::from([
        ("VALID".to_string(), "ok".to_string()),
        ("MULTILINE".to_string(), "line 1\nline 2".to_string()),
        ("BAD-NAME".to_string(), "drop".to_string()),
        ("BAD_VALUE".to_string(), "drop\0me".to_string()),
    ]);

    let sanitized = sanitize_create_env(&env);

    assert_eq!(sanitized.get("VALID").map(String::as_str), Some("ok"));
    assert_eq!(
        sanitized.get("MULTILINE").map(String::as_str),
        Some("line 1\nline 2")
    );
    assert!(!sanitized.contains_key("BAD-NAME"));
    assert!(!sanitized.contains_key("BAD_VALUE"));
}

#[test]
fn stored_resource_rejects_values_past_the_integer_column() {
    assert_eq!(stored_resource(None, "vcpu").unwrap(), None);
    assert_eq!(
        stored_resource(Some(i32::MAX as u32), "vcpu").unwrap(),
        Some(i32::MAX)
    );
    let error = stored_resource(Some(3_000_000_000), "vcpu").unwrap_err();
    assert_eq!(error.status(), StatusCode::BAD_REQUEST);
}
