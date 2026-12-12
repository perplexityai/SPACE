use super::*;
use pplx_space_content_digest::Digest;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{
    ArtifactComponentKind, BootArtifact, BootProfile, ComponentIdentity, EnvironmentDescriptor,
    EnvironmentReference, ExecutionCompatibilityProfile, ExecutionMetadata, GuestOperatingSystem,
    GuestPlatform, RuntimeBinding, RuntimeIdentity, RuntimeKind,
};
use pplx_space_template_manifest::{
    BOUND_TEMPLATE_METADATA_SCHEMA_VERSION, TEMPLATE_METADATA_SCHEMA_VERSION,
};

fn fixture() -> ResolveExecutionEnvironmentResponse {
    let definition = EnvironmentDefinition::from_document(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../../proto/execution/v1/fixtures/e0.json"
    )))
    .unwrap();
    let mut components = definition
        .execution_requirements()
        .unwrap()
        .components()
        .to_vec();
    components[0].format = None; // Historical records need not record a format.
    let requirements = definition.execution_requirements().unwrap();
    let execution = definition
        .bind_execution(
            ExecutionMetadata::new(
                requirements.runtime().clone(),
                requirements.guest(),
                requirements.state_format().cloned(),
                components,
            )
            .unwrap(),
        )
        .unwrap();
    ResolveExecutionEnvironmentResponse {
        accepted_selection: 0,
        definition: Some((&definition).into()),
        execution: Some((&execution).into()),
    }
}

#[test]
fn resolution_requires_complete_matching_support_evidence() {
    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    BuildExecutionBinding::from_response(Some(binding.definition.reference()), fixture()).unwrap();
    assert!(matches!(
        BuildExecutionBinding::from_response(
            Some(EnvironmentReference::new(Digest::sha256([0; 32]))),
            fixture()
        ),
        Err(BuildExecutionBindingError::Reference)
    ));
    type Mutation = fn(&mut ResolveExecutionEnvironmentResponse);
    for mutate in [
        (|r: &mut ResolveExecutionEnvironmentResponse| r.definition = None) as Mutation,
        |r| r.execution = None,
        |r| r.execution.as_mut().unwrap().environment = None,
        |r| {
            r.execution
                .as_mut()
                .unwrap()
                .runtime
                .as_mut()
                .unwrap()
                .version = "1.17.0".into()
        },
        |r| r.execution.as_mut().unwrap().components.clear(),
    ] {
        let mut response = fixture();
        mutate(&mut response);
        BuildExecutionBinding::from_response(None, response).unwrap_err();
    }
}

#[test]
fn scratch_default_must_match_the_builder_guest_requirements() {
    // Default resolution needs no compatible-selection acknowledgement, including
    // from an older node. Its verified binding must still fit this builder.
    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    binding.check_scratch_requirements(Arch::X86_64).unwrap();
    assert!(matches!(
        binding.check_scratch_requirements(Arch::Aarch64),
        Err(BuildExecutionBindingError::ScratchRequirements { .. })
    ));
}

#[test]
fn scratch_inputs_replace_inherited_selectors_and_reject_conflicting_recipe_pins() {
    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let mut command = tokio::process::Command::new("true");
    for key in [
        "SPACE_SEED_RUNTIME",
        "SPACE_SEED_RUNTIME_VERSION",
        "SPACE_SEED_STATE_FORMAT_VERSION",
        "SPACE_SEED_KERNEL_VERSION",
        "SPACE_SEED_KERNEL_DIGEST",
    ] {
        command.env(key, "untrusted-inherited-selector");
    }
    binding.configure_scratch(&mut command, None).unwrap();
    let env: std::collections::HashMap<_, _> = command.as_std().get_envs().collect();
    for (key, expected) in [
        ("SPACE_SEED_RUNTIME", "firecracker"),
        ("SPACE_SEED_RUNTIME_VERSION", "1.15.1"),
        ("SPACE_SEED_STATE_FORMAT_VERSION", "9.0.0"),
        ("SPACE_SEED_KERNEL_VERSION", "6.1.155"),
    ] {
        assert_eq!(
            env[std::ffi::OsStr::new(key)],
            Some(std::ffi::OsStr::new(expected))
        );
    }
    let (_, kernel, _) = binding
        .definition
        .descriptor()
        .spec()
        .boot
        .components()
        .next()
        .unwrap();
    let mut pin = super::super::GuestKernelPin {
        version: kernel.version.clone(),
        digest: kernel.digest,
    };
    binding.configure_scratch(&mut command, Some(&pin)).unwrap();
    pin.digest = Digest::sha256([0; 32]);
    assert!(matches!(
        binding.configure_scratch(&mut command, Some(&pin)),
        Err(BuildExecutionBindingError::KernelPin)
    ));
}

#[test]
fn seed_metadata_requires_evidence_and_becomes_a_versioned_bound_document() {
    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let mut metadata = TemplateMetadata::default();
    binding.bind_template(&mut metadata).unwrap_err();
    let mut wire = fixture().execution.unwrap();
    wire.environment = None;
    metadata.set_execution_metadata(ExecutionMetadata::try_from(&wire).unwrap());
    assert_eq!(
        metadata.schema_version,
        Some(TEMPLATE_METADATA_SCHEMA_VERSION)
    );
    binding.bind_template(&mut metadata).unwrap();
    assert_eq!(
        metadata.schema_version,
        Some(BOUND_TEMPLATE_METADATA_SCHEMA_VERSION)
    );
    let restored: TemplateMetadata =
        serde_json::from_str(&serde_json::to_string(&metadata).unwrap()).unwrap();
    assert_eq!(
        restored
            .execution_metadata()
            .unwrap()
            .unwrap()
            .environment(),
        Some(binding.definition.reference())
    );
}

#[test]
fn binding_preserves_seed_provenance_and_extensions() {
    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let mut execution = fixture().execution.unwrap();
    execution.environment = None;
    let mut metadata = TemplateMetadata::default();
    metadata.set_execution_metadata(ExecutionMetadata::try_from(&execution).unwrap());
    let mut document = serde_json::to_value(metadata).unwrap();
    document["base_image"] = "https://example.com/ubuntu.squashfs".into();
    document["image_recipe"] = serde_json::json!({"distribution": "ubuntu", "release": "22.04"});
    let bytes = binding
        .bind_document(&serde_json::to_vec(&document).unwrap())
        .unwrap();
    let actual: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(actual["base_image"], document["base_image"]);
    assert_eq!(actual["image_recipe"], document["image_recipe"]);
    assert_eq!(actual["schema_version"], 3);
}

#[tokio::test]
async fn unbound_bases_and_custom_or_arm_scratch_builds_do_not_require_a_resolver() {
    for arch in [Arch::X86_64, Arch::Aarch64] {
        let legacy = ExecutionMetadata::initial_firecracker(arch, vec![]);
        assert!(
            BuildExecutionBinding::for_base(None, &legacy)
                .await
                .unwrap()
                .is_none()
        );
        let pin = super::super::GuestKernelPin {
            version: "6.1.155-custom".parse().unwrap(),
            digest: Digest::sha256([3; 32]),
        };
        assert!(
            BuildExecutionBinding::for_scratch(None, Some(&pin), arch)
                .await
                .unwrap()
                .is_none()
        );
        let mut command = tokio::process::Command::new("true");
        configure_legacy_scratch(&mut command, Some(&pin));
        let env: std::collections::HashMap<_, _> = command.as_std().get_envs().collect();
        assert_eq!(
            env[std::ffi::OsStr::new("SPACE_SEED_KERNEL_VERSION")],
            Some(std::ffi::OsStr::new("6.1.155-custom"))
        );
        configure_legacy_scratch(&mut command, None);
        let env: std::collections::HashMap<_, _> = command.as_std().get_envs().collect();
        assert_eq!(env[std::ffi::OsStr::new("SPACE_SEED_KERNEL_DIGEST")], None);
    }
    assert!(
        BuildExecutionBinding::for_scratch(None, None, Arch::Aarch64)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn derived_vm_requests_keep_unbound_releases_on_the_legacy_protocol() {
    for version in ["1.15.1", "1.16.0"] {
        let base = ExecutionMetadata::new(
            RuntimeIdentity {
                kind: RuntimeKind::Firecracker,
                version: version.parse().unwrap(),
            },
            GuestPlatform {
                os: GuestOperatingSystem::Linux,
                architecture: Arch::X86_64,
            },
            None,
            vec![],
        )
        .unwrap();
        let binding = BuildExecutionBinding::for_base(None, &base).await.unwrap();
        let request = super::super::build_vm_create_request(
            "seed".into(),
            "sha256:legacy-base".into(),
            None,
            binding.as_ref().map(BuildExecutionBinding::reference),
            &pplx_space_net_common::NetworkPolicyV1::allow_all(),
        );
        assert!(request.environment.is_none(), "unselected {version}");
        assert_eq!(request.runtime, "fc");
        assert_eq!(request.template, "seed");
    }

    let binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let inherited_e0 = super::super::build_vm_create_request(
        "seed".into(),
        "sha256:bound-base".into(),
        None,
        Some(binding.create_environment()),
        &pplx_space_net_common::NetworkPolicyV1::allow_all(),
    );
    assert_eq!(
        inherited_e0.environment.unwrap().reference,
        binding.reference().to_string()
    );
    assert!(inherited_e0.runtime.is_empty());
    let explicit_e0 = super::super::build_vm_create_request(
        "seed".into(),
        "sha256:bound-base".into(),
        None,
        Some(binding.create_environment()),
        &pplx_space_net_common::NetworkPolicyV1::allow_all(),
    );
    assert_eq!(
        explicit_e0.environment.unwrap().reference,
        binding.reference().to_string()
    );
    assert!(explicit_e0.runtime.is_empty());
    assert!(explicit_e0.template.is_empty());
    // A different boot kernel is a different binding, even with the same VMM.
    let mut spec = binding.definition.descriptor().spec().clone();
    let BootProfile::ArtifactsV1 { artifacts, .. } = &mut spec.boot else {
        panic!("expected generic fixture")
    };
    let mut kernel = artifacts[0].component().clone();
    kernel.digest = Digest::sha256([7; 32]);
    artifacts[0] = BootArtifact::new(
        artifacts[0].role().clone(),
        kernel,
        artifacts[0].format().clone(),
    );
    let definition = EnvironmentDefinition::new(EnvironmentDescriptor::try_from(spec).unwrap());
    let requirements = definition.execution_requirements().unwrap();
    let other = BuildExecutionBinding::from_response(
        None,
        ResolveExecutionEnvironmentResponse {
            accepted_selection: 0,
            definition: Some((&definition).into()),
            execution: Some((&requirements).into()),
        },
    )
    .unwrap();
    assert_eq!(other.create_environment(), definition.reference());
}

#[test]
fn standalone_seed_records_its_kernel_without_inventing_snapshot_support() {
    use pplx_space_execution_common::environment::{
        CLOUD_HYPERVISOR_BOOT_CONTRACT, CLOUD_HYPERVISOR_MACHINE_CONTRACT,
    };
    let fc = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let mut spec = fc.definition.descriptor().spec().clone();
    spec.host.architecture = Arch::Aarch64;
    spec.guest.architecture = Arch::Aarch64;
    let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
    release.runtime.kind = RuntimeKind::CloudHypervisor;
    release.runtime.version = "54.0".parse().unwrap();
    release.target = spec.host;
    spec.boot = BootProfile::ArtifactsV1 {
        contract: CLOUD_HYPERVISOR_BOOT_CONTRACT.parse().unwrap(),
        artifacts: vec![BootArtifact::new(
            "boot".parse().unwrap(),
            ComponentIdentity {
                kind: ArtifactComponentKind::Kernel,
                version: "7.2.8+".parse().unwrap(),
                digest: Digest::sha256([3; 32]),
            },
            "linux-image".parse().unwrap(),
        )],
    };
    spec.compatibility = ExecutionCompatibilityProfile::RuntimeV1 {
        contract: CLOUD_HYPERVISOR_MACHINE_CONTRACT.parse().unwrap(),
        state_format: None,
    };
    let definition = EnvironmentDefinition::new(spec.try_into().unwrap());
    let execution = definition.execution_requirements().unwrap();
    let binding = BuildExecutionBinding::from_response(
        None,
        ResolveExecutionEnvironmentResponse {
            definition: Some((&definition).into()),
            execution: Some((&execution).into()),
            accepted_selection: 0,
        },
    )
    .unwrap();
    binding.check_scratch_requirements(Arch::Aarch64).unwrap();
    let mut command = tokio::process::Command::new("true");
    binding.configure_scratch(&mut command, None).unwrap();
    let vars: std::collections::BTreeMap<_, _> = command
        .as_std()
        .get_envs()
        .map(|(k, v)| {
            (
                k.to_string_lossy().into_owned(),
                v.unwrap().to_string_lossy().into_owned(),
            )
        })
        .collect();
    assert_eq!(vars["SPACE_SEED_RUNTIME"], "cloud-hypervisor");
    assert_eq!(vars["SPACE_SEED_KERNEL_FORMAT"], "linux-image");
    assert_eq!(vars["SPACE_SEED_STATE_FORMAT"], "");
    assert_eq!(vars["SPACE_SEED_STATE_FORMAT_VERSION"], "");

    let arm_pin = crate::GuestKernelPin {
        version: "7.2.8+".parse().unwrap(),
        digest: Digest::sha256([3; 32]),
    };
    let arm_boot = super::pin_boot_component(&arm_pin).unwrap();
    assert_eq!(arm_boot.format, None);
    let pinned_arm = definition
        .execution_requirements_with_boot_component(&arm_boot)
        .unwrap();
    let arm_binding = BuildExecutionBinding::from_response_with_boot(
        Some(definition.reference()),
        Some(&arm_boot),
        ResolveExecutionEnvironmentResponse {
            definition: Some((&definition).into()),
            execution: Some((&pinned_arm).into()),
            accepted_selection: 0,
        },
    )
    .unwrap();
    arm_binding.check_scratch_pin(Some(&arm_pin)).unwrap();
    let mut pinned_cmd = tokio::process::Command::new("true");
    arm_binding
        .configure_scratch(&mut pinned_cmd, Some(&arm_pin))
        .unwrap();
}

#[test]
fn custom_guest_kernel_binds_on_e1_and_fails_closed_on_swap_or_foreign_catalog_kernel() {
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    let e0_binding = BuildExecutionBinding::from_response(None, fixture()).unwrap();
    let catalog = CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    let find = |name| catalog.iter().find(|entry| entry.name() == name).unwrap();
    let (e1_def, foreign_def) = (
        find("fc-1.17.0-linux-6.1.155").definition(),
        find("fc-1.17.0-linux-6.18.44").definition(),
    );
    let e1_ref = e1_def.reference();
    let resp = |exec: &ExecutionMetadata| ResolveExecutionEnvironmentResponse {
        accepted_selection: 0,
        definition: Some(e1_def.into()),
        execution: Some(exec.into()),
    };

    let custom_digest = Digest::sha256([0x5a; 32]);
    let pin = crate::GuestKernelPin {
        version: "6.1.155-custom".parse().unwrap(),
        digest: custom_digest,
    };
    let custom_boot = super::pin_boot_component(&pin).unwrap();
    let custom_e1 = e1_def
        .execution_requirements_with_boot_component(&custom_boot)
        .unwrap();
    let binding = BuildExecutionBinding::from_response_with_boot(
        Some(e1_ref),
        Some(&custom_boot),
        resp(&custom_e1),
    )
    .unwrap();
    binding.check_scratch_requirements(Arch::X86_64).unwrap();
    binding.check_base_source(&custom_e1).unwrap();
    let mut cmd = tokio::process::Command::new("true");
    binding.configure_scratch(&mut cmd, Some(&pin)).unwrap();
    let vars: std::collections::BTreeMap<_, _> = cmd
        .as_std()
        .get_envs()
        .map(|(k, v)| (k.to_str().unwrap(), v.unwrap().to_str().unwrap()))
        .collect();
    assert_eq!(vars["SPACE_SEED_RUNTIME_VERSION"], "1.17.0");
    assert_eq!(vars["SPACE_SEED_KERNEL_VERSION"], "6.1.155-custom");
    assert_eq!(vars["SPACE_SEED_KERNEL_DIGEST"], custom_digest.to_string());

    let unbound_custom = ExecutionMetadata::new(
        custom_e1.runtime().clone(),
        custom_e1.guest(),
        custom_e1.state_format().cloned(),
        custom_e1.components().to_vec(),
    )
    .unwrap();
    binding.check_base_source(&unbound_custom).unwrap();
    let mut metadata = TemplateMetadata::default();
    metadata.set_execution_metadata(unbound_custom);
    binding.bind_template(&mut metadata).unwrap();
    assert_eq!(
        metadata.execution_metadata().unwrap().unwrap().components()[0].digest,
        Some(custom_digest)
    );

    let stock_e1 = e1_def.execution_requirements().unwrap();
    assert!(super::source_boot_component(e1_ref, &stock_e1).is_none());
    let bound_stock_e1 = e1_def.bind_execution(stock_e1.clone()).unwrap();
    assert!(super::source_boot_component(e1_ref, &bound_stock_e1).is_none());
    assert_eq!(
        super::source_boot_component(e1_ref, &custom_e1),
        Some(custom_e1.components().first().unwrap())
    );
    let stock_binding =
        BuildExecutionBinding::from_response(Some(e1_ref), resp(&stock_e1)).unwrap();
    let mut legacy_boot = custom_boot.clone();
    legacy_boot.version = Some("legacy-5a5a5a5a5a5a".parse().unwrap());
    let inherited = BuildExecutionBinding::from_response_with_boot(
        Some(e1_ref),
        Some(&legacy_boot),
        resp(&custom_e1),
    )
    .unwrap();
    let other_pin = crate::GuestKernelPin {
        version: "6.1.155-other".parse().unwrap(),
        digest: custom_digest,
    };
    for err in [
        binding.bind(stock_e1.clone()).unwrap_err(),
        stock_binding.bind(custom_e1.clone()).unwrap_err(),
        stock_binding.check_base_source(&custom_e1).unwrap_err(),
        BuildExecutionBinding::from_response_with_boot(
            Some(e1_ref),
            Some(&custom_boot),
            resp(&stock_e1),
        )
        .unwrap_err(),
        BuildExecutionBinding::from_response_with_boot(Some(e1_ref), None, resp(&custom_e1))
            .unwrap_err(),
        inherited.check_scratch_pin(Some(&other_pin)).unwrap_err(),
    ] {
        assert!(matches!(err, BuildExecutionBindingError::KernelPin));
    }

    let foreign_stock = foreign_def.execution_requirements().unwrap();
    let foreign_boot = foreign_stock.components().first().unwrap();
    let foreign_on_e1 = e1_def
        .execution_requirements_with_boot_component(foreign_boot)
        .unwrap();
    assert_eq!(
        super::source_boot_component(e1_ref, &foreign_on_e1),
        Some(foreign_boot)
    );
    assert!(matches!(
        BuildExecutionBinding::from_response_with_boot(
            Some(e1_ref),
            Some(foreign_boot),
            resp(&foreign_on_e1)
        ),
        Err(BuildExecutionBindingError::Binding(
            EnvironmentBindingError::BootComponents
        ))
    ));
    e0_binding
        .definition
        .execution_requirements_with_boot_component(&custom_boot)
        .unwrap_err();
}

#[test]
fn bound_e1_derived_build_accepts_componentless_unbound_e0_base_and_rejects_foreign_or_non_initial()
{
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    let catalog = CompiledEnvironment::cached_for_architecture(Arch::X86_64).unwrap();
    let find = |name| catalog.iter().find(|entry| entry.name() == name).unwrap();
    let e0_def = find("e0").definition();
    let e1_def = find("fc-1.17.0-linux-6.1.155").definition();
    let e2_def = find("fc-1.17.0-linux-6.18.44").definition();
    let stock_e1 = e1_def.execution_requirements().unwrap();
    let e1_binding = BuildExecutionBinding::from_response(
        Some(e1_def.reference()),
        ResolveExecutionEnvironmentResponse {
            accepted_selection: 0,
            definition: Some(e1_def.into()),
            execution: Some((&stock_e1).into()),
        },
    )
    .unwrap();

    // Unbound E0 base with empty components (legacy pre-component metadata) normalizes to E0 stock.
    let legacy_componentless = ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]);
    let normalized = super::cold_boot_source_requirements(&legacy_componentless);
    assert_eq!(
        normalized.as_ref(),
        &e0_def.execution_requirements().unwrap()
    );
    super::reject_foreign_catalog_kernel(e1_def.reference(), &normalized).unwrap();
    assert_eq!(
        super::source_boot_component(e1_def.reference(), &normalized),
        None
    );
    e1_binding.check_base_source(&legacy_componentless).unwrap();

    // Unbound E0 base with E0 stock kernel also binds cleanly to E1.
    let stock_e0 = e0_def.execution_requirements().unwrap();
    let unbound_stock_e0 = ExecutionMetadata::new(
        stock_e0.runtime().clone(),
        stock_e0.guest(),
        stock_e0.state_format().cloned(),
        stock_e0.components().to_vec(),
    )
    .unwrap();
    super::reject_foreign_catalog_kernel(e1_def.reference(), &unbound_stock_e0).unwrap();
    assert_eq!(
        super::source_boot_component(e1_def.reference(), &unbound_stock_e0),
        None
    );
    e1_binding.check_base_source(&unbound_stock_e0).unwrap();

    // E2 (different stock kernel) still rejects the normalized E0 base.
    assert!(matches!(
        super::reject_foreign_catalog_kernel(e2_def.reference(), &normalized),
        Err(BuildExecutionBindingError::Binding(
            EnvironmentBindingError::BootComponents
        ))
    ));

    // Non-initial componentless metadata is not normalized and still fails closed.
    let non_initial = ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: "1.16.0".parse().unwrap(),
        },
        GuestPlatform {
            os: GuestOperatingSystem::Linux,
            architecture: Arch::X86_64,
        },
        None,
        vec![],
    )
    .unwrap();
    assert_eq!(
        super::cold_boot_source_requirements(&non_initial).as_ref(),
        &non_initial
    );
    assert!(matches!(
        e1_binding.check_base_source(&non_initial),
        Err(BuildExecutionBindingError::Binding(
            EnvironmentBindingError::BootComponents
        ))
    ));
}
