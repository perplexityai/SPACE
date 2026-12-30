use super::*;
use pplx_space_content_digest::Digest;
use pplx_space_execution_spec::RuntimeIdentity;

#[test]
fn compiled_pins_produce_the_e0_golden_definition() {
    let initial = InitialEnvironment::for_architecture(Arch::X86_64).unwrap();
    let definition = initial.definition().unwrap();
    // execution-common checks canonical bytes; the catalog pins their reference.
    assert_eq!(
        definition.reference().to_string(),
        "sha256:3168c96b5719ce62543ae53e6641a4eb80416a9f01e5585f6f76c3c70111fa0b"
    );
    assert_eq!(
        initial.resolve_definition(definition.reference()).unwrap(),
        definition
    );
    for digest in [
        initial.release().digest(),
        initial.release().archive_sha256,
        initial.kernel().sha256,
    ] {
        assert!(matches!(
            initial.resolve_definition(EnvironmentReference::new(digest)),
            Err(ResolveEnvironmentError::UnknownReference(_))
        ));
    }
}

#[test]
fn valid_but_unqualified_candidates_cannot_resolve() {
    let initial = InitialEnvironment::for_architecture(Arch::X86_64).unwrap();
    let mut spec = initial.definition().unwrap().descriptor().spec().clone();
    let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
    let catalog = crate::catalog::RuntimeCatalog::compiled().unwrap();
    let candidate = catalog
        .releases(RuntimeKind::Firecracker, Arch::X86_64)
        .find(|r| r.release.version.as_str() == "1.17.0")
        .unwrap();
    release.runtime = candidate.release.clone();
    release.digest = candidate.digest();
    let definition = EnvironmentDefinition::new(spec.try_into().unwrap());
    assert!(matches!(
        initial.resolve_definition(definition.reference()),
        Err(ResolveEnvironmentError::UnknownReference(_))
    ));
    // The old aarch64 pins still exist; they do not implicitly qualify a new
    // descriptor on an architecture outside the qualified platforms.
    let arm = InitialEnvironment::for_architecture(Arch::Aarch64).unwrap();
    assert!(matches!(
        arm.definition(),
        Err(CompiledEnvironmentDefinitionError::UnsupportedArchitecture(
            Arch::Aarch64
        ))
    ));
}

#[test]
fn compiled_environments_have_complete_distinct_bindings_and_operation_support() {
    let environments = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let initial = InitialEnvironment::for_architecture(Arch::X86_64)
        .unwrap()
        .definition()
        .unwrap();
    let references: std::collections::BTreeSet<_> = environments
        .iter()
        .map(|entry| entry.definition().reference())
        .collect();
    assert_eq!(references.len(), environments.len());
    assert_eq!(environments.len(), 6);
    for (environment, (runtime, kernel, state, memory_state)) in environments.iter().zip([
        ("1.15.1", "6.1.155", "9.0.0", true),
        ("1.17.0", "6.18.44", "12.0.0", true),
        ("1.17.0", "6.1.155", "12.0.0", true),
    ]) {
        let definition = environment.definition();
        let requirements = definition.execution_requirements().unwrap();
        assert_eq!(requirements.runtime().version.as_str(), runtime);
        assert_eq!(requirements.state_format().unwrap().version.as_str(), state);
        assert_eq!(
            requirements.components()[0]
                .version
                .as_ref()
                .unwrap()
                .as_str(),
            kernel
        );
        assert_eq!(
            requirements.components()[0].digest,
            Some(environment.kernel().unwrap().sha256)
        );
        assert_eq!(environment.supports_memory_state(), memory_state);
    }
    assert_eq!(environments[0].definition(), &initial);
    assert_eq!(
        environments[1].definition().reference().to_string(),
        "sha256:959f1181ac69f0dde7125fbc81be6fcd75b64e9e06e7a393f067b96eb6fb2ac4"
    );
    let arm = CompiledEnvironment::for_architecture(Arch::Aarch64).unwrap();
    assert!(arm.is_empty(), "unqualified ARM64 must not be admitted");
    let ch = CompiledEnvironment::cloud_hypervisor(
        &RuntimeCatalog::compiled().unwrap(),
        Arch::Aarch64,
        "7.2.8+-20261125",
        "ch-54.0-linux-7.2.8-20261125",
    )
    .unwrap();
    assert!(ch.supports_memory_state());
    let execution = ch.definition().execution_requirements().unwrap();
    assert!(execution.state_format().is_some());
    assert_eq!(
        execution.components()[0].digest,
        Some(ch.kernel().unwrap().sha256)
    );
    let x86_ch_orig = &environments[3];
    assert_eq!(x86_ch_orig.name(), "ch-54.0-linux-7.2.8");
    assert_eq!(
        x86_ch_orig.definition().reference().to_string(),
        "sha256:853fb39900b9a5c43217acb836c1af91a1842833d8dc5282d90812429eff8eac"
    );
    let x86_ch = &environments[4];
    assert_eq!(x86_ch.name(), "ch-54.0-linux-7.2.8-20261125");
    assert_eq!(
        x86_ch.definition().reference().to_string(),
        "sha256:20bbc6ebef3c888b24cd04e3a5bf11cd9aa44be89e3d437d90d05e3ea0635f24"
    );
    assert_ne!(
        x86_ch.definition().reference(),
        x86_ch_orig.definition().reference(),
        "rebuilt kernel must carry a distinct environment reference from ch-54.0-linux-7.2.8"
    );
    // The original resolves below like any other; it just isn't requested.
    assert!(!x86_ch_orig.is_provisionable());
    assert!(x86_ch.is_provisionable());
    for entry in [x86_ch_orig, x86_ch] {
        assert_eq!(entry.release().release.kind, RuntimeKind::CloudHypervisor);
        assert!(entry.supports_memory_state());
        let x86_execution = entry.definition().execution_requirements().unwrap();
        assert_eq!(x86_execution.guest().architecture, Arch::X86_64);
        assert_eq!(
            x86_execution.state_format().unwrap().version.as_str(),
            "54.0.1"
        );
        assert_eq!(
            CompiledEnvironment::of_execution(&environments, &x86_execution)
                .unwrap()
                .definition()
                .reference(),
            entry.definition().reference()
        );
    }
    assert_ne!(x86_ch.definition().reference(), ch.definition().reference());
}

#[test]
fn historical_cloud_hypervisor_kernel_identities_and_verity_pins_are_preserved() {
    let catalog = RuntimeCatalog::compiled().unwrap();
    for (arch, orig_sha, orig_verity, rebuilt_sha, rebuilt_verity) in [
        (
            Arch::X86_64,
            "sha256:edfeb8a8a6c04ff2979e9f1c700feaa29b8f564f952261834ef0b7d2e673a853",
            "sha256:3396d3f75a7bb5cd27df06ffd8e09397376d22023151a6251be32f0718e24d79",
            "sha256:d18d6c3ba91d24e9d7776d2d69afc475674b3a2149bd610304acf9cd2ad4b315",
            "sha256:5d242151b40391dc51b150971e2b018755e5177c5a662dc4c0f9b4c9525288ba",
        ),
        (
            Arch::Aarch64,
            "sha256:8f8f3d5a983809f87a4e1e9a13053a3361fda47ef04e09c771a41c5e037cb6c2",
            "sha256:26a86972db2461c90fea9945b577e24734f4ec7fcb9e4060c2dba401e5832176",
            "sha256:04ecc5b92bb62049053cf5815078bb00eaf9b79dc6593c225caf91051681f75c",
            "sha256:46470d292910d1e8cd5bd1c545b14b545ce40cf5bc70e00dbc443014d2893dca",
        ),
    ] {
        let orig = catalog
            .kernel(&"7.2.8+".parse().unwrap(), arch)
            .expect("original 7.2.8+ pin must remain in catalog");
        let rebuilt = catalog
            .kernel(&"7.2.8+-20261125".parse().unwrap(), arch)
            .expect("rebuilt 7.2.8+-20261125 pin must be present in catalog");
        assert_eq!(orig.sha256.to_string(), orig_sha);
        assert_eq!(rebuilt.sha256.to_string(), rebuilt_sha);
        assert_ne!(orig.sha256, rebuilt.sha256);
        assert_eq!(
            crate::catalog::compiled_verity_digest(orig.sha256)
                .unwrap()
                .unwrap()
                .to_string(),
            orig_verity
        );
        assert_eq!(
            crate::catalog::compiled_verity_digest(rebuilt.sha256)
                .unwrap()
                .unwrap()
                .to_string(),
            rebuilt_verity
        );
    }
}

#[test]
fn firmware_environment_qualifies_memory_state_but_requires_an_agent_for_lifecycle() {
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let entry = catalog
        .iter()
        .find(|e| e.name() == "ch-54.0-windows-uefi")
        .unwrap();
    let execution = entry.definition().execution_requirements().unwrap();
    assert_eq!(
        entry.definition().reference().to_string(),
        "sha256:59288b0e38312eba7d2d586656e280075a852b6949105ad5264652ac78aadcf6"
    );
    assert!(entry.kernel().is_none());
    assert!(entry.supports_memory_state());
    assert_eq!(execution.guest().os, GuestOperatingSystem::Windows);
    use pplx_space_execution_spec::guest_image::{
        GuestAgent, GuestDiskLayout, GuestImageContract, GuestNetwork, GuestReadiness,
    };
    let image = GuestImageContract::new(
        GuestDiskLayout::OpaqueRawDisk,
        GuestReadiness::TcpService {
            port: std::num::NonZeroU16::new(3389).unwrap(),
        },
        GuestNetwork::SlotDhcpV1,
        GuestAgent::Absent,
    )
    .unwrap();
    let profile = crate::guest::GuestProfile::resolve(&execution, image).unwrap();
    assert!(!profile.supports_memory_lifecycle());
    assert!(!profile.supports_process_environment());
    let agent_image = GuestImageContract::new(
        image.disk(),
        GuestReadiness::Agent,
        image.network(),
        GuestAgent::Spaced,
    )
    .unwrap();
    let native = crate::guest::GuestProfile::resolve(&execution, agent_image).unwrap();
    assert_eq!(
        native.agent_protocol(),
        crate::guest::QualifiedGuestAgent::WindowsV1
    );
    assert!(native.supports_memory_lifecycle());
    assert!(!native.supports_process_environment());
    assert_eq!(native.shutdown(), crate::guest::GuestShutdown::Acpi);
    let legacy =
        crate::guest::GuestProfile::resolve_optional(None, GuestImageContract::default()).unwrap();
    assert!(legacy.supports_memory_lifecycle());
    assert!(legacy.supports_process_environment());
    assert_eq!(execution.state_format().unwrap().version.as_str(), "54.0.1");
    assert_eq!(execution.components().len(), 1);
    assert_eq!(
        execution.components()[0].kind,
        ArtifactComponentKind::Firmware
    );
    assert_eq!(
        crate::guest::BootSource::from_execution(&execution).unwrap(),
        crate::guest::BootSource::Uefi
    );
    let wire = pplx_space_execution_common::proto::EnvironmentDefinition::from(entry.definition());
    assert_eq!(
        EnvironmentDefinition::try_from(&wire).unwrap(),
        *entry.definition()
    );
}

const E1: &str = "fc-1.17.0-linux-6.1.155";
const E2: &str = "fc-1.17.0-linux-6.18.44";
fn find<'a>(environments: &'a [CompiledEnvironment], name: &str) -> &'a CompiledEnvironment {
    environments
        .iter()
        .find(|entry| entry.name() == name)
        .unwrap()
}

#[test]
fn e1_accepts_pinned_custom_guest_kernels_without_matching_unbound_legacy_work() {
    use pplx_space_execution_spec::ExecutionMetadata;
    let envs = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let (e0_e, e1_e, e2_e) = (find(&envs, "e0"), find(&envs, E1), find(&envs, E2));
    let (e0, e1) = (e0_e.definition(), e1_e.definition());
    assert!(!e0.allows_pinned_guest_kernel() && e1.allows_pinned_guest_kernel());
    let c_dig = Digest::sha256([0x42; 32]);
    let stock_e0 = e0.execution_requirements().unwrap();
    let stock_e1 = e1.execution_requirements().unwrap();
    assert_eq!(e1_e.cold_boot_execution(&stock_e0).unwrap(), stock_e1);
    let init = InitialEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e0_def = init.definition().unwrap();
    let e0_req = e0_def.execution_requirements_with_boot_component(&stock_e1.components()[0]);
    assert_eq!(e0_req.unwrap().environment(), Some(e0_def.reference()));
    let err_bc = Err(EnvironmentBindingError::BootComponents);
    assert_eq!(e2_e.cold_boot_execution(&stock_e1), err_bc);
    let mk_src = |ver: &str, dig: Digest| {
        let mut b = stock_e0.components()[0].clone();
        (b.format, b.version, b.digest) = (None, Some(ver.parse().unwrap()), Some(dig));
        let (rt0, st0) = (stock_e0.runtime().clone(), stock_e0.state_format().cloned());
        ExecutionMetadata::new(rt0, stock_e0.guest(), st0, vec![b]).unwrap()
    };
    let pins = crate::catalog::compiled_kernel_pins().unwrap();
    let is_186 = |k: &&crate::catalog::PinnedKernel| {
        k.architecture == Arch::X86_64 && k.version.as_str() == "6.1.186"
    };
    let k186 = pins.iter().find(is_186).unwrap();
    let vd = crate::catalog::compiled_verity_digest(k186.sha256).unwrap();
    assert!(vd.is_none());
    let src_186 = mk_src("6.1.186", k186.sha256);
    assert_eq!(e1_e.cold_boot_execution(&src_186), err_bc);
    let legacy_src = mk_src("6.1.155-custom", c_dig);
    assert!(CompiledEnvironment::of_execution(&envs, &legacy_src).is_none());
    assert!(e0.check_cold_boot_source(&legacy_src).is_err());
    assert!(e1.check_cold_boot_source(&legacy_src).is_err());
    let twin = e1_e.cold_boot_execution(&legacy_src).unwrap();
    assert!(e1.check_cold_boot_source(&twin).is_err());
    assert_eq!(e1_e.cold_boot_execution(&twin).unwrap(), twin);
    assert_eq!(twin.environment(), Some(e1.reference()));
    assert_eq!(twin.runtime().version.as_str(), "1.17.0");
    assert_eq!(twin.state_format().unwrap().version.as_str(), "12.0.0");
    let [boot] = twin.components() else { panic!() };
    let b_ver = boot.version.as_ref().unwrap().as_str();
    assert_eq!((boot.digest, b_ver), (Some(c_dig), "6.1.155-custom"));
    assert_eq!(boot.format.as_ref().unwrap().as_str(), "vmlinux");
    e1.check_execution(&twin).unwrap();
    let of_twin = CompiledEnvironment::of_execution(&envs, &twin).unwrap();
    assert_eq!(of_twin.name(), E1);
}
#[test]
fn compiled_upgrade_edges_are_e0_to_e1_and_back() {
    let environments = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let edges: std::collections::BTreeSet<_> = environments
        .iter()
        .flat_map(|entry| {
            entry.upgrade_targets().iter().map(|target| {
                let target = environments
                    .iter()
                    .find(|candidate| candidate.definition().reference() == *target)
                    .unwrap();
                (entry.name(), target.name())
            })
        })
        .collect();
    // E0 -> E1 changes the state format (9.0.0 to 12.0.0); a cold boot carries
    // no memory. The 6.18 kernel differs from E0's and E1's, so no edge reaches or
    // leaves it, and no environment is an edge to itself.
    assert_eq!(edges, [("e0", E1), (E1, "e0")].into_iter().collect());
    // The set hides repeats; each edge is recorded once, on its source.
    let recorded: usize = environments
        .iter()
        .map(|entry| entry.upgrade_targets().len())
        .sum();
    assert_eq!(recorded, edges.len());
    // An entry built outside the catalog carries no edges.
    assert!(
        InitialEnvironment::for_architecture(Arch::X86_64)
            .unwrap()
            .compiled_environment()
            .unwrap()
            .upgrade_targets()
            .is_empty()
    );
}
#[test]
fn upgrade_edges_that_break_the_cold_boot_rules_are_rejected() {
    let environments = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let entries = || {
        ["e0", E1, E2].map(|name| {
            let mut entry = find(&environments, name).clone();
            entry.upgrade_targets.clear();
            entry
        })
    };
    for (edges, expected) in [
        (&[("e0", "missing")][..], "UnknownEnvironment"),
        (&[("missing", "e0")][..], "UnknownEnvironment"),
        (&[("e0", "e0")][..], "RuntimeUnchanged"),
        (&[("e0", E2)][..], "BootComponents"),
        (&[(E2, "e0")][..], "BootComponents"),
        // Same runtime and a different kernel: no runtime change to certify.
        (&[(E2, E1)][..], "RuntimeUnchanged"),
        (&[("e0", E1), ("e0", E1)][..], "Duplicate"),
    ] {
        let error = certify_upgrade_edges(&mut entries(), edges).unwrap_err();
        let matched = match &error.problem {
            UpgradeEdgeProblem::UnknownEnvironment => "UnknownEnvironment",
            UpgradeEdgeProblem::RuntimeUnchanged => "RuntimeUnchanged",
            UpgradeEdgeProblem::Duplicate => "Duplicate",
            UpgradeEdgeProblem::NotColdBootCompatible(EnvironmentBindingError::BootComponents) => {
                "BootComponents"
            }
            other => panic!("{edges:?}: {other}"),
        };
        assert_eq!(matched, expected, "{edges:?}");
    }
}
#[test]
fn an_invalid_edge_table_withdraws_every_edge_but_no_environment() {
    let environments = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let mut entries = ["e0", E1].map(|name| {
        let mut entry = find(&environments, name).clone();
        entry.upgrade_targets.clear();
        entry
    });
    // The first edge is valid and is recorded before the second fails.
    let table = [("e0", E1), (E1, "missing")];
    let mut partial = entries.clone();
    certify_upgrade_edges(&mut partial, &table).unwrap_err();
    assert_eq!(partial[0].upgrade_targets().len(), 1);
    record_upgrade_edges(&mut entries, &table);
    assert!(
        entries
            .iter()
            .all(|entry| entry.upgrade_targets().is_empty())
    );
    record_upgrade_edges(&mut entries, &[("e0", E1)]);
    assert_eq!(
        entries[0].upgrade_targets(),
        [entries[1].definition().reference()]
    );
}
#[test]
fn memory_state_requires_qualification_and_a_declared_format() {
    for (qualified, has_format, supported) in [
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (true, true, true),
    ] {
        let mut entry = InitialEnvironment::for_architecture(Arch::X86_64)
            .unwrap()
            .compiled_environment()
            .unwrap();
        let mut spec = entry.definition.descriptor().spec().clone();
        let state_format = has_format.then(|| spec.compatibility.state_format().unwrap().clone());
        let RuntimeBinding::ManagedRelease(release) = &mut spec.runtime;
        release.layout = RuntimePayloadLayout::CatalogReleaseV1;
        spec.boot = BootProfile::ArtifactsV1 {
            contract: "test-boot-v1".parse().unwrap(),
            artifacts: vec![],
        };
        spec.compatibility = ExecutionCompatibilityProfile::RuntimeV1 {
            contract: "test-machine-v1".parse().unwrap(),
            state_format,
        };
        entry.definition = EnvironmentDefinition::new(spec.try_into().unwrap());
        entry.memory_state = qualified;
        assert_eq!(
            entry.supports_memory_state(),
            supported,
            "qualified={qualified}, has_format={has_format}"
        );
    }
}

#[test]
fn an_execution_is_attributed_to_the_environment_it_ran_under() {
    let environments = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e0 = find(&environments, "e0");
    let e1 = find(&environments, E1);
    let attributed = |execution: &ExecutionMetadata| {
        CompiledEnvironment::of_execution(&environments, execution).map(CompiledEnvironment::name)
    };

    // Bound metadata names its environment.
    let bound = e1.definition().execution_requirements().unwrap();
    assert_eq!(attributed(&bound), Some(E1));

    // Unbound metadata that satisfies a definition belongs to it.
    let bound_e0 = e0.definition().execution_requirements().unwrap();
    let unbound = ExecutionMetadata::new(
        bound_e0.runtime().clone(),
        bound_e0.guest(),
        bound_e0.state_format().cloned(),
        bound_e0.components().to_vec(),
    )
    .unwrap();
    assert_eq!(unbound.environment(), None);
    assert_eq!(attributed(&unbound), Some("e0"));

    // A stock E0 snapshot from before boot components were recorded.
    let stock = ExecutionMetadata::new(
        bound_e0.runtime().clone(),
        bound_e0.guest(),
        bound_e0.state_format().cloned(),
        vec![],
    )
    .unwrap();
    assert_eq!(attributed(&stock), Some("e0"));

    // A historical contract no compiled environment describes.
    let custom = ExecutionMetadata::new(
        RuntimeIdentity {
            kind: RuntimeKind::Firecracker,
            version: "1.14.0".parse().unwrap(),
        },
        bound_e0.guest(),
        bound_e0.state_format().cloned(),
        vec![],
    )
    .unwrap();
    assert_eq!(attributed(&custom), None);
}

#[test]
fn existing_linux_profile_survives_catalog_retirement_but_launch_does_not() {
    let execution = serde_json::from_value(serde_json::json!({
        "environment": format!("sha256:{}", "a".repeat(64)),
        "runtime": {"kind":"firecracker", "version":"1.12.0"},
        "guest": {"os":"linux", "architecture":"x86_64"},
        "components": [{"kind":"kernel", "role":"boot", "version":"test-1", "digest":format!("sha256:{}", "b".repeat(64)), "format":"vmlinux"}]
    })).unwrap();
    let image = Default::default();
    assert!(
        crate::guest::GuestProfile::for_existing(Some(&execution), image)
            .unwrap()
            .supports_memory_lifecycle()
    );
    crate::guest::GuestProfile::resolve(&execution, image).unwrap_err();
}

#[test]
fn template_cache_partition_keeps_e0_in_the_legacy_layout() {
    // E0 builds belong to the legacy cache partition by this reference, so
    // existing E0 caches keep their directories and received_uuid values.
    // Changing it moves every E0 build out of the legacy layout.
    let e0 = initial_environment_reference();
    assert_eq!(
        e0.to_string(),
        "sha256:3168c96b5719ce62543ae53e6641a4eb80416a9f01e5585f6f76c3c70111fa0b"
    );
    assert_eq!(
        template_cache_partition(Some(e0)),
        TemplateCachePartition::Legacy
    );
    assert_eq!(
        template_cache_partition(None),
        TemplateCachePartition::Legacy
    );
    let other = EnvironmentReference::new(Digest::sha256([9; 32]));
    assert_eq!(
        template_cache_partition(Some(other)),
        TemplateCachePartition::Environment(other)
    );
}
