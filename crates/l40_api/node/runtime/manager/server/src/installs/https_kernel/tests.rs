use super::*;

#[tokio::test]
async fn listed_kernels_match_architecture_and_reject_substituted_sources() {
    let source =
        CloudHypervisorKernels::new(CLOUD_HYPERVISOR_KERNEL_SOURCE.parse().unwrap()).unwrap();
    let catalog = pplx_space_node_runtime_core::catalog::RuntimeCatalog::compiled().unwrap();
    let line = RuntimeLine::new(RuntimeKind::CloudHypervisor, ReleaseLine::new(54, 0));
    for (architecture, asset) in [
        (Arch::Aarch64, "Image-arm64"),
        (Arch::X86_64, "vmlinux-x86_64"),
    ] {
        let kernels = source.list(line, architecture).await.unwrap();
        assert_eq!(kernels.len(), 1);
        let kernel = &kernels[0];
        assert_eq!(kernel.architecture, architecture);
        assert_eq!(kernel.version.as_str(), "7.2.8+-20261125");
        assert!(kernel.location.to_string().ends_with(asset));
        let pin = catalog
            .kernels(
                RuntimeKind::CloudHypervisor,
                &"54.0".parse().unwrap(),
                architecture,
            )
            .find(|pin| pin.version.as_str() == "7.2.8+-20261125")
            .unwrap();
        assert_eq!(kernel.size, pin.size);
        let original_pin = catalog
            .kernels(
                RuntimeKind::CloudHypervisor,
                &"54.0".parse().unwrap(),
                architecture,
            )
            .find(|pin| pin.version.as_str() == "7.2.8+")
            .unwrap();
        assert_ne!(original_pin.sha256, pin.sha256);

        let mut wrong_arch = VerifiableKernel {
            digest: pin.sha256,
            version: kernel.version.clone(),
            line,
            architecture,
            location: kernel.location.clone(),
            size: pin.size,
            md5: None,
        };
        wrong_arch.architecture = match architecture {
            Arch::Aarch64 => Arch::X86_64,
            Arch::X86_64 => Arch::Aarch64,
        };
        assert!(matches!(
            source.open(&wrong_arch).await,
            Err(SourceError::Foreign { .. })
        ));

        let wrong_version = VerifiableKernel {
            digest: original_pin.sha256,
            version: "7.2.8+".parse().unwrap(),
            line,
            architecture,
            location: kernel.location.clone(),
            size: original_pin.size,
            md5: None,
        };
        assert!(matches!(
            source.open(&wrong_version).await,
            Err(SourceError::Foreign { .. })
        ));
    }
    let other = RuntimeLine::new(RuntimeKind::Firecracker, ReleaseLine::new(54, 0));
    assert!(source.list(other, Arch::X86_64).await.unwrap().is_empty());
}

/// Node-ctl asks for each provisionable environment a node is missing, so one
/// whose kernel the source dropped would keep failing on such nodes.
#[tokio::test]
async fn provisionable_environments_are_exactly_those_with_an_install_source() {
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;

    let mut sources = KernelSources::default();
    sources
        .insert(std::sync::Arc::new(crate::installs::S3KernelSource::new(
            FIRECRACKER_CI_KERNEL_SOURCE.parse().unwrap(),
        )))
        .unwrap();
    sources
        .insert(std::sync::Arc::new(
            CloudHypervisorKernels::new(CLOUD_HYPERVISOR_KERNEL_SOURCE.parse().unwrap()).unwrap(),
        ))
        .unwrap();
    let mut checked = 0;
    for architecture in [Arch::X86_64, Arch::Aarch64] {
        for environment in CompiledEnvironment::for_architecture(architecture).unwrap() {
            // Firmware comes from an operator's local feed, not a built-in source.
            let Some(kernel) = environment.kernel() else {
                continue;
            };
            let name = environment.name();
            let source = sources.get(kernel.runtime).expect(name);
            let release = kernel.runtime_line.as_str().parse().expect(name);
            // Firecracker's source lists a live bucket. Offline, the build can
            // show only that the kernel's runtime and release line have a source.
            if kernel.runtime == RuntimeKind::Firecracker {
                continue;
            }
            let offered = source
                .list(RuntimeLine::new(kernel.runtime, release), architecture)
                .await
                .unwrap()
                .iter()
                .any(|listed| {
                    listed.version.artifact_version() == &kernel.version
                        && listed.size == kernel.size
                });
            assert_eq!(environment.is_provisionable(), offered, "{name}");
            checked += 1;
        }
    }
    assert!(checked > 0);
}

#[tokio::test]
async fn custom_mirror_base_preserves_layout_without_changing_pins() {
    for raw in [
        "https://mirror.example.test/ch-kernels",
        "HTTPS://mirror.example.test/ch-kernels",
    ] {
        let mirror: ReleaseUrl = raw.parse().unwrap();
        let source = CloudHypervisorKernels::new(mirror).unwrap();
        let line = RuntimeLine::new(RuntimeKind::CloudHypervisor, ReleaseLine::new(54, 0));
        assert_eq!(
            source.root().to_string(),
            "https://mirror.example.test/ch-kernels"
        );
        for (architecture, asset) in [
            (Arch::Aarch64, "Image-arm64"),
            (Arch::X86_64, "vmlinux-x86_64"),
        ] {
            let kernels = source.list(line, architecture).await.unwrap();
            assert_eq!(kernels.len(), 1);
            assert_eq!(
                kernels[0].location.to_string(),
                format!(
                    "https://mirror.example.test/ch-kernels/ch-release-v7.2.8-20261009/{asset}"
                )
            );
            let catalog =
                pplx_space_node_runtime_core::catalog::RuntimeCatalog::compiled().unwrap();
            let pin = catalog
                .kernel(&kernels[0].version.as_str().parse().unwrap(), architecture)
                .unwrap();
            let verifiable = VerifiableKernel {
                digest: pin.sha256,
                version: kernels[0].version.clone(),
                line,
                architecture,
                location: kernels[0].location.clone(),
                size: kernels[0].size,
                md5: kernels[0].md5,
            };
            let encoded = serde_json::to_value(&verifiable).unwrap();
            let decoded: VerifiableKernel = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded.location, kernels[0].location);
        }
    }
}

fn arch_boot_kernel(architecture: Arch, release: &str, fill: u8) -> Vec<u8> {
    let mut image = vec![fill; 512];
    image[..64].fill(0);
    match architecture {
        Arch::Aarch64 => {
            image[..2].copy_from_slice(b"MZ");
            image[56..60].copy_from_slice(b"ARMd");
        }
        Arch::X86_64 => {
            image[..4].copy_from_slice(b"\x7fELF");
            image[4] = 2;
            image[5] = 1;
            image[6] = 1;
            image[16..18].copy_from_slice(&2u16.to_le_bytes());
            image[18..20].copy_from_slice(&62u16.to_le_bytes());
            image[20..24].copy_from_slice(&1u32.to_le_bytes());
            image[52..54].copy_from_slice(&64u16.to_le_bytes());
        }
    }
    let banner = format!("Linux version {release} (builder@host) #1 SMP\n");
    image.splice(64..64 + banner.len(), banner.bytes());
    image
}

struct StubChKernelSource {
    root: ReleaseUrl,
    bytes: std::sync::Mutex<Vec<u8>>,
}

#[async_trait::async_trait]
impl KernelSource for StubChKernelSource {
    fn root(&self) -> KernelLocation {
        KernelLocation::Https(self.root.clone())
    }

    fn runtime(&self) -> RuntimeKind {
        RuntimeKind::CloudHypervisor
    }

    async fn list(
        &self,
        _line: RuntimeLine,
        _architecture: Arch,
    ) -> Result<Vec<SourceKernel>, SourceError> {
        Ok(Vec::new())
    }

    async fn open(&self, _kernel: &VerifiableKernel) -> Result<ByteChunks, SourceError> {
        let bytes = self.bytes.lock().unwrap().clone();
        Ok(Box::pin(futures_util::stream::iter([Ok(
            bytes::Bytes::from(bytes),
        )])))
    }
}

struct StaticCatalogPins(pplx_space_node_runtime_core::catalog::RuntimeCatalog);

impl crate::installs::publisher::PinSource for StaticCatalogPins {
    fn catalog(
        &self,
    ) -> Result<
        pplx_space_node_runtime_core::catalog::RuntimeCatalog,
        pplx_space_node_runtime_core::catalog::CatalogError,
    > {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn cold_install_verifies_both_architectures_coexists_with_original_and_fails_closed() {
    use crate::installs::executor::{ExecutorParts, InstallExecutor};
    use crate::installs::kernel::DownloadError;
    use crate::installs::operations::InstallLimits;
    use crate::installs::release::{ReleaseContext, ReleaseSources};
    use crate::installs::store;
    use crate::installs::test_support::{FakeReleaseSource, LocalPublisher, kernel_sources};
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::RuntimeVersion;
    use pplx_space_node_runtime_core::artifact_store::{
        ArtifactStore, PublishOutcome, StagedName, kernel_staging,
    };
    use pplx_space_node_runtime_core::catalog::{PinnedKernel, RuntimeCatalog};
    use pplx_space_node_runtime_manager_store::database::SharedConnection;
    use sha2::{Digest as _, Sha256};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    let line = RuntimeLine::new(RuntimeKind::CloudHypervisor, ReleaseLine::new(54, 0));
    let runtime_line = RuntimeVersion::parse("54.0").unwrap();
    let sha = |b: &[u8]| Digest::sha256(Sha256::digest(b).into());

    for architecture in [Arch::X86_64, Arch::Aarch64] {
        let dir = tempfile::tempdir().unwrap();
        let node_root = dir.path().join("node");
        let kernels_root = node_root.join("kernels");
        let releases_root = node_root.join("releases");
        let staging_root = dir.path().join("staging");
        let state_dir = dir.path().join("state");
        let state_dir2 = dir.path().join("state2");
        for p in [
            &node_root,
            &kernels_root,
            &releases_root,
            &staging_root,
            &state_dir,
            &state_dir2,
        ] {
            std::fs::create_dir_all(p).unwrap();
        }
        // Keep test store roots independent of ambient umask (e.g. 0002).
        for p in [dir.path(), &node_root, &kernels_root, &releases_root] {
            std::fs::set_permissions(p, std::os::unix::fs::PermissionsExt::from_mode(0o755))
                .unwrap();
        }
        let orig_bytes = arch_boot_kernel(architecture, "7.2.8+", 0x11);
        let rebuilt_bytes = arch_boot_kernel(architecture, "7.2.8+", 0x22);
        let orig_pin = PinnedKernel {
            version: "7.2.8+".parse().unwrap(),
            runtime: RuntimeKind::CloudHypervisor,
            runtime_line: runtime_line.clone(),
            architecture,
            size: orig_bytes.len() as u64,
            sha256: sha(&orig_bytes),
        };
        let rebuilt_pin = PinnedKernel {
            version: "7.2.8+-20261125".parse().unwrap(),
            runtime: RuntimeKind::CloudHypervisor,
            runtime_line: runtime_line.clone(),
            architecture,
            size: rebuilt_bytes.len() as u64,
            sha256: sha(&rebuilt_bytes),
        };
        let catalog =
            RuntimeCatalog::from_pins(Vec::new(), vec![orig_pin.clone(), rebuilt_pin.clone()]);
        let pins = Arc::new(StaticCatalogPins(catalog));
        let source = Arc::new(StubChKernelSource {
            root: CLOUD_HYPERVISOR_KERNEL_SOURCE.parse().unwrap(),
            bytes: std::sync::Mutex::new(rebuilt_bytes.clone()),
        });
        let owner = std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(&kernels_root).unwrap());
        let store = ArtifactStore::new(&releases_root, &kernels_root, &staging_root, 1 << 20)
            .owned_by(owner);
        let staged_root = staging_root.join(kernel_staging(RuntimeKind::CloudHypervisor));
        std::fs::create_dir_all(&staged_root).unwrap();

        // Pre-install original 7.2.8+ kernel to verify coexistence on disk.
        let orig_staged = StagedName::parse("orig").unwrap();
        let orig_dir = staged_root.join(orig_staged.as_str()).join("7.2.8+");
        std::fs::create_dir_all(&orig_dir).unwrap();
        std::fs::write(orig_dir.join("vmlinux.bin"), &orig_bytes).unwrap();
        let orig_pub = store.publish_kernel(&orig_pin, &orig_staged).unwrap();
        assert_eq!(orig_pub.outcome, PublishOutcome::Published);

        let make_executor = |db: SharedConnection, pins: Arc<StaticCatalogPins>| {
            InstallExecutor::new(
                ExecutorParts {
                    boot_source: None,
                    kernels_root: kernels_root.clone(),
                    staging: staging_root.clone(),
                    limits: InstallLimits {
                        max_bytes: 1 << 20,
                        download_idle_timeout: std::time::Duration::from_secs(5),
                        max_attempts: 1,
                    },
                    host_arch: architecture,
                    source: kernel_sources(source.clone()),
                    releases: ReleaseSources::new(vec![ReleaseContext {
                        root: releases_root.clone(),
                        source: Arc::new(FakeReleaseSource::default()),
                    }])
                    .unwrap(),
                    publisher: LocalPublisher::new(
                        &releases_root,
                        &kernels_root,
                        &staging_root,
                        pins.clone(),
                    ),
                    pins,
                },
                db,
            )
        };

        let db = SharedConnection::new(store::open(&state_dir).await.unwrap());
        let executor = make_executor(db, pins.clone());

        let cancel = CancellationToken::new();
        let request = VerifiableKernel {
            digest: rebuilt_pin.sha256,
            version: "7.2.8+-20261125".parse().unwrap(),
            line,
            architecture,
            location: KernelLocation::Https(
                "https://github.com/cloud-hypervisor/linux/releases/download/ch-release-v7.2.8-20261009/kernel"
                    .parse()
                    .unwrap(),
            ),
            size: rebuilt_pin.size,
            md5: None,
        };

        // 1. Cold install succeeds and coexists alongside the original 7.2.8+ directory.
        let ok_name = StagedName::parse("rebuilt").unwrap();
        let ok_job_root = staged_root.join(ok_name.as_str());
        let ok_dir = ok_job_root.join("7.2.8+-20261125");
        let prepared = executor
            .prepare_kernel(&request, &ok_job_root, &ok_dir, &cancel)
            .await
            .unwrap();
        assert_eq!(prepared, rebuilt_pin.sha256);
        let published = store.publish_kernel(&rebuilt_pin, &ok_name).unwrap();
        assert_eq!(published.outcome, PublishOutcome::Published);
        assert_ne!(published.path, orig_pub.path);
        assert!(orig_pub.path.exists(), "original 7.2.8+ must stay intact");
        assert!(
            published.path.exists(),
            "rebuilt 7.2.8+-20261125 must publish"
        );
        // The source no longer offers the original, but a node holding it can
        // still verify it and stage it for execution.
        // The store checks the parent's own ancestors too, so nest it far
        // enough that all of them belong to this fixture.
        let cache_parent = node_root.join("execution");
        std::fs::create_dir(&cache_parent).unwrap();
        std::fs::set_permissions(
            &cache_parent,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        let cache = store.prepare_execution_cache(&cache_parent).unwrap();
        let staged_original = store.stage_kernel(&orig_pin, &cache).unwrap();
        assert_eq!(
            std::fs::read(staged_original.path.join("vmlinux.bin")).unwrap(),
            orig_bytes
        );

        // 2. Fail closed on SHA-256 mismatch (same length, different bytes).
        *source.bytes.lock().unwrap() = orig_bytes.clone();
        let mismatch_root = staged_root.join("mismatch");
        let mismatch_dir = mismatch_root.join("7.2.8+-20261125");
        let err = executor
            .prepare_kernel(&request, &mismatch_root, &mismatch_dir, &cancel)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::PinMismatch { .. }), "{err:?}");

        // 3. Fail closed when requesting the old 7.2.8+ digest under 7.2.8+-20261125.
        let mut stale = request.clone();
        stale.digest = orig_pin.sha256;
        let stale_root = staged_root.join("stale");
        let stale_dir = stale_root.join("7.2.8+-20261125");
        let err = executor
            .prepare_kernel(&stale, &stale_root, &stale_dir, &cancel)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::PinChanged { .. }), "{err:?}");

        // 4. Fail closed on wrong banner release even if pinned to those bytes.
        let wrong_banner_bytes = arch_boot_kernel(architecture, "7.2.9", 0x33);
        let wrong_banner_pin = PinnedKernel {
            version: "7.2.8+-20261125".parse().unwrap(),
            runtime: RuntimeKind::CloudHypervisor,
            runtime_line: runtime_line.clone(),
            architecture,
            size: wrong_banner_bytes.len() as u64,
            sha256: sha(&wrong_banner_bytes),
        };
        let wrong_catalog = RuntimeCatalog::from_pins(Vec::new(), vec![wrong_banner_pin.clone()]);
        *source.bytes.lock().unwrap() = wrong_banner_bytes;
        let db2 = SharedConnection::new(store::open(&state_dir2).await.unwrap());
        let wrong_exec = make_executor(db2, Arc::new(StaticCatalogPins(wrong_catalog)));
        let mut wrong_req = request.clone();
        wrong_req.digest = wrong_banner_pin.sha256;
        wrong_req.size = wrong_banner_pin.size;
        let banner_root = staged_root.join("banner");
        let banner_dir = banner_root.join("7.2.8+-20261125");
        let err = wrong_exec
            .prepare_kernel(&wrong_req, &banner_root, &banner_dir, &cancel)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::WrongRelease { .. }), "{err:?}");

        // 5. Fail closed on non-boot-image bytes even if pinned and banner-matched.
        let mut not_boot_bytes = vec![0x44u8; 512];
        let banner = b"Linux version 7.2.8+ (builder@host) #1 SMP\n";
        not_boot_bytes.splice(64..64 + banner.len(), banner.iter().copied());
        let not_boot_pin = PinnedKernel {
            version: "7.2.8+-20261125".parse().unwrap(),
            runtime: RuntimeKind::CloudHypervisor,
            runtime_line: runtime_line.clone(),
            architecture,
            size: not_boot_bytes.len() as u64,
            sha256: sha(&not_boot_bytes),
        };
        let not_boot_catalog = RuntimeCatalog::from_pins(Vec::new(), vec![not_boot_pin.clone()]);
        *source.bytes.lock().unwrap() = not_boot_bytes;
        let state_dir3 = dir.path().join("state3");
        std::fs::create_dir_all(&state_dir3).unwrap();
        let db3 = SharedConnection::new(store::open(&state_dir3).await.unwrap());
        let not_boot_exec = make_executor(db3, Arc::new(StaticCatalogPins(not_boot_catalog)));
        let mut not_boot_req = request.clone();
        not_boot_req.digest = not_boot_pin.sha256;
        not_boot_req.size = not_boot_pin.size;
        let not_boot_root = staged_root.join("not-boot");
        let not_boot_dir = not_boot_root.join("7.2.8+-20261125");
        let err = not_boot_exec
            .prepare_kernel(&not_boot_req, &not_boot_root, &not_boot_dir, &cancel)
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::NotKernel { .. }), "{err:?}");
    }
}
