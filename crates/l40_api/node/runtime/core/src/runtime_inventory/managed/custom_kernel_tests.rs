use super::{tests::synthetic_initial_environment, *};
use crate::artifact_store::{
    StageExecutionError::Verify, VerifyError, managed_kernel_directory, test_support::*,
};
use crate::catalog::CompiledEnvironment;
use crate::runtime_inventory::{
    ExecutionSelectionMode::NewColdBoot, ExecutionSourceIntegrity::*, RuntimeInventory,
};
use crate::selection::{self, CompatibleSelection::ColdBoot, ExecutionPolicy};
use pplx_space_execution_spec::{ArtifactComponentMetadata as Meta, ExecutionMetadata};
use std::os::unix::fs::PermissionsExt as _;

fn put(root: &Path, path: &Path, bytes: &[u8]) {
    let mode = std::fs::Permissions::from_mode;
    for a in path.ancestors().skip(1).take_while(|a| a.starts_with(root)) {
        std::fs::create_dir_all(a).unwrap();
        std::fs::set_permissions(a, mode(0o755)).unwrap();
    }
    std::fs::write(path, bytes).unwrap();
    std::fs::set_permissions(path, mode(0o644)).unwrap();
}

fn kernel_meta(ver: Option<&str>, digest: Option<Digest>) -> Meta {
    let mut m = kernel_metadata("0.0.0".parse().unwrap(), Digest::sha256([0; 32])).unwrap();
    (m.version, m.digest) = (ver.and_then(|v| v.parse().ok()), digest);
    m
}

#[test]
fn external_custom_guest_kernel_stages_deterministically_for_e1_without_impersonating_catalog() {
    let is_root = rustix::process::getuid().is_root();
    let b_env = is_root
        .then(|| std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR"))
        .flatten();
    let btrfs = b_env.and_then(|d| tempfile::tempdir_in(d).ok());
    let fx = btrfs.map_or_else(Fixture::new, Fixture::in_directory);
    let (root, init) = (fx._dir.path(), synthetic_initial_environment());
    let (e0, k0) = (init.compiled_environment().unwrap(), init.kernel());
    let e1 = CompiledEnvironment::for_test(pin("1.17.0", 7), k0.clone(), "12.0.0", true);
    let (e2_b, mut e2_k) = (binary(55), k0.clone());
    (e2_k.version, e2_k.sha256) = ("6.12.0-alt".parse().unwrap(), sha256(&e2_b));
    let e2_raw = CompiledEnvironment::for_test(pin("1.17.0", 7), e2_k.clone(), "12.0.0", true);
    let e2 = e2_raw.named_for_test("e2");
    fx.place_release("1.17.0", 7);
    for (pk, bytes) in [(k0, binary(42)), (&e2_k, e2_b)] {
        let dir = managed_kernel_directory(&pk.version, pk.sha256);
        put(root, &fx.kernels.join(dir).join(KERNEL_IMAGE), &bytes);
    }
    let (cache, v) = (root.join("cache/firecracker"), root.join("vendor"));
    let (a, k, c_bytes) = (cache.join("assets"), cache.join("kernels"), binary(77));
    let c_digs = pplx_space_fs_verity::compute_digests(&*c_bytes).unwrap();
    let (c_dig, sv_bytes, sv_dig) = (c_digs.content_digest, binary(91), sha256(&binary(91)));
    let (k_b42, k_b92) = (binary(42), binary(92));
    let ext_seeds = [
        ("6.1.155-custom", &c_bytes[..]),
        ("6.1.155-alias", &c_bytes),
        ("6.18.44", &sv_bytes),
        ("6.1.155", &k_b42),
        (".debug-kernel", &k_b92),
    ];
    for (n, b) in ext_seeds {
        put(root, &k.join(n).join(KERNEL_IMAGE), b);
    }
    let guest = e0.definition().execution_requirements().unwrap().guest();
    let discover = |store: &ArtifactStore| {
        let mut inv = RuntimeInventory::discover_with_store(store, &init, &v, &a, &k).unwrap();
        inv.include_environment(store, &e1, &k).unwrap();
        inv.include_environment(store, &e2, &k).unwrap();
        inv.runtimes.iter_mut().for_each(|r| r.guest = guest);
        for e in inv.environments.values_mut() {
            if let Ok(r) = &mut e.runtime {
                r.guest = guest;
            }
        }
        inv
    };
    let resolve = |inv: &RuntimeInventory, req: &ExecutionMetadata| {
        inv.resolve(Some(req), RuntimeKind::Firecracker, NewColdBoot)
    };
    let cpath = |s: &str, d: Digest| {
        ArtifactStore::execution_custom_kernel_path(&cache, &s.parse().unwrap(), d).unwrap()
    };
    let mut inv = discover(&fx.store);
    let dot_v: ArtifactVersion = ".debug-kernel".parse().unwrap();
    ArtifactStore::execution_custom_kernel_path(&cache, &dot_v, c_dig).unwrap_err();
    assert!(!inv.custom_kernels.contains_key(&sha256(&binary(92))));
    let pins = crate::catalog::compiled_kernel_pins().unwrap();
    let vd = crate::catalog::compiled_verity_digest;
    let u_pin = pins.iter().find(|p| vd(p.sha256).unwrap().is_none());
    let (u_pin, mut w_sc, mut p_sc) = (u_pin.unwrap(), Vec::new(), Vec::new());
    let ext_c = k.join("6.1.155-custom/vmlinux.bin");
    let orig = CustomKernelOrigin::External(&ext_c);
    let (ctx, wp) = ((&fx.store, &init, cache.as_path()), (&mut w_sc, &mut p_sc));
    inv.add_custom_kernel(ctx, wp, &u_pin.version, u_pin.sha256, orig);
    let ck = &inv.custom_kernels;
    assert!(!ck.contains_key(&u_pin.sha256) && !ck.contains_key(&k0.sha256));
    assert!(ck.len() == 2 && ck.contains_key(&sv_dig));
    let (cands, sealed) = (ck[&c_dig].as_ref().unwrap(), cpath("6.1.155-custom", c_dig));
    assert!(cands.len() == 2 && sealed.starts_with(cache.join("managed/kernels")));
    let s_dir = sealed.parent().unwrap();
    let stg_c = cands.iter().find(|e| e.path == sealed).unwrap();
    let s_ver = stg_c.metadata.version.as_ref().unwrap().as_str();
    assert_eq!(s_ver, "6.1.155-custom");
    let has_v = crate::verity::filesystem_has_verity_api(&std::fs::File::open(s_dir).unwrap());
    let exp = if has_v.unwrap() {
        let m = crate::verity::measure(&std::fs::File::open(&sealed).unwrap()).unwrap();
        assert_eq!(m, c_digs.verity_digest);
        (FsVerity, Some(m))
    } else {
        (CatalogSha256, None)
    };
    assert_eq!((stg_c.integrity, stg_c.verity), exp);
    let (e1_def, perm) = (e1.definition(), std::fs::Permissions::from_mode);
    let stock_e1 = e1_def.execution_requirements().unwrap();
    let bind_e1 = |v, d| {
        let km = kernel_meta(v, Some(d));
        e1_def
            .execution_requirements_with_boot_component(&km)
            .unwrap()
    };
    let custom_e1 = bind_e1(Some("6.1.155-custom"), c_dig);
    let rc = &resolve(&inv, &custom_e1).unwrap().components[0];
    assert_eq!(
        (&rc.path, rc.integrity, rc.verity),
        (&stg_c.path, exp.0, exp.1)
    );
    assert!(inv.has_pinned_guest_kernel_runtime(&stock_e1));
    resolve(&inv, &bind_e1(Some("6.18.44"), sv_dig)).unwrap();
    let (sib, s_mode) = (
        sealed.with_file_name("vmlinux.real"),
        std::fs::metadata(s_dir).unwrap().permissions().mode(),
    );
    std::fs::set_permissions(s_dir, perm(0o755)).unwrap();
    std::fs::rename(&sealed, &sib).unwrap();
    std::os::unix::fs::symlink(&sib, &sealed).unwrap();
    assert!(!inv.check_files_unchanged());
    std::fs::remove_file(&sealed).unwrap();
    std::fs::rename(&sib, &sealed).unwrap();
    std::fs::set_permissions(s_dir, perm(s_mode)).unwrap();
    let ver_of = |req| {
        resolve(&inv, req).unwrap().execution.components()[0]
            .version
            .clone()
    };
    let dig_only = bind_e1(None, c_dig);
    assert!(dig_only.components()[0].version.is_none() && ver_of(&dig_only).is_some());
    assert_eq!(
        ver_of(&bind_e1(Some("6.1.155-alias"), c_dig))
            .unwrap()
            .as_str(),
        "6.1.155-alias"
    );
    let mut swapped = RuntimeInventory::discover_with_store(&fx.store, &init, &v, &a, &k).unwrap();
    put(root, &ext_c, &binary(0x5a));
    swapped.include_environment(&fx.store, &e1, &k).unwrap();
    assert!(!swapped.check_files_unchanged());
    put(root, &ext_c, &c_bytes);
    let mut sh = RuntimeInventory::discover_with_store(&fx.store, &init, &v, &a, &k).unwrap();
    sh.include_environment(&fx.store, &e1, &k).unwrap();
    let rel_dir = ArtifactStore::execution_release_path(&cache, e1.release()).unwrap();
    let rel_bin = rel_dir.join("bin/firecracker");
    if !rel_bin.exists() {
        put(root, &rel_bin, &binary(7));
        let e1_rt = sh.environments.get_mut(&e1_def.reference()).unwrap();
        let e1_files = &mut e1_rt.runtime.as_mut().unwrap().files.files;
        *e1_files.values_mut().next().unwrap() = rel_bin.clone();
        for (p, fp) in &mut sh.fingerprints {
            if matches!(fp, crate::runtime_inventory::PathFingerprint::Metadata(_)) {
                *fp = crate::runtime_inventory::PathFingerprint::metadata(p);
            }
        }
    }
    assert!(sh.check_files_unchanged());
    let _old = std::fs::File::open(&rel_bin).unwrap();
    std::fs::remove_file(&rel_bin).unwrap();
    put(root, &rel_bin, &[0x5b; 99]);
    sh.include_environment(&fx.store, &e2, &k).unwrap();
    assert!(!sh.check_files_unchanged());
    std::fs::remove_dir_all(cache.join("managed/releases")).unwrap();
    let s0 = e0.definition().execution_requirements().unwrap();
    let (rt0, st0) = (s0.runtime().clone(), s0.state_format().cloned());
    let c_comp = vec![kernel_meta(Some("6.1.155-custom"), Some(c_dig))];
    let c_src = ExecutionMetadata::new(rt0, s0.guest(), st0, c_comp).unwrap();
    let cat2 = [e0.clone(), e1.clone()];
    let policy = ExecutionPolicy::parse(Some("e0,synthetic"), None, &cat2).unwrap();
    let unk = selection::select(&inv, &policy, ColdBoot { source: &c_src });
    assert!(matches!(unk, Err(selection::SelectionError::UnknownSource)));
    let (_, sel) = selection::select(&inv, &policy, ColdBoot { source: &custom_e1 }).unwrap();
    assert_eq!(sel.environment, Some(e1_def.reference()));
    assert_eq!(sel.execution, custom_e1);
    let cat3 = [e0, e1.clone(), e2.clone()];
    let e2_pol = ExecutionPolicy::parse(Some("e2"), Some("e2"), &cat3).unwrap();
    let (_, upg) = selection::select(&inv, &e2_pol, ColdBoot { source: &custom_e1 }).unwrap();
    assert_eq!(upg.environment, Some(e2.definition().reference()));
    assert_eq!(upg.execution.components()[0].digest, Some(c_dig));
    std::fs::remove_dir_all(&k).unwrap();
    put(root, &a, b"not-a-directory");
    resolve(&discover(&fx.store), &stock_e1).unwrap();
    std::fs::remove_file(&a).unwrap();
    let (leg_bytes, leg_dig) = (binary(83), sha256(&binary(83)));
    put(root, &a.join("default/kernel/vmlinux.bin"), &leg_bytes);
    let rediscovered = discover(&fx.store);
    rediscovered.custom_kernels[&c_dig].as_ref().unwrap();
    let ext_c2 = &rediscovered.components;
    assert!(!ext_c2.iter().any(|e| e.metadata.digest == Some(c_dig)));
    resolve(&rediscovered, &custom_e1).unwrap();
    let staged_leg = &rediscovered.custom_kernels[&leg_dig].as_ref().unwrap()[0];
    let leg_ver = staged_leg.metadata.version.as_ref().map(|x| x.as_str());
    let leg_res = resolve(&rediscovered, &bind_e1(leg_ver, leg_dig)).unwrap();
    assert_eq!(leg_res.components[0].path, staged_leg.path);
    let (e1_ref, alias_p) = (e1_def.reference(), cpath("6.1.155-alias", c_dig));
    let alias_dir = alias_p.parent().unwrap();
    let alias_name = alias_dir.file_name().unwrap().to_str().unwrap();
    let directory = Some(alias_name.parse().unwrap());
    std::fs::set_permissions(alias_dir, perm(0o755)).unwrap();
    std::fs::remove_dir_all(alias_dir).unwrap();
    std::fs::set_permissions(s_dir, perm(0o755)).unwrap();
    std::fs::remove_file(&sealed).unwrap();
    std::fs::create_dir(&sealed).unwrap();
    let mut degraded = discover(&fx.store);
    resolve(&degraded, &stock_e1).unwrap();
    let is_unavail = |r| matches!(r, Err(RuntimeInventoryError::UnavailableBinding(_)));
    let is_missing = |r| matches!(r, Err(RuntimeInventoryError::NoCompatibleComponent(_)));
    assert!(is_unavail(resolve(&degraded, &custom_e1)) && degraded.check_files_unchanged());
    assert!(is_missing(resolve(&degraded, &c_src)));
    let no_comp = |req: &ExecutionMetadata| {
        Err(RuntimeInventoryError::NoCompatibleComponent(req.components()[0].clone()).into())
    };
    degraded.custom_kernels.insert(c_dig, no_comp(&custom_e1));
    assert!(!resolve(&degraded, &custom_e1).unwrap_err().is_transient());
    let (path, source) = (cache.clone(), std::io::Error::from_raw_os_error(libc::EIO));
    let error = RuntimeInventoryError::ReadDir { path, source }.into();
    let unav_ck = UnavailableArtifact::CustomKernelCache { directory, error };
    degraded.unavailable.push(unav_ck);
    assert!(resolve(&degraded, &custom_e1).unwrap_err().is_transient());
    let term_rt = Err(RuntimeInventoryError::NoInstalledRuntime(RuntimeKind::Firecracker).into());
    let e1_slot = &mut degraded.environments.get_mut(&e1_ref).unwrap().runtime;
    let saved_rt = std::mem::replace(e1_slot, term_rt);
    assert!(!resolve(&degraded, &custom_e1).unwrap_err().is_transient());
    degraded.environments.get_mut(&e1_ref).unwrap().runtime = saved_rt;
    degraded.custom_kernels.remove(&c_dig);
    degraded.unavailable.pop();
    degraded.environments.get_mut(&e1_ref).unwrap().components = no_comp(&stock_e1);
    let miss_e1 = bind_e1(Some("6.1.155-none"), Digest::sha256([0xee; 32]));
    assert!(is_unavail(resolve(&degraded, &custom_e1)) && is_missing(resolve(&degraded, &miss_e1)));
    std::fs::remove_dir_all(s_dir).unwrap();
    put(root, &ext_c, &c_bytes);
    assert!(!degraded.check_files_unchanged());
    let recovered = discover(&fx.store);
    assert!(resolve(&recovered, &custom_e1).is_ok() && recovered.check_files_unchanged());
    let added_dir = k.join("6.1.155-added");
    std::fs::create_dir_all(&added_dir).unwrap();
    assert!(!recovered.check_files_unchanged());
    let pending = discover(&fx.store);
    assert!(pending.check_files_unchanged());
    put(root, &added_dir.join(KERNEL_IMAGE), &binary(0x7c));
    assert!(!pending.check_files_unchanged() && discover(&fx.store).check_files_unchanged());
    let (r_path, r_b1, r_b2) = (
        k.join("6.1.155-race").join(KERNEL_IMAGE),
        binary(0x5d),
        vec![0x5e; 3072],
    );
    put(root, &r_path, &r_b1);
    let raced = RuntimeInventory::discover_with_store_hook(&fx.store, &init, &v, &a, &k, || {
        std::fs::remove_file(&r_path).unwrap();
        put(root, &r_path, &r_b2);
    })
    .unwrap();
    assert!(raced.custom_kernels[&sha256(&r_b1)].is_err() && !raced.check_files_unchanged());
    let settled = discover(&fx.store);
    assert!(
        resolve(&settled, &bind_e1(Some("6.1.155-race"), sha256(&r_b2))).is_ok()
            && settled.check_files_unchanged()
    );
    let (t_src, t_dig) = (binary(0x98), sha256(&binary(0x98)));
    let (t_rel, t_cached) = (k.join("6.1.155-t/vmlinux.bin"), cpath("6.1.155-t", t_dig));
    put(root, &t_rel, &t_src);
    put(root, &t_cached, &binary(0x99));
    let t_src_s = KernelSource::ExecutionCache(&t_rel);
    let t_res = fx
        .store
        .compute_custom_kernel_verity(&t_cached, t_src_s, t_dig);
    assert!(matches!(t_res, Err(Verify(VerifyError::Mismatch { .. }))));
    std::fs::remove_dir_all(t_rel.parent().unwrap()).unwrap();
    let bad_dir = discover(&fx.store);
    let bad_err = resolve(&bad_dir, &bind_e1(Some("6.1.155-t"), t_dig)).unwrap_err();
    assert!(
        is_unavail(Err(bad_err))
            && !resolve(&bad_dir, &bind_e1(Some("6.1.155-t"), t_dig))
                .unwrap_err()
                .is_transient()
            && bad_dir.retry_after.is_none()
            && bad_dir.check_files_unchanged()
    );
    put(root, &t_rel, &t_src);
    assert!(!discover(&fx.store).unavailable.is_empty());
    std::fs::remove_dir_all(t_cached.parent().unwrap()).unwrap();
    let with_tampered = discover(&fx.store);
    assert!(with_tampered.check_files_unchanged());
    let (over_b, over_dig) = (vec![0x6d; 8192], sha256(&vec![0x6d; 8192]));
    let over_cached = cpath("6.1.155-oversized", over_dig);
    put(root, &over_cached, &over_b);
    assert!(!with_tampered.check_files_unchanged());
    let uid = rustix::process::getuid().as_raw();
    let small = ArtifactStore::new(&fx.releases, &fx.kernels, &fx.staging, 4096).owned_by(uid);
    let bounded = discover(&small);
    assert!(bounded.environments[&e1_ref].runtime.is_ok() && resolve(&bounded, &stock_e1).is_ok());
    let err = resolve(&bounded, &bind_e1(Some("6.1.155-oversized"), over_dig)).unwrap_err();
    let err_s = err.to_string();
    assert!(is_unavail(Err(err)) && err_s.contains(&over_cached.display().to_string()));
    let mut pub_k = k0.clone();
    (pub_k.version, pub_k.sha256) = ("6.1.155-pub".parse().unwrap(), sha256(&binary(0x88)));
    let stg_pub = fx
        .staging
        .join("firecracker/kernels/pub/6.1.155-pub/vmlinux.bin");
    put(root, &stg_pub, &binary(0x88));
    fx.store.publish_kernel(&pub_k, &staged("pub")).unwrap();
    assert!(!bounded.check_files_unchanged());
    let pub_inv = discover(&fx.store);
    let pub_res = resolve(&pub_inv, &bind_e1(Some("6.1.155-pub"), pub_k.sha256)).unwrap();
    assert_eq!(
        pub_res.components[0].path,
        cpath("6.1.155-pub", pub_k.sha256)
    );
    let (sym_b, sym_dig, sym_real) = (binary(93), sha256(&binary(93)), root.join("sym_real"));
    put(root, &sym_real.join(KERNEL_IMAGE), &sym_b);
    let sym_c = cpath("6.1.155-sym", sym_dig);
    let sym_dir = sym_c.parent().unwrap().to_path_buf();
    std::os::unix::fs::symlink(&sym_real, &sym_dir).unwrap();
    let sym_inv = discover(&fx.store);
    assert!(sym_inv.custom_kernels[&sym_dig].is_err() && sym_inv.check_files_unchanged());
    std::fs::remove_file(&sym_dir).unwrap();
    std::fs::rename(&sym_real, &sym_dir).unwrap();
    assert!(!sym_inv.check_files_unchanged());
    resolve(&discover(&fx.store), &bind_e1(Some("6.1.155-sym"), sym_dig)).unwrap();
}
