use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use pplx_space_net_common::slot_dhcp::MAX_PACKET;
use space_fuzz::exercise_slot_dhcp;

fn resolve_runfile(rel: &str) -> PathBuf {
    let rel_path = Path::new(rel);
    if rel_path.is_file() {
        return rel_path.to_path_buf();
    }
    if let Some(root) = env::var_os("RUNFILES_DIR").or_else(|| env::var_os("TEST_SRCDIR")) {
        let workspace = env::var("TEST_WORKSPACE").unwrap_or_else(|_| "_main".to_string());
        let candidate = PathBuf::from(root).join(workspace).join(rel_path);
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("unable to resolve runfile {rel:?}");
}

#[test]
fn fuzz_seeds_satisfy_dhcp_invariants() {
    let seeds_env = env::var("SLOT_DHCP_SEEDS")
        .expect("SLOT_DHCP_SEEDS must be set to $(rootpaths :slot_dhcp_seeds)");
    let seed_paths: Vec<&str> = seeds_env.split_whitespace().collect();
    assert!(
        seed_paths.len() >= 2,
        "expected at least 2 DHCP fuzz seeds, found {}",
        seed_paths.len()
    );
    for rel in seed_paths {
        let path = resolve_runfile(rel);
        let bytes = fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        exercise_slot_dhcp(&bytes);
    }
}

#[test]
fn truncated_and_empty_inputs_never_panic() {
    exercise_slot_dhcp(&[]);
    exercise_slot_dhcp(&[0u8; 27]);
    exercise_slot_dhcp(&[0xffu8; 64]);
    exercise_slot_dhcp(&[0u8; MAX_PACKET + 16]);
}
