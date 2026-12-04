//! Tries node-manager's firewall rule cases with this host's nft; exits 1 if
//! one expected to hold doesn't, or any case can't be tried. Run as root.

use std::process::ExitCode;

#[cfg(target_os = "linux")]
fn main() -> ExitCode {
    use pplx_space_node_mgr::firewall::rules::cases::{check, failed};

    let results = check();
    for (_, line) in &results {
        println!("{line}");
    }
    if failed(&results) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> ExitCode {
    eprintln!("space-nodemgr-nft-check needs Linux");
    ExitCode::FAILURE
}
