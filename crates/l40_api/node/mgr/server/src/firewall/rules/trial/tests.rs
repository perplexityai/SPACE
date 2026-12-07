use std::fs::File;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Output};
use std::sync::Mutex;
use std::time::Duration;

use pplx_space_firewall_rules_protocol::decode_revision;

use super::{BUDGET, Trial, trial_with};

fn output(code: i32, stdout: &str, stderr: &str) -> Output {
    Output {
        status: ExitStatus::from_raw(code << 8),
        stdout: stdout.into(),
        stderr: stderr.into(),
    }
}

// Catches an nft run given more than the trial's budget, such as the install's
// own 120 s, a refusal whose readback couldn't tell taken as a refusal, or one
// not cut as a slot's install error is.
#[test]
fn a_trial_is_bounded_and_refuses_only_what_it_read() {
    let revision = decode_revision(
        r#"{"schema_version":1,"rules":[{"id":"dns","all_of":[{"left":{"payload":{"protocol":"udp","field":"dport"}},"op":"==","right":53}]}]}"#,
    )
    .unwrap();
    let netns = File::open("/dev/null").unwrap();
    let no_tables = r#"{"nftables":[{"metainfo":{"json_schema_version":1}}]}"#;
    let stderr = format!("Error: {}", "\u{20ac}".repeat(60));
    for (tables_listed, expected) in [
        (
            true,
            Trial::Refused(format!("Error: {}", "\u{20ac}".repeat(40))),
        ),
        (false, Trial::Untested("nft exit status: 1: ".into())),
    ] {
        let budgets = Mutex::new(Vec::new());
        let nft = |_: &File, args: &[&str], _: &[u8], budget: Duration| {
            budgets.lock().unwrap().push(budget);
            Ok(match args {
                ["-j", "-f", "-"] => output(1, "", &stderr),
                ["-j", "list", "tables", "ip"] if tables_listed => output(0, no_tables, ""),
                _ => output(1, "", ""),
            })
        };
        assert_eq!(trial_with(&revision, &netns, &nft), expected);
        let budgets = budgets.into_inner().unwrap();
        assert!(
            budgets.iter().all(|budget| *budget <= BUDGET),
            "{budgets:?}"
        );
    }
}
