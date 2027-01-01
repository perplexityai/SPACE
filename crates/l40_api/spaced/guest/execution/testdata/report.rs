//! Static Linux artifact for the isolated confinement test. Compile with
//! rustc --edition 2024 --target x86_64-unknown-linux-musl -C relocation-model=static.
use std::io::ErrorKind;

fn main() {
    assert_eq!(std::env::args_os().count(), 1);
    assert_eq!(std::env::vars_os().count(), 0);
    assert_eq!(std::env::current_dir().unwrap().as_os_str(), "/");
    assert_eq!(
        std::fs::read("/etc/passwd").unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    for program in ["/bin/true", "/fixture/other"] {
        assert_eq!(
            std::process::Command::new(program)
                .spawn()
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
    }
    assert_eq!(
        std::fs::write("/tmp/report-export/result", "report")
            .unwrap_err()
            .kind(),
        ErrorKind::PermissionDenied
    );
    unsafe extern "C" {
        fn raise(signal: i32) -> i32;
    }
    // SAFETY: Linux SIGSTOP suspends this process until withdrawal or SIGCONT.
    unsafe {
        assert_eq!(raise(19), 0);
    }
}
