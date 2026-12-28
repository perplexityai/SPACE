use std::process::ExitCode;

fn main() -> ExitCode {
    pplx_space_disk_device_end::run_helper(std::env::args_os().skip(1))
}
