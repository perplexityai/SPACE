//! Render a `runtime.toml` declaration into systemd unit files or a rootfs overlay tar.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use pplx_space_template_runtime::{RenderedUnits, TemplateRuntime, render_units};

const USAGE: &str = "\
Usage:
  space-template-runtime-render <RUNTIME_TOML> --tar <OUT_TAR>
  space-template-runtime-render <RUNTIME_TOML> --out-dir <OUT_DIR>
";

#[derive(Debug, Eq, PartialEq)]
enum Output {
    Tar(PathBuf),
    Dir(PathBuf),
}

#[derive(Debug, Eq, PartialEq)]
struct Args {
    input: PathBuf,
    output: Output,
}

fn parse_args(args: impl IntoIterator<Item = OsString>) -> Result<Args, String> {
    let mut iter = args.into_iter().skip(1);
    let mut input: Option<PathBuf> = None;
    let mut output: Option<Output> = None;

    while let Some(arg) = iter.next() {
        if arg == "-h" || arg == "--help" {
            return Err(USAGE.to_owned());
        }
        if arg == "--tar" {
            let path = iter
                .next()
                .ok_or_else(|| format!("missing path after --tar\n{USAGE}"))?;
            if output.is_some() {
                return Err(format!("specify only one of --tar or --out-dir\n{USAGE}"));
            }
            output = Some(Output::Tar(PathBuf::from(path)));
        } else if arg == "--out-dir" {
            let path = iter
                .next()
                .ok_or_else(|| format!("missing path after --out-dir\n{USAGE}"))?;
            if output.is_some() {
                return Err(format!("specify only one of --tar or --out-dir\n{USAGE}"));
            }
            output = Some(Output::Dir(PathBuf::from(path)));
        } else if arg.to_str().is_some_and(|s| s.starts_with('-')) {
            return Err(format!("unknown flag: {}\n{USAGE}", arg.to_string_lossy()));
        } else if input.is_none() {
            input = Some(PathBuf::from(arg));
        } else {
            return Err(format!(
                "unexpected argument: {}\n{USAGE}",
                arg.to_string_lossy()
            ));
        }
    }

    let input = input.ok_or_else(|| format!("missing <RUNTIME_TOML>\n{USAGE}"))?;
    let output = output.ok_or_else(|| format!("missing --tar or --out-dir\n{USAGE}"))?;
    Ok(Args { input, output })
}

fn deterministic_header(entry_type: tar::EntryType, mode: u32, size: u64) -> tar::Header {
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(entry_type);
    header.set_mode(mode);
    header.set_size(size);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    header
}

fn append_dir<W: io::Write>(
    builder: &mut tar::Builder<W>,
    path: &str,
    mode: u32,
) -> io::Result<()> {
    let mut header = deterministic_header(tar::EntryType::Directory, mode, 0);
    header.set_cksum();
    builder.append_data(&mut header, path, io::empty())
}

fn append_file<W: io::Write>(
    builder: &mut tar::Builder<W>,
    path: &str,
    mode: u32,
    bytes: &[u8],
) -> io::Result<()> {
    let mut header = deterministic_header(tar::EntryType::Regular, mode, bytes.len() as u64);
    header.set_cksum();
    builder.append_data(&mut header, path, bytes)
}

fn append_symlink<W: io::Write>(
    builder: &mut tar::Builder<W>,
    path: &str,
    target: &str,
) -> io::Result<()> {
    let mut header = deterministic_header(tar::EntryType::Symlink, 0o777, 0);
    header.set_cksum();
    builder.append_link(&mut header, path, target)
}

/// Write a deterministic rootfs overlay tar matching the builder install layout:
/// - `/etc/space/apps/` (`0700`) with `runtime.toml`, `space-apps.target`, and
///   `space-runtime@<app>.service` (`0600`)
/// - `/etc/systemd/system/<unit>` symlinks to `/etc/space/apps/<unit>`
/// - `/etc/systemd/system/space.target.wants/space-apps.target` symlink
fn write_installed_tar<W: io::Write>(writer: W, files: &RenderedUnits) -> io::Result<W> {
    let mut builder = tar::Builder::new(writer);

    append_dir(&mut builder, "etc", 0o755)?;
    append_dir(&mut builder, "etc/space", 0o755)?;
    append_dir(&mut builder, "etc/space/apps", 0o700)?;
    for (name, bytes) in files {
        append_file(
            &mut builder,
            &format!("etc/space/apps/{name}"),
            0o600,
            bytes,
        )?;
    }

    append_dir(&mut builder, "etc/systemd", 0o755)?;
    append_dir(&mut builder, "etc/systemd/system", 0o755)?;
    for name in files.keys() {
        if name.ends_with(".service") || name.ends_with(".target") {
            append_symlink(
                &mut builder,
                &format!("etc/systemd/system/{name}"),
                &format!("/etc/space/apps/{name}"),
            )?;
        }
    }

    append_dir(&mut builder, "etc/systemd/system/space.target.wants", 0o755)?;
    append_symlink(
        &mut builder,
        "etc/systemd/system/space.target.wants/space-apps.target",
        "/etc/space/apps/space-apps.target",
    )?;

    builder.into_inner()
}

fn write_out_dir(dir: &Path, files: &RenderedUnits) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    for (name, bytes) in files {
        fs::write(dir.join(name), bytes)?;
    }
    Ok(())
}

fn run(args: &Args) -> Result<(), String> {
    let raw = fs::read(&args.input)
        .map_err(|err| format!("failed to read {}: {err}", args.input.display()))?;
    let runtime = TemplateRuntime::from_bytes(&raw)
        .map_err(|err| format!("invalid {}: {err}", args.input.display()))?;
    let files = render_units(&runtime).map_err(|err| format!("failed to render units: {err}"))?;

    match &args.output {
        Output::Tar(path) => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)
                    .map_err(|err| format!("failed to create {}: {err}", parent.display()))?;
            }
            let file = fs::File::create(path)
                .map_err(|err| format!("failed to create {}: {err}", path.display()))?;
            write_installed_tar(io::BufWriter::new(file), &files)
                .map_err(|err| format!("failed to write {}: {err}", path.display()))?;
        }
        Output::Dir(dir) => {
            write_out_dir(dir, &files)
                .map_err(|err| format!("failed to write {}: {err}", dir.display()))?;
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let args = match parse_args(std::env::args_os()) {
        Ok(args) => args,
        Err(msg) => {
            eprint!("{msg}");
            return ExitCode::FAILURE;
        }
    };
    if let Err(err) = run(&args) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    const SAMPLE_TOML: &str = r#"
schema_version = 1

[[apps]]
name = "web"
command = ["/usr/bin/server", "--port", "8080"]
user = "root"
working_directory = "/app"
startup_timeout_secs = 15

[apps.readiness]
type = "launch"

[[apps]]
name = "worker"
command = ["worker-bin", "run"]
user = "nobody"
working_directory = "/var/tmp"
startup_timeout_secs = 30

[apps.env]
MODE = "prod"

[apps.readiness]
type = "exec"
command = ["/bin/true"]
"#;

    #[test]
    fn installed_tar_matches_layout_and_is_deterministic() {
        let runtime = TemplateRuntime::from_bytes(SAMPLE_TOML.as_bytes()).unwrap();
        let files = render_units(&runtime).unwrap();

        let tar_a = write_installed_tar(Vec::new(), &files).unwrap();
        let tar_b = write_installed_tar(Vec::new(), &files).unwrap();
        assert_eq!(tar_a, tar_b, "tar output must be deterministic");

        let mut archive = tar::Archive::new(tar_a.as_slice());
        let mut entries = Vec::new();
        for entry in archive.entries().unwrap() {
            let mut entry = entry.unwrap();
            let path = entry.path().unwrap().to_string_lossy().into_owned();
            let kind = entry.header().entry_type();
            let mode = entry.header().mode().unwrap();
            let mtime = entry.header().mtime().unwrap();
            let uid = entry.header().uid().unwrap();
            let gid = entry.header().gid().unwrap();
            let link = entry
                .link_name()
                .unwrap()
                .map(|p| p.to_string_lossy().into_owned());
            let mut body = Vec::new();
            entry.read_to_end(&mut body).unwrap();
            assert_eq!(mtime, 0);
            assert_eq!(uid, 0);
            assert_eq!(gid, 0);
            entries.push((path, kind, mode, link, body));
        }

        let summary: Vec<(&str, tar::EntryType, u32, Option<&str>)> = entries
            .iter()
            .map(|(p, k, m, l, _)| (p.as_str(), *k, *m, l.as_deref()))
            .collect();

        assert_eq!(
            summary,
            vec![
                ("etc", tar::EntryType::Directory, 0o755, None),
                ("etc/space", tar::EntryType::Directory, 0o755, None),
                ("etc/space/apps", tar::EntryType::Directory, 0o700, None),
                (
                    "etc/space/apps/runtime.toml",
                    tar::EntryType::Regular,
                    0o600,
                    None,
                ),
                (
                    "etc/space/apps/space-apps.target",
                    tar::EntryType::Regular,
                    0o600,
                    None,
                ),
                (
                    "etc/space/apps/space-runtime@web.service",
                    tar::EntryType::Regular,
                    0o600,
                    None,
                ),
                (
                    "etc/space/apps/space-runtime@worker.service",
                    tar::EntryType::Regular,
                    0o600,
                    None,
                ),
                ("etc/systemd", tar::EntryType::Directory, 0o755, None),
                ("etc/systemd/system", tar::EntryType::Directory, 0o755, None),
                (
                    "etc/systemd/system/space-apps.target",
                    tar::EntryType::Symlink,
                    0o777,
                    Some("/etc/space/apps/space-apps.target"),
                ),
                (
                    "etc/systemd/system/space-runtime@web.service",
                    tar::EntryType::Symlink,
                    0o777,
                    Some("/etc/space/apps/space-runtime@web.service"),
                ),
                (
                    "etc/systemd/system/space-runtime@worker.service",
                    tar::EntryType::Symlink,
                    0o777,
                    Some("/etc/space/apps/space-runtime@worker.service"),
                ),
                (
                    "etc/systemd/system/space.target.wants",
                    tar::EntryType::Directory,
                    0o755,
                    None,
                ),
                (
                    "etc/systemd/system/space.target.wants/space-apps.target",
                    tar::EntryType::Symlink,
                    0o777,
                    Some("/etc/space/apps/space-apps.target"),
                ),
            ]
        );

        let runtime_toml = &entries
            .iter()
            .find(|(p, ..)| p == "etc/space/apps/runtime.toml")
            .unwrap()
            .4;
        assert_eq!(TemplateRuntime::from_bytes(runtime_toml).unwrap(), runtime);
    }

    #[test]
    fn parse_args_accepts_tar_and_out_dir_and_rejects_invalid() {
        let tar_args = parse_args([
            OsString::from("bin"),
            OsString::from("runtime.toml"),
            OsString::from("--tar"),
            OsString::from("out.tar"),
        ])
        .unwrap();
        assert_eq!(
            tar_args,
            Args {
                input: PathBuf::from("runtime.toml"),
                output: Output::Tar(PathBuf::from("out.tar")),
            }
        );

        let dir_args = parse_args([
            OsString::from("bin"),
            OsString::from("--out-dir"),
            OsString::from("units"),
            OsString::from("runtime.toml"),
        ])
        .unwrap();
        assert_eq!(
            dir_args,
            Args {
                input: PathBuf::from("runtime.toml"),
                output: Output::Dir(PathBuf::from("units")),
            }
        );

        parse_args([OsString::from("bin"), OsString::from("runtime.toml")]).unwrap_err();
        parse_args([
            OsString::from("bin"),
            OsString::from("runtime.toml"),
            OsString::from("--tar"),
            OsString::from("a.tar"),
            OsString::from("--out-dir"),
            OsString::from("dir"),
        ])
        .unwrap_err();
    }
}
