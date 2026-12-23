//! Write the expected file of this crate from the C header, with gcc.
//!
//! usage: cargo run -p pplx-space-ublk-uapi --example gen_expected -- ublk_cmd.h
//!
//! The names come from the header: every `#define` that has a value, and every
//! struct with its fields, members of anonymous unions included. The values and
//! the layout come from a C program that gcc compiles against a copy of the
//! bytes whose sha256 was checked. Only std is used here, and std has no
//! sha256: the sha256sum program reads the bytes on its stdin.
//!
//! This file has `main` and the three process calls: sha256sum, gcc and the C
//! program. The functions that need no process are in `src/generator.rs`,
//! where the tests of the crate reach them.

use std::fmt::Display;
use std::fs::{self, DirBuilder};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io::{self, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use std::process::{self, Command, ExitCode, Stdio};

#[path = "../src/generator.rs"]
mod generator;
use generator::{FLAGS, SHA256, defines, expected, is_pinned, program, sorted, structs};

fn at(path: &Path, why: impl Display) -> String {
    format!("{}: {why}", path.display())
}

/// What the sha256sum program prints for `bytes`.
fn sha256sum(bytes: &[u8]) -> Result<String, String> {
    let stop = |e: io::Error| format!("sha256sum: {e}");
    let mut command = Command::new("sha256sum");
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().map_err(stop)?;
    // sha256sum prints nothing before its stdin ends, so the whole write can come first.
    let written = child.stdin.take().map(|mut stdin| stdin.write_all(bytes));
    let done = child.wait_with_output().map_err(stop)?;
    written.ok_or("sha256sum: no stdin")?.map_err(stop)?;
    if !done.status.success() {
        return Err(format!("sha256sum: {}", done.status));
    }
    Ok(String::from_utf8_lossy(&done.stdout).into_owned())
}

/// Runs gcc in `dir` and gives its stdout. A word on stderr is a stop too: the
/// expected file says "0 warnings".
fn gcc(dir: &Path, args: &[&[&str]]) -> Result<String, String> {
    let args = args.concat();
    let stop = |why: String| format!("gcc {}: {why}", args.join(" "));
    let run = Command::new("gcc").args(&args).current_dir(dir).output();
    let done = run.map_err(|e| stop(e.to_string()))?;
    if !done.status.success() || !done.stderr.is_empty() {
        let said = String::from_utf8_lossy(&done.stderr);
        return Err(stop(format!("{}\n{said}", done.status)));
    }
    String::from_utf8(done.stdout).map_err(|e| stop(e.to_string()))
}

/// Runs the compiled C program and gives what it printed.
fn dump(dir: &Path) -> Result<String, String> {
    let done = Command::new(dir.join("dump")).output();
    let done = done.map_err(|e| at(dir, e))?;
    if !done.status.success() {
        return Err(format!("dump: {}", done.status));
    }
    String::from_utf8(done.stdout).map_err(|e| format!("dump: {e}"))
}

/// The text of the expected file. Every file of the run is written into `dir`,
/// and gcc runs there: it reads the copy, at both places, and not the given path.
fn generate(dir: &Path, text: &str) -> Result<String, String> {
    fs::write(dir.join("ublk_cmd.h"), text).map_err(|e| at(dir, e))?;
    let structs = structs(&gcc(dir, &[&["-E", "-P"], &FLAGS, &["ublk_cmd.h"]])?);
    fs::write(dir.join("dump.c"), program(&defines(text), &structs)).map_err(|e| at(dir, e))?;
    gcc(dir, &[&FLAGS, &["-o", "dump", "dump.c"]])?;
    let printed = dump(dir)?;
    let machine = gcc(dir, &[&["-dumpmachine"]])?;
    let version = gcc(dir, &[&["-dumpfullversion"]])?;
    Ok(expected(
        text,
        &structs,
        &sorted(&printed),
        (&version, &machine),
    ))
}

fn run() -> Result<String, String> {
    let usage = "usage: cargo run -p pplx-space-ublk-uapi --example gen_expected -- ublk_cmd.h";
    let path = std::env::args_os().nth(1).ok_or(usage)?;
    let path = Path::new(&path);
    let raw = fs::read(path).map_err(|e| at(path, e))?;
    if !is_pinned(&sha256sum(&raw)?) {
        return Err(at(path, format!("sha256 is not {SHA256}")));
    }
    let text = String::from_utf8(raw).map_err(|e| at(path, e))?;
    // std has no mkdtemp. The name has the process id and a number from the seed
    // of std's hasher. The folder is made with mode 0700, and not at all if the
    // name exists.
    let seed = RandomState::new().build_hasher().finish();
    let dir = std::env::temp_dir().join(format!("gen-expected-{}-{seed:016x}", process::id()));
    let made = DirBuilder::new().mode(0o700).create(&dir);
    made.map_err(|e| at(&dir, e))?;
    let text = generate(&dir, &text);
    // `generate` has come back, with the text or with a stop: the folder goes in
    // both cases.
    let removed = fs::remove_dir_all(&dir).map_err(|e| at(&dir, e));
    text.and_then(|text| removed.map(|()| text))
}

fn main() -> ExitCode {
    let printed = run().and_then(|text| {
        let mut out = io::stdout().lock();
        let wrote = out.write_all(text.as_bytes()).and_then(|()| out.flush());
        wrote.map_err(|e| format!("stdout: {e}"))
    });
    match printed {
        Ok(()) => ExitCode::SUCCESS,
        Err(stop) => {
            eprintln!("{stop}");
            ExitCode::FAILURE
        }
    }
}
