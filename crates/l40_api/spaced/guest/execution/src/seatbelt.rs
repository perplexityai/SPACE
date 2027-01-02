//! Fixed process rights for a trusted embedder. No profile text comes from a request.

use std::io;
use std::path::{Path, PathBuf};

use crate::{Command, MacProcessLauncher, StartRequest, Status};

const BASE: &str = r#"(version 1)
(deny default)
(import "dyld-support.sb")
(allow mach-bootstrap syscall* process-fork sysctl-read)
(allow file-read* file-map-executable (subpath "/usr/lib") (subpath "/System/Library"))
(allow file-read* file-write-data (literal "/dev/null"))
(allow file-read* file-write* (subpath (param "PROJECT")))
"#;

/// An offline process policy for one writable project and optional read-only
/// input directories. Programs are exact paths, including descendant tools.
/// These are path grants, not executable digests or shell-language restrictions.
pub struct SeatbeltPolicy {
    project: PathBuf,
    programs: Vec<PathBuf>,
    parameters: Vec<String>,
    profile: String,
}

impl SeatbeltPolicy {
    /// Compile already authorized paths on a blocking thread. Supply stable
    /// roots and trusted executables outside the writable project.
    ///
    /// # Errors
    /// Rejects missing, relative, root, overlapping or unusable grants.
    pub fn new(project: &Path, inputs: &[PathBuf], programs: &[PathBuf]) -> io::Result<Self> {
        let project = directory(project)?;
        let mut parameters = vec![format!("PROJECT={}", project.display())];
        let mut profile = BASE.to_owned();
        for (index, input) in inputs.iter().enumerate() {
            let input = directory(input)?;
            if input.starts_with(&project) || project.starts_with(&input) {
                return Err(io::Error::from(io::ErrorKind::InvalidInput));
            }
            parameters.push(format!("INPUT{index}={}", input.display()));
            profile.push_str(&format!(
                "(allow file-read* (subpath (param \"INPUT{index}\")))\n"
            ));
        }
        let mut allowed = Vec::new();
        for (index, program) in programs.iter().enumerate() {
            let path = canonical(program)?;
            if !path.is_file() || path.starts_with(&project) {
                return Err(io::Error::from(io::ErrorKind::InvalidInput));
            }
            parameters.push(format!("PROGRAM{index}={}", path.display()));
            profile.push_str(&format!(
                "(allow process-exec file-read* file-map-executable (literal (param \"PROGRAM{index}\")))\n"
            ));
            allowed.push(path);
        }
        Ok(Self {
            project,
            programs: allowed,
            parameters,
            profile,
        })
    }
}

fn canonical(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let path = path.canonicalize()?;
    if path.parent().is_none() || path.to_str().is_none() {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    Ok(path)
}

fn directory(path: &Path) -> io::Result<PathBuf> {
    let path = canonical(path)?;
    if !path.is_dir() {
        return Err(io::Error::from(io::ErrorKind::NotADirectory));
    }
    Ok(path)
}

impl MacProcessLauncher for SeatbeltPolicy {
    fn prepare(&self, request: &StartRequest) -> Result<Command, Status> {
        if request.cwd.as_deref() != self.project.to_str()
            || !self
                .programs
                .iter()
                .any(|path| path.to_str() == request.command.first().map(String::as_str))
        {
            return Err(Status::permission_denied(
                "program or working directory not granted",
            ));
        }
        let mut wrapper = Command::new("/usr/bin/sandbox-exec");
        for parameter in &self.parameters {
            wrapper.arg("-D").arg(parameter);
        }
        wrapper.arg("-p").arg(&self.profile);
        Ok(wrapper)
    }
}
