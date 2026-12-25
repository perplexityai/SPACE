//! Compile restricted app data into systemd syntax; no tenant text is shell code.
use pplx_space_template_runtime::{RenderedUnits, TemplateRuntime, render_units};
use std::io::{self, Read};

pub(super) type Files = RenderedUnits;
pub(super) const MAX_BUNDLE_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn render(runtime: &TemplateRuntime) -> Result<Files, io::Error> {
    render_units(runtime).map_err(io::Error::other)
}

pub(super) fn archive(files: &Files) -> io::Result<Vec<u8>> {
    let mut archive = tar::Builder::new(Vec::new());
    for (name, bytes) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_cksum();
        archive.append_data(&mut header, name, bytes.as_slice())?;
    }
    archive.into_inner()
}

pub(super) fn read_archive(bytes: &[u8]) -> io::Result<Files> {
    let mut files = Files::new();
    for entry in tar::Archive::new(bytes).entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        if entry.header().entry_type().is_dir() && path == std::path::Path::new(".") {
            continue;
        }
        let path = path.trim_prefix(".");
        if !entry.header().entry_type().is_file() || path.components().count() != 1 {
            return Err(io::Error::other(
                "runtime bundle must contain only regular files",
            ));
        }
        let name = path
            .to_str()
            .ok_or_else(|| io::Error::other("invalid runtime bundle filename"))?
            .to_owned();
        let mut content = Vec::new();
        entry
            .by_ref()
            .take(MAX_BUNDLE_BYTES as u64 + 1)
            .read_to_end(&mut content)?;
        if content.len() > MAX_BUNDLE_BYTES
            || files.len() >= 18
            || files.insert(name, content).is_some()
        {
            return Err(io::Error::other("invalid runtime bundle"));
        }
    }
    Ok(files)
}
