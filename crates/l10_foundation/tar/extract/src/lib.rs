//! Extraction of an untrusted tar archive into a private directory.
//!
//! [`extract_tar_payload`] writes either the whole archive or one subtree of
//! it. It refuses empty, absolute and `..` entry paths, hard links, device,
//! FIFO and other special entries, a non-directory entry, other than a
//! regular one, whose path ends in `/`, symlink targets that lexically leave
//! the destination, and any write whose parent is not a real directory. It
//! never replaces an existing entry. Files keep the archive's read, write
//! and execute bits but not its set-ID or sticky bits, and the archive's
//! ownership is never applied.

use std::fs;
use std::path::{Path, PathBuf};

use pplx_space_page_cache as page_cache;

/// Why an archive could not be extracted. `Display` prints the reason alone.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TarExtractError(String);

/// Extract the tar archive at `archive` into `dst` and return the path of
/// what it staged there.
///
/// With `source_path`, only the entries at or below that archive path are
/// written, under `dst/<its last component>`, and the call fails when none
/// match; leading `.` components of an entry path and of `source_path` are
/// ignored when matching. Without it, every entry is written and the archive
/// must hold exactly one top-level entry, whose path is returned. An archive
/// spelled `./...` also holds the `./` entry itself, which stages nothing, so
/// its one top-level entry is counted among the entries under `./`.
///
/// `dst` must be an empty directory that nothing else writes to while this
/// runs: each parent is checked to be a real directory just before a write,
/// and the result is read back from `dst`. A refused entry stops the call,
/// and entries written before it stay in `dst`.
///
/// A regular entry whose path ends in `/` is staged as a directory, and any
/// other non-directory entry whose path ends in `/` is refused.
///
/// Symlink targets are checked lexically, against the link's own position
/// in `dst`; links are not resolved, so callers copy them as links.
///
/// It applies no limit on entry count or size; callers bound the input.
///
/// Once the entry loop completes without error, this asks the kernel, best
/// effort and on Linux only, to drop the archive's pages from the page cache;
/// `page_cache_operation` labels any diagnostics from that request.
pub fn extract_tar_payload(
    archive: &Path,
    dst: &Path,
    source_path: Option<&str>,
    page_cache_operation: &'static str,
) -> Result<PathBuf, TarExtractError> {
    match source_path {
        Some(source_path) => {
            extract_requested_tar_payload(archive, dst, source_path, page_cache_operation)
        }
        None => extract_single_top_level_tar_payload(archive, dst, page_cache_operation),
    }
}

fn extract_single_top_level_tar_payload(
    archive: &Path,
    dst: &Path,
    page_cache_operation: &'static str,
) -> Result<PathBuf, TarExtractError> {
    extract_matching_tar_entries(
        archive,
        dst,
        |path| Some(path.to_path_buf()),
        page_cache_operation,
    )?;

    let entries = fs::read_dir(dst)
        .map_err(|err| TarExtractError(format!("read extracted payload dir: {err}")))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| TarExtractError(format!("read extracted payload entry: {err}")))?;
    match entries.as_slice() {
        [entry] => Ok(entry.path()),
        [] => Err(TarExtractError("tar payload is empty".into())),
        _ => Err(TarExtractError(
            "tar payload must contain exactly one top-level entry".into(),
        )),
    }
}

fn extract_requested_tar_payload(
    archive: &Path,
    dst: &Path,
    source_path: &str,
    page_cache_operation: &'static str,
) -> Result<PathBuf, TarExtractError> {
    let source_path = Path::new(source_path.trim_end_matches('/'));
    validate_tar_entry_path(source_path)?;
    let staged_name = source_path
        .file_name()
        .ok_or_else(|| {
            TarExtractError(format!(
                "tar payload source path has no filename: {}",
                source_path.display()
            ))
        })?
        .to_owned();
    let staged = PathBuf::from(staged_name);

    let extracted_entries = extract_matching_tar_entries(
        archive,
        dst,
        |path| requested_tar_entry_target(path, source_path, &staged),
        page_cache_operation,
    )?;

    if extracted_entries > 0 {
        Ok(dst.join(staged))
    } else {
        Err(TarExtractError(format!(
            "tar payload source path not found: {}",
            source_path.display()
        )))
    }
}

fn requested_tar_entry_target(path: &Path, source_path: &Path, staged: &Path) -> Option<PathBuf> {
    // `tar -C dir .` spells every entry `./…`; select it as if spelled without.
    let path = without_leading_cur_dirs(path);
    let source_path = without_leading_cur_dirs(source_path);
    path.strip_prefix(source_path).ok().map(|relative_path| {
        if relative_path.is_empty() {
            staged.to_path_buf()
        } else {
            staged.join(relative_path)
        }
    })
}

fn without_leading_cur_dirs(path: &Path) -> &Path {
    let mut components = path.components();
    while components.clone().next() == Some(std::path::Component::CurDir) {
        components.next();
    }
    components.as_path()
}

fn extract_matching_tar_entries(
    archive_path: &Path,
    dst: &Path,
    mut target_for_path: impl FnMut(&Path) -> Option<PathBuf>,
    page_cache_operation: &'static str,
) -> Result<usize, TarExtractError> {
    let file = std::fs::File::open(archive_path)
        .map_err(|err| TarExtractError(format!("open tar payload: {err}")))?;
    let mut archive = tar::Archive::new(file);
    archive.set_preserve_permissions(false);
    archive.set_preserve_ownerships(false);
    archive.set_overwrite(false);

    let mut extracted_entries = 0;
    for entry in archive
        .entries()
        .map_err(|err| TarExtractError(format!("read tar payload: {err}")))?
    {
        let mut entry = entry.map_err(|err| TarExtractError(format!("read tar entry: {err}")))?;
        let path = entry
            .path()
            .map_err(|err| TarExtractError(format!("read tar entry path: {err}")))?
            .into_owned();
        validate_tar_entry_path(&path)?;

        let entry_type = entry.header().entry_type();
        let target = target_for_path(&path);
        validate_supported_tar_entry(target.as_deref().unwrap_or(&path), entry_type, &mut entry)?;

        let Some(target) = target else {
            continue;
        };
        validate_tar_entry_path(&target)?;
        unpack_tar_entry_to_target(&path, entry_type, &mut entry, dst, &target)?;
        extracted_entries += 1;
    }

    page_cache::advise_path_dontneed(archive_path, page_cache_operation);
    Ok(extracted_entries)
}

fn unpack_tar_entry_to_target(
    path: &Path,
    entry_type: tar::EntryType,
    entry: &mut tar::Entry<impl std::io::Read>,
    dst: &Path,
    target: &Path,
) -> Result<(), TarExtractError> {
    // A regular entry whose path ends in `/` is a directory, whatever the
    // header format; old v7 and GNU archives write directories that way.
    // Stage it as one, rather than let `tar` create it.
    if entry_type.is_dir() || (entry_type.is_file() && entry.path_bytes().ends_with(b"/")) {
        return create_staged_tar_dirs(dst, target);
    }

    if let Some(parent) = target.parent() {
        create_staged_tar_dirs(dst, parent)?;
    }
    entry
        .unpack(dst.join(target))
        .map(|_| ())
        .map_err(|err| TarExtractError(format!("extract tar entry {}: {err}", path.display())))
}

fn create_staged_tar_dirs(dst: &Path, relative: &Path) -> Result<(), TarExtractError> {
    // Staging is a private TempDir with one writer. Inspect each component before
    // descending so earlier archive entries cannot redirect subsequent writes.
    let mut directory = dst.to_path_buf();
    for component in relative.components() {
        directory.push(component);
        match fs::symlink_metadata(&directory) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(TarExtractError(format!(
                    "tar payload parent is not a real directory: {}",
                    directory.display()
                )));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir(&directory).map_err(|err| {
                    TarExtractError(format!(
                        "create staged directory {}: {err}",
                        directory.display()
                    ))
                })?;
            }
            Err(err) => {
                return Err(TarExtractError(format!(
                    "inspect staged directory {}: {err}",
                    directory.display()
                )));
            }
        }
    }
    Ok(())
}

fn validate_supported_tar_entry(
    path: &Path,
    entry_type: tar::EntryType,
    entry: &mut tar::Entry<impl std::io::Read>,
) -> Result<(), TarExtractError> {
    if entry_type.is_hard_link() {
        return Err(TarExtractError(format!(
            "tar payload contains unsupported hard-link entry: {}",
            path.display()
        )));
    }
    if entry_type.is_symlink() {
        let target = entry
            .link_name()
            .map_err(|err| TarExtractError(format!("read tar symlink target: {err}")))?
            .ok_or_else(|| {
                TarExtractError(format!(
                    "tar payload symlink {} has empty target",
                    path.display()
                ))
            })?;
        validate_tar_symlink_target(path, &target)?;
    } else if !entry_type.is_file() && !entry_type.is_dir() {
        return Err(TarExtractError(format!(
            "tar payload contains unsupported entry type {entry_type:?}: {}",
            path.display()
        )));
    }
    if !entry_type.is_file() && !entry_type.is_dir() && entry.path_bytes().ends_with(b"/") {
        let archive_path = entry
            .path()
            .map_err(|err| TarExtractError(format!("read tar entry path: {err}")))?;
        return Err(TarExtractError(format!(
            "tar payload entry ends in '/' but is not a directory: {}",
            archive_path.display()
        )));
    }
    Ok(())
}

fn validate_tar_entry_path(path: &Path) -> Result<(), TarExtractError> {
    if path.is_empty() {
        return Err(TarExtractError(
            "tar payload contains empty entry path".into(),
        ));
    }
    for component in path.components() {
        match component {
            std::path::Component::Normal(_) | std::path::Component::CurDir => {}
            std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => {
                return Err(TarExtractError(format!(
                    "tar payload contains unsafe entry path: {}",
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

/// Reject symlink targets that lexically escape staging after path mapping.
/// Writes must also reject symlink ancestors, since links can change resolution.
///
/// The link's effective target is `link_path.parent()/target`. We walk that
/// joined path component-by-component, popping on `..` and rejecting if the
/// virtual cursor would step above the staging root. Absolute targets and
/// any `RootDir` / `Prefix` components are rejected outright.
fn validate_tar_symlink_target(link_path: &Path, target: &Path) -> Result<(), TarExtractError> {
    if target.is_empty() {
        return Err(TarExtractError(format!(
            "tar payload symlink {} has empty target",
            link_path.display()
        )));
    }
    if target.is_absolute() {
        return Err(TarExtractError(format!(
            "tar payload symlink target is absolute: {} -> {}",
            link_path.display(),
            target.display()
        )));
    }
    let mut depth: usize = link_path
        .parent()
        .map(|p| {
            p.components()
                .filter(|component| matches!(component, std::path::Component::Normal(_)))
                .count()
        })
        .unwrap_or(0);
    for component in target.components() {
        match component {
            std::path::Component::Normal(_) | std::path::Component::CurDir => {
                if matches!(component, std::path::Component::Normal(_)) {
                    depth += 1;
                }
            }
            std::path::Component::ParentDir => {
                if depth == 0 {
                    return Err(TarExtractError(format!(
                        "tar payload symlink target escapes staging root: {} -> {}",
                        link_path.display(),
                        target.display()
                    )));
                }
                depth -= 1;
            }
            std::path::Component::RootDir | std::path::Component::Prefix(_) => {
                return Err(TarExtractError(format!(
                    "tar payload symlink target has unsafe component: {} -> {}",
                    link_path.display(),
                    target.display()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
