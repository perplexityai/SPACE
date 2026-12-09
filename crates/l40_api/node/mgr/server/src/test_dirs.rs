//! Temporary directories for tests.

/// A temporary directory reached through no symlink. node-manager opens its
/// paths without following links, so it refuses one beneath a linked
/// `$TMPDIR`, as macOS's is beneath the `/var` link to `/private/var`. Use it
/// for a test path node-manager opens, so a link-refusal test can't pass on
/// the linked parent rather than on the link it plants.
pub(crate) fn tempdir() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}
