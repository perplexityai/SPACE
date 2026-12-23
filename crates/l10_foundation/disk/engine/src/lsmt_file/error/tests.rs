//! Tests of the error type.

use super::*;
use nix::errno::Errno;
use std::io;

fn read_a_missing_file() -> Result<Vec<u8>, FileError> {
    let dir = tempfile::TempDir::new()?;
    Ok(std::fs::read(dir.path().join("missing"))?)
}

fn fail_with(errno: Errno) -> Result<(), FileError> {
    Err(errno)?;
    Ok(())
}

#[test]
fn an_io_error_with_an_os_number_has_the_kind_os() {
    let err = read_a_missing_file().unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOENT));

    let err = FileError::from(io::Error::from_raw_os_error(libc::ENOSPC));
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    let text = io::Error::from_raw_os_error(libc::ENOSPC).to_string();
    assert_eq!(err.to_string(), text);
    assert_eq!(format!("{err:#}"), text);
    assert!(err.source().is_none());
}

#[test]
fn an_io_error_without_an_os_number_has_the_kind_io() {
    let err = FileError::from(io::Error::new(
        io::ErrorKind::InvalidInput,
        "zero sized buffer",
    ));
    assert_eq!(err.kind(), FileErrorKind::Io(io::ErrorKind::InvalidInput));
    assert_eq!(err.to_string(), "zero sized buffer");

    let err = FileError::from(io::Error::from(io::ErrorKind::UnexpectedEof));
    assert_eq!(err.kind(), FileErrorKind::Io(io::ErrorKind::UnexpectedEof));
}

/// An error number that does not come inside an `io::Error` has the kind that an
/// `io::Error` with that number has.
#[test]
fn an_errno_has_the_kind_os() {
    let err = fail_with(Errno::ENOSPC).unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    let same = FileError::from(io::Error::from_raw_os_error(libc::ENOSPC));
    assert_eq!(err.kind(), same.kind());
    assert_eq!(err.to_string(), Errno::ENOSPC.to_string());
    assert!(err.source().is_none());

    let err = fail_with(Errno::EIO).unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::EIO));
}

#[derive(Debug, thiserror::Error)]
#[error("ring failed")]
struct Typed(#[source] io::Error);

/// The kind and the text are those of the error itself. Its cause is not searched for an OS
/// error number and is not printed, also not by `{:#}`; `source()` gives it.
#[test]
fn the_cause_of_the_error_is_kept_and_neither_printed_nor_searched() {
    let cause = io::Error::from_raw_os_error(libc::EFAULT);
    let text = cause.to_string();
    let err = FileError::from(io::Error::other(Typed(cause)));
    assert_eq!(err.kind(), FileErrorKind::Io(io::ErrorKind::Other));
    assert_eq!(err.to_string(), "ring failed");
    assert_eq!(format!("{err:#}"), "ring failed");
    assert_eq!(err.source().map(ToString::to_string), Some(text));
}

fn refuse_above_four(len: usize) -> Result<usize> {
    if len > 4 {
        bail!("write len {len} exceeds buffer range");
    }
    Ok(len)
}

/// `bail!` returns from the function with the formatted text; the error has no cause.
#[test]
fn bail_returns_an_error_with_the_formatted_message() {
    assert_eq!(refuse_above_four(4).unwrap(), 4);

    let err = refuse_above_four(5).unwrap_err();
    assert_eq!(err.to_string(), "write len 5 exceeds buffer range");
    assert_eq!(format!("{err:#}"), "write len 5 exceeds buffer range");
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

#[test]
fn context_on_an_option_gives_the_value_or_the_message() {
    assert_eq!(7_u64.checked_add(1).context("offset overflow").unwrap(), 8);

    let err = u64::MAX
        .checked_add(1)
        .context("offset overflow")
        .unwrap_err();
    assert_eq!(err.to_string(), "offset overflow");
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}
