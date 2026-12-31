//! Tests of the error type.

use super::*;
use nix::errno::Errno;
use std::cell::Cell;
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

fn aligned(offset: u64) -> Result<u64> {
    ensure!(
        offset.is_multiple_of(512),
        "offset {offset} is not aligned to {}",
        512
    );
    Ok(offset)
}

/// `ensure!` goes on when the condition holds and returns the formatted text when it does
/// not; the error has no cause.
#[test]
fn ensure_returns_an_error_with_the_formatted_message_unless_the_condition_holds() {
    assert_eq!(aligned(1024).unwrap(), 1024);

    let err = aligned(1).unwrap_err();
    assert_eq!(err.to_string(), "offset 1 is not aligned to 512");
    assert_eq!(format!("{err:#}"), "offset 1 is not aligned to 512");
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

fn signed(value: u64) -> Result<i64> {
    i64::try_from(value).context(format!("offset {value} does not fit in off_t"))
}

/// `context` on a `Result` prints the message, also with `{:#}`, and keeps the error:
/// `source()` gives it.
#[test]
fn context_on_a_result_puts_the_message_in_front_and_keeps_the_error() {
    assert_eq!(signed(7).unwrap(), 7);

    let err = signed(u64::MAX).unwrap_err();
    let text = "offset 18446744073709551615 does not fit in off_t";
    assert_eq!(err.to_string(), text);
    assert_eq!(format!("{err:#}"), text);
    assert_eq!(err.kind(), FileErrorKind::Other);
    let cause = i64::try_from(u64::MAX).unwrap_err().to_string();
    assert_eq!(err.source().map(ToString::to_string), Some(cause));
}

/// `with_context` calls its closure for an error and for `None` only, and once.
#[test]
fn with_context_makes_the_message_only_for_an_error() {
    let calls = Cell::new(0);
    let message = || {
        calls.set(calls.get() + 1);
        "no value"
    };

    assert_eq!(Some(3).with_context(message).unwrap(), 3);
    assert_eq!(i64::try_from(3_u64).with_context(message).unwrap(), 3);
    assert_eq!(calls.get(), 0);

    let err = None::<u8>.with_context(message).unwrap_err();
    assert_eq!(err.to_string(), "no value");
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
    assert_eq!(calls.get(), 1);

    let err = i64::try_from(u64::MAX).with_context(message).unwrap_err();
    assert_eq!(err.to_string(), "no value");
    assert!(err.source().is_some());
    assert_eq!(calls.get(), 2);
}

/// An error number inside a `SysError` has the kind that an `io::Error` with that number
/// has; a `SysError` without a number has the kind `Other`. The text is that of the
/// `SysError`.
#[test]
fn a_sys_error_has_the_kind_os_when_it_holds_an_errno() {
    let err = FileError::from(SysError::Errno(Errno::ENOSPC));
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    assert_eq!(err.to_string(), "ENOSPC: No space left on device");
    assert!(err.source().is_none());

    let err = FileError::from(SysError::Unsupported("evict_page_cache"));
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert_eq!(
        err.to_string(),
        "evict_page_cache is not supported on this platform"
    );
    assert!(err.source().is_none());
}

/// A message in front of an error does not change its kind, for each form of an error and
/// for a message in front of a message.
#[test]
fn context_keeps_the_kind_of_the_error_under_it() {
    let os = Err::<(), _>(io::Error::from_raw_os_error(libc::EACCES)).context("open");
    assert_eq!(os.unwrap_err().kind(), FileErrorKind::Os(libc::EACCES));

    let plain = Err::<(), _>(io::Error::from(io::ErrorKind::UnexpectedEof)).context("read");
    assert_eq!(
        plain.unwrap_err().kind(),
        FileErrorKind::Io(io::ErrorKind::UnexpectedEof)
    );

    let errno = Err::<(), _>(Errno::EIO).context("seek");
    assert_eq!(errno.unwrap_err().kind(), FileErrorKind::Os(libc::EIO));

    let sys = Err::<(), _>(SysError::Errno(Errno::ESPIPE)).context("discard");
    assert_eq!(sys.unwrap_err().kind(), FileErrorKind::Os(libc::ESPIPE));

    let unsupported = Err::<(), _>(SysError::Unsupported("direct_io")).context("open");
    assert_eq!(unsupported.unwrap_err().kind(), FileErrorKind::Other);

    let twice = fail_with(Errno::EBADF)
        .context("write")
        .context("flush the index");
    let err = twice.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::EBADF));
    assert_eq!(err.to_string(), "flush the index");
    assert_eq!(err.source().map(ToString::to_string), Some("write".into()));

    let message = refuse_above_four(5).context("write the tail");
    assert_eq!(message.unwrap_err().kind(), FileErrorKind::Other);
}

/// An error of the index passes through `?` with its own text, as the kind `Other`.
#[test]
fn an_index_error_is_taken_over_with_its_text() {
    fn refuse() -> Result<()> {
        Err(IndexError::TooManyLayers { count: 300 })?;
        Ok(())
    }
    let err = refuse().unwrap_err();
    assert_eq!(
        err.to_string(),
        IndexError::TooManyLayers { count: 300 }.to_string()
    );
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());
}

/// A caller puts its own words in front of the error of a read, which is a
/// [`FileError`] already: it is a read of a replaced file all the same.
#[test]
fn a_moved_read_is_still_told_under_a_message() {
    let read: Result<()> = Err(FileError::moved());
    assert!(read.context("read the layer").unwrap_err().is_moved());
    let other: Result<()> = Err(FileError::msg("moved: use the returned object"));
    assert!(!other.context("read the layer").unwrap_err().is_moved());
}
