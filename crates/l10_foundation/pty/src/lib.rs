//! Pseudo-terminals: open a master and slave pair whose descriptors are
//! close-on-exec, set the window size, make the slave a child's controlling
//! terminal, and read and write the master asynchronously without holding a
//! blocking thread.

#![cfg(unix)]

use std::io;
use std::os::fd::{AsFd, OwnedFd, RawFd};

mod pty_io;
pub use pty_io::PtyIo;

// Outside Linux, `openpty` cannot create both descriptors with CLOEXEC
// atomically. PTY creation and every child spawn serialize on this lock there,
// so no concurrent fork can inherit a PTY during the openpty→fcntl window.
/// Outside Linux, hold this around every child spawn, so no child inherits a
/// PTY descriptor before it is close-on-exec. Don't hold it while calling
/// [`open_pty_pair`], which takes it.
#[cfg(not(target_os = "linux"))]
pub static PTY_INHERITANCE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// Both descriptors are CLOEXEC from creation, so a child spawned concurrently
// on another thread cannot inherit either one and no lock is needed.
/// Opens a PTY pair with the terminal's window size set to `winsize`, and
/// returns `(master, slave)`, both close-on-exec. Needs Linux 4.13 or later,
/// for `TIOCGPTPEER`.
#[cfg(target_os = "linux")]
pub fn open_pty_pair(winsize: &libc::winsize) -> io::Result<(OwnedFd, OwnedFd)> {
    use rustix::pty::{OpenptFlags, ioctl_tiocgptpeer, openpt, unlockpt};
    let flags = OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC;
    let master = openpt(flags)?;
    unlockpt(&master)?;
    let control_fd = ioctl_tiocgptpeer(&master, flags)?;
    rustix::termios::tcsetwinsize(
        &control_fd,
        rustix::termios::Winsize {
            ws_row: winsize.ws_row,
            ws_col: winsize.ws_col,
            ws_xpixel: winsize.ws_xpixel,
            ws_ypixel: winsize.ws_ypixel,
        },
    )?;
    Ok((master, control_fd))
}

/// Opens a PTY pair with the terminal's window size set to `winsize`, and
/// returns `(master, slave)`, both made close-on-exec while
/// [`PTY_INHERITANCE_LOCK`] is held.
#[cfg(not(target_os = "linux"))]
pub fn open_pty_pair(winsize: &libc::winsize) -> io::Result<(OwnedFd, OwnedFd)> {
    let _inheritance_guard = PTY_INHERITANCE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let nix::pty::OpenptyResult { master, slave } = nix::pty::openpty(Some(winsize), None)?;
    set_cloexec(&master)?;
    set_cloexec(&slave)?;
    Ok((master, slave))
}

/// Sets the window size of the terminal that `fd` refers to.
pub fn set_winsize(fd: impl AsFd, winsize: &libc::winsize) -> io::Result<()> {
    rustix::termios::tcsetwinsize(
        fd,
        rustix::termios::Winsize {
            ws_row: winsize.ws_row,
            ws_col: winsize.ws_col,
            ws_xpixel: winsize.ws_xpixel,
            ws_ypixel: winsize.ws_ypixel,
        },
    )
    .map_err(io::Error::from)
}

/// Runs `login_tty(3)` on `control_fd`: starts a new session, makes
/// `control_fd` its controlling terminal and the standard input, output and
/// error, and closes `control_fd` if it is above 2.
///
/// # Safety
///
/// Call it only in a child between `fork` and `exec`, such as a `pre_exec`
/// hook: it replaces the calling process's session and standard descriptors.
/// `control_fd` is an open PTY slave descriptor the child may give up, since
/// the call takes it over and then closes it if it is above 2.
pub unsafe fn configure_child_pty(control_fd: RawFd) -> io::Result<()> {
    // SAFETY: `control_fd` is the pty slave fd inherited by the forked child.
    // `login_tty` creates a new session, makes the slave the controlling
    // terminal, duplicates it onto stdin/stdout/stderr, and closes the original
    // fd before exec.
    let result = unsafe { libc::login_tty(control_fd) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn set_cloexec(fd: impl AsFd) -> io::Result<()> {
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    let flags = FdFlag::from_bits_retain(fcntl(fd.as_fd(), FcntlArg::F_GETFD)?);
    fcntl(fd, FcntlArg::F_SETFD(flags | FdFlag::FD_CLOEXEC))?;
    Ok(())
}
