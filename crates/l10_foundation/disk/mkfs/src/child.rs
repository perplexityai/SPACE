//! Runs one of the two tools on the open device, until a deadline.

use std::{
    fs::File,
    io::{self, Read},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

use nix::{
    fcntl::{FcntlArg, OFlag, fcntl},
    sys::{prctl, signal::Signal},
    time::{ClockId, clock_gettime},
};

/// The open device, as the tool sees it.
pub(crate) const DEVICE_AS_STDIN: &str = "/proc/self/fd/0";
/// Names no file, so that the tool uses its built-in settings and not those of
/// the node.
const NO_CONFIG: &str = "/nonexistent/space-disk-mkfs.conf";
const EXIT_POLL: Duration = Duration::from_millis(5);
const OUTPUT_LIMIT: usize = 4096;
/// The most taken from the pipe at one look, so that a writer that never pauses
/// cannot hold up the look at the tool and at the clock. A pipe does not hold
/// more, unless someone raised `/proc/sys/fs/pipe-max-size`.
const READ_AT_ONCE: usize = 1 << 20;

/// How a tool is told to stop. A test passes one that does nothing.
pub(crate) type Kill = fn(&mut Child) -> io::Result<()>;

#[derive(Debug)]
pub(crate) enum Ended {
    Exited {
        status: ExitStatus,
        output: String,
    },
    /// Killed at the deadline and reaped, or not started because it had passed.
    TimedOut,
}

/// Kills and reaps the tool however the run is left, also by a panic, so that
/// no tool runs on after the thread that was watching it has finished.
struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(Some(_))) {
            return;
        }
        if let Err(error) = self.0.kill() {
            tracing::warn!(%error, "could not kill a file system tool");
        }
        if let Err(error) = self.0.wait() {
            tracing::warn!(%error, "could not reap a file system tool");
        }
    }
}

/// Returns only once the tool is gone. The calling thread must live that long:
/// the kernel kills the tool when the thread that started it ends.
pub(crate) fn run(
    program: &Path,
    args: &[&str],
    device: &File,
    deadline: Instant,
    kill: Kill,
) -> io::Result<Ended> {
    if now() >= deadline {
        return Ok(Ended::TimedOut);
    }
    let (output, input) = io::pipe()?;
    let mut output = Output::new(output)?;
    let mut child = Reaped({
        let mut command = Command::new(program);
        command
            .args(args)
            .env_clear()
            .env("MKE2FS_CONFIG", NO_CONFIG)
            .env("E2FSCK_CONFIG", NO_CONFIG)
            .stdin(Stdio::from(device.try_clone()?))
            .stdout(input.try_clone()?)
            .stderr(input);
        die_with_parent(&mut command, std::process::id());
        // The command is dropped here, and with it the writing ends.
        command.spawn()?
    });
    loop {
        let waited = look(&mut child.0);
        // After the look at the tool: all that a tool that has ended wrote is in
        // the pipe by now.
        output.read();
        if let Ok(Some(status)) = waited {
            return Ok(Ended::Exited {
                status,
                output: output.text(),
            });
        }
        // A tool that cannot be asked about is stopped like a late one.
        if waited.is_err() || now() >= deadline {
            if let Err(error) = kill(&mut child.0) {
                tracing::warn!(%error, "could not kill a file system tool");
            }
            child.0.wait()?;
            return waited.map(|_| Ended::TimedOut);
        }
        thread::sleep(EXIT_POLL);
    }
}

/// The clock of every deadline check. A test moves it on for its own thread,
/// so that it does not have to wait.
pub(crate) fn now() -> Instant {
    #[cfg(test)]
    {
        tests::held().unwrap_or_else(Instant::now) + tests::ahead()
    }
    #[cfg(not(test))]
    {
        Instant::now()
    }
}

/// The system's monotonic clock. Unlike an [`Instant`], a reading of it means
/// the same in another process of the same time namespace, so a deadline is
/// handed to a helper as one. A test moves it with [`now`].
pub(crate) fn monotonic() -> io::Result<Duration> {
    #[cfg(test)]
    {
        Ok(tests::held_monotonic().map_or_else(system_monotonic, Ok)? + tests::ahead())
    }
    #[cfg(not(test))]
    {
        system_monotonic()
    }
}

pub(crate) fn system_monotonic() -> io::Result<Duration> {
    Ok(clock_gettime(ClockId::CLOCK_MONOTONIC)?.into())
}

/// Whether the tool has ended. What it wrote is read only after this look.
fn look(child: &mut Child) -> io::Result<Option<ExitStatus>> {
    #[cfg(test)]
    tests::at_the_look(child.id());
    child.try_wait()
}

/// Has the kernel kill the child if the thread that starts it ends.
fn die_with_parent(command: &mut Command, parent: u32) {
    let hook = move || {
        prctl::set_pdeathsig(Signal::SIGKILL)?;
        // The parent may have ended before the signal was asked for.
        if std::os::unix::process::parent_id() != parent {
            return Err(io::Error::from_raw_os_error(libc::ESRCH));
        }
        Ok(())
    };
    // SAFETY: the hook only makes the prctl and getppid system calls, which are
    // async-signal-safe, and it neither allocates nor takes a lock.
    unsafe {
        command.pre_exec(hook);
    }
}

/// What the tool has written so far: the start of it, as text.
///
/// The thread that watches the tool reads the pipe itself, and never waits for
/// it: a process the tool left behind can hold the pipe open for good, and a
/// reader of its own could be starved and lose what the pipe already holds.
struct Output {
    /// `None` once there is no more to read.
    pipe: Option<io::PipeReader>,
    kept: Vec<u8>,
}

impl Output {
    fn new(pipe: io::PipeReader) -> io::Result<Self> {
        fcntl(&pipe, FcntlArg::F_SETFL(OFlag::O_NONBLOCK))?;
        Ok(Self {
            pipe: Some(pipe),
            kept: Vec::new(),
        })
    }

    /// Takes what is in the pipe now. Keeps the start and throws the rest away,
    /// so that the tool does not stay blocked on a full pipe.
    fn read(&mut self) {
        let mut chunk = [0; 4096];
        let mut taken = 0;
        while taken < READ_AT_ONCE {
            let Some(pipe) = &mut self.pipe else {
                return;
            };
            match pipe.read(&mut chunk) {
                Ok(0) => self.pipe = None,
                Ok(read) => {
                    let room = OUTPUT_LIMIT - self.kept.len();
                    self.kept
                        .extend_from_slice(chunk.get(..read.min(room)).unwrap_or_default());
                    taken += read;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                Err(error) => {
                    tracing::warn!(%error, "could not read what a file system tool wrote");
                    self.pipe = None;
                }
            }
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.kept).trim().to_owned()
    }
}

#[cfg(test)]
pub(crate) mod tests;
