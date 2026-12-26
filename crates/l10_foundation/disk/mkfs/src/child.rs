//! Runs one of the two tools on the open device, until a deadline.

use std::{
    fs::File,
    io::{self, Read},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use nix::sys::{prctl, signal::Signal};

/// The open device, as the tool sees it.
pub(crate) const DEVICE_AS_STDIN: &str = "/proc/self/fd/0";
/// Names no file, so that the tool uses its built-in settings and not those of
/// the node.
const NO_CONFIG: &str = "/nonexistent/space-disk-mkfs.conf";
const EXIT_POLL: Duration = Duration::from_millis(5);
const OUTPUT_DRAIN: Duration = Duration::from_millis(200);
const OUTPUT_LIMIT: usize = 4096;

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
    if Instant::now() >= deadline {
        return Ok(Ended::TimedOut);
    }
    let (output, input) = io::pipe()?;
    let output = collect(output)?;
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
        let waited = child.0.try_wait();
        if let Ok(Some(status)) = waited {
            return Ok(Ended::Exited {
                status,
                output: collected(&output),
            });
        }
        // A tool that cannot be asked about is stopped like a late one.
        if waited.is_err() || Instant::now() >= deadline {
            if let Err(error) = kill(&mut child.0) {
                tracing::warn!(%error, "could not kill a file system tool");
            }
            child.0.wait()?;
            return waited.map(|_| Ended::TimedOut);
        }
        thread::sleep(EXIT_POLL);
    }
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

/// Reads on a thread that is never joined: a process the tool left behind can
/// hold the pipe open for good. Keeps the start and throws the rest away, so
/// the tool never blocks on a full pipe.
fn collect(mut pipe: io::PipeReader) -> io::Result<mpsc::Receiver<Vec<u8>>> {
    let (send, receive) = mpsc::channel();
    thread::Builder::new()
        .name("mkfs-output".to_owned())
        .spawn(move || {
            let mut chunk = [0; 512];
            let mut left = OUTPUT_LIMIT;
            while let Ok(read @ 1..) = pipe.read(&mut chunk) {
                let kept = chunk.get(..read.min(left)).unwrap_or_default();
                left -= kept.len();
                if !kept.is_empty() && send.send(kept.to_vec()).is_err() {
                    break;
                }
            }
        })?;
    Ok(receive)
}

fn collected(output: &mpsc::Receiver<Vec<u8>>) -> String {
    let deadline = Instant::now() + OUTPUT_DRAIN;
    let mut bytes = Vec::new();
    while let Ok(chunk) = output.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8_lossy(&bytes).trim().to_owned()
}

#[cfg(test)]
pub(crate) mod tests;
