use std::{ffi::OsString, future::Future, io, path::Path, pin::Pin, time::Duration};

/// Starts the program that ends a device, as a process of its own.
pub trait Launcher: Send + Sync {
    /// Runs `program` with `args` and returns by `limit`.
    ///
    /// The program's standard output is the answer. An implementation reads it
    /// and then waits for the exit, because the program holds the device's lock
    /// until then. It limits both: a program whose stop is stuck in the kernel
    /// can answer and then never exit, and its answer still counts. It must not
    /// kill the program at the limit or when the returned future is dropped,
    /// and the program must outlive the process that started it.
    fn run<'a>(
        &'a self,
        program: &'a Path,
        args: &'a [OsString],
        limit: Duration,
    ) -> Pin<Box<dyn Future<Output = Launched> + Send + 'a>>;

    /// Returns once no program that was started as [`Launcher::run`] starts
    /// one is alive, and not before, however long that is.
    fn gone<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// What became of a started program.
#[derive(Debug)]
pub enum Launched {
    /// The program's output. It is empty if the program died without a word.
    Answered(Vec<u8>),
    /// No answer by the limit. The program was left alive.
    StillRunning,
    /// The program could not be started.
    NotStarted(io::Error),
}
