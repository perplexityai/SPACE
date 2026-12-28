//! The make in a process that is not the caller's. A device that does not
//! answer then holds that process and not the node manager.

use std::{
    ffi::OsString,
    fs::{self, OpenOptions},
    io::{self, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

use uuid::Uuid;

use crate::{
    Asked, MAX_TIME_LIMIT, Made, MkfsError, NewWriteFile, Served, StillRunning, Tool, Wanted,
    child, make_until,
};

/// What the helper's first argument is, for a program that has other work too.
pub const HELPER: &str = "mkfs";
/// How often a helper whose tool cannot be stopped looks whether it is gone.
const HELD_POLL: Duration = Duration::from_millis(100);
/// The answer of a helper whose tool still holds the device.
const TOOL_HOLDS: &str = "failed the time limit passed and a tool still holds the device";

/// The line of a helper that holds the device and asks whether to write it.
const ASK: &[u8] = b"ask\n";
const GO: &[u8] = b"go\n";
const NO: &[u8] = b"no\n";
/// How often a helper that asked looks for the answer.
const ASK_POLL: Duration = Duration::from_millis(20);

/// Whether a helper has asked, see [`tell_helper`].
#[must_use]
pub fn helper_asks(said: &[u8]) -> bool {
    said.starts_with(ASK)
}

/// Answers a helper that asks, in the file that its last argument names.
///
/// # Errors
///
/// When the file is there already or is not written.
pub fn tell_helper(go: &Path, write: bool) -> io::Result<()> {
    let said = if write { GO } else { NO };
    let mut file = OpenOptions::new().write(true).create_new(true).open(go)?;
    file.write_all(said)
}

/// Waits for the answer to an ask. All but a whole go read before `deadline` is
/// a no.
pub(crate) fn told_to_write(go: &Path, deadline: Instant) -> bool {
    loop {
        match fs::read(go) {
            Ok(said) if said == GO => return child::now() < deadline,
            Ok(said) if said == NO => return false,
            _ if Instant::now() >= deadline => return false,
            _ => thread::sleep(ASK_POLL),
        }
    }
}

/// The serve as the helper knows it. Its first ask comes with the device open,
/// just before the first write: the helper asks its caller there with `say`,
/// and without a go it serves nothing. A `go` that is there before the helper
/// asked is no answer. The caller looks at the serve again itself before it
/// takes the make.
pub(crate) fn serve_by_asking(
    served: Served,
    go: PathBuf,
    deadline: Instant,
    mut say: impl FnMut(),
) -> impl FnMut() -> Option<Served> {
    let mut write = None;
    move || {
        let write = *write.get_or_insert_with(|| {
            matches!(go.try_exists(), Ok(false)) && {
                say();
                told_to_write(&go, deadline)
            }
        });
        write.then_some(served)
    }
}

/// One make for [`run_helper`] to do.
#[derive(Debug, Clone)]
pub struct HelperCall {
    /// The arguments of the program, [`HELPER`] first. The caller adds one
    /// more, see [`run_helper`].
    pub args: Vec<OsString>,
    /// The tag of the device, which names this try.
    pub owner_tag: u64,
    /// What is left of the limit of the make, for whoever runs the process. The
    /// process itself has the deadline in [`HelperCall::args`].
    pub limit: Duration,
}

/// [`make_file_system`] by another process, which `run` starts with the call's
/// arguments and whose answer it reads with [`helper_answer`]. The other
/// process cannot ask the serve, so it is asked here, before and after. When
/// that process is about to write it asks too ([`helper_asks`]). `run` has to
/// answer it with [`tell_helper`]: a go only if the serve still serves
/// [`NewWriteFile::served`] then. This function cannot check that answer.
/// Without one the other process writes nothing and fails at its limit.
///
/// [`HelperCall::limit`] is what is left of the whole limit after the first ask.
/// When nothing is left, `run` is not called. The arguments carry the deadline
/// itself as a reading of the system's monotonic clock, so the time that the
/// process takes to start is not added to it. The process has to be in the time
/// namespace of its caller.
///
/// # Errors
///
/// As [`make_file_system`].
pub fn make_in_helper(
    file: NewWriteFile,
    wanted: Wanted,
    mut still_served: impl FnMut() -> Option<Served>,
    run: impl FnOnce(HelperCall) -> Result<Made, MkfsError>,
) -> Result<Made, MkfsError> {
    let mut ask = |at| {
        let served = still_served();
        match served == Some(file.served()) {
            true => Ok(()),
            false => Err(MkfsError::NotStillServed { at, served }),
        }
    };
    let deadline = child::now() + wanted.time_limit.min(MAX_TIME_LIMIT);
    ask(Asked::BeforeMake)?;
    // The system's clock is read first: the deadline that the helper gets is
    // then never later than this one.
    let clock = child::monotonic().map_err(crate::io("read the clock"))?;
    let left = deadline.saturating_duration_since(child::now());
    if left.is_zero() {
        return Err(MkfsError::TimedOut(Tool::Mke2fs));
    }
    let made = run(call(&file, &wanted, clock + left, left))?;
    ask(Asked::BeforeMade)?;
    // The limit is for the whole call: a late answer makes nothing "made".
    if child::now() >= deadline {
        return Err(MkfsError::TimedOut(Tool::E2fsck));
    }
    Ok(made)
}

fn call(file: &NewWriteFile, wanted: &Wanted, until: Duration, limit: Duration) -> HelperCall {
    let words = [
        file.major.to_string(),
        file.minor.to_string(),
        file.device_id.to_string(),
        file.size_bytes.to_string(),
        file.owner_tag.to_string(),
        wanted.uuid.to_string(),
        wanted.root_uid.to_string(),
        wanted.root_gid.to_string(),
        until.as_nanos().to_string(),
    ];
    let paths = [&file.path, &wanted.mke2fs, &wanted.e2fsck];
    let args = [OsString::from(HELPER)]
        .into_iter()
        .chain(paths.map(|path| path.clone().into_os_string()))
        .chain(words.map(OsString::from))
        .collect();
    HelperCall {
        args,
        owner_tag: file.owner_tag,
        limit,
    }
}

/// The deadline that the last argument of a [`HelperCall`] carries, as this
/// process counts it. Never later than the caller's.
fn deadline_of(args: &[OsString]) -> Option<Instant> {
    let until = Duration::from_nanos(args.last()?.to_str()?.parse().ok()?);
    // This process's clock is read first, for the same reason.
    let now = child::now();
    let left = until.saturating_sub(child::monotonic().ok()?);
    Some(now + left.min(MAX_TIME_LIMIT))
}

pub(crate) fn parse(args: &[OsString]) -> Option<(NewWriteFile, Wanted)> {
    let [helper, path, mke2fs, e2fsck, words @ ..] = args else {
        return None;
    };
    let words: Vec<&str> = words
        .iter()
        .map(|word| word.to_str())
        .collect::<Option<_>>()?;
    let [major, minor, id, size, tag, uuid, uid, gid, _until] = words.as_slice() else {
        return None;
    };
    let file = NewWriteFile::of_a_new_make_serve(
        PathBuf::from(path),
        major.parse().ok()?,
        minor.parse().ok()?,
        id.parse().ok()?,
        size.parse().ok()?,
        tag.parse().ok()?,
    );
    let wanted = Wanted {
        uuid: Uuid::parse_str(uuid).ok()?,
        root_uid: uid.parse().ok()?,
        root_gid: gid.parse().ok()?,
        mke2fs: mke2fs.into(),
        e2fsck: e2fsck.into(),
        time_limit: deadline_of(args)?.saturating_duration_since(child::now()),
    };
    (helper == HELPER).then_some((file, wanted))
}

/// The helper itself. Its arguments are the [`HelperCall::args`] of one call and
/// one more, which the caller adds: the path of the file for its answer to the
/// ask. No file may be at that path when the helper starts. The helper opens the
/// device, asks on its standard output, and writes only when that file says to.
/// It answers in one line, and ends only once no tool of its own holds the
/// device.
pub fn run_helper(args: impl Iterator<Item = OsString>) -> ExitCode {
    let mut args: Vec<OsString> = args.collect();
    let go = args.pop().map(PathBuf::from);
    let read = parse(&args).zip(deadline_of(&args));
    let Some((go, ((file, wanted), deadline))) = go.zip(read) else {
        answer("failed the arguments of the make do not read");
        return ExitCode::FAILURE;
    };
    let still_served = serve_by_asking(file.served(), go, deadline, || answer("ask"));
    match make_until(file, wanted, deadline, still_served) {
        Ok(made) => answer(&format!("made {}", made.blocks)),
        Err(MkfsError::NotKnownStillRunning(mut tool)) => {
            answer(TOOL_HOLDS);
            while !tool.child_ended() {
                thread::sleep(HELD_POLL);
            }
        }
        Err(error) => {
            let mut text = format!("failed {error}");
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                text = format!("{text}: {cause}");
                source = cause.source();
            }
            answer(&text.replace('\n', " "));
        }
    }
    ExitCode::SUCCESS
}

fn answer(line: &str) {
    let mut out = std::io::stdout();
    if writeln!(out, "{line}").and_then(|()| out.flush()).is_err() {
        tracing::warn!("the answer of a file system make was not written");
    }
}

/// What a helper said: `None` until it has said a whole line. A helper that is
/// gone and still reads as `None` has failed. `exited` says,
/// without blocking, whether the helper's process is gone. It is kept only for a
/// helper whose tool still holds the device, which reads as
/// [`MkfsError::NotKnownStillRunning`] until then. A helper that was killed or
/// died is no proof that its tool let go of the device.
#[must_use]
pub fn helper_answer(
    said: &[u8],
    exited: impl FnMut() -> bool + Send + Sync + 'static,
) -> Option<Result<Made, MkfsError>> {
    let said = said.strip_prefix(ASK).unwrap_or(said);
    let end = said.iter().position(|byte| *byte == b'\n')?;
    let line = String::from_utf8_lossy(said.get(..end)?);
    let made = line
        .strip_prefix("made ")
        .and_then(|blocks| blocks.parse().ok());
    Some(match made {
        Some(blocks) => Ok(Made { blocks }),
        None if line == TOOL_HOLDS => {
            Err(MkfsError::NotKnownStillRunning(StillRunning::until(exited)))
        }
        None => Err(MkfsError::InHelper(
            line.strip_prefix("failed ").unwrap_or(&line).to_owned(),
        )),
    })
}
