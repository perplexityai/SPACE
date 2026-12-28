//! The make in a process that is not the caller's. A device that does not
//! answer then holds that process and not the node manager.

use std::{
    ffi::OsString, io::Write as _, path::PathBuf, process::ExitCode, thread, time::Duration,
};

use uuid::Uuid;

use crate::{
    Asked, MAX_TIME_LIMIT, Made, MkfsError, NewWriteFile, Served, Tool, Wanted, child,
    make_file_system,
};

/// What the helper's first argument is, for a program that has other work too.
pub const HELPER: &str = "mkfs";
/// How often a helper whose tool cannot be stopped looks whether it is gone.
const HELD_POLL: Duration = Duration::from_millis(100);

/// One make for [`run_helper`] to do.
#[derive(Debug, Clone)]
pub struct HelperCall {
    /// The arguments of the program, [`HELPER`] first.
    pub args: Vec<OsString>,
    /// The tag of the device, which names this try.
    pub owner_tag: u64,
    /// The limit of the make.
    pub limit: Duration,
}

/// [`make_file_system`] by another process, which `run` starts with the call's
/// arguments and whose answer it reads with [`helper_answer`]. The other
/// process cannot ask the serve, so it is asked here, before and after.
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
    let made = run(call(&file, &wanted))?;
    ask(Asked::BeforeMade)?;
    // The limit is for the whole call: a late answer makes nothing "made".
    if child::now() >= deadline {
        return Err(MkfsError::TimedOut(Tool::E2fsck));
    }
    Ok(made)
}

fn call(file: &NewWriteFile, wanted: &Wanted) -> HelperCall {
    let words = [
        file.major.to_string(),
        file.minor.to_string(),
        file.device_id.to_string(),
        file.size_bytes.to_string(),
        file.owner_tag.to_string(),
        wanted.uuid.to_string(),
        wanted.root_uid.to_string(),
        wanted.root_gid.to_string(),
        // Rounded up, so that a limit under a millisecond is not none.
        wanted
            .time_limit
            .min(MAX_TIME_LIMIT)
            .as_nanos()
            .div_ceil(1_000_000)
            .to_string(),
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
        limit: wanted.time_limit,
    }
}

pub(crate) fn parse(args: &[OsString]) -> Option<(NewWriteFile, Wanted)> {
    let [helper, path, mke2fs, e2fsck, words @ ..] = args else {
        return None;
    };
    let words: Vec<&str> = words
        .iter()
        .map(|word| word.to_str())
        .collect::<Option<_>>()?;
    let [major, minor, id, size, tag, uuid, uid, gid, limit] = words.as_slice() else {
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
        time_limit: Duration::from_millis(limit.parse().ok()?),
    };
    (helper == HELPER).then_some((file, wanted))
}

/// The helper itself. It writes one line to its standard output, and ends only
/// once no tool of its own holds the device.
pub fn run_helper(args: impl Iterator<Item = OsString>) -> ExitCode {
    let args: Vec<OsString> = args.collect();
    let Some((file, wanted)) = parse(&args) else {
        answer("failed the arguments of the make do not read");
        return ExitCode::FAILURE;
    };
    let served = file.served();
    match make_file_system(file, wanted, move || Some(served)) {
        Ok(made) => answer(&format!("made {}", made.blocks)),
        Err(MkfsError::NotKnownStillRunning(mut tool)) => {
            answer("failed the time limit passed and a tool still holds the device");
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

/// What a helper said: `None` until it has said a whole line.
#[must_use]
pub fn helper_answer(said: &[u8]) -> Option<Result<Made, MkfsError>> {
    let end = said.iter().position(|byte| *byte == b'\n')?;
    let line = String::from_utf8_lossy(said.get(..end)?);
    let made = line
        .strip_prefix("made ")
        .and_then(|blocks| blocks.parse().ok());
    Some(match made {
        Some(blocks) => Ok(Made { blocks }),
        None => Err(MkfsError::InHelper(
            line.strip_prefix("failed ").unwrap_or(&line).to_owned(),
        )),
    })
}
