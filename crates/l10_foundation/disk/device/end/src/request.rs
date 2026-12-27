use std::{
    ffi::{OsStr, OsString},
    num::{NonZeroI32, NonZeroU64},
    path::PathBuf,
    time::Duration,
};

const FORMAT: &str = "end-device-1";
/// Keeps every deadline inside what the clock can hold.
pub(crate) const LONGEST_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

/// How to end a device.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndHow {
    /// Leaves a device that waits for recovery as it is.
    Clean,
    /// Also ends a device that waits for recovery. **Data is lost:** the driver
    /// holds the writes that no server answered, and the stop fails them.
    ///
    /// Only for the removal of the volume, or a decided return to an earlier
    /// saved state. If the device ever served, the caller has durably marked
    /// the volume "not sealed" before the call, so that nobody takes the write
    /// file for a whole one. The caller owns that mark: this crate neither
    /// writes nor checks it.
    GiveUp,
}

/// The device to end, and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndRequest {
    /// The directory that [`prepare_end`](crate::prepare_end) prepared for
    /// this device.
    pub note_dir: PathBuf,
    /// The file that takes the device's writes.
    pub write_file: PathBuf,
    /// The folder that the server of the device gave to its lock, where the
    /// driver notes what it does. The caller makes sure that it is in memory.
    pub claim_dir: PathBuf,
    pub dev_id: u32,
    /// The tag the device was made with. A device with another tag is left
    /// alone, because device numbers are used again.
    pub owner_tag: NonZeroU64,
    pub how: EndHow,
    /// The process that serves the device, if the caller knows it.
    pub server_pid: Option<NonZeroI32>,
    /// The caller has killed the server since the last answer.
    pub after_kill: bool,
    /// The longest time the call may take.
    pub limit: Duration,
}

impl EndRequest {
    pub(crate) fn to_args(&self, limit: Duration) -> Vec<OsString> {
        let how = match self.how {
            EndHow::Clean => "clean",
            EndHow::GiveUp => "give-up",
        };
        let after_kill = if self.after_kill { "killed" } else { "-" };
        let limit = limit.min(LONGEST_LIMIT).as_millis();
        vec![
            FORMAT.into(),
            self.note_dir.clone().into(),
            self.write_file.clone().into(),
            self.claim_dir.clone().into(),
            self.dev_id.to_string().into(),
            self.owner_tag.to_string().into(),
            how.into(),
            self.server_pid
                .map_or_else(|| "-".into(), |pid| pid.to_string().into()),
            after_kill.into(),
            limit.to_string().into(),
        ]
    }

    pub(crate) fn from_args(args: &[OsString]) -> Option<Self> {
        let [
            format,
            note_dir,
            write_file,
            claim_dir,
            dev_id,
            owner_tag,
            how,
            server_pid,
            after_kill,
            limit,
        ] = args
        else {
            return None;
        };
        if format != FORMAT {
            return None;
        }
        Some(Self {
            note_dir: note_dir.into(),
            write_file: write_file.into(),
            claim_dir: claim_dir.into(),
            dev_id: number(dev_id)?,
            owner_tag: number(owner_tag)?,
            how: match how.to_str()? {
                "clean" => EndHow::Clean,
                "give-up" => EndHow::GiveUp,
                _ => return None,
            },
            server_pid: match server_pid.to_str()? {
                "-" => None,
                _ => Some(number(server_pid)?),
            },
            after_kill: match after_kill.to_str()? {
                "killed" => true,
                "-" => false,
                _ => return None,
            },
            limit: Duration::from_millis(number(limit)?).min(LONGEST_LIMIT),
        })
    }
}

/// The program's own limit. It ends before the caller's, so that a program at
/// its limit can still answer.
pub(crate) fn to_program_limit(limit: Duration) -> Duration {
    limit.saturating_sub((limit / 4).min(Duration::from_secs(1)))
}

fn number<T: std::str::FromStr>(value: &OsStr) -> Option<T> {
    value.to_str()?.parse().ok()
}
