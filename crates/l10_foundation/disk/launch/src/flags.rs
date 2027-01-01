//! What a disk server is started with: its command line.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;

use uuid::Uuid;

/// Whether a device outlives its server and can be served again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    On,
    Off,
}

impl Recovery {
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        match text {
            "on" => Ok(Self::On),
            "off" => Ok(Self::Off),
            other => Err(format!("--user-recovery is on or off, not {other:?}")),
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

/// The `--name value` pairs of a command line. Each name is given once.
pub struct Flags(HashMap<String, OsString>);

impl Flags {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self, String> {
        let mut args = args.into_iter();
        let mut flags = HashMap::new();
        while let Some(arg) = args.next() {
            let name = arg.to_str().and_then(|arg| arg.strip_prefix("--"));
            let name = name.ok_or_else(|| format!("not a flag: {arg:?}"))?;
            let value = args
                .next()
                .ok_or_else(|| format!("--{name} has no value"))?;
            if flags.insert(name.to_owned(), value).is_some() {
                return Err(format!("--{name} is given twice"));
            }
        }
        Ok(Self(flags))
    }

    pub fn take(&mut self, name: &str) -> Result<OsString, String> {
        let value = self.0.remove(name);
        value.ok_or_else(|| format!("--{name} is required"))
    }

    pub fn take_optional(&mut self, name: &str) -> Option<OsString> {
        self.0.remove(name)
    }

    pub fn text(&mut self, name: &str) -> Result<String, String> {
        let value = self.take(name)?.into_string();
        value.map_err(|_| format!("--{name} is not text"))
    }

    pub fn number<T: std::str::FromStr>(&mut self, name: &str) -> Result<T, String> {
        let text = self.text(name)?;
        text.parse()
            .map_err(|_| format!("--{name} is not a number: {text:?}"))
    }

    pub fn recovery(&mut self) -> Result<Recovery, String> {
        Recovery::parse(&self.text("user-recovery")?)
    }

    /// Whether the server ends when its standard input closes, as a child of
    /// its caller does. A server that runs as a unit of its own has no such
    /// input and is given `--end-on-stdin no`.
    pub fn end_on_stdin(&mut self) -> Result<bool, String> {
        match self.take_optional("end-on-stdin") {
            None => Ok(true),
            Some(word) if word == "no" => Ok(false),
            Some(word) => Err(format!("--end-on-stdin takes only \"no\": {word:?}")),
        }
    }

    /// Fails when a flag was not taken.
    pub fn done(self) -> Result<(), String> {
        match self.0.into_keys().next() {
            Some(name) => Err(format!("--{name} is not known")),
            None => Ok(()),
        }
    }
}

/// When a seal is refused, and when a person is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomLimits {
    /// A timed save is refused once the volume files of a node, what the seal
    /// writes and [`RoomLimits::meanwhile_bytes`] would pass this.
    pub node_most_bytes: u64,
    /// Room counted for what is written while a seal runs. A first value, not
    /// measured.
    pub meanwhile_bytes: u64,
    /// Over this many sizes of the volume in its files, a person is told.
    pub soft_factor: u64,
    /// Over this many, a timed save is refused.
    pub hard_factor: u64,
    /// A timed save is refused when the disk has less free than this. It is
    /// what the last saves of a node write into.
    pub reserve_bytes: u64,
    /// With less free than this, a write that needs new blocks is refused and
    /// the guest is given an error. Never below what the last saves of the
    /// node's volumes write. 0: no write is refused.
    pub write_floor_bytes: u64,
}

impl Default for RoomLimits {
    fn default() -> Self {
        Self {
            node_most_bytes: 500 << 30,
            meanwhile_bytes: 1 << 30,
            soft_factor: 2,
            hard_factor: 4,
            reserve_bytes: 4 << 30,
            write_floor_bytes: 2 << 30,
        }
    }
}

const NODE_MOST_FLAG: &str = "node-files-most-bytes";
const SOFT_FACTOR_FLAG: &str = "volume-files-soft-factor";
const HARD_FACTOR_FLAG: &str = "volume-files-hard-factor";
const RESERVE_FLAG: &str = "disk-reserve-bytes";
const MEANWHILE_FLAG: &str = "seal-meanwhile-bytes";
const WRITE_FLOOR_FLAG: &str = "disk-write-floor-bytes";

impl RoomLimits {
    fn from_flags(flags: &mut Flags) -> Result<Self, String> {
        let mut limits = Self::default();
        for (flag, limit) in [
            (NODE_MOST_FLAG, &mut limits.node_most_bytes),
            (SOFT_FACTOR_FLAG, &mut limits.soft_factor),
            (HARD_FACTOR_FLAG, &mut limits.hard_factor),
            (RESERVE_FLAG, &mut limits.reserve_bytes),
            (MEANWHILE_FLAG, &mut limits.meanwhile_bytes),
            (WRITE_FLOOR_FLAG, &mut limits.write_floor_bytes),
        ] {
            if let Some(value) = flags.take_optional(flag) {
                let number = value.to_str().and_then(|value| value.parse().ok());
                *limit = number.ok_or_else(|| format!("--{flag} is not a number: {value:?}"))?;
            }
        }
        Ok(limits)
    }
}

/// What one server is started with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Spec {
    pub volume: Uuid,
    pub directory: PathBuf,
    pub socket: PathBuf,
    pub device_id: u32,
    pub owner_tag: u64,
    pub boot_id: String,
    pub recovery: Recovery,
    pub room: RoomLimits,
}

impl Spec {
    /// The server's command line.
    pub fn to_args(&self) -> Vec<OsString> {
        let pairs: [(&str, OsString); 7] = [
            ("--volume", self.volume.to_string().into()),
            ("--directory", self.directory.clone().into()),
            ("--socket", self.socket.clone().into()),
            ("--device-id", self.device_id.to_string().into()),
            ("--owner-tag", self.owner_tag.to_string().into()),
            ("--boot-id", self.boot_id.clone().into()),
            ("--user-recovery", self.recovery.name().into()),
        ];
        // A limit is named only when it is not the default. They come first:
        // the recovery pair stays the last one.
        let default = RoomLimits::default();
        let limits = [
            (
                "--node-files-most-bytes",
                self.room.node_most_bytes,
                default.node_most_bytes,
            ),
            (
                "--volume-files-soft-factor",
                self.room.soft_factor,
                default.soft_factor,
            ),
            (
                "--volume-files-hard-factor",
                self.room.hard_factor,
                default.hard_factor,
            ),
            (
                "--disk-reserve-bytes",
                self.room.reserve_bytes,
                default.reserve_bytes,
            ),
            (
                "--seal-meanwhile-bytes",
                self.room.meanwhile_bytes,
                default.meanwhile_bytes,
            ),
            (
                "--disk-write-floor-bytes",
                self.room.write_floor_bytes,
                default.write_floor_bytes,
            ),
        ];
        limits
            .into_iter()
            .filter(|(_, value, default)| value != default)
            .map(|(name, value, _)| (name, OsString::from(value.to_string())))
            .chain(pairs)
            .flat_map(|(name, value)| [name.into(), value])
            .collect()
    }

    pub fn from_flags(mut flags: Flags) -> Result<Self, String> {
        let volume = flags.text("volume")?;
        let spec = Self {
            volume: Uuid::parse_str(&volume).map_err(|error| error.to_string())?,
            directory: flags.take("directory")?.into(),
            socket: flags.take("socket")?.into(),
            device_id: flags.number("device-id")?,
            owner_tag: flags.number("owner-tag")?,
            boot_id: flags.text("boot-id")?,
            recovery: flags.recovery()?,
            room: RoomLimits::from_flags(&mut flags)?,
        };
        flags.done()?;
        Ok(spec)
    }
}
