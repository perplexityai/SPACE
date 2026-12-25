//! Why a disk slot call of the node manager was refused, as its caller reads
//! it.
//!
//! A refused call names its cause with one word, in the status metadata
//! value [`CAUSE_METADATA`]. The words, their status codes and their classes
//! are here and nowhere else: the node manager makes every refusal with
//! [`Refusal::status`], and a caller reads one with [`Refusal::of`] and
//! [`CauseClass::of`].

use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

/// The metadata key that names why a slot call was refused. Several refusals
/// share a status code, so the caller reads the cause here.
pub const CAUSE_METADATA: &str = "x-space-volume-slot-cause";

/// What a failed slot call says about the change it made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CauseClass {
    /// The call left the slot, its mount and the volume's file as it found
    /// them.
    ///
    /// This speaks of the one call, not of the slot. After an `Unknown`
    /// answer of the same operation, a later `Unchanged` answer clears
    /// nothing: only the read call says what the slot holds.
    Unchanged,
    /// The hypervisor process that the call checked has ended.
    ///
    /// This speaks of the process only. It does not say that the call
    /// changed nothing, so it must not be read as `Unchanged`.
    VmGone,
    /// The call does not say what it changed.
    Unknown,
}

impl CauseClass {
    /// The class of the cause `word`. This is the one table from a word to
    /// its class. A word that is not in the table is `Unknown`, never
    /// `Unchanged`.
    ///
    /// `Unchanged` speaks of the call that answered it, not of the slot.
    /// After an `Unknown` answer of the same operation, a later `Unchanged`
    /// answer clears nothing: only the read call says what the slot holds.
    #[must_use]
    pub fn of_word(word: &str) -> Self {
        Refusal::parse(word).map_or(Self::Unknown, Refusal::class)
    }

    /// The class of a failed call. A status that names no cause, or a cause
    /// that is not in the table, is `Unknown`.
    #[must_use]
    pub fn of(status: &Status) -> Self {
        Refusal::of(status).map_or(Self::Unknown, Refusal::class)
    }
}

/// Why a slot call was refused.
///
/// A cause of the class [`CauseClass::Unchanged`] that a call finds after
/// its own change is answered only when the call took the change back and
/// saw that it was taken back; a call that cannot do so names no cause.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// The sandbox's lock was not free within the bound; no step of this
    /// call ran; the slot is as it was.
    SandboxBusy,
    /// The request's execution is not the sandbox's current one.
    StaleFence,
    /// The sandbox holds no lease on the node, or the node manager found no
    /// hypervisor process that it can take for the sandbox's. Neither is a
    /// proof that the VM is gone: the process can run and not be found.
    NotRunning,
    /// The hypervisor process of the sandbox was found and held, and it
    /// ended while the call held it. This is the proof that the VM process
    /// is gone.
    VmGone,
    /// The sandbox has no slot of that index: no file is at the slot's
    /// name.
    NoSuchSlot,
    /// The slot's name does not lead to one regular file with one name: a
    /// link, a directory or another thing is there, or the name leads to
    /// another file than the one the call opened.
    UnsafeSlot,
    /// The volume's directory is not named by one file name, or its name is
    /// one of the two that the file drive keeps for itself in a volume root.
    BadVolumeName,
    /// The node manager has no volume root, so it binds no file.
    NoVolumeRoot,
    /// The file at the name is not the one the caller holds, or is not a
    /// volume's file.
    NotTheNamedFile,
    /// The slot shows a file that is not the one named.
    SlotHoldsAnotherFile,
    /// The mount was made and the jail's own view does not show the file.
    NotSeenInJail,
    /// The node manager may not open the root of the hypervisor process.
    JailViewDenied,
    /// The root of the hypervisor process or the jail root cannot be read.
    JailViewUnreadable,
    /// The root of the hypervisor process is not the sandbox's jail root.
    NotTheSandboxJail,
    /// The hypervisor answered the reopen with an error, so it serves what
    /// it served before.
    ReopenUnchanged,
    /// A step, or the whole work of the call, did not end within its limit.
    /// Its effect is not known: the work can still end as it would have.
    StepTimeout,
    /// The kernel of the node does not have, or does not permit, a system
    /// call that a bind needs; or it does not say whether a name is a mount
    /// point, which every look at a slot needs. The call changed nothing.
    HostMountUnsupported,
}

impl Refusal {
    /// Every cause.
    pub const ALL: [Self; 17] = [
        Self::SandboxBusy,
        Self::StaleFence,
        Self::NotRunning,
        Self::VmGone,
        Self::NoSuchSlot,
        Self::UnsafeSlot,
        Self::BadVolumeName,
        Self::NoVolumeRoot,
        Self::NotTheNamedFile,
        Self::SlotHoldsAnotherFile,
        Self::NotSeenInJail,
        Self::JailViewDenied,
        Self::JailViewUnreadable,
        Self::NotTheSandboxJail,
        Self::ReopenUnchanged,
        Self::StepTimeout,
        Self::HostMountUnsupported,
    ];

    /// The word of the cause. This is the one place that spells the words.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SandboxBusy => "sandbox-busy",
            Self::StaleFence => "stale-fence",
            Self::NotRunning => "not-running",
            Self::VmGone => "vm-gone",
            Self::NoSuchSlot => "no-such-slot",
            Self::UnsafeSlot => "unsafe-slot",
            Self::BadVolumeName => "bad-volume-name",
            Self::NoVolumeRoot => "no-volume-root",
            Self::NotTheNamedFile => "not-the-named-file",
            Self::SlotHoldsAnotherFile => "slot-holds-another-file",
            Self::NotSeenInJail => "not-seen-in-jail",
            Self::JailViewDenied => "jail-view-denied",
            Self::JailViewUnreadable => "jail-view-unreadable",
            Self::NotTheSandboxJail => "not-the-sandbox-jail",
            Self::ReopenUnchanged => "reopen-unchanged",
            Self::StepTimeout => "step-timeout",
            Self::HostMountUnsupported => "host-mount-unsupported",
        }
    }

    /// The cause that `word` spells.
    #[must_use]
    pub fn parse(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.as_str() == word)
    }

    /// The cause that a failed call names.
    #[must_use]
    pub fn of(status: &Status) -> Option<Self> {
        let word = status.metadata().get(CAUSE_METADATA)?;
        Self::parse(word.to_str().ok()?)
    }

    /// The class of the cause. Every cause has one: the match has no arm
    /// for the rest.
    #[must_use]
    pub const fn class(self) -> CauseClass {
        match self {
            // Answered before the call's first change, or after a change
            // that the call took back and saw taken back.
            Self::SandboxBusy
            | Self::StaleFence
            | Self::NotRunning
            | Self::NoSuchSlot
            | Self::UnsafeSlot
            | Self::BadVolumeName
            | Self::NoVolumeRoot
            | Self::NotTheNamedFile
            | Self::SlotHoldsAnotherFile
            | Self::NotSeenInJail
            | Self::JailViewDenied
            | Self::JailViewUnreadable
            | Self::NotTheSandboxJail
            | Self::HostMountUnsupported
            // The hypervisor answered, and its answer was an error.
            | Self::ReopenUnchanged => CauseClass::Unchanged,
            Self::VmGone => CauseClass::VmGone,
            // The request can still take effect.
            Self::StepTimeout => CauseClass::Unknown,
        }
    }

    const fn code(self) -> Code {
        match self {
            Self::StaleFence
            | Self::NotRunning
            | Self::VmGone
            | Self::UnsafeSlot
            | Self::NoVolumeRoot
            | Self::NotSeenInJail
            | Self::NotTheSandboxJail
            | Self::HostMountUnsupported => Code::FailedPrecondition,
            Self::NoSuchSlot => Code::NotFound,
            Self::BadVolumeName => Code::InvalidArgument,
            Self::NotTheNamedFile | Self::JailViewDenied => Code::PermissionDenied,
            Self::SlotHoldsAnotherFile => Code::AlreadyExists,
            Self::SandboxBusy | Self::JailViewUnreadable => Code::Unavailable,
            Self::ReopenUnchanged => Code::Aborted,
            Self::StepTimeout => Code::DeadlineExceeded,
        }
    }

    const fn message(self) -> &'static str {
        match self {
            Self::SandboxBusy => "the sandbox's lock was not free within the bound",
            Self::StaleFence => "sandbox execution identity is missing or superseded",
            Self::NotRunning => "no hypervisor process of the sandbox was found",
            Self::VmGone => "the hypervisor process of the sandbox has ended",
            Self::NoSuchSlot => "the sandbox has no such disk slot",
            Self::UnsafeSlot => "the disk slot is not a regular file with one name",
            Self::BadVolumeName => {
                "the volume's directory must be one file name and not a name that the file drive keeps for itself"
            }
            Self::NoVolumeRoot => "this node has no volume root",
            Self::NotTheNamedFile => "the volume's file is not the file the caller holds",
            Self::SlotHoldsAnotherFile => "the disk slot holds another file",
            Self::NotSeenInJail => "the bound file is not seen inside the jail",
            Self::JailViewDenied => "the root of the hypervisor process may not be opened",
            Self::JailViewUnreadable => "the jail root cannot be read",
            Self::NotTheSandboxJail => "the hypervisor process is not in the sandbox's jail",
            Self::ReopenUnchanged => "the hypervisor refused to open the disk slot again",
            Self::StepTimeout => "the work of the call did not end within its limit",
            Self::HostMountUnsupported => {
                "the kernel of this node lacks or refuses what a disk slot needs"
            }
        }
    }

    /// The status of the refusal. The message is fixed text: it never
    /// repeats a value of the request.
    #[must_use]
    pub fn status(self) -> Status {
        self.with_message(self.message())
    }

    /// The status of the refusal, with `detail` after the fixed text.
    /// `detail` is the node manager's own account of its own act. It never
    /// repeats a value of the request.
    #[must_use]
    pub fn status_with(self, detail: &str) -> Status {
        self.with_message(format!("{}: {detail}", self.message()))
    }

    fn with_message(self, message: impl Into<String>) -> Status {
        let mut status = Status::new(self.code(), message);
        status
            .metadata_mut()
            .insert(CAUSE_METADATA, MetadataValue::from_static(self.as_str()));
        status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The place of a cause in [`Refusal::ALL`]. The match has no arm for
    /// the rest, so a new cause does not compile before it is given a place
    /// here and, by the tests, in the list and in the table of words.
    const fn place(cause: Refusal) -> usize {
        match cause {
            Refusal::SandboxBusy => 0,
            Refusal::StaleFence => 1,
            Refusal::NotRunning => 2,
            Refusal::VmGone => 3,
            Refusal::NoSuchSlot => 4,
            Refusal::UnsafeSlot => 5,
            Refusal::BadVolumeName => 6,
            Refusal::NoVolumeRoot => 7,
            Refusal::NotTheNamedFile => 8,
            Refusal::SlotHoldsAnotherFile => 9,
            Refusal::NotSeenInJail => 10,
            Refusal::JailViewDenied => 11,
            Refusal::JailViewUnreadable => 12,
            Refusal::NotTheSandboxJail => 13,
            Refusal::ReopenUnchanged => 14,
            Refusal::StepTimeout => 15,
            Refusal::HostMountUnsupported => 16,
        }
    }

    /// The contract of the words: each word, its status code and its class.
    const WORDS: [(&str, Code, CauseClass); 17] = [
        ("sandbox-busy", Code::Unavailable, CauseClass::Unchanged),
        (
            "stale-fence",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        (
            "not-running",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        ("vm-gone", Code::FailedPrecondition, CauseClass::VmGone),
        ("no-such-slot", Code::NotFound, CauseClass::Unchanged),
        (
            "unsafe-slot",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        (
            "bad-volume-name",
            Code::InvalidArgument,
            CauseClass::Unchanged,
        ),
        (
            "no-volume-root",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        (
            "not-the-named-file",
            Code::PermissionDenied,
            CauseClass::Unchanged,
        ),
        (
            "slot-holds-another-file",
            Code::AlreadyExists,
            CauseClass::Unchanged,
        ),
        (
            "not-seen-in-jail",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        (
            "jail-view-denied",
            Code::PermissionDenied,
            CauseClass::Unchanged,
        ),
        (
            "jail-view-unreadable",
            Code::Unavailable,
            CauseClass::Unchanged,
        ),
        (
            "not-the-sandbox-jail",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
        ("reopen-unchanged", Code::Aborted, CauseClass::Unchanged),
        ("step-timeout", Code::DeadlineExceeded, CauseClass::Unknown),
        (
            "host-mount-unsupported",
            Code::FailedPrecondition,
            CauseClass::Unchanged,
        ),
    ];

    #[test]
    fn every_word_has_its_code_and_its_class_under_the_one_metadata_key() {
        for (at, (cause, (word, code, class))) in Refusal::ALL.into_iter().zip(WORDS).enumerate() {
            assert_eq!(place(cause), at, "{word}");
            let status = cause.status();

            assert_eq!(status.code(), code, "{word}");
            let sent = status.metadata().get(CAUSE_METADATA);
            assert_eq!(sent.and_then(|sent| sent.to_str().ok()), Some(word));
            assert_eq!(Refusal::of(&status), Some(cause), "{word}");
            assert_eq!(cause.class(), class, "{word}");
            assert_eq!(CauseClass::of_word(word), class, "{word}");
            assert_eq!(CauseClass::of(&status), class, "{word}");

            // A detail changes the text and nothing that a caller reads.
            let detailed = cause.status_with("detail");
            assert_eq!(detailed.code(), code, "{word}");
            assert_eq!(Refusal::of(&detailed), Some(cause), "{word}");
            assert!(detailed.message().ends_with(": detail"), "{word}");
        }
    }

    #[test]
    fn a_word_that_is_not_in_the_table_and_a_status_without_a_word_read_as_unknown() {
        for word in ["", "unchanged", "vm-gone ", "VM-GONE", "not-running-2"] {
            assert_eq!(Refusal::parse(word), None, "{word:?}");
            assert_eq!(CauseClass::of_word(word), CauseClass::Unknown, "{word:?}");

            // The same string, as a caller reads it from the metadata.
            let mut status = Status::failed_precondition("refused");
            if let Ok(value) = word.parse() {
                status.metadata_mut().insert(CAUSE_METADATA, value);
            }
            assert_eq!(CauseClass::of(&status), CauseClass::Unknown, "{word:?}");
        }

        assert_eq!(
            CauseClass::of(&Status::internal("no cause")),
            CauseClass::Unknown
        );
        // Bytes that are no text.
        let mut status = Status::failed_precondition("refused");
        let bytes = MetadataValue::try_from(&b"vm-gone\xff"[..]);
        status.metadata_mut().insert(CAUSE_METADATA, bytes.unwrap());
        assert_eq!(CauseClass::of(&status), CauseClass::Unknown);
    }

    #[test]
    fn every_cause_has_a_message_of_its_own() {
        let mut messages = std::collections::BTreeSet::new();
        for cause in Refusal::ALL {
            let status = cause.status();
            let word = cause.as_str();

            assert!(!status.message().is_empty(), "{word}");
            assert!(messages.insert(status.message().to_owned()), "{word}");
        }
    }
}
