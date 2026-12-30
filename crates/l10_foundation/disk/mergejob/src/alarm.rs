//! When the merge of a volume is stuck, and the line and metric that say so.

use pplx_space_metrics_emit::{counter, tag};
use tokio::time::Instant;
use uuid::Uuid;

use crate::driver::MAX_WAIT;

pub const ALARM_METRIC: &str = "space_volume_merge_stuck";
/// A list of this many layers raises the alarm.
pub const ALARM_LAYERS: usize = 200;
/// So does this many dropped jobs in a row.
pub const ALARM_DROPS: u32 = 3;

/// Why a merge is stuck; see `README.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    Stops,
    ClearWaits,
    Mismatch,
    Points,
    ListVersion,
    NoDigest,
    Helper,
    Store,
    OldAct,
    UploadRefused,
}

impl Reason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stops => "stops",
            Self::ClearWaits => "clear_waits",
            Self::Mismatch => "mismatch",
            Self::Points => "points",
            Self::ListVersion => "list_version",
            Self::NoDigest => "no_digest",
            Self::Helper => "helper",
            Self::Store => "store",
            Self::OldAct => "old_act",
            Self::UploadRefused => "upload_refused",
        }
    }
}

/// What one volume's alarm remembers. In memory only.
#[derive(Debug, Default)]
pub(crate) struct Alarm {
    drops: u32,
    /// The last failure since a step succeeded or a job was dropped.
    failure: Option<Reason>,
    /// Why the last job was dropped.
    drop_reason: Option<Reason>,
    sent: Option<(Reason, Instant)>,
}

impl Alarm {
    /// Jobs dropped in a row.
    pub(crate) fn drops(&self) -> u32 {
        self.drops
    }

    /// The reason of the alarm that holds.
    pub(crate) fn stuck(&self) -> Option<Reason> {
        self.sent.map(|(reason, _)| reason)
    }

    /// When an alarm that holds is sent next.
    pub(crate) fn again(&self) -> Option<Instant> {
        self.sent.map(|(_, at)| at + MAX_WAIT)
    }

    pub(crate) fn known(&self) -> Option<Reason> {
        self.failure.or(self.drop_reason)
    }

    pub(crate) fn failed(&mut self, reason: Reason) {
        self.failure = Some(reason);
    }

    pub(crate) fn advanced(&mut self) {
        self.failure = None;
    }

    pub(crate) fn dropped(&mut self, reason: Reason) {
        self.drops = self.drops.saturating_add(1);
        self.failure = None;
        self.drop_reason = Some(reason);
    }

    /// A merge ended: nothing that came before counts.
    pub(crate) fn merged(&mut self) {
        *self = Self::default();
    }

    /// Sends the alarm if it holds and is due.
    pub(crate) fn check(
        &mut self,
        volume: Uuid,
        layers: usize,
        start_above: usize,
        reason: Reason,
        held_by_old_act: bool,
        now: Instant,
    ) {
        let holds = held_by_old_act
            || layers >= ALARM_LAYERS
            || (self.drops >= ALARM_DROPS && layers > start_above);
        if !holds {
            self.sent = None;
            return;
        }
        let due = self
            .sent
            .is_none_or(|(sent, at)| sent != reason || now.duration_since(at) >= MAX_WAIT);
        if due {
            let reason_name = reason.as_str();
            tracing::error!(
                %volume,
                layers,
                reason = reason_name,
                "space_volume_merge_stuck"
            );
            counter(ALARM_METRIC, 1, &[tag("reason", reason_name)]);
            self.sent = Some((reason, now));
        }
    }
}
