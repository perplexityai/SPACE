//! The task that runs the merge of many volumes; see `README.md`.

mod alarm;
mod driver;
mod helper_process;
#[cfg(test)]
mod stand_in;
#[cfg(test)]
mod tests;

pub use alarm::{ALARM_DROPS, ALARM_LAYERS, ALARM_METRIC, Reason};
pub use driver::{
    ACT_LIMIT, CALL_LIMIT, Detach, Driver, Error, FIRST_WAIT, MAX_WAIT, Served, ServedLists,
};
pub use helper_process::{
    HelperProcess, MOST_MAPPINGS, MemoryLimit, RESERVE_BYTES, Room, STALL_LIMIT, confine_helper,
    end_helper, open_helper,
};

/// Throwaway: an unguarded call, to show that CI turns red. Revert it.
pub struct ThrowawayProof;

impl ThrowawayProof {
    pub async fn close(self) {
        std::future::ready(()).await;
    }
}
