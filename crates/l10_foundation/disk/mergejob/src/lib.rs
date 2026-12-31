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

/// Throwaway: a timeout that drops a guarded stop, to show that the lint turns
/// red. Revert it.
#[allow(dead_code)]
async fn throwaway_dropped_stop() {
    use pplx_space_must_finish::{Guarded, Policy};

    struct Loud;
    impl Policy for Loud {
        fn dropped_unfinished(&mut self) {}
    }

    let stop = Guarded::new(Loud, std::future::pending::<()>());
    let limit = std::time::Duration::from_millis(20);
    let _ = tokio::time::timeout(limit, stop).await;
}
