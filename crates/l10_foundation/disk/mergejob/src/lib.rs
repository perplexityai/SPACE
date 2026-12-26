//! The task that runs the merge of many volumes; see `README.md`.

mod alarm;
mod driver;
#[cfg(test)]
mod stand_in;
#[cfg(test)]
mod tests;

pub use alarm::{ALARM_DROPS, ALARM_LAYERS, ALARM_METRIC, Reason};
pub use driver::{
    ACT_LIMIT, CALL_LIMIT, Detach, Driver, Error, FIRST_WAIT, MAX_WAIT, Served, ServedLists,
};
