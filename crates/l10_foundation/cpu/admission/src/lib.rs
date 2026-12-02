//! Admission for CPU-bound work: a permit pool, one core each, with a reserve
//! only high-priority work may draw on (`admission`), and its size from the
//! configured CPU request or the cgroup CPU quota (`quota`).

#![forbid(unsafe_code)]

pub mod admission;
pub mod quota;
