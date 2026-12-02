pub use pplx_space_disk_headroom::StorageAdmissionError;
pub(crate) use pplx_space_disk_headroom::{
    StatvfsStorageProbe, StorageCheck, StorageProbe, check_available,
};

pub(crate) fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default)
}
