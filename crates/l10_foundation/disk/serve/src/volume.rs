//! What the process needs from the volume under a disk.

use std::io;

use async_trait::async_trait;

/// The size of a volume in bytes: more than zero, in whole sectors of 512
/// bytes. A device is made only with such a size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VolumeSize(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VolumeSizeError {
    #[error("a volume of 0 bytes")]
    Zero,
    #[error("a volume of {bytes} bytes is not whole sectors of 512 bytes")]
    NotSectors { bytes: u64 },
}

impl VolumeSize {
    pub fn new(bytes: u64) -> Result<Self, VolumeSizeError> {
        if bytes == 0 {
            return Err(VolumeSizeError::Zero);
        }
        if !bytes.is_multiple_of(512) {
            return Err(VolumeSizeError::NotSectors { bytes });
        }
        Ok(Self(bytes))
    }

    pub fn bytes(self) -> u64 {
        self.0
    }
}

/// The volume under a disk. The crate that opens a volume implements it. It has
/// no discard: the disk answers that it does not support it.
#[async_trait]
pub trait Volume: Send + Sync {
    /// The size from the record of the volume, the same for as long as the
    /// volume is open. It is not the length of a file.
    fn size(&self) -> VolumeSize;

    /// Fills `dst` with the bytes at `offset`.
    async fn read(&self, offset: u64, dst: &mut [u8]) -> io::Result<()>;

    /// Writes all of `data` at `offset`.
    async fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;

    /// Makes the writes that have returned durable.
    async fn sync(&self) -> io::Result<()>;

    /// `Some(false)`: the volume has had no write since it was made.
    /// `Some(true)`: it may have had one. `None`: not known.
    fn took_write(&self) -> Option<bool>;
}

#[cfg(test)]
mod tests;
