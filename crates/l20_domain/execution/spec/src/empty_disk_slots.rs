/// The number of empty placeholder drives a Firecracker guest boots with
/// after its root disk. Firecracker can replace the file behind a drive the VM
/// booted with, but cannot add a drive to a booted VM. A snapshot keeps the
/// drives of the VM it was taken from, so the count is part of the artifact.
/// Zero, the default, renders and records the same state as before slots
/// existed.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "u8", into = "u8"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct EmptyDiskSlots(u8);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} empty disk slots exceed the maximum of {max}", max = EmptyDiskSlots::MAX)]
pub struct TooManyEmptyDiskSlots(u32);

impl EmptyDiskSlots {
    /// Each slot is a virtio-mmio device with its own interrupt line, of
    /// which an x86_64 Firecracker guest has 19 for all of its devices.
    pub const MAX: u8 = 8;

    pub const fn new(count: u8) -> Result<Self, TooManyEmptyDiskSlots> {
        if count > Self::MAX {
            Err(TooManyEmptyDiskSlots(count as u32))
        } else {
            Ok(Self(count))
        }
    }

    pub const fn count(self) -> u8 {
        self.0
    }

    pub const fn is_zero(&self) -> bool {
        self.0 == 0
    }

    /// Slots in drive order. Each slot keeps its drive ID and file name
    /// whatever the count, so the guest sees the same device for a slot.
    pub fn slots(self) -> impl Iterator<Item = EmptyDiskSlot> {
        (0..self.0).map(EmptyDiskSlot)
    }
}

impl TryFrom<u8> for EmptyDiskSlots {
    type Error = TooManyEmptyDiskSlots;
    fn try_from(count: u8) -> Result<Self, Self::Error> {
        Self::new(count)
    }
}

/// A wire count, such as a protobuf `uint32`, that may exceed `u8`.
impl TryFrom<u32> for EmptyDiskSlots {
    type Error = TooManyEmptyDiskSlots;
    fn try_from(count: u32) -> Result<Self, Self::Error> {
        u8::try_from(count)
            .map_err(|_| TooManyEmptyDiskSlots(count))
            .and_then(Self::new)
    }
}

impl From<EmptyDiskSlots> for u8 {
    fn from(slots: EmptyDiskSlots) -> Self {
        slots.0
    }
}

impl From<EmptyDiskSlots> for u32 {
    fn from(slots: EmptyDiskSlots) -> Self {
        u32::from(slots.0)
    }
}

/// One empty placeholder drive. Its backing file is a 1 MiB sparse, writable,
/// regular file the node creates in the sandbox's jail for each launch:
/// Firecracker fixes a drive's read-only flag at boot, and a sparse 1 MiB
/// placeholder gives the guest a writable slot until a volume replaces it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmptyDiskSlot(u8);

impl EmptyDiskSlot {
    /// The size of a slot's backing file (1 MiB, sparse).
    pub const BYTES: u64 = 1024 * 1024;

    pub fn drive_id(self) -> String {
        format!("slot_{}", self.0)
    }

    /// The backing file's name in the jail root.
    pub fn file_name(self) -> String {
        format!("slot_{}.img", self.0)
    }
}

#[cfg(test)]
mod tests;
