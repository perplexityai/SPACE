//! Empty disk slots of a Firecracker guest.
//!
//! Firecracker cannot add a drive to a VM that has booted, but it can change
//! the file behind a drive the VM booted with. An empty disk slot is such a
//! drive: a placeholder the guest boots with after its root disk, so that a
//! disk can take its place later without a restart.
//!
//! This module owns the slot count and the names of each slot, so that the
//! code that boots a slot and the code that addresses one later agree.

/// How many empty disk slots a guest boots with: 0 to [`EmptyDiskSlots::MAX`].
/// Zero, the default, is a guest with its root disk alone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "u8", into = "u8"))]
pub struct EmptyDiskSlots(u8);

/// A slot count above [`EmptyDiskSlots::MAX`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} empty disk slots exceed the maximum of {max}", max = EmptyDiskSlots::MAX)]
pub struct TooManyEmptyDiskSlots(u32);

impl EmptyDiskSlots {
    /// Each slot is one more virtio-mmio device with its own interrupt line.
    /// An x86_64 Firecracker guest has 19 lines for all of its devices, and
    /// the root disk, the network interface, the vsock and the balloon take
    /// up to four. No other place names this number.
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

    /// The slots in drive order.
    pub fn slots(self) -> impl Iterator<Item = EmptyDiskSlot> {
        (0..self.0).map(EmptyDiskSlot)
    }

    /// The slot with this index, if the guest boots with that many.
    pub fn slot(self, index: u8) -> Option<EmptyDiskSlot> {
        (index < self.0).then_some(EmptyDiskSlot(index))
    }
}

impl TryFrom<u8> for EmptyDiskSlots {
    type Error = TooManyEmptyDiskSlots;

    fn try_from(count: u8) -> Result<Self, Self::Error> {
        Self::new(count)
    }
}

/// A count from a wider wire integer. A value past `u8` is refused with its
/// own number, never wrapped into range.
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

/// One empty disk slot, numbered from 0 in drive order. A slot's names
/// depend only on its index, so slot 0 is the same drive whether the guest
/// boots with one slot or with the maximum.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EmptyDiskSlot(u8);

impl EmptyDiskSlot {
    /// The size of the placeholder file a slot boots with. The file holds no
    /// data: it gives the guest a block device to keep until a disk takes
    /// the slot.
    pub const BYTES: u64 = 1024 * 1024;

    pub const fn index(self) -> u8 {
        self.0
    }

    /// The drive's ID in the hypervisor: `slot_0`, `slot_1`, and so on.
    pub fn drive_id(self) -> String {
        format!("slot_{}", self.0)
    }

    /// The backing file's name in the directory the hypervisor is jailed in.
    pub fn file_name(self) -> String {
        format!("slot_{}.img", self.0)
    }

    /// The path the jailed hypervisor opens for this drive. It stays the
    /// same for the life of the VM: a snapshot records it, and a restore
    /// opens the same path again.
    pub fn jailed_path(self) -> String {
        format!("/{}", self.file_name())
    }
}

#[cfg(test)]
mod tests;
