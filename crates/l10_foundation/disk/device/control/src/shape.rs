//! The devices that the control program makes.

/// The control program runs as root, so its caller names one of these and
/// gives no number and no flag of a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceShape {
    /// The kernel copies the data of each request.
    Standard,
    /// The server copies the data itself (`UBLK_F_USER_COPY`), over a deeper
    /// queue. No server serves such a device yet.
    Lazy,
}

impl DeviceShape {
    /// The queues of the device, which its server is told.
    #[must_use]
    pub fn queues(self) -> u16 {
        1
    }

    /// The depth of each of those queues.
    #[must_use]
    pub fn depth(self) -> u16 {
        match self {
            Self::Standard => 64,
            Self::Lazy => 512,
        }
    }

    /// The most bytes of one request.
    #[must_use]
    pub fn io_buf_bytes(self) -> u32 {
        match self {
            Self::Standard => 256 * 1024,
            Self::Lazy => 1024 * 1024,
        }
    }

    #[must_use]
    pub fn user_copy(self) -> bool {
        self == Self::Lazy
    }

    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Lazy => "lazy",
        }
    }

    pub(crate) fn from_word(word: &str) -> Option<Self> {
        [Self::Standard, Self::Lazy]
            .into_iter()
            .find(|shape| shape.word() == word)
    }
}
