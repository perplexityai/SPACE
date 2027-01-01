//! Negotiated guest operations. Platform semantics belong to trusted image policy.
use crate::proto::platform::*;
use tonic::Status;

use crate::proto::operations::{ConfinementAck, ConfinementLevel, ConfinementProfile};

impl crate::proto::operations::StartRequest {
    /// A spent dispatch cannot be interpreted as an ordinary start, even if
    /// a forwarding layer accidentally strips confinement.
    pub fn dispatch(&self) -> Result<Option<&crate::proto::operations::DispatchStart>, Status> {
        let Some(policy) = &self.confinement else {
            return Ok(None);
        };
        let Some(dispatch) = &policy.dispatch else {
            return Ok(None);
        };
        if policy.limits.is_some()
            || !self.command.is_empty()
            || self.cwd.is_some()
            || !self.env.is_empty()
            || self.user.is_some()
            || self.timeout.is_some()
            || self.background
            || self.idempotency_key.is_some()
            || self.tag.is_some()
            || self.stdin
            || self.pty.is_some()
            || self.clean_env
            || self.process_id.is_some()
        {
            return Err(Status::invalid_argument(
                "dispatch cannot carry ordinary start options",
            ));
        }
        Ok(Some(dispatch))
    }
}

impl ConfinementProfile {
    pub fn validate(&self) -> Result<(), Status> {
        use prost::Message;
        if self.read_only.len()
            + self.read_write.len()
            + self.execute.len()
            + self.execute_roots.len()
            > 256
            || self.encoded_len() > 64 * 1024
        {
            return Err(Status::resource_exhausted("confinement profile too large"));
        }
        Ok(())
    }

    pub fn profile_digest(&self, maximum: Option<&Self>) -> Result<Vec<u8>, Status> {
        use prost::Message;
        use sha2::{Digest, Sha256};

        if maximum.is_some_and(|m| self.allow_rpc_only || m.allow_rpc_only) {
            return Err(Status::invalid_argument("split profiles require Landlock"));
        }
        let mut digest = Sha256::new();
        for profile in std::iter::once(self).chain(maximum) {
            profile.validate()?;
            let bytes = profile.encode_to_vec();
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
        }
        Ok(digest.finalize().to_vec())
    }

    /// Check the policy actually installed by this guest instance.
    pub fn verify_ack(
        &self,
        maximum: Option<&Self>,
        ack: Option<&ConfinementAck>,
        generation: u64,
        service: &str,
    ) -> Result<(), Status> {
        let ack =
            ack.ok_or_else(|| Status::failed_precondition("missing confinement acknowledgement"))?;
        if generation == 0
            || service.is_empty()
            || ack.generation != generation
            || ack.service_generation != service
            || ((maximum.is_some() || !ack.profile_digest.is_empty())
                && ack.profile_digest != self.profile_digest(maximum)?)
            || !(ack.level() == ConfinementLevel::Landlock
                || self.allow_rpc_only && ack.level() == ConfinementLevel::RpcOnly)
        {
            return Err(Status::failed_precondition(
                "guest confinement acknowledgement mismatch",
            ));
        }
        Ok(())
    }
}

pub const HOST_CONTRACT_REVISION: u32 = 1;
const MIN_NON_LINUX_HOST_CONTRACT_REVISION: u32 = 1;

/// Validated peer claims; callers must still intersect them with image policy.
#[derive(Clone, Debug)]
pub struct GuestPlatform(GuestPlatformDescriptor);

impl GuestPlatform {
    pub fn parse(wire: GuestPlatformDescriptor, expected: GuestOs) -> Result<Self, Status> {
        if expected == GuestOs::Unspecified || wire.os != expected as i32 {
            return Err(Status::failed_precondition(
                "guest platform contract mismatch",
            ));
        }
        if wire.operations.len() > 64 || wire.supported_settings.len() > 64 {
            return Err(Status::failed_precondition("too many guest capabilities"));
        }
        Ok(Self(wire))
    }

    pub fn supports(&self, operation: GuestOperation) -> bool {
        operation != GuestOperation::Unspecified && self.0.operations.contains(&(operation as i32))
    }

    pub fn supports_setting(&self, setting: GuestSetting) -> bool {
        setting != GuestSetting::Unspecified
            && self.0.supported_settings.contains(&(setting as i32))
    }

    pub fn wire(&self) -> GuestPlatformDescriptor {
        self.0.clone()
    }

    /// Existing Linux operations; this does not qualify VM snapshots.
    pub fn linux() -> Self {
        Self(GuestPlatformDescriptor {
            os: GuestOs::Linux as i32,
            operations: [
                GuestOperation::Process,
                GuestOperation::ProcessEnvironment,
                GuestOperation::InteractiveProcessControl,
                GuestOperation::Files,
                GuestOperation::FileWatch,
                GuestOperation::Flush,
                GuestOperation::Resume,
                GuestOperation::LoopbackForward,
                GuestOperation::GuestConfig,
                GuestOperation::Discover,
                GuestOperation::FileDiscovery,
                GuestOperation::FileMode,
            ]
            .map(|op| op as i32)
            .to_vec(),
            supported_settings: vec![GuestSetting::PrivilegeElevation as i32],
        })
    }

    /// Non-Linux implementations must opt into operations as they are qualified.
    pub fn for_target() -> Self {
        if cfg!(target_os = "linux") {
            Self::linux()
        } else {
            Self(GuestPlatformDescriptor {
                os: target_os() as i32,
                operations: Vec::new(),
                supported_settings: Vec::new(),
            })
        }
    }
}

pub const fn target_os() -> GuestOs {
    if cfg!(target_os = "linux") {
        GuestOs::Linux
    } else if cfg!(target_os = "windows") {
        GuestOs::Windows
    } else {
        GuestOs::Unspecified
    }
}

/// Linux retains its legacy handshake; non-Linux requires at least revision 1.
/// Future host revisions retain this additive baseline.
pub fn require_host_contract(os: GuestOs, revision: u32) -> Result<(), Status> {
    if os == GuestOs::Unspecified
        || (os != GuestOs::Linux && revision < MIN_NON_LINUX_HOST_CONTRACT_REVISION)
    {
        return Err(Status::failed_precondition(
            "host lacks the guest platform contract",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
