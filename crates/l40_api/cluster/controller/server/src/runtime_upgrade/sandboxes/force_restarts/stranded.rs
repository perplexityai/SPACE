use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_runtime_upgrade_campaign_store::Campaign;
use uuid::Uuid;

use super::super::stranded;
use super::{Inputs, MemoryRetirementSource, SandboxForceRestartDriver, SandboxUpgradeDispatcher};

impl<D: SandboxUpgradeDispatcher, M: MemoryRetirementSource> SandboxForceRestartDriver<D, M> {
    pub(super) async fn select_stranded_candidates(
        &self,
        campaign: &Campaign,
        scan_limit: u32,
    ) -> Result<Vec<Uuid>, String> {
        let inputs = Inputs::read(&self.pool).await?;
        let retirement = self.read_memory_retirement(campaign.from).await?;
        if inputs.policy.default_environment != Some(campaign.to)
            || inputs.policy.environments.get(&campaign.from)
                == Some(&RuntimeEnvironmentState::Allowed)
            || !retirement.retired
        {
            return Ok(Vec::new());
        }
        stranded::probe_target_candidates(
            &self.pool,
            &self.stranded_cursors,
            &inputs,
            campaign,
            self.managed_by,
            true,
            scan_limit,
        )
        .await
    }
}
