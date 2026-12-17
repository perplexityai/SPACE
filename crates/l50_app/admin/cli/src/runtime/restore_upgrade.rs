//! `space-admin-cli runtime restore-upgrade ...`: the cluster-wide switch for
//! whether a suspended sandbox may restore onto a newer environment, through
//! `/admin/api/v1/runtime-environments/restore-upgrade`. Nothing on the restore
//! path reads it yet, so enabling it changes no restore. The server owns
//! authorization, validation and the generation check; this module sends
//! requests and renders what comes back.

use serde::Deserialize;

use super::{RecordedChange, decode, describe_change, runtime_environments_url};
use crate::{
    admin_client::{AdminClient, CliError},
    cli::RuntimeRestoreUpgradeCommands,
};

/// The command that shows whether a restore-upgrade write landed.
const STATUS_CHECK: &str = "runtime restore-upgrade status";

/// `GET .../restore-upgrade`'s body.
#[derive(Debug, Deserialize)]
struct Status {
    state: String,
    enabled: bool,
    generation: u64,
    policy_last_change: Option<RecordedChange>,
}

/// `PUT .../restore-upgrade`'s body on success.
#[derive(Debug, Deserialize)]
struct WriteResponse {
    state: String,
    generation: u64,
}

/// The `action` values `PUT .../restore-upgrade` accepts.
#[derive(Clone, Copy)]
enum Action {
    Enable,
    Pause,
}

impl Action {
    fn as_str(self) -> &'static str {
        match self {
            Self::Enable => "enable",
            Self::Pause => "pause",
        }
    }
}

fn restore_upgrade_url(base_url: &str) -> String {
    runtime_environments_url(base_url, "/restore-upgrade")
}

impl AdminClient {
    pub(crate) async fn restore_upgrade_command(
        &self,
        command: RuntimeRestoreUpgradeCommands,
    ) -> Result<String, CliError> {
        match command {
            RuntimeRestoreUpgradeCommands::Status { json } => {
                let body = self
                    .send(self.http.get(restore_upgrade_url(&self.base_url)))
                    .await?;
                if json {
                    return Ok(body);
                }
                let status: Status = decode(&body, "restore upgrade status")?;
                Ok(render_status(&self.base_url, &status))
            }
            RuntimeRestoreUpgradeCommands::Enable {
                reason,
                if_generation,
                json,
            } => {
                self.restore_upgrade_write(Action::Enable, reason, Some(if_generation), json)
                    .await
            }
            RuntimeRestoreUpgradeCommands::Pause {
                reason,
                if_generation,
                json,
            } => {
                self.restore_upgrade_write(Action::Pause, reason, if_generation, json)
                    .await
            }
        }
    }

    async fn restore_upgrade_write(
        &self,
        action: Action,
        reason: String,
        if_generation: Option<u64>,
        json: bool,
    ) -> Result<String, CliError> {
        let request = self
            .http
            .put(restore_upgrade_url(&self.base_url))
            .json(&serde_json::json!({"action": action.as_str(), "reason": reason}));
        let body = self
            .send_write(request, if_generation, STATUS_CHECK)
            .await
            .map_err(explain_refusal)?;
        if json {
            return Ok(body);
        }
        let response: WriteResponse = decode(&body, "restore upgrade write")?;
        Ok(format!(
            "Restore upgrades are now {} on {} (policy generation {}).",
            response.state, self.base_url, response.generation
        ))
    }
}

/// Add what to do next to the refusals an operator can act on. The server's
/// error body stays first and unchanged, and the hint doesn't depend on its
/// message, which the server may reword.
fn explain_refusal(error: CliError) -> CliError {
    let CliError::Api { status, body } = error else {
        return error;
    };
    let hint = match status {
        412 => format!(
            "The policy changed since that generation, so nothing was written. Re-read with `{STATUS_CHECK}` and retry with its generation."
        ),
        428 => format!(
            "The server requires the expected generation; pass --if-generation from `{STATUS_CHECK}`."
        ),
        409 => format!(
            "A concurrent admin write conflicted, so nothing was written. Retry; for an enable, re-read with `{STATUS_CHECK}` first."
        ),
        503 => format!(
            "If the error names the migration, it isn't applied on this cluster yet; otherwise the write may have landed, so check with `{STATUS_CHECK}` before retrying."
        ),
        // A gateway can answer 502/503/504 after the server committed, so
        // only the server's own 412/409 refusals claim nothing was written.
        500 | 502 | 504 => {
            format!("The write may have landed; check with `{STATUS_CHECK}` before retrying.")
        }
        _ => return CliError::Api { status, body },
    };
    CliError::Api {
        status,
        body: format!("{body}\n{hint}"),
    }
}

fn render_status(endpoint: &str, status: &Status) -> String {
    let (at, by, reason) = describe_change(status.policy_last_change.as_ref());
    let enabled = if status.enabled { "yes" } else { "no" };
    format!(
        "Endpoint: {endpoint}\nRestore upgrades: {} (enabled: {enabled})\nPolicy generation: {}\nLast policy change: {at} by {by}: {reason}\n(The last policy change can be any policy write, not only this switch.)",
        status.state, status.generation
    )
}

#[cfg(test)]
mod tests;
