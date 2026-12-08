//! Which users may sign in to the console.

use pplx_space_accounts::SandboxOwnerSource;
use pplx_space_accounts_store::User;

/// Which users may sign in to the console: the api's rules over the
/// accounts store's `User` row.
pub trait ConsoleSignIn {
    fn password_login_configured(&self) -> bool;
    /// Whether a verified external console identity may act as this user.
    fn external_console_sign_in_allowed(&self) -> bool;
}

// Bootstrap service users created before password markers were normalized
// store this non-bcrypt value. Keep recognizing it for legacy rows; new
// service-user provisioning writes the shared `!` marker.
const LEGACY_DISABLED_SERVICE_ACCOUNT: &str = "disabled-service-account";

impl ConsoleSignIn for User {
    fn password_login_configured(&self) -> bool {
        self.owner_source == SandboxOwnerSource::Local
            && self.password_hash != "!"
            && self.password_hash != LEGACY_DISABLED_SERVICE_ACCOUNT
    }

    /// Whether a verified external console identity may act as this user.
    ///
    /// Federated owners are asserted by trusted machine integrations and never
    /// sign in to the console, and the legacy disabled service-account marker
    /// stays disabled. A local user whose password is locked (`!`) remains
    /// eligible: the external authenticator replaces the password, and its
    /// admission policy decides which identities reach this lookup at all.
    fn external_console_sign_in_allowed(&self) -> bool {
        self.owner_source == SandboxOwnerSource::Local
            && self.password_hash != LEGACY_DISABLED_SERVICE_ACCOUNT
    }
}
