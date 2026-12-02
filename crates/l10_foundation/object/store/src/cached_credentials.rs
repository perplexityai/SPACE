//! Credentials from the AWS default chain, kept until shortly before they expire.

use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};

use crate::{ObjectCredentials, ObjectCredentialsError};

/// The AWS default credential chain, with the credentials it returns kept
/// until five minutes before they expire, so a caller doesn't resolve them
/// for every operation.
///
/// The chain is loaded once, on first use. Credentials without an expiry are
/// kept for the life of the value. A failed load, of the chain or of its
/// credentials, is not cached: the next call tries again.
///
/// Refreshes of one value run one at a time. A caller that arrives during
/// one waits for it, then makes the same check: it uses the cached
/// credentials when they have no expiry or more than five minutes left, and
/// refreshes in turn otherwise.
#[derive(Default)]
pub struct CachedDefaultChainCredentials {
    provider: tokio::sync::OnceCell<SharedCredentialsProvider>,
    credentials: tokio::sync::Mutex<Option<Credentials>>,
}

impl std::fmt::Debug for CachedDefaultChainCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedDefaultChainCredentials")
            .finish_non_exhaustive()
    }
}

/// How long before they expire cached credentials are replaced: room for an
/// object call that starts just before.
const CREDENTIAL_REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

impl CachedDefaultChainCredentials {
    /// The cached credentials, or fresh ones from the chain when none are
    /// cached or the cached ones expire within the refresh margin.
    pub async fn resolve(&self) -> Result<ObjectCredentials, ObjectCredentialsError> {
        let credentials = {
            let mut cached = self.credentials.lock().await;
            if let Some(credentials) = cached.as_ref()
                && credentials.expiry().is_none_or(|expiry| {
                    expiry
                        .duration_since(SystemTime::now())
                        .is_ok_and(|left| left > CREDENTIAL_REFRESH_MARGIN)
                })
            {
                credentials.clone()
            } else {
                let provider = self
                    .provider
                    .get_or_try_init(|| async {
                        aws_config::load_defaults(aws_config::BehaviorVersion::latest())
                            .await
                            .credentials_provider()
                            .ok_or(ObjectCredentialsError::NoProvider)
                    })
                    .await?;
                let credentials = provider
                    .provide_credentials()
                    .await
                    .map_err(ObjectCredentialsError::from)?;
                *cached = Some(credentials.clone());
                credentials
            }
        };
        Ok(ObjectCredentials {
            access_key_id: credentials.access_key_id().to_owned(),
            secret_access_key: credentials.secret_access_key().to_owned(),
            session_token: credentials.session_token().map(str::to_owned),
        })
    }
}
