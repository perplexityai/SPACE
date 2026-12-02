//! Policy seeding for other crates' tests. Compiled for this crate's tests and
//! behind the `test-support` feature; enable it only from
//! `[dev-dependencies]`.

use sqlx::PgPool;

/// Make `environment` the cluster default through the policy store, which
/// records it as `allowed`, as an operator's `PUT .../default` does.
pub async fn set_default_environment(
    pool: &PgPool,
    environment: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use crate::{PolicyChange, PolicyChangeReason, set_default};
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test")?,
    };
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, environment.parse()?, &change).await?;
    tx.commit().await?;
    Ok(())
}
