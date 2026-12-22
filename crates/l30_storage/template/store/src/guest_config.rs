//! Default guest configuration stored on a `templates` row (`templates.guest_config`).

use pplx_space_guest_config::{GuestConfigV1, StoredGuestConfigV1};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateDesiredState, TemplateName};
use sqlx::types::Json;

/// Read `template`'s default guest configuration, or `None` if no row exists.
pub async fn get(
    executor: impl Executor<'_>,
    template: &TemplateName,
) -> Result<Option<GuestConfigV1>, DbError> {
    let config = sqlx::query_scalar::<_, Json<StoredGuestConfigV1>>(sql!(
        "SELECT guest_config FROM templates WHERE name = $1"
    ))
    .bind(template.as_str())
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(config.map(|json| json.0.0))
}

/// Set a present `template`'s default guest configuration. Returns `false` when
/// the template does not exist or is not in `present` desired state.
pub async fn set_if_present(
    executor: impl Executor<'_>,
    template: &TemplateName,
    config: &GuestConfigV1,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE templates
         SET guest_config = $2,
             updated_at = NOW()
         WHERE name = $1
           AND desired_state = $3"
    ))
    .bind(template.as_str())
    .bind(Json(config))
    .bind(TemplateDesiredState::Present.as_str())
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}
