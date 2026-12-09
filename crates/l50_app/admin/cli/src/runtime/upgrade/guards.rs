//! Rollback-guard helpers for runtime upgrades: `drill-retain-guard-*` tags,
//! warm-pool `retain_releases` clamps, snapshots, `0`-slot fences, and drill cleanup.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::{Path, PathBuf},
    time::Duration,
};

use clap::{Args, ValueEnum};
use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use pplx_space_template_model::{TemplateName, TemplateTag};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::{
    UpgradeStateStore, decode,
    records::{SavedTemplateTag, SavedWarmPoolPolicy, WireWarmPoolPolicy},
    render_output,
    state::{StateFileLock, UpgradeState},
};
use crate::admin_client::{
    ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigOwner, warm_pool_retire_url,
};

mod pools;

pub(super) const GUARD_TAG_PREFIX: &str = "drill-retain-guard-";
const TAG_RETRY_DELAY: Duration = Duration::from_millis(150);
const MAX_TAG_ATTEMPTS: usize = 4;
const DRILL_DELETE_ATTEMPTS: usize = 15;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum GuardOp {
    Snapshot,
    Protect,
    FenceRelease,
    RestorePools,
    Cleanup,
    Tag,
}

#[derive(Args)]
pub(crate) struct UpgradeOpCommon {
    #[arg(long, value_parser = super::records::parse_duration_arg, default_value = "2s")]
    pub(crate) poll_interval: Duration,
    #[arg(long)]
    pub(crate) state_file: Option<PathBuf>,
    #[arg(long)]
    pub(crate) dry_run: bool,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Args)]
pub(crate) struct RuntimeUpgradeGuardsArgs {
    pub(crate) op: GuardOp,
    pub(crate) ids: Vec<Uuid>,
    #[arg(long)]
    pub(crate) tag: Option<TemplateTag>,
    #[arg(long)]
    pub(crate) expected_current: Option<Uuid>,
    #[command(flatten)]
    pub(crate) common: UpgradeOpCommon,
}

#[derive(Clone, Copy)]
pub(super) struct GuardsContext<'a> {
    pub(super) client: &'a AdminClient,
    pub(super) store: &'a UpgradeStateStore,
    pub(super) held_lock: Option<&'a StateFileLock>,
    pub(super) dry_run: bool,
}

pub(super) struct TagAssignmentRequest<'a> {
    pub(super) release_id: Uuid,
    pub(super) tag: &'a TemplateTag,
    pub(super) expected_current: Option<Uuid>,
    pub(super) already_guarded: Option<&'a BTreeSet<Uuid>>,
}

pub(super) struct TagAssignmentOutcome {
    pub(super) release_id: Uuid,
    pub(super) skipped_already_guarded: bool,
}

pub(super) enum PolicySyncMode<'a> {
    RaiseRetentionForProtected {
        newly_tagged: &'a BTreeSet<Uuid>,
    },
    ClampForDrillCleanup {
        template_name: &'a TemplateName,
        deleting_release_ids: &'a BTreeSet<Uuid>,
    },
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct ReleaseWarmPoolRow {
    pub(super) id: Uuid,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default)]
    pub(super) disk_mib: Option<u32>,
    #[serde(default)]
    pub(super) target_ready_slots: u32,
    pub(super) namespace: String,
    pub(super) enabled: bool,
    #[serde(default)]
    pub(super) encryptable: bool,
    pub(super) managed_by: WarmPoolConfigOwner,
}

#[derive(Deserialize)]
struct WireTemplateReleaseRow {
    id: Uuid,
    template_name: TemplateName,
    #[serde(default)]
    runtime: String,
    content_hash: String,
    tags: Vec<String>,
    #[serde(default)]
    warm_pools: Vec<ReleaseWarmPoolRow>,
    #[serde(default)]
    created_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "WireTemplateReleaseRow")]
pub(super) struct TemplateReleaseRow {
    pub(super) id: Uuid,
    pub(super) template_name: TemplateName,
    pub(super) runtime: String,
    pub(super) content_hash: ContentHash,
    pub(super) raw_hash: String,
    pub(super) tags: Vec<String>,
    pub(super) warm_pools: Vec<ReleaseWarmPoolRow>,
    pub(super) created_at: Option<Timestamp>,
}

impl TryFrom<WireTemplateReleaseRow> for TemplateReleaseRow {
    type Error = String;

    fn try_from(wire: WireTemplateReleaseRow) -> Result<Self, Self::Error> {
        let content_hash = wire
            .content_hash
            .parse()
            .map_err(|err| format!("invalid content_hash {:?}: {err}", wire.content_hash))?;
        let created_at = wire
            .created_at
            .as_deref()
            .filter(|raw| !raw.is_empty())
            .map(|raw| {
                raw.parse::<Timestamp>()
                    .map_err(|err| format!("invalid created_at {raw:?}: {err}"))
            })
            .transpose()?;
        Ok(Self {
            id: wire.id,
            template_name: wire.template_name,
            runtime: wire.runtime,
            content_hash,
            raw_hash: wire.content_hash,
            tags: wire.tags,
            warm_pools: wire.warm_pools,
            created_at,
        })
    }
}

impl TemplateReleaseRow {
    pub(super) fn is_firecracker(&self) -> bool {
        self.runtime.is_empty() || self.runtime == "fc"
    }

    pub(super) fn is_spelling_twin(&self, releases: &[Self]) -> bool {
        let Some(created_at) = self.created_at else {
            return false;
        };
        releases.iter().any(|other| {
            other.id != self.id
                && other.template_name == self.template_name
                && other.raw_hash == self.raw_hash
                && other
                    .created_at
                    .is_some_and(|other_ts| (other_ts, other.id) < (created_at, self.id))
        })
    }
}

pub(super) fn api_error(status: u16, body: String) -> CliError {
    CliError::Api { status, body }
}

pub(super) fn has_non_digest_tags(tags: &[String], release_digest: &ContentHash) -> bool {
    has_non_digest_tags_except(tags, release_digest, &BTreeSet::new())
}

fn has_non_digest_tags_except(
    tags: &[String],
    release_digest: &ContentHash,
    allowed_tags: &BTreeSet<String>,
) -> bool {
    tags.iter().any(|tag| {
        let trimmed = tag.trim();
        !trimmed.is_empty()
            && !allowed_tags.contains(trimmed)
            && trimmed.parse::<ContentHash>().ok().as_ref() != Some(release_digest)
    })
}

pub(super) fn extract_twin_original_release_id(body: &str) -> Option<Uuid> {
    let marker = "tag its original release ";
    let rest = body.get(body.find(marker)? + marker.len()..)?;
    rest.split(|ch: char| !ch.is_ascii_hexdigit() && ch != '-')
        .next()?
        .parse()
        .ok()
}

pub(super) fn error_is_retryable_conflict(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|value| value.get("retryable")?.as_bool())
        .unwrap_or(false)
}

pub(super) fn is_non_pool_delete_conflict(body: &str) -> bool {
    body.contains("still tagged latest")
        || body.contains("serving a tag on its other spelling")
        || body.contains("has twins bound to other environments")
}

pub(super) fn dedup_uuids(ids: &[Uuid]) -> Vec<Uuid> {
    let mut seen = BTreeSet::new();
    ids.iter().copied().filter(|id| seen.insert(*id)).collect()
}

pub(super) fn is_guard_tag_entry(entry: &SavedTemplateTag) -> bool {
    entry.tag.as_str().starts_with(GUARD_TAG_PREFIX)
}

pub(super) fn render_guard_result(
    json_output: bool,
    dry_run: bool,
    mut payload: Value,
    summary: String,
) -> Result<String, CliError> {
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("dry_run".into(), Value::Bool(dry_run));
    }
    let prefix = if dry_run { "Dry run — " } else { "" };
    let text = format!("{prefix}{summary}");
    render_output(&payload, json_output, move |_| text)
}

pub(super) async fn assign_release_tag(
    client: &AdminClient,
    request: TagAssignmentRequest<'_>,
) -> Result<TagAssignmentOutcome, CliError> {
    let mut payload = Map::from_iter([("tag".into(), Value::String(request.tag.to_string()))]);
    if let Some(expected) = request.expected_current {
        payload.insert("expected_current_release_id".into(), json!(expected));
    }
    let mut target_id = request.release_id;
    let mut redirected_to_original = false;
    let mut attempt = 0;
    loop {
        let url = client.admin_url(format!("/template-releases/{target_id}/tag"));
        let (status, body) = client.send_raw(client.http.put(url).json(&payload)).await?;
        if (200..300).contains(&status) {
            return Ok(TagAssignmentOutcome {
                release_id: target_id,
                skipped_already_guarded: false,
            });
        }
        if status == 409 {
            if !redirected_to_original
                && let Some(original_id) = extract_twin_original_release_id(&body)
            {
                if request
                    .already_guarded
                    .is_some_and(|guarded| guarded.contains(&original_id))
                {
                    return Ok(TagAssignmentOutcome {
                        release_id: original_id,
                        skipped_already_guarded: true,
                    });
                }
                target_id = original_id;
                redirected_to_original = true;
                attempt = 0;
                continue;
            }
            attempt += 1;
            if attempt < MAX_TAG_ATTEMPTS && error_is_retryable_conflict(&body) {
                tokio::time::sleep(TAG_RETRY_DELAY).await;
                continue;
            }
        }
        return Err(api_error(status, body));
    }
}

impl GuardsContext<'_> {
    pub(super) fn load_state(&self) -> Result<Option<UpgradeState>, CliError> {
        Ok(self.store.load_with_lock(self.held_lock)?)
    }

    pub(super) fn update_state(
        &self,
        mutate: impl FnOnce(&mut UpgradeState),
    ) -> Result<(), CliError> {
        if self.held_lock.is_none() {
            return Ok(self.store.update(mutate)?);
        }
        let mut state = self
            .store
            .load_with_lock(self.held_lock)?
            .unwrap_or_else(|| UpgradeState::new(self.store.cluster()));
        mutate(&mut state);
        Ok(self.store.save(&state, self.held_lock)?)
    }

    fn replace_temporary_tag(
        &self,
        remove_entry: Option<&SavedTemplateTag>,
        insert_entry: Option<SavedTemplateTag>,
    ) -> Result<(), CliError> {
        self.update_state(|state| {
            if let Some(old_entry) = remove_entry {
                state.temporary_template_tags.retain(|e| e != old_entry);
            }
            if let Some(new_entry) = insert_entry
                && !state
                    .temporary_template_tags
                    .iter()
                    .any(|e| e.template_name == new_entry.template_name && e.tag == new_entry.tag)
            {
                state.temporary_template_tags.push(new_entry);
            }
        })
    }
}

async fn protect_releases(
    ctx: &GuardsContext<'_>,
    release_ids: &[Uuid],
    json_output: bool,
) -> Result<String, CliError> {
    let releases = ctx.client.fetch_template_releases().await?;
    let releases_by_id: BTreeMap<Uuid, &TemplateReleaseRow> =
        releases.iter().map(|r| (r.id, r)).collect();
    let existing_guards: BTreeMap<Uuid, TemplateTag> = ctx
        .load_state()?
        .map(|s| {
            s.temporary_template_tags
                .into_iter()
                .filter(is_guard_tag_entry)
                .map(|e| (e.release_id, e.tag))
                .collect()
        })
        .unwrap_or_default();
    let mut attached = Vec::new();
    let mut already_tagged = Vec::new();
    let mut guarded_in_run = BTreeSet::new();

    for release_id in dedup_uuids(release_ids) {
        let Some(release) = releases_by_id.get(&release_id) else {
            return Err(CliError::Argument(format!(
                "release {release_id} not found"
            )));
        };
        if guarded_in_run.contains(&release_id) {
            already_tagged.push(release_id);
            continue;
        }
        let guard_tag = match existing_guards.get(&release_id) {
            Some(existing_tag) => existing_tag.clone(),
            None => TemplateTag::parse(format!("{GUARD_TAG_PREFIX}{}", Uuid::now_v7()))
                .map_err(|err| CliError::Argument(err.to_string()))?,
        };
        let mut record = SavedTemplateTag {
            template_name: release.template_name.clone(),
            tag: guard_tag.clone(),
            release_id,
        };
        if ctx.dry_run {
            guarded_in_run.insert(release_id);
            attached.push(record);
            continue;
        }
        ctx.replace_temporary_tag(None, Some(record.clone()))?;
        let outcome = assign_release_tag(
            ctx.client,
            TagAssignmentRequest {
                release_id,
                tag: &guard_tag,
                expected_current: None,
                already_guarded: Some(&guarded_in_run),
            },
        )
        .await;
        match outcome {
            Ok(TagAssignmentOutcome {
                release_id: actual_id,
                skipped_already_guarded: true,
            }) => {
                if !existing_guards.contains_key(&release_id) {
                    ctx.replace_temporary_tag(Some(&record), None)?;
                }
                already_tagged.push(actual_id);
            }
            Ok(TagAssignmentOutcome {
                release_id: actual_id,
                skipped_already_guarded: false,
            }) => {
                if actual_id != release_id {
                    let previous = record.clone();
                    record.release_id = actual_id;
                    ctx.replace_temporary_tag(Some(&previous), Some(record.clone()))?;
                }
                guarded_in_run.insert(actual_id);
                attached.push(record);
            }
            Err(err) => {
                match ctx
                    .client
                    .find_tag_owner(&release.template_name, guard_tag.as_str())
                    .await
                {
                    Ok(Some(owner_id)) if owner_id != release_id => {
                        let redirected = SavedTemplateTag {
                            template_name: release.template_name.clone(),
                            tag: guard_tag,
                            release_id: owner_id,
                        };
                        ctx.replace_temporary_tag(Some(&record), Some(redirected))?;
                    }
                    Ok(None) if !existing_guards.contains_key(&release_id) => {
                        ctx.replace_temporary_tag(Some(&record), None)?;
                    }
                    _ => {}
                }
                return Err(err);
            }
        }
    }
    if !ctx.dry_run {
        let newly_tagged: BTreeSet<Uuid> = attached.iter().map(|r| r.release_id).collect();
        pools::sync_warm_pool_policies(
            ctx,
            &releases,
            PolicySyncMode::RaiseRetentionForProtected {
                newly_tagged: &newly_tagged,
            },
        )
        .await?;
    }
    let summary = format!(
        "protected releases (attached={}, already_tagged={})",
        attached.len(),
        already_tagged.len()
    );
    render_guard_result(
        json_output,
        ctx.dry_run,
        json!({ "attached": attached, "already_tagged": already_tagged }),
        summary,
    )
}

async fn remove_matching_guard_tags(
    ctx: &GuardsContext<'_>,
    only_releases: Option<&BTreeSet<Uuid>>,
) -> Result<Vec<SavedTemplateTag>, CliError> {
    let Some(state) = ctx.load_state()? else {
        return Ok(Vec::new());
    };
    let mut removed = Vec::new();
    for entry in state.temporary_template_tags {
        if !is_guard_tag_entry(&entry)
            || only_releases.is_some_and(|ids| !ids.contains(&entry.release_id))
        {
            continue;
        }
        if !ctx.dry_run {
            let primary = format!("/template-releases/{}/tags/{}", entry.release_id, entry.tag);
            let mut conflict = ctx.client.delete_idempotent(primary).await?;
            if let Some(owner_id) = ctx
                .client
                .find_tag_owner(&entry.template_name, entry.tag.as_str())
                .await?
            {
                if owner_id != entry.release_id {
                    let owner_path = format!("/template-releases/{owner_id}/tags/{}", entry.tag);
                    conflict = ctx.client.delete_idempotent(owner_path).await?;
                }
                if let Some(body) = conflict
                    && ctx
                        .client
                        .find_tag_owner(&entry.template_name, entry.tag.as_str())
                        .await?
                        .is_some()
                {
                    return Err(api_error(409, body));
                }
            }
            ctx.replace_temporary_tag(Some(&entry), None)?;
        }
        removed.push(entry);
    }
    Ok(removed)
}

async fn delete_drill_releases(
    ctx: &GuardsContext<'_>,
    release_ids: &[Uuid],
    poll_interval: Duration,
) -> Result<(Vec<Uuid>, Vec<SavedTemplateTag>), CliError> {
    let deleting_ids: BTreeSet<Uuid> = release_ids.iter().copied().collect();
    let guard_entries: Vec<SavedTemplateTag> = ctx
        .load_state()?
        .into_iter()
        .flat_map(|s| s.temporary_template_tags)
        .filter(is_guard_tag_entry)
        .collect();
    let mut deleted = Vec::new();
    let mut pre_removed_tags = Vec::new();
    let mut clamped_in_run = BTreeSet::new();
    let clear_drill = |id: Uuid| {
        ctx.update_state(|state| {
            state.drill_release_ids.retain(|existing| *existing != id);
            state.release_environments.remove(&id);
        })
    };
    let delete_outcome: Result<Vec<Uuid>, CliError> = async {
        for release_id in dedup_uuids(release_ids).into_iter().rev() {
            let Some(release) = ctx.client.find_release_by_id(release_id).await? else {
                if !ctx.dry_run {
                    clear_drill(release_id)?;
                }
                continue;
            };
            let own_guard_tags: BTreeSet<String> = guard_entries
                .iter()
                .filter(|e| e.release_id == release_id)
                .map(|e| e.tag.to_string())
                .collect();
            if has_non_digest_tags_except(&release.tags, &release.content_hash, &own_guard_tags) {
                return Err(CliError::Argument(format!("tagged release {release_id}")));
            }
            if release
                .warm_pools
                .iter()
                .any(|p| p.managed_by == WarmPoolConfigOwner::Manual)
            {
                return Err(CliError::Argument(format!(
                    "release {release_id} has manual warm-pool row"
                )));
            }
            let single_id = BTreeSet::from([release_id]);
            pre_removed_tags.extend(remove_matching_guard_tags(ctx, Some(&single_id)).await?);
            if !ctx.dry_run {
                if clamped_in_run.insert(release.template_name.clone()) {
                    let live_releases = ctx.client.fetch_template_releases().await?;
                    pools::sync_warm_pool_policies(
                        ctx,
                        &live_releases,
                        PolicySyncMode::ClampForDrillCleanup {
                            template_name: &release.template_name,
                            deleting_release_ids: &deleting_ids,
                        },
                    )
                    .await?;
                }
                ctx.client
                    .drain_and_delete_drill_release(release_id, poll_interval)
                    .await?;
                clear_drill(release_id)?;
            }
            deleted.push(release_id);
        }
        Ok(deleted)
    }
    .await;

    let restore_outcome = pools::restore_clamped_policies(ctx).await;
    match (delete_outcome, restore_outcome) {
        (Ok(deleted), Ok(())) => Ok((deleted, pre_removed_tags)),
        (Ok(_), Err(restore_err)) => Err(restore_err),
        (Err(delete_err), Ok(())) => Err(delete_err),
        (Err(delete_err), Err(restore_err)) => Err(CliError::Argument(format!(
            "{delete_err}; warm-pool policy restoration also failed ({restore_err}) — rerun `guards cleanup` or `guards restore-pools`"
        ))),
    }
}

impl AdminClient {
    pub(super) fn admin_url(&self, suffix: impl fmt::Display) -> String {
        format!("{}{ADMIN_API_PREFIX}{suffix}", self.base_url)
    }

    pub(super) async fn open_upgrade_store(
        &self,
        state_file: Option<&Path>,
        dry_run: bool,
    ) -> Result<UpgradeStateStore, CliError> {
        Ok(UpgradeStateStore::new(
            state_file,
            self.fetch_cluster_identity().await?,
            dry_run,
        )?)
    }

    pub(super) async fn fetch_admin_list<T: DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<Vec<T>, CliError> {
        decode(&self.send(self.http.get(self.admin_url(path))).await?, path)
    }

    pub(super) async fn fetch_saved_policies(&self) -> Result<Vec<SavedWarmPoolPolicy>, CliError> {
        let wire: Vec<WireWarmPoolPolicy> = self.fetch_admin_list("/warm-pool-policies").await?;
        wire.into_iter()
            .map(WireWarmPoolPolicy::into_saved)
            .collect()
    }

    pub(super) async fn fetch_template_releases(
        &self,
    ) -> Result<Vec<TemplateReleaseRow>, CliError> {
        self.fetch_admin_list("/template-releases").await
    }

    pub(super) async fn find_tag_owner(
        &self,
        template_name: &TemplateName,
        tag: &str,
    ) -> Result<Option<Uuid>, CliError> {
        Ok(self
            .fetch_template_releases()
            .await?
            .into_iter()
            .find(|r| {
                &r.template_name == template_name && r.tags.iter().any(|candidate| candidate == tag)
            })
            .map(|r| r.id))
    }

    pub(super) async fn find_release_by_id(
        &self,
        release_id: Uuid,
    ) -> Result<Option<TemplateReleaseRow>, CliError> {
        Ok(self
            .fetch_template_releases()
            .await?
            .into_iter()
            .find(|r| r.id == release_id))
    }

    pub(super) async fn delete_idempotent(
        &self,
        suffix: String,
    ) -> Result<Option<String>, CliError> {
        let (status, body) = self
            .send_raw(self.http.delete(self.admin_url(suffix)))
            .await?;
        match status {
            200..=299 | 404 => Ok(None),
            409 => Ok(Some(body)),
            _ => Err(api_error(status, body)),
        }
    }

    pub(super) async fn retire_pool_idempotent(
        &self,
        pool_id: Uuid,
    ) -> Result<Option<String>, CliError> {
        let url = warm_pool_retire_url(&self.base_url, pool_id);
        let (status, body) = self.send_raw(self.http.post(url)).await?;
        match status {
            200..=299 | 404 => Ok(None),
            409 => Ok(Some(body)),
            _ => Err(api_error(status, body)),
        }
    }

    async fn drain_and_delete_drill_release(
        &self,
        release_id: Uuid,
        poll_interval: Duration,
    ) -> Result<(), CliError> {
        let release_path = format!("/template-releases/{release_id}");
        let mut saw_empty_pools = false;
        for attempt in 0..DRILL_DELETE_ATTEMPTS {
            let Some(delete_conflict) = self.delete_idempotent(release_path.clone()).await? else {
                return Ok(());
            };
            let releases = self.fetch_template_releases().await?;
            let Some(release) = releases.iter().find(|r| r.id == release_id) else {
                return Ok(());
            };
            let has_blocking_twin = !release.is_spelling_twin(&releases)
                && releases.iter().any(|other| {
                    other.id != release.id
                        && other.template_name == release.template_name
                        && other.raw_hash == release.raw_hash
                        && other.is_spelling_twin(&releases)
                });
            let tagged_latest = release.tags.iter().any(|t| t == "latest");
            if is_non_pool_delete_conflict(&delete_conflict) || has_blocking_twin || tagged_latest {
                return Err(api_error(409, delete_conflict));
            }
            if release
                .warm_pools
                .iter()
                .any(|p| p.managed_by == WarmPoolConfigOwner::Manual)
            {
                return Err(CliError::Argument(format!(
                    "release {release_id} has manual warm-pool row"
                )));
            }
            if release.warm_pools.is_empty() {
                if saw_empty_pools {
                    return Err(api_error(409, delete_conflict));
                }
                saw_empty_pools = true;
            } else {
                saw_empty_pools = false;
            }
            for pool in &release.warm_pools {
                if (pool.enabled || pool.target_ready_slots > 0)
                    && let Some(conflict) = self.retire_pool_idempotent(pool.id).await?
                {
                    return Err(api_error(409, conflict));
                }
            }
            if attempt + 1 == DRILL_DELETE_ATTEMPTS {
                return Err(api_error(409, delete_conflict));
            }
            tokio::time::sleep(poll_interval).await;
        }
        Ok(())
    }

    pub(super) async fn send_raw(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<(u16, String), CliError> {
        const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
        self.send_raw_with_timeout(request, REQUEST_TIMEOUT).await
    }

    pub(super) async fn send_raw_with_timeout(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Duration,
    ) -> Result<(u16, String), CliError> {
        let map_transport = |err: reqwest::Error| {
            let detail = if err.is_timeout() {
                format!("request timed out: {err}")
            } else {
                err.to_string()
            };
            CliError::Transport(detail)
        };
        let response = request
            .timeout(timeout)
            .send()
            .await
            .map_err(map_transport)?;
        Ok((
            response.status().as_u16(),
            response.text().await.map_err(map_transport)?,
        ))
    }

    pub(super) async fn upgrade_guards_command(
        &self,
        args: RuntimeUpgradeGuardsArgs,
    ) -> Result<String, CliError> {
        let (dry_run, json_output) = (args.common.dry_run, args.common.json);
        if matches!(args.op, GuardOp::Tag) {
            if args.common.state_file.is_some() {
                return Err(CliError::Argument(
                    "--state-file does not apply to `guards tag`".into(),
                ));
            }
            let [release_id] = args.ids.as_slice() else {
                return Err(CliError::Argument("tag takes 1 id".into()));
            };
            let tag = args
                .tag
                .as_ref()
                .ok_or_else(|| CliError::Argument("--tag required".into()))?;
            let tagged_id = if dry_run {
                *release_id
            } else {
                let _held = self.open_guard_tag_store(None).await?;
                assign_release_tag(
                    self,
                    TagAssignmentRequest {
                        release_id: *release_id,
                        tag,
                        expected_current: args.expected_current,
                        already_guarded: None,
                    },
                )
                .await?
                .release_id
            };
            return render_guard_result(
                json_output,
                dry_run,
                json!({ "tagged_release_id": tagged_id, "tag": tag }),
                format!("tagged release {tagged_id} with :{tag}"),
            );
        }
        if args.tag.is_some() || args.expected_current.is_some() {
            return Err(CliError::Argument(
                "--tag and --expected-current apply only to `guards tag`".into(),
            ));
        }
        match args.op {
            GuardOp::Snapshot | GuardOp::RestorePools | GuardOp::Cleanup
                if !args.ids.is_empty() =>
            {
                return Err(CliError::Argument(
                    "snapshot, restore-pools, and cleanup do not accept release IDs".into(),
                ));
            }
            GuardOp::Protect | GuardOp::FenceRelease if args.ids.is_empty() => {
                return Err(CliError::Argument(
                    "protect and fence-release require at least one release ID".into(),
                ));
            }
            _ => {}
        }
        let mut store = self
            .open_upgrade_store(args.common.state_file.as_deref(), dry_run)
            .await?;
        store.hold_lock_no_drill()?;
        let ctx = GuardsContext {
            client: self,
            store: &store,
            held_lock: None,
            dry_run,
        };
        match args.op {
            GuardOp::Snapshot => pools::capture_snapshot(&ctx, json_output).await,
            GuardOp::Protect => {
                let protect_lock = if dry_run {
                    None
                } else {
                    store.lock_for_capture()?
                };
                let locked_ctx = GuardsContext {
                    held_lock: protect_lock.as_ref(),
                    ..ctx
                };
                protect_releases(&locked_ctx, &args.ids, json_output).await
            }
            GuardOp::FenceRelease => {
                let fence_lock = if dry_run {
                    None
                } else {
                    store.lock_for_capture()?
                };
                let locked_ctx = GuardsContext {
                    held_lock: fence_lock.as_ref(),
                    ..ctx
                };
                pools::fence_releases(&locked_ctx, &args.ids, json_output).await
            }
            GuardOp::RestorePools => {
                let restore_lock = if dry_run {
                    None
                } else {
                    store.lock_for_capture()?
                };
                let locked_ctx = GuardsContext {
                    held_lock: restore_lock.as_ref(),
                    ..ctx
                };
                pools::restore_warm_pools(&locked_ctx, json_output).await
            }
            GuardOp::Cleanup => {
                let cleanup_lock = store.lock_for_capture()?;
                let locked_ctx = GuardsContext {
                    held_lock: cleanup_lock.as_ref(),
                    ..ctx
                };
                let initial_state = locked_ctx.load_state()?;
                let pending_count = initial_state.as_ref().map_or(0, |s| s.pending_builds.len());
                if pending_count > 0 {
                    return Err(CliError::Argument(format!(
                        "refusing cleanup with {pending_count} pending build(s); settle or clear first"
                    )));
                }
                let drill_ids = initial_state
                    .map(|s| s.drill_release_ids)
                    .unwrap_or_default();
                let (deleted_releases, mut removed_tags) =
                    delete_drill_releases(&locked_ctx, &drill_ids, args.common.poll_interval)
                        .await?;
                for tag in remove_matching_guard_tags(&locked_ctx, None).await? {
                    if !removed_tags.contains(&tag) {
                        removed_tags.push(tag);
                    }
                }
                let summary = format!(
                    "cleaned up drill state (deleted_releases={}, removed_guard_tags={})",
                    deleted_releases.len(),
                    removed_tags.len()
                );
                render_guard_result(
                    json_output,
                    dry_run,
                    json!({
                        "deleted_drill_releases": deleted_releases,
                        "removed_guard_tags": removed_tags,
                    }),
                    summary,
                )
            }
            GuardOp::Tag => unreachable!(),
        }
    }
}
