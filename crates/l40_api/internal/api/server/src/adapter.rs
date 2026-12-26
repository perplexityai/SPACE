use pplx_space_accounts::OrgId;
use pplx_space_cluster_trigger_queue::ref_claims;
use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;

use super::metadata::*;
use super::release_registration::*;
use super::status::*;
use super::*;
use pplx_space_snapshot_model::BaseSnapshotShape;
use pplx_space_template_model::TemplateDesiredState as DomainTemplateDesiredState;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TemplateOrg {
    System,
    Owned { org_id: OrgId },
}

impl TemplateOrg {
    fn parse(org_id: Option<&str>) -> Result<TemplateOrg, Status> {
        match org_id {
            None => Ok(TemplateOrg::System),
            Some(org_id) => {
                let org_id = OrgId::from_uuid(parse_uuid_field(org_id, "org_id")?);
                Ok(TemplateOrg::Owned { org_id })
            }
        }
    }

    fn org_id(self) -> Option<OrgId> {
        match self {
            TemplateOrg::System => None,
            TemplateOrg::Owned { org_id } => Some(org_id),
        }
    }
}

fn parse_uuid_field(value: &str, field: &'static str) -> Result<Uuid, Status> {
    Uuid::parse_str(value.trim())
        .map_err(|error| Status::invalid_argument(format!("{field} must be a UUID: {error}")))
}

fn project_sandbox_network_policy_states(
    rows: Vec<SandboxPolicyRow>,
    writes: super::guarded_policy_writes::GuardedClusterPolicyWrites,
) -> Vec<SandboxNetworkPolicyState> {
    let mut states = Vec::with_capacity(rows.len());
    for row in rows {
        let expected_policy_ref =
            super::guarded_policy_writes::expected_sandbox_policy_ref(&row, writes)
                .map(|reference| reference.to_string())
                .unwrap_or_default();
        // The node fences the sandbox's apply on the sandbox's own generation
        // lineage, whether the effective policy is an override or inherited.
        // Using the template generation on the inherited path wedged a clear
        // (see `sandbox_effective_policy_generation`).
        let generation = super::metadata::sandbox_effective_policy_generation(&row);
        let own_policy = row.network_policy_json;
        let template_policy = row
            .template_network_policy_json
            .unwrap_or_else(NetworkPolicyV1::deny_all);
        let inherited = own_policy.is_none();
        let effective_policy = own_policy.unwrap_or(template_policy);
        states.push(SandboxNetworkPolicyState {
            sandbox_id: row.sandbox_id.to_string(),
            source: if inherited {
                NetworkPolicySource::Template as i32
            } else {
                NetworkPolicySource::Override as i32
            },
            policy: Some(common_network_policy_to_proto(&effective_policy)),
            generation: db_generation_to_proto(generation),
            template: row.template_id.unwrap_or_default(),
            expected_policy_ref,
        });
    }
    states
}

impl ClusterApiService {
    /// Derive the template-catalog scope from the authenticated caller.
    ///
    /// `caller_org_id` on the lookup requests is caller-asserted and the node
    /// pull path omits it, so it cannot authorize anything. A node-scoped
    /// caller (every TokenReview identity, and the static token once
    /// TokenReview is configured) is instead bound to registered nodes. Pod-bound
    /// tokens with complete claims use the reviewed node name and UID. Missing
    /// claims and static-token callers retain the registered-address binding;
    /// malformed claims or a mismatched UID never fall back. A caller with no
    /// matching registered node resolves
    /// generic templates only. A request that reached the handler without the
    /// auth layer (tests, local simulators) is unscoped, matching how the
    /// other narrow authorities treat a missing extension.
    async fn template_read_scope<T>(
        &self,
        request: &Request<T>,
    ) -> Result<super::template_releases_store::TemplateReadScope, Status> {
        use super::template_releases_store::TemplateReadScope;
        use crate::metrics::auth::{TemplateNodeBinding, template_node_binding};
        use pplx_space_rpc_auth::{
            AuthenticatedNodeIdentity, NodeApiAuthenticatedCaller, TemplateReleaseReadAuthority,
        };

        let Some(caller) = request.extensions().get::<NodeApiAuthenticatedCaller>() else {
            return Ok(TemplateReadScope::Unscoped);
        };
        if caller.template_release_read_authority() == TemplateReleaseReadAuthority::Unscoped {
            return Ok(TemplateReadScope::Unscoped);
        }
        match caller.node_identity() {
            AuthenticatedNodeIdentity::Kubernetes(node) => {
                let scope = self
                    .template_releases_store
                    .node_scope_for_identity(node)
                    .await
                    .map_err(|err| {
                        Status::internal(format!("resolve caller node identity: {err}"))
                    })?;
                if matches!(&scope, TemplateReadScope::NodeScoped { node_ids } if node_ids.is_empty())
                {
                    template_node_binding(TemplateNodeBinding::NoInventoryMatch);
                    tracing::warn!(node_name = %node.name(), node_uid = %node.uid(),
                        "template catalog node identity has no live inventory match; private templates are unavailable");
                } else {
                    template_node_binding(TemplateNodeBinding::Bound);
                }
                return Ok(scope);
            }
            AuthenticatedNodeIdentity::MalformedKubernetesClaims => {
                template_node_binding(TemplateNodeBinding::Unbound);
                tracing::warn!(
                    peer_addr = ?request.remote_addr(),
                    "template catalog caller has malformed pod/node claims; private templates are unavailable"
                );
                return Ok(TemplateReadScope::NodeScoped {
                    node_ids: Vec::new(),
                });
            }
            AuthenticatedNodeIdentity::MissingKubernetesClaims => {
                template_node_binding(TemplateNodeBinding::AddressFallback);
            }
            AuthenticatedNodeIdentity::RemoteAddress => {}
        }
        let Some(remote_addr) = request.remote_addr() else {
            return Ok(TemplateReadScope::NodeScoped {
                node_ids: Vec::new(),
            });
        };
        self.template_releases_store
            .node_scope_for_address(normalize_ip(remote_addr.ip()))
            .await
            .map_err(|err| Status::internal(format!("resolve caller nodes: {err}")))
    }

    /// `RegisterTemplateRelease`, whose result the trait method records as one
    /// `template.release_registration` outcome, whichever return it took.
    async fn register_template_release_unrecorded(
        &self,
        request: Request<RegisterTemplateReleaseRequest>,
    ) -> Result<Response<RegisterTemplateReleaseResponse>, Status> {
        pplx_space_rpc_auth::build::authorize_template_build(
            &request,
            request.get_ref().org_id.as_deref(),
        )?;
        let requires_grant =
            pplx_space_rpc_auth::build::system_publication_requires_grant(&request);
        let requires_tenant_grant =
            pplx_space_rpc_auth::build::tenant_publication_requires_grant(&request);
        let publisher_addr = request.remote_addr();
        let publisher_node = pplx_space_rpc_auth::build::publication_node(&request).cloned();
        let request = request.into_inner();
        let template_name = template_publication::parse_template_name(&request.template_name)?;
        let runtime = validated_template_runtime(&request.runtime)?;
        let hash = validated_release_hash(&request.hash)?;
        let tags = dedupe_nonempty_strings(request.tags, "tag")?;
        let immutable_tags = dedupe_nonempty_strings(request.immutable_tags, "immutable_tag")?;
        let bind_latest_if_absent = request.bind_latest_if_absent;
        if tags.is_empty() && immutable_tags.is_empty() {
            return Err(Status::invalid_argument("at least one tag is required"));
        }
        if bind_latest_if_absent && tags.iter().any(|t| t == "latest") {
            return Err(Status::invalid_argument(
                "bind_latest_if_absent cannot be combined with 'latest' in tags",
            ));
        }
        for tag in &immutable_tags {
            if tag == "latest" {
                return Err(Status::invalid_argument(
                    "immutable_tags cannot include mutable tag 'latest'",
                ));
            }
            if tags.contains(tag) {
                return Err(Status::invalid_argument(format!(
                    "tag '{tag}' cannot appear in both tags and immutable_tags"
                )));
            }
            let is_own_digest =
                tag == &hash || hash.strip_prefix("sha256:").is_some_and(|bare| tag == bare);
            if !is_own_digest {
                pplx_space_template_model::TemplateTag::parse(tag).map_err(|err| {
                    Status::invalid_argument(format!("invalid immutable_tag '{tag}': {err}"))
                })?;
            }
        }
        let storage_locations = validated_storage_connection_strings(
            request.storage_connection_strings,
            &self.trusted_template_storage,
        )?;
        let template_org = TemplateOrg::parse(request.org_id.as_deref())?;
        let tenant_grant = template_publication::tenant_publication_grant(
            request.tenant_publication_grant_id.as_deref(),
            template_org,
            requires_tenant_grant,
        )?;
        let system_grant = template_publication::system_publication_grant(
            request.system_publication_grant_id.as_deref(),
            template_org,
            requires_grant,
        )?;
        self.reserved_template_names
            .authorize(&template_name, template_org)?;
        let publisher_nodes = match tenant_grant {
            Some(_) => {
                self.publisher_nodes(publisher_addr, publisher_node.as_ref())
                    .await?
            }
            None => Vec::new(),
        };
        let execution_metadata = validated_execution_metadata(request.execution.as_ref())?;

        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|err| template_publication::storage_status("begin tx", &err))?;

        // Consumed with the release it authorizes: a rolled-back publication
        // keeps its grant, and a committed one cannot be repeated.
        if let Some(grant) = system_grant
            && !pplx_space_template_store::publication_grants::consume_system(
                &mut tx,
                &template_name,
                grant,
            )
            .await
            .map_err(|err| {
                template_publication::storage_status("consume system publication", &err)
            })?
        {
            return Err(template_publication::missing_system_publication_grant());
        }
        if let (Some(grant), TemplateOrg::Owned { org_id }) = (tenant_grant, template_org)
            && !pplx_space_template_store::publication_grants::consume_tenant(
                &mut tx,
                &pplx_space_template_store::publication_grants::TenantPublication {
                    grant,
                    template: &template_name,
                    org_id,
                    caller_nodes: &publisher_nodes,
                },
            )
            .await
            .map_err(|err| {
                template_publication::storage_status("consume tenant publication", &err)
            })?
        {
            return Err(template_publication::missing_tenant_publication_grant());
        }
        let release_org_id = self
            .lock_template_for_publication(&mut tx, &template_name, template_org)
            .await?;
        let EnsuredRelease { release, twin_of } = ensure_template_release(
            &mut tx,
            template_name.as_str(),
            runtime,
            &hash,
            release_org_id,
            execution_metadata.as_ref(),
        )
        .await?;

        let mut tag_rows = Vec::with_capacity(
            tags.len() + immutable_tags.len() + usize::from(bind_latest_if_absent),
        );
        if !tags.is_empty() || !immutable_tags.is_empty() || bind_latest_if_absent {
            let tagged = tag_release(&mut tx, &release).await?;
            for tag in &immutable_tags {
                tag_rows.push(ensure_template_release_immutable_tag(&mut tx, &tagged, tag).await?);
            }
            if tagged.id == release.id {
                for tag in &tags {
                    tag_rows.push(ensure_template_release_tag(&mut tx, &tagged, tag).await?);
                }
                if bind_latest_if_absent
                    && let Some(row) =
                        ensure_template_release_tag_if_absent(&mut tx, &tagged, "latest").await?
                {
                    tag_rows.push(row);
                }
            } else if !tags.is_empty() {
                tag_rows.extend(twin_tags(&mut tx, &tagged, &tags).await?);
            }
        }

        let mut location_rows = Vec::with_capacity(storage_locations.len());
        for connection_string in &storage_locations {
            let row = ensure_template_release_storage_location(
                &mut tx,
                &release,
                connection_string.as_wire(),
            )
            .await?;
            location_rows.push(row);
        }

        tx.commit()
            .await
            .map_err(|err| template_publication::storage_status("commit tx", &err))?;
        // Logged once committed, so a refused registration's twin isn't.
        // Template campaigns log the twins they insert with a message that
        // contains this one.
        // A twin keeps the `(template_name, hash)` index from being rebuilt,
        // and binaries that read releases by template and hash alone can't
        // tell it from its original. An unbound twin has no `environment`.
        if let Some(original_release_id) = twin_of {
            tracing::info!(
                template_name = %release.template_name,
                hash = %release.hash,
                environment = release.environment.as_deref(),
                release_id = %release.id,
                %original_release_id,
                "inserted template release twin"
            );
        }

        Ok(Response::new(RegisterTemplateReleaseResponse {
            release: Some(template_release_proto(release)),
            tags: tag_rows
                .into_iter()
                .map(template_release_tag_proto)
                .collect(),
            storage_locations: location_rows
                .into_iter()
                .map(template_release_storage_location_proto)
                .collect(),
        }))
    }
}

#[tonic::async_trait]
impl ClusterApi for ClusterApiService {
    async fn create_system_template_publication_grant(
        &self,
        request: Request<CreateSystemTemplatePublicationGrantRequest>,
    ) -> Result<Response<CreateSystemTemplatePublicationGrantResponse>, Status> {
        pplx_space_rpc_auth::build::authorize_system_publication_grant(&request)?;
        let template = template_publication::parse_template_name(&request.get_ref().template_name)?;
        let mut tx = self.db.begin().await.map_err(|error| {
            Status::internal(format!("begin system publication grant: {error}"))
        })?;
        let grant = template_system_publication_grants::issue(&mut tx, &template)
            .await
            .map_err(|error| {
                Status::internal(format!("issue system publication grant: {error}"))
            })?;
        tx.commit().await.map_err(|error| {
            Status::internal(format!("commit system publication grant: {error}"))
        })?;
        Ok(Response::new(
            CreateSystemTemplatePublicationGrantResponse {
                grant_id: grant.to_string(),
            },
        ))
    }

    async fn list_nodes(
        &self,
        request: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        let request = request.into_inner();
        let role = request.role.map(db_role_from_proto).transpose()?;
        // Inventory includes both substrates.
        let mut rows = self.fetch_nodes(role, request.include_deleted).await?;
        rows.extend(
            crate::node_inventory::list_kubernetes(&self.db, role, request.include_deleted)
                .await
                .map_err(|error| Status::internal(format!("query Kubernetes nodes: {error}")))?,
        );
        let nodes = rows
            .into_iter()
            .map(node_record)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(ListNodesResponse { nodes }))
    }

    async fn register_template(
        &self,
        request: Request<RegisterTemplateRequest>,
    ) -> Result<Response<RegisterTemplateResponse>, Status> {
        pplx_space_rpc_auth::build::authorize_template_build(
            &request,
            request.get_ref().org_id.as_deref(),
        )?;
        let requires_grant =
            pplx_space_rpc_auth::build::system_publication_requires_grant(&request);
        let requires_tenant_grant =
            pplx_space_rpc_auth::build::tenant_publication_requires_grant(&request);
        let publisher_addr = request.remote_addr();
        let publisher_node = pplx_space_rpc_auth::build::publication_node(&request).cloned();
        let request = request.into_inner();
        let name = template_publication::parse_template_name(&request.name)?;
        let description = optional_trimmed(request.description.as_deref());
        let template_org = TemplateOrg::parse(request.org_id.as_deref())?;
        let tenant_grant = template_publication::tenant_publication_grant(
            request.tenant_publication_grant_id.as_deref(),
            template_org,
            requires_tenant_grant,
        )?;
        let system_grant = template_publication::system_publication_grant(
            request.system_publication_grant_id.as_deref(),
            template_org,
            requires_grant,
        )?;
        self.reserved_template_names
            .authorize(&name, template_org)?;
        let publisher_nodes = match tenant_grant {
            Some(_) => {
                self.publisher_nodes(publisher_addr, publisher_node.as_ref())
                    .await?
            }
            None => Vec::new(),
        };

        let mut tx = self.db.begin().await.map_err(|err| {
            template_publication::storage_status("begin template registration", &err)
        })?;

        // Registration leaves the grant for the release that follows it.
        if let Some(grant) = system_grant
            && !pplx_space_template_store::publication_grants::system_grant_covers(
                &mut tx, &name, grant,
            )
            .await
            .map_err(|err| template_publication::storage_status("check system publication", &err))?
        {
            return Err(template_publication::missing_system_publication_grant());
        }
        if let (Some(grant), TemplateOrg::Owned { org_id }) = (tenant_grant, template_org)
            && !pplx_space_template_store::publication_grants::tenant_grant_covers(
                &mut tx,
                &pplx_space_template_store::publication_grants::TenantPublication {
                    grant,
                    template: &name,
                    org_id,
                    caller_nodes: &publisher_nodes,
                },
            )
            .await
            .map_err(|err| template_publication::storage_status("check tenant publication", &err))?
        {
            return Err(template_publication::missing_tenant_publication_grant());
        }

        let inserted = template_registration_store::insert(
            &mut tx,
            name.as_str(),
            description.as_deref(),
            template_org.org_id(),
        )
        .await
        .map_err(|err| template_publication::storage_status("insert template", &err))?;
        let row = match inserted {
            Some(row) => row,
            None => {
                self.lock_template_for_publication(&mut tx, &name, template_org)
                    .await?;
                template_registration_store::fill_description(
                    &mut tx,
                    name.as_str(),
                    description.as_deref(),
                )
                .await
                .map_err(|err| {
                    template_publication::storage_status("update template description", &err)
                })?
            }
        };

        tx.commit().await.map_err(|err| {
            template_publication::storage_status("commit template registration", &err)
        })?;

        Ok(Response::new(RegisterTemplateResponse {
            template: Some(template_proto(row)),
        }))
    }

    async fn register_template_release(
        &self,
        request: Request<RegisterTemplateReleaseRequest>,
    ) -> Result<Response<RegisterTemplateReleaseResponse>, Status> {
        let result = self.register_template_release_unrecorded(request).await;
        crate::metrics::template::release_registration(
            crate::metrics::template::TemplateReleaseRegistrationOutcome::of(&result),
        );
        result
    }

    async fn find_template_release(
        &self,
        request: Request<FindTemplateReleaseRequest>,
    ) -> Result<Response<FindTemplateReleaseResponse>, Status> {
        let scope = self.template_read_scope(&request).await?;
        let delegation = TemplateLookupScope::from_request(&request)?;
        if delegation.is_none() {
            pplx_space_template_mgr_client::lookup_scope::metrics::template_lookup_compatibility(
                "missing_scope",
            );
        }
        let request = request.into_inner();
        let template_name = trimmed_required(&request.template_name, "template_name")?;
        let runtime = validated_template_runtime(&request.runtime)?;
        let tag = trimmed_required(&request.tag, "tag")?;
        let environment = environment_selector(request.environment.as_deref())?;

        // Authorization, release, and storage locations share one DB snapshot.
        // The cached visibility appended below is advisory, never an auth gate.
        let caller_org = request
            .caller_org_id
            .as_deref()
            .map(str::parse::<OrgId>)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let rows = self
            .template_releases_store
            .find_by_tag(
                &template_name,
                runtime,
                &tag,
                &scope,
                crate::template_releases_store::ReleaseLookupFilter {
                    caller_org,
                    generic_only: request.generic_only,
                    environment,
                },
            )
            .await
            .map_err(|error| Status::internal(format!("query release: {error}")))?;

        let generic_authorized = rows.first().is_some_and(|row| row.generic_authorized);
        let release = match rows.first() {
            Some(first) => TemplateRelease {
                id: first.release_id.to_string(),
                template_name: first.release_template_name.clone(),
                runtime: first.release_type.clone(),
                hash: first.release_hash.clone(),
                created_at: format_time(first.release_created_at),
                environment: first.release_environment.clone(),
            },
            None => {
                return Err(Status::not_found("template release not found"));
            }
        };

        // A selected lookup answers with one release: where it matches a
        // release under each spelling of the digest, only the first one's
        // storage locations go with it. An unselected lookup gets only the
        // digest original's rows from the store.
        let release_id = rows.first().map(|first| first.release_id);
        let storage_locations = rows
            .into_iter()
            .filter(|row| environment.is_none() || Some(row.release_id) == release_id)
            .filter_map(|row| {
                let id = row.storage_id?;
                let connection_string = row.storage_connection_string?;
                let created_at = row.storage_created_at?;
                Some(TemplateReleaseStorageLocation {
                    id: id.to_string(),
                    connection_string,
                    created_at: format_time(created_at),
                })
            })
            .collect();

        let visibility = template_visibility(
            &self.visibility_db,
            &self.template_visibility_cache,
            &self.visibility_observations,
            &template_name,
        )
        .await;
        let mut response = Response::new(FindTemplateReleaseResponse {
            generic_authorized,
            authorized_org_id: caller_org.map(|org| org.to_string()),
            release: Some(release),
            storage_locations,
            template_visibility: visibility.into(),
            environment_applied: environment.is_some(),
        });
        if let Some(scope) = delegation {
            scope.receipt(&mut response);
        }
        Ok(response)
    }

    async fn find_template_release_by_hash(
        &self,
        request: Request<FindTemplateReleaseByHashRequest>,
    ) -> Result<Response<FindTemplateReleaseResponse>, Status> {
        let scope = self.template_read_scope(&request).await?;
        let delegation = TemplateLookupScope::from_request(&request)?;
        if delegation.is_none() {
            pplx_space_template_mgr_client::lookup_scope::metrics::template_lookup_compatibility(
                "missing_scope",
            );
        }
        let request = request.into_inner();
        let template_name = trimmed_required(&request.template_name, "template_name")?;
        // Canonical `sha256:`-prefixed form.
        let hash = validated_release_hash(&request.hash)?;
        let environment = environment_selector(request.environment.as_deref())?;
        // Bare form for tolerant column matching: `template_releases.hash`
        // is observed both bare and `sha256:`-prefixed, so match either
        // shape rather than rejecting a digest stored in the other form.
        let bare_hash = hash
            .strip_prefix(&format!(
                "{}:",
                pplx_space_content_digest::HashAlg::Sha256.as_str()
            ))
            .unwrap_or(&hash)
            .to_string();

        // Digests resolve without a tag and authorize in the same statement.
        // Artifact digests already identify the runtime variant.
        let caller_org = request
            .caller_org_id
            .as_deref()
            .map(str::parse::<OrgId>)
            .transpose()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let rows = self
            .template_releases_store
            .find_by_hash(
                &template_name,
                &hash,
                &bare_hash,
                &scope,
                crate::template_releases_store::ReleaseLookupFilter {
                    caller_org,
                    generic_only: request.generic_only,
                    environment,
                },
            )
            .await
            .map_err(|error| Status::internal(format!("query release: {error}")))?;

        let generic_authorized = rows.first().is_some_and(|row| row.generic_authorized);
        let release = match rows.first() {
            Some(first) => TemplateRelease {
                id: first.release_id.to_string(),
                template_name: first.release_template_name.clone(),
                runtime: first.release_type.clone(),
                hash: first.release_hash.clone(),
                created_at: format_time(first.release_created_at),
                environment: first.release_environment.clone(),
            },
            None => {
                return Err(Status::not_found("template release not found"));
            }
        };

        // A selected lookup answers with one release. Where it matches a
        // release under each spelling of the digest, the other's storage
        // locations go with it only if it records the same binding: both are
        // builds of the digest for that environment, so either serves a pull
        // that finds the first's copy gone. An unselected lookup keeps
        // merging them, as it always has, but only within the first one's
        // cache partition, so a pull never reads another partition's build.
        let first_partition = rows.first().map(|first| {
            release_cache_partition(first.release_environment.as_deref()).map(str::to_owned)
        });
        let first_environment = rows.first().map(|first| first.release_environment.clone());
        let storage_locations = rows
            .into_iter()
            .filter(|row| match environment {
                Some(_) => first_environment.as_ref() == Some(&row.release_environment),
                None => {
                    Some(release_cache_partition(row.release_environment.as_deref()))
                        == first_partition.as_ref().map(Option::as_deref)
                }
            })
            .filter_map(|row| {
                let id = row.storage_id?;
                let connection_string = row.storage_connection_string?;
                let created_at = row.storage_created_at?;
                Some(TemplateReleaseStorageLocation {
                    id: id.to_string(),
                    connection_string,
                    created_at: format_time(created_at),
                })
            })
            .collect();

        let visibility = template_visibility(
            &self.visibility_db,
            &self.template_visibility_cache,
            &self.visibility_observations,
            &template_name,
        )
        .await;
        let mut response = Response::new(FindTemplateReleaseResponse {
            generic_authorized,
            authorized_org_id: caller_org.map(|org| org.to_string()),
            release: Some(release),
            storage_locations,
            template_visibility: visibility.into(),
            environment_applied: environment.is_some(),
        });
        if let Some(scope) = delegation {
            scope.receipt(&mut response);
        }
        Ok(response)
    }

    async fn list_latest_template_releases(
        &self,
        request: Request<ListLatestTemplateReleasesRequest>,
    ) -> Result<Response<ListLatestTemplateReleasesResponse>, Status> {
        let scope = self.template_read_scope(&request).await?;
        let request = request.into_inner();
        let template_name = trimmed_required(&request.template_name, "template_name")?;
        let runtime = validated_template_runtime(&request.runtime)?;
        let limit = validated_list_limit(request.limit)?;
        let environment = environment_selector(request.environment.as_deref())?;

        let releases = self
            .template_releases_store
            .list_latest(
                &template_name,
                runtime,
                i64::from(limit),
                &scope,
                environment,
            )
            .await?;

        let visibility = template_visibility(
            &self.visibility_db,
            &self.template_visibility_cache,
            &self.visibility_observations,
            &template_name,
        )
        .await;
        let entries = releases
            .into_iter()
            .map(|release| ListLatestTemplateReleasesEntry {
                release: Some(TemplateRelease {
                    id: release.id.to_string(),
                    template_name: release.template_name,
                    runtime: release.runtime,
                    hash: cached_build_hash(release.hash),
                    created_at: format_time(release.created_at),
                    environment: release.environment,
                }),
                storage_locations: release
                    .storage_locations
                    .into_iter()
                    .map(|storage| TemplateReleaseStorageLocation {
                        id: storage.id,
                        connection_string: storage.connection_string,
                        created_at: storage.created_at,
                    })
                    .collect(),
                template_visibility: visibility.into(),
            })
            .collect();

        Ok(Response::new(ListLatestTemplateReleasesResponse {
            entries,
            template_visibility: visibility.into(),
            environment_applied: environment.is_some(),
        }))
    }

    async fn list_warm_pool_template_releases(
        &self,
        _request: Request<ListWarmPoolTemplateReleasesRequest>,
    ) -> Result<Response<ListWarmPoolTemplateReleasesResponse>, Status> {
        // Two sources, deduped by the pool store:
        //  - every release an *enabled* kubernetes_pool_configs row points
        //    at (the pools that exist right now), and
        //  - the retained-N release window of each enabled
        //    warm_pool_policies row (the releases the pool autoscaler may
        //    target next).
        // Releases demanded by observed sandbox traffic but not yet in
        // either set are intentionally absent: such builds are in active
        // use, so the GC's active-set and grace protections cover them
        // until the autoscaler materializes a config row.
        //
        // The `c.enabled` filter is load-bearing: a drained pool (its
        // config kept as `enabled = FALSE`, `target_ready_slots = 0` after
        // the autoscaler stops targeting a superseded release) targets
        // nothing, so it must not pin its build. Without it, every drained
        // release accumulates as a permanent GC pin — a frequently
        // republished template piles up hundreds of disabled configs and
        // its on-node builds are never reclaimed, filling `/space/cache`.
        let rows = pplx_space_cluster_pool::WarmPoolStore::new(self.db.clone())
            .protected_template_releases()
            .await
            .map_err(|err| Status::internal(format!("query warm pool releases: {err}")))?;

        Ok(Response::new(ListWarmPoolTemplateReleasesResponse {
            releases: rows
                .into_iter()
                .map(|release| WarmPoolTemplateRelease {
                    template_name: release.template_name,
                    hash: cached_build_hash(release.content_hash),
                })
                .collect(),
        }))
    }

    async fn get_node_network_policy_state(
        &self,
        request: Request<GetNodeNetworkPolicyStateRequest>,
    ) -> Result<Response<GetNodeNetworkPolicyStateResponse>, Status> {
        let role_hint = optional_db_role_from_proto(request.get_ref().role)?;
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, role_hint)
            .await?;
        let request = request.into_inner();
        let templates = dedupe_optional_strings(request.templates);
        let sandbox_ids = parse_sandbox_ids(request.sandbox_ids)?;
        let guarded_read = request.guarded_read;

        let template_rows = if templates.is_empty() {
            Vec::new()
        } else {
            pplx_space_template_store::templates::node_network_policies(
                &self.db,
                &templates,
                origin.id,
                origin.role,
            )
            .await
            .map_err(|err| Status::internal(format!("query template policies: {err}")))?
        };
        let mut template_by_name = std::collections::BTreeMap::new();
        for row in template_rows {
            template_by_name.insert(row.template.clone(), row);
        }

        let template_states = templates
            .into_iter()
            .filter_map(|template| {
                let row = match template_by_name.get(&template) {
                    Some(row) => row,
                    None => {
                        tracing::debug!(
                            template,
                            "network policy not answered for a requested template"
                        );
                        return None;
                    }
                };
                Some(TemplateNetworkPolicyState {
                    template,
                    policy: Some(common_network_policy_to_proto(&row.network_policy_json)),
                    generation: db_generation_to_proto(row.network_policy_generation),
                })
            })
            .collect();

        let sandbox_rows = if sandbox_ids.is_empty() {
            Vec::new()
        } else {
            pplx_space_sandbox_store::network_policy_inputs_placed_on(
                &self.db,
                origin.id,
                &sandbox_ids,
            )
            .await
            .map_err(|err| Status::internal(format!("query sandbox policies: {err}")))?
            .into_iter()
            .map(SandboxPolicyRow::try_from)
            .collect::<Result<Vec<_>, Status>>()?
        };
        super::guarded_policy_writes::refuse_forward_rules_without_guarded_read(
            guarded_read,
            template_by_name
                .values()
                .map(|row| &row.network_policy_json)
                .chain(sandbox_rows.iter().filter_map(|row| {
                    row.network_policy_json
                        .as_ref()
                        .or(row.template_network_policy_json.as_ref())
                })),
        )?;
        let sandbox_states =
            project_sandbox_network_policy_states(sandbox_rows, self.guarded_cluster_policy_writes);

        Ok(Response::new(GetNodeNetworkPolicyStateResponse {
            templates: template_states,
            sandboxes: sandbox_states,
        }))
    }

    async fn get_node_template_base_snapshot_policy_state(
        &self,
        request: Request<GetNodeTemplateBaseSnapshotPolicyStateRequest>,
    ) -> Result<Response<GetNodeTemplateBaseSnapshotPolicyStateResponse>, Status> {
        let role_hint = optional_db_role_from_proto(request.get_ref().role)?;
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, role_hint)
            .await?;
        let request = request.into_inner();
        let templates = dedupe_optional_strings(request.templates);
        if templates.is_empty() {
            return Ok(Response::new(
                GetNodeTemplateBaseSnapshotPolicyStateResponse {
                    templates: Vec::new(),
                },
            ));
        }

        let rows = pplx_space_template_store::templates::node_base_snapshot_policies(
            &self.db,
            &templates,
            origin.id,
            origin.role,
        )
        .await
        .map_err(|err| Status::internal(format!("query template base-snapshot policies: {err}")))?;

        let mut by_name = std::collections::BTreeMap::new();
        for row in rows {
            by_name.insert(row.template.clone(), row);
        }
        let states = templates
            .into_iter()
            .filter_map(|template| {
                let row = match by_name.get(&template) {
                    Some(row) => row,
                    None => {
                        tracing::debug!(
                            template,
                            "base-snapshot policy not answered for a requested template"
                        );
                        return None;
                    }
                };
                let shape = BaseSnapshotShape::from_optional_i32(
                    row.snapshot_vcpu,
                    row.snapshot_memory_mib,
                );
                Some(TemplateBaseSnapshotPolicyState {
                    template,
                    ensure_base_snapshot: row.ensure_base_snapshot,
                    snapshot_vcpu: shape.vcpu.get().get(),
                    snapshot_memory_mib: u32::try_from(shape.memory.as_mib_floor())
                        .expect("base snapshot memory is derived from i32 MiB"),
                })
            })
            .collect();

        Ok(Response::new(
            GetNodeTemplateBaseSnapshotPolicyStateResponse { templates: states },
        ))
    }

    async fn get_node_runtime_desired_state(
        &self,
        request: Request<GetNodeRuntimeDesiredStateRequest>,
    ) -> Result<Response<GetNodeRuntimeDesiredStateResponse>, Status> {
        self.node_runtime_desired_state(request).await
    }

    async fn get_node_template_desired_state(
        &self,
        request: Request<GetNodeTemplateDesiredStateRequest>,
    ) -> Result<Response<GetNodeTemplateDesiredStateResponse>, Status> {
        let role_hint = optional_db_role_from_proto(request.get_ref().role)?;
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, role_hint)
            .await?;
        let request = request.into_inner();
        let templates = dedupe_optional_strings(request.templates);
        if templates.is_empty() {
            return Ok(Response::new(GetNodeTemplateDesiredStateResponse {
                templates: Vec::new(),
                released_templates: Vec::new(),
            }));
        }

        // Visibility follows the node's placement, as the release lookups do.
        // The one addition is a template the node still holds while it is
        // being retired: the node must hear `present = false` to delete it.
        // Inventory is node-reported, so it never admits a present template.
        // `placed` reads the node's sandboxes once per request through the
        // node indexes, and only when a requested template is not generic, so
        // cost tracks the node's sandboxes rather than templates × table size.
        // Every requested template the cluster knows comes back, with
        // `admitted` saying whether the node has a reason to hold it; a
        // present one a worker holds without a reason is released, from the
        // same snapshot as the admission it failed. Released templates are
        // limited to what the node reports holding, so the list says nothing
        // about templates the node does not already have.
        let rows = pplx_space_template_store::templates::node_desired_states(
            &self.db,
            &templates,
            origin.id,
            origin.role,
        )
        .await
        .map_err(|err| Status::internal(format!("query template desired state: {err}")))?;

        let mut by_name = std::collections::BTreeMap::new();
        for row in rows {
            by_name.insert(row.template.clone(), row);
        }
        let mut states = Vec::new();
        let mut released = Vec::new();
        for template in templates {
            let Some(row) = by_name.get(&template).filter(|row| row.admitted) else {
                let releasable = by_name.get(&template).is_some_and(|row| {
                    origin.role == SpaceNodeRole::Worker
                        && row.held_here
                        && row
                            .desired_state
                            .parse::<DomainTemplateDesiredState>()
                            .is_ok_and(DomainTemplateDesiredState::is_present)
                });
                if releasable {
                    released.push(template);
                } else {
                    tracing::debug!(
                        template,
                        "node requested desired state for unknown template"
                    );
                }
                continue;
            };
            let desired_state = row
                .desired_state
                .parse::<DomainTemplateDesiredState>()
                .map_err(|error| {
                    Status::internal(format!("stored template desired state is invalid: {error}"))
                })?;
            let present = desired_state == DomainTemplateDesiredState::Present;
            states.push(TemplateDesiredState {
                template,
                default_auto_lifecycle: row
                    .default_auto_lifecycle_json
                    .as_ref()
                    .filter(|_| present)
                    .map(common_auto_lifecycle_to_proto),
                // Always unset: node-ctl deletes a node's local pool for a
                // template whose entry has none.
                pool: None,
                present: Some(present),
                default_guest_config: None,
            });
        }

        Ok(Response::new(GetNodeTemplateDesiredStateResponse {
            templates: states,
            released_templates: released,
        }))
    }

    async fn get_node_sandbox_desired_state(
        &self,
        request: Request<GetNodeSandboxDesiredStateRequest>,
    ) -> Result<Response<GetNodeSandboxDesiredStateResponse>, Status> {
        let role_hint =
            db_role_from_proto_or_default(request.get_ref().role, SpaceNodeRole::Worker)?;
        if role_hint != SpaceNodeRole::Worker && role_hint != SpaceNodeRole::Builder {
            return Err(Status::invalid_argument(
                "sandbox desired state can only be fetched by worker or builder nodes",
            ));
        }
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, Some(role_hint))
            .await?;
        let request = request.into_inner();
        let sandbox_ids = parse_sandbox_ids(request.sandbox_ids)?;
        if sandbox_ids.is_empty() {
            return Ok(Response::new(GetNodeSandboxDesiredStateResponse {
                sandboxes: Vec::new(),
                deleted_sandbox_ids: Vec::new(),
            }));
        }

        // Unclaimed warm-pool slots reserve their sandbox id before any
        // `sandboxes` row exists (the row is inserted at claim), so they
        // must not be reported deleted: without this anti-join every
        // pool-hosting node would carry a permanent false-positive
        // baseline in `deleted_sandbox_ids`. Read the reservations BEFORE
        // the sandboxes read — a slot claimed between the two reads is
        // then present in at least one of them, never in neither.
        let pool_reserved = pplx_space_cluster_pool::WarmPoolStore::new(self.db.clone())
            .pool_reservations(&sandbox_ids)
            .await
            .map_err(|err| Status::internal(format!("query pool slot reservations: {err}")))?;
        let pool_reserved = pool_reserved
            .into_iter()
            .map(|reservation| reservation.sandbox_id)
            .collect::<std::collections::BTreeSet<_>>();

        // Deliberately unfiltered by node: one consistent read partitions
        // the requested ids into assigned-here (desired state returned),
        // exists-elsewhere/unplaced (returned in neither list), and
        // no-row-at-all (`deleted_sandbox_ids` — `sandboxes` rows are
        // hard-deleted on delete, and a node only asks about ids it has
        // local state for, so a missing row means the sandbox was deleted
        // and its node-local presence is unreclaimable dead weight). The
        // payload columns are projected only for assigned-here rows; other
        // rows contribute 17 bytes to the partition instead of their
        // jsonb policy.
        let rows = pplx_space_sandbox_store::node_desired_state::partition(
            &self.db,
            &sandbox_ids,
            origin.id,
        )
        .await
        .map_err(|err| Status::internal(format!("query sandbox desired state: {err}")))?;

        // Steady-state skip: an open row whose last observed bridge status
        // is healthy (`direct` or `loopback_forwarded`), was observed
        // within the freshness window, AND was last applied on the current
        // active node is skipped. Anything else about an open row —
        // `apply_state != 'applied'`, missing `last_bridge_status`,
        // unhealthy bridge status, stale `last_observed_at`, or a
        // `last_applied_node_id` that no longer matches the active node —
        // re-includes it for the reconciler to re-apply. The active-node
        // check matters after a sandbox migration: the new node has no
        // bridge installed yet, but the DB row still carries the old
        // node's healthy observation, so without this guard the new node
        // would skip the row until the freshness window expires (~60 s of
        // 502s). Closed rows keep the simple `apply_state != 'applied'`
        // filter (no in-VM state to recover when desired closed).
        //
        // The freshness window matters because the in-VM
        // `LoopbackBridgeManager` is process-local: if `spaced-guest-svc`
        // restarts and forgets its authorized port set while the DB row
        // still says applied/healthy on this node, the next re-apply
        // detects the generation change and recovers. 60 s is a reasonable
        // upper bound on how long a 502 could persist in that scenario.
        let exposure_rows = pplx_space_sandbox_store::port_exposures::to_apply_on_node(
            &self.db,
            &sandbox_ids,
            origin.id,
        )
        .await
        .map_err(|err| Status::internal(format!("query sandbox port exposures: {err}")))?;

        let mut exposures_by_sandbox =
            std::collections::BTreeMap::<SandboxId, Vec<SandboxPortExposureDesiredState>>::new();
        for row in exposure_rows {
            exposures_by_sandbox
                .entry(row.sandbox_id)
                .or_default()
                .push(SandboxPortExposureDesiredState {
                    protocol: port_protocol_to_proto(&row.protocol) as i32,
                    guest_port: db_guest_port_to_proto(row.guest_port),
                    desired_state: port_desired_state_to_proto(&row.desired_state) as i32,
                });
        }

        let mut by_id = std::collections::BTreeMap::new();
        for row in rows {
            by_id.insert(row.sandbox_id, row);
        }

        let requested_count = sandbox_ids.len();
        let mut deleted_sandbox_ids = Vec::new();
        let mut assigned_elsewhere_count = 0_usize;
        let sandboxes = sandbox_ids
            .into_iter()
            .filter_map(|sandbox_id| {
                let row = match by_id.get(&sandbox_id) {
                    Some(row) => row,
                    None => {
                        if !pool_reserved.contains(&sandbox_id) {
                            deleted_sandbox_ids.push(sandbox_id);
                        }
                        return None;
                    }
                };
                if !row.assigned_here {
                    assigned_elsewhere_count += 1;
                    return None;
                }
                let guest_config = row.guest_config.as_ref().and_then(|config| {
                    serde_json::to_string(config).ok().map(|config_json| {
                        pplx_space_node_api_client::proto::GuestConfigDesiredState {
                            generation: u64::try_from(row.guest_config_generation).unwrap_or(0),
                            config_json,
                        }
                    })
                });
                Some(SandboxDesiredState {
                    sandbox_id: sandbox_id.to_string(),
                    snapshots_enabled_desired: row.snapshots_enabled_desired.unwrap_or_default(),
                    port_exposures: exposures_by_sandbox.remove(&sandbox_id).unwrap_or_default(),
                    auto_lifecycle: row
                        .auto_lifecycle_json
                        .as_ref()
                        .map(common_auto_lifecycle_to_proto),
                    guest_config,
                })
            })
            .collect::<Vec<_>>();

        let suppress_threshold = deleted_partition_suppress_threshold(requested_count);
        let deleted_count = deleted_sandbox_ids.len();
        let should_suppress = deleted_partition_should_suppress(deleted_count, requested_count);
        crate::metrics::reconcile::sandbox_desired_state_deleted_reported(
            &origin.display_id,
            deleted_count as u64,
        );
        if !deleted_partition_enabled() {
            deleted_sandbox_ids.clear();
        } else if should_suppress {
            tracing::error!(
                node_id = %origin.display_id,
                requested_sandbox_count = requested_count,
                deleted_sandbox_count = deleted_count,
                suppress_threshold,
                "implausibly many requested sandbox ids have no cluster row; suppressing the \
                 deleted partition — investigate database staleness or misrouting before \
                 re-enabling cluster-deleted eviction"
            );
            crate::metrics::reconcile::sandbox_desired_state_deleted_suppressed();
            deleted_sandbox_ids.clear();
        } else if !deleted_sandbox_ids.is_empty() {
            let sample_sandbox_ids = deleted_sandbox_ids
                .iter()
                .take(5)
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            tracing::debug!(
                node_id = %origin.display_id,
                requested_sandbox_count = requested_count,
                matched_sandbox_count = sandboxes.len(),
                assigned_elsewhere_sandbox_count = assigned_elsewhere_count,
                deleted_sandbox_count = deleted_count,
                sample_sandbox_ids = ?sample_sandbox_ids,
                "node holds local state for cluster-deleted sandboxes"
            );
        }

        Ok(Response::new(GetNodeSandboxDesiredStateResponse {
            sandboxes,
            deleted_sandbox_ids: deleted_sandbox_ids
                .iter()
                .map(ToString::to_string)
                .collect(),
        }))
    }

    async fn resolve_data_plane_session_route(
        &self,
        request: Request<ResolveDataPlaneSessionRouteRequest>,
    ) -> Result<Response<ResolveDataPlaneSessionRouteResponse>, Status> {
        let budget = request
            .metadata()
            .get("grpc-timeout")
            .and_then(|value| value.to_str().ok())
            .and_then(pplx_space_durations::parse_grpc_timeout)
            .unwrap_or(pplx_space_ingress_admission::preparation_timeout())
            .min(pplx_space_ingress_admission::preparation_timeout());
        let refresh_authority = request
            .extensions()
            .get::<pplx_space_rpc_auth::NodeApiAuthenticatedCaller>()
            .map(
                pplx_space_rpc_auth::NodeApiAuthenticatedCaller::data_plane_session_refresh_authority,
            );
        let response = tokio::time::timeout(
            budget,
            data_plane_sessions::resolve_session_route(
                budget,
                self.ingress_activation.as_deref(),
                self.session_route_started_recovery.as_deref(),
                &self.db,
                self.route_ed25519_authority.as_deref(),
                refresh_authority,
                request.into_inner(),
            ),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("ingress preparation deadline exceeded"))??;
        Ok(Response::new(response))
    }

    async fn bind_data_plane_session_process(
        &self,
        request: Request<BindDataPlaneSessionProcessRequest>,
    ) -> Result<Response<BindDataPlaneSessionProcessResponse>, Status> {
        let response =
            data_plane_sessions::bind_session_process(&self.db, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn record_data_plane_session_process_exited(
        &self,
        request: Request<RecordDataPlaneSessionProcessExitedRequest>,
    ) -> Result<Response<RecordDataPlaneSessionProcessExitedResponse>, Status> {
        let response =
            data_plane_sessions::record_session_process_exited(&self.db, request.into_inner())
                .await?;
        Ok(Response::new(response))
    }

    async fn record_data_plane_session_reconnect(
        &self,
        request: Request<RecordDataPlaneSessionReconnectRequest>,
    ) -> Result<Response<RecordDataPlaneSessionReconnectResponse>, Status> {
        let response =
            data_plane_sessions::record_session_reconnect(&self.db, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_data_plane_session_revocation_state(
        &self,
        request: Request<GetDataPlaneSessionRevocationStateRequest>,
    ) -> Result<Response<GetDataPlaneSessionRevocationStateResponse>, Status> {
        let response =
            data_plane_sessions::revocation_state_for_session(&self.db, request.into_inner())
                .await?;
        Ok(Response::new(response))
    }

    async fn unstable_resolve_sandbox_service_route(
        &self,
        request: Request<UnstableResolveSandboxServiceRouteRequest>,
    ) -> Result<Response<UnstableResolveSandboxServiceRouteResponse>, Status> {
        let budget = request
            .metadata()
            .get("grpc-timeout")
            .and_then(|value| value.to_str().ok())
            .and_then(pplx_space_durations::parse_grpc_timeout)
            .unwrap_or(pplx_space_ingress_admission::preparation_timeout())
            .min(pplx_space_ingress_admission::preparation_timeout());
        let response = tokio::time::timeout(
            budget,
            data_plane_sessions::unstable_resolve_sandbox_service_route(
                budget,
                self.ingress_activation.as_deref(),
                &self.db,
                self.route_ed25519_authority.as_deref(),
                &self.ecw_credential_keyring,
                request.into_inner(),
            ),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("ingress preparation deadline exceeded"))??;
        Ok(Response::new(response))
    }

    async fn unstable_reset_sandbox_service_route(
        &self,
        request: Request<UnstableResetSandboxServiceRouteRequest>,
    ) -> Result<Response<UnstableResetSandboxServiceRouteResponse>, Status> {
        let response =
            data_plane_sessions::reset_sandbox_service_route(&self.db, request.into_inner())
                .await?;
        Ok(Response::new(response))
    }

    async fn get_data_plane_org_revocation_epoch(
        &self,
        request: Request<GetDataPlaneOrgRevocationEpochRequest>,
    ) -> Result<Response<GetDataPlaneOrgRevocationEpochResponse>, Status> {
        let response =
            data_plane_sessions::org_revocation_epoch(&self.db, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_sandbox_runtime_access(
        &self,
        request: Request<GetSandboxRuntimeAccessRequest>,
    ) -> Result<Response<GetSandboxRuntimeAccessResponse>, Status> {
        let response =
            data_plane_sessions::sandbox_runtime_access(&self.db, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn claim_node_reconcile_refs(
        &self,
        request: Request<ClaimNodeReconcileRefsRequest>,
    ) -> Result<Response<ClaimNodeReconcileRefsResponse>, Status> {
        let role_hint = optional_db_role_from_proto(request.get_ref().role)?;
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, role_hint)
            .await?;
        let request = request.into_inner();
        let limit = if request.limit == 0 {
            NODE_RECONCILE_CLAIM_DEFAULT_LIMIT
        } else {
            i64::from(request.limit.min(NODE_RECONCILE_CLAIM_DEFAULT_LIMIT as u32))
        };

        let claim_token = format!("{}-{}", origin.id, Uuid::now_v7());
        let rows = ref_claims::claim_node_refs(
            &self.db,
            origin.id,
            limit,
            NODE_RECONCILE_CLAIM_STALE_SECS,
            &claim_token,
        )
        .await
        .map_err(|err| Status::internal(format!("claim node reconcile refs: {err}")))?;

        let origin_traceparents = claimed_origin_traceparents(&rows);
        let refs = rows
            .into_iter()
            .map(|row| {
                queued_facet_ref_to_proto(QueuedFacetRefRow {
                    facet: row.facet,
                    element: row.element,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Response::new(ClaimNodeReconcileRefsResponse {
            refs,
            claim_token,
            origin_traceparents,
        }))
    }

    async fn complete_node_reconcile_refs(
        &self,
        request: Request<CompleteNodeReconcileRefsRequest>,
    ) -> Result<Response<CompleteNodeReconcileRefsResponse>, Status> {
        let role_hint = optional_db_role_from_proto(request.get_ref().role)?;
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, role_hint)
            .await?;
        let request = request.into_inner();
        let claim_token = trimmed_required(&request.claim_token, "claim_token")?;

        let mut tx = self
            .db
            .begin()
            .await
            .map_err(|err| Status::internal(format!("begin reconcile completion: {err}")))?;

        let mut succeeded = 0_u64;
        for reference in request.succeeded {
            let reference = proto_facet_ref_to_storage(reference)?;
            let completed = ref_claims::complete_claimed_ref(
                &mut tx,
                origin.id,
                &reference.facet,
                reference.element.as_deref(),
                &claim_token,
            )
            .await
            .map_err(|err| Status::internal(format!("complete reconcile success: {err}")))?;
            succeeded = succeeded.saturating_add(completed);
            if completed != 0 {
                clear_facet_apply_failed_condition(&mut tx, origin.id, &reference).await?;
            }

            ref_claims::release_claimed_ref(
                &mut tx,
                origin.id,
                &reference.facet,
                reference.element.as_deref(),
                &claim_token,
            )
            .await
            .map_err(|err| Status::internal(format!("release refreshed reconcile ref: {err}")))?;
        }

        let mut failed = 0_u64;
        for failure in request.failed {
            let Some(reference) = failure.r#ref else {
                continue;
            };
            let reference = proto_facet_ref_to_storage(reference)?;
            let error = optional_trimmed(Some(&failure.error)).unwrap_or_else(|| {
                "node-ctl reconciliation failed without an error message".to_string()
            });
            let facet_for_metrics = reference.facet.clone();
            let attempts = pplx_space_cluster_trigger_queue::claimed_ref_attempts(
                &mut tx,
                origin.id,
                &reference.facet,
                reference.element.as_deref(),
                &claim_token,
            )
            .await
            .map_err(|err| Status::internal(format!("read reconcile retry count: {err}")))?
            .unwrap_or(0);
            let next_attempt = attempts.saturating_add(1);
            let transitioned = if next_attempt >= NODE_RECONCILE_MAX_ATTEMPTS {
                ref_claims::dead_letter_claimed_ref(
                    &mut tx,
                    origin.id,
                    &reference.facet,
                    reference.element.as_deref(),
                    &claim_token,
                    &error,
                )
                .await
            } else {
                let delay_secs = reconcile_retry_delay_secs(attempts);
                ref_claims::retry_claimed_ref(
                    &mut tx,
                    origin.id,
                    &reference.facet,
                    reference.element.as_deref(),
                    &claim_token,
                    &error,
                    delay_secs,
                )
                .await
            }
            .map_err(|err| Status::internal(format!("complete reconcile failure: {err}")))?;
            if next_attempt >= NODE_RECONCILE_MAX_ATTEMPTS && transitioned != 0 {
                pplx_space_reconcile_metrics::queue_dead_letter(&facet_for_metrics);
            }
            if transitioned != 0 {
                record_facet_apply_failed_condition(&mut tx, origin.id, &reference, &error).await?;
            }
            failed = failed.saturating_add(transitioned);

            ref_claims::release_claimed_ref(
                &mut tx,
                origin.id,
                &reference.facet,
                reference.element.as_deref(),
                &claim_token,
            )
            .await
            .map_err(|err| Status::internal(format!("release refreshed failed ref: {err}")))?;
        }

        // The node didn't get to these: due again at once, no attempt counted.
        let released = request
            .released
            .into_iter()
            .map(proto_facet_ref_to_storage)
            .collect::<Result<Vec<_>, _>>()?;
        let released = released
            .iter()
            .map(|reference| (reference.facet.as_str(), reference.element.as_deref()))
            .collect::<Vec<_>>();
        ref_claims::release_claimed_refs(&mut tx, origin.id, &released, &claim_token)
            .await
            .map_err(|err| Status::internal(format!("release unattempted refs: {err}")))?;

        tx.commit()
            .await
            .map_err(|err| Status::internal(format!("commit reconcile completion: {err}")))?;

        Ok(Response::new(CompleteNodeReconcileRefsResponse {
            succeeded,
            failed,
        }))
    }

    async fn publish_sandbox_port_exposure_states(
        &self,
        request: Request<PublishSandboxPortExposureStatesRequest>,
    ) -> Result<Response<PublishSandboxPortExposureStatesResponse>, Status> {
        let role_hint =
            db_role_from_proto_or_default(request.get_ref().role, SpaceNodeRole::Worker)?;
        if role_hint != SpaceNodeRole::Worker && role_hint != SpaceNodeRole::Builder {
            return Err(Status::invalid_argument(
                "sandbox port exposure state can only be published by worker or builder nodes",
            ));
        }
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, Some(role_hint))
            .await?;
        let request = request.into_inner();
        let states = parse_port_exposure_apply_states(request.states)?;
        if states.is_empty() {
            return Ok(Response::new(PublishSandboxPortExposureStatesResponse {
                accepted: 0,
                errors: Vec::new(),
            }));
        }

        let reports = states
            .iter()
            .map(
                |state| pplx_space_sandbox_store::port_exposures::ApplyStateReport {
                    sandbox_id: state.sandbox_id,
                    protocol: state.protocol.as_str(),
                    guest_port: i32::from(state.guest_port),
                    apply_state: state.apply_state.as_str(),
                    error: state.error.as_deref(),
                    bridge_status: state.bridge_status.as_deref(),
                    service_generation: state.service_generation.as_deref(),
                },
            )
            .collect::<Vec<_>>();

        let missed = pplx_space_sandbox_store::port_exposures::record_apply_states(
            &self.db, origin.id, &reports,
        )
        .await
        .map_err(|err| Status::internal(format!("update sandbox port exposure states: {err}")))?;

        let accepted = usize_to_u64(states.len().saturating_sub(missed.len()));
        let errors = missed
            .into_iter()
            .map(|row| SandboxPortExposureApplyStateError {
                sandbox_id: row.sandbox_id.to_string(),
                protocol: port_protocol_to_proto(&row.protocol) as i32,
                guest_port: db_guest_port_to_proto(row.guest_port),
                error: "sandbox port exposure not found or not assigned to this node".to_string(),
            })
            .collect();

        Ok(Response::new(PublishSandboxPortExposureStatesResponse {
            accepted,
            errors,
        }))
    }

    async fn publish_sandbox_guest_config_states(
        &self,
        request: Request<pplx_space_node_api_client::proto::PublishSandboxGuestConfigStatesRequest>,
    ) -> Result<
        Response<pplx_space_node_api_client::proto::PublishSandboxGuestConfigStatesResponse>,
        Status,
    > {
        use pplx_space_guest_config::ApplyState;
        use pplx_space_node_api_client::proto::{
            GuestConfigApplyStateKind, PublishSandboxGuestConfigStatesResponse,
            SandboxGuestConfigApplyStateError,
        };

        let role_hint =
            db_role_from_proto_or_default(request.get_ref().role, SpaceNodeRole::Worker)?;
        if role_hint != SpaceNodeRole::Worker && role_hint != SpaceNodeRole::Builder {
            return Err(Status::invalid_argument(
                "sandbox guest config state can only be published by worker or builder nodes",
            ));
        }
        let origin = self
            .authenticated_origin_node_id(&request, &request.get_ref().node_id, Some(role_hint))
            .await?;
        let request = request.into_inner();
        if request.states.is_empty() {
            return Ok(Response::new(PublishSandboxGuestConfigStatesResponse {
                accepted: 0,
                errors: Vec::new(),
            }));
        }

        let mut parsed = Vec::with_capacity(request.states.len());
        let mut seen_sandbox_ids = std::collections::HashSet::with_capacity(request.states.len());
        let mut rejected_errors = Vec::new();
        for item in request.states {
            let sandbox_id =
                SandboxId::from_uuid(parse_uuid_field(&item.sandbox_id, "sandbox_id")?);
            if !seen_sandbox_ids.insert(sandbox_id) {
                return Err(Status::invalid_argument(format!(
                    "duplicate sandbox_id {sandbox_id} in guest_config state batch"
                )));
            }
            let applied_generation = i64::try_from(item.applied_generation).map_err(|_| {
                Status::invalid_argument("applied_generation exceeds signed 64-bit range")
            })?;
            let attempted_raw = if item.attempted_generation == 0 {
                item.applied_generation
            } else {
                item.attempted_generation
            };
            let attempted_generation = i64::try_from(attempted_raw).map_err(|_| {
                Status::invalid_argument("attempted_generation exceeds signed 64-bit range")
            })?;
            let apply_state = match GuestConfigApplyStateKind::try_from(item.apply_state)
                .unwrap_or(GuestConfigApplyStateKind::Unspecified)
            {
                GuestConfigApplyStateKind::Pending => ApplyState::Pending,
                GuestConfigApplyStateKind::Applied => ApplyState::Applied,
                GuestConfigApplyStateKind::Failed => ApplyState::Failed,
                GuestConfigApplyStateKind::NotApplicable => ApplyState::NotApplicable,
                GuestConfigApplyStateKind::PendingRestart => ApplyState::PendingRestart,
                GuestConfigApplyStateKind::Unspecified => {
                    return Err(Status::invalid_argument(
                        "guest_config apply_state must not be unspecified",
                    ));
                }
            };
            if apply_state == ApplyState::Applied && applied_generation != attempted_generation {
                return Err(Status::invalid_argument(
                    "guest_config Applied report requires applied_generation == attempted_generation",
                ));
            }
            let guest_capabilities = item
                .guest_capabilities_json
                .as_deref()
                .map(|raw| {
                    serde_json::from_str::<pplx_space_guest_config::ObservedGuestCapabilities>(raw)
                        .map_err(|err| {
                            Status::invalid_argument(format!(
                                "invalid guest_capabilities_json for sandbox {sandbox_id}: {err}"
                            ))
                        })
                })
                .transpose()?;
            if let Some(caps) = &guest_capabilities {
                // The store pins the fingerprint, so the key it stands for must
                // be the one clients are given. One bad report must not fail
                // the other sandboxes in the batch.
                if !ssh_host_key_matches_fingerprint(caps) {
                    tracing::warn!(%sandbox_id, "rejecting inconsistent sandbox ssh host key report");
                    rejected_errors.push(SandboxGuestConfigApplyStateError {
                        sandbox_id: sandbox_id.to_string(),
                        error: "ssh host key does not match its fingerprint".to_string(),
                    });
                    continue;
                }
            }
            parsed.push((
                sandbox_id,
                attempted_generation,
                applied_generation,
                apply_state,
                item.error,
                item.service_generation,
                guest_capabilities,
            ));
        }

        let reports = parsed
            .iter()
            .map(
                |(
                    sandbox_id,
                    attempted_generation,
                    applied_generation,
                    apply_state,
                    error,
                    service_generation,
                    guest_capabilities,
                )| {
                    pplx_space_sandbox_store::guest_config::GuestConfigApplyReport {
                        sandbox_id: *sandbox_id,
                        attempted_generation: *attempted_generation,
                        applied_generation: *applied_generation,
                        apply_state: *apply_state,
                        error: error.as_deref(),
                        service_generation: service_generation.as_deref(),
                        guest_capabilities: guest_capabilities.as_ref(),
                    }
                },
            )
            .collect::<Vec<_>>();

        let missed = pplx_space_sandbox_store::guest_config::record_apply_states(
            &self.db, origin.id, &reports,
        )
        .await
        .map_err(|err| Status::internal(format!("update sandbox guest config states: {err}")))?;

        let accepted = usize_to_u64(parsed.len().saturating_sub(missed.len()));
        let mut errors = rejected_errors;
        errors.extend(
            missed
                .into_iter()
                .map(|sandbox_id| SandboxGuestConfigApplyStateError {
                    sandbox_id: sandbox_id.to_string(),
                    error: "sandbox not found, not assigned to this node, stale generation, or changed ssh host key"
                        .to_string(),
                }),
        );

        Ok(Response::new(PublishSandboxGuestConfigStatesResponse {
            accepted,
            errors,
        }))
    }

    async fn publish_node_state(
        &self,
        request: Request<PublishNodeStateRequest>,
    ) -> Result<Response<PublishNodeStateResponse>, Status> {
        ClusterApiService::publish_node_state(self, request).await
    }

    async fn begin_artifact_backup(
        &self,
        request: Request<BeginArtifactBackupRequest>,
    ) -> Result<Response<BeginArtifactBackupResponse>, Status> {
        ClusterApiService::begin_artifact_backup(self, request).await
    }

    async fn finalize_artifact_backup(
        &self,
        request: Request<FinalizeArtifactBackupRequest>,
    ) -> Result<Response<FinalizeArtifactBackupResponse>, Status> {
        ClusterApiService::finalize_artifact_backup(self, request).await
    }

    async fn report_saved_state_ended(
        &self,
        _request: Request<pplx_space_node_api_client::proto::SavedStateEndedReport>,
    ) -> Result<Response<pplx_space_node_api_client::proto::SavedStateEndedAnswer>, Status> {
        Err(Status::unimplemented(
            "report_saved_state_ended is not implemented yet",
        ))
    }

    async fn report_volumes_saved(
        &self,
        request: Request<pplx_space_node_api_client::proto::VolumesSavedReport>,
    ) -> Result<Response<pplx_space_node_api_client::proto::VolumesSavedAnswer>, Status> {
        // The server computes where a new layer lives, so a node that names a
        // place is refused. A merged layer keeps the key the node recorded.
        if request
            .get_ref()
            .volumes
            .iter()
            .flat_map(|volume| &volume.new_layers)
            .any(|layer| !layer.s3_bucket.is_empty() || !layer.s3_key.is_empty())
        {
            return Err(Status::invalid_argument(
                "VolumesSavedReport.new_layers.s3_bucket and s3_key must be empty from a node",
            ));
        }
        Err(Status::unimplemented(
            "report_volumes_saved is not implemented yet",
        ))
    }

    async fn check_before_seal(
        &self,
        _request: Request<pplx_space_node_api_client::proto::CheckBeforeSealRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::CheckBeforeSealResponse>, Status> {
        Err(Status::unimplemented(
            "check_before_seal is not implemented yet",
        ))
    }

    async fn attach_sandbox_volumes_for_start(
        &self,
        _request: Request<pplx_space_node_api_client::proto::AttachSandboxVolumesForStartRequest>,
    ) -> Result<
        Response<pplx_space_node_api_client::proto::AttachSandboxVolumesForStartResponse>,
        Status,
    > {
        Err(Status::unimplemented(
            "attach_sandbox_volumes_for_start is not implemented yet",
        ))
    }

    async fn report_volume_mounts(
        &self,
        _request: Request<pplx_space_node_api_client::proto::ReportVolumeMountsRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::ReportVolumeMountsResponse>, Status>
    {
        Err(Status::unimplemented(
            "report_volume_mounts is not implemented yet",
        ))
    }

    async fn may_use_merged_layer(
        &self,
        _request: Request<pplx_space_node_api_client::proto::MayUseMergedLayerRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::MayUseMergedLayerResponse>, Status>
    {
        Err(Status::unimplemented(
            "may_use_merged_layer is not implemented yet",
        ))
    }

    async fn register_merged_layer(
        &self,
        _request: Request<pplx_space_node_api_client::proto::RegisterMergedLayerRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::RegisterMergedLayerResponse>, Status>
    {
        Err(Status::unimplemented(
            "register_merged_layer is not implemented yet",
        ))
    }

    async fn clear_merged_layer(
        &self,
        _request: Request<pplx_space_node_api_client::proto::ClearMergedLayerRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::ClearMergedLayerResponse>, Status> {
        Err(Status::unimplemented(
            "clear_merged_layer is not implemented yet",
        ))
    }

    async fn report_layer_backed_up(
        &self,
        _request: Request<pplx_space_node_api_client::proto::LayerBackedUpReport>,
    ) -> Result<Response<pplx_space_node_api_client::proto::LayerBackedUpAnswer>, Status> {
        Err(Status::unimplemented(
            "report_layer_backed_up is not implemented yet",
        ))
    }

    async fn list_layers_to_back_up(
        &self,
        _request: Request<pplx_space_node_api_client::proto::ListLayersToBackUpRequest>,
    ) -> Result<Response<pplx_space_node_api_client::proto::ListLayersToBackUpResponse>, Status>
    {
        Err(Status::unimplemented(
            "list_layers_to_back_up is not implemented yet",
        ))
    }

    async fn touch_artifact_backup(
        &self,
        request: Request<TouchArtifactBackupRequest>,
    ) -> Result<Response<TouchArtifactBackupResponse>, Status> {
        ClusterApiService::touch_artifact_backup(self, request).await
    }

    async fn get_artifact_backup_location(
        &self,
        request: Request<GetArtifactBackupLocationRequest>,
    ) -> Result<Response<GetArtifactBackupLocationResponse>, Status> {
        ClusterApiService::get_artifact_backup_location(self, request).await
    }

    async fn get_quarantine_recovery_plan(
        &self,
        request: Request<GetQuarantineRecoveryPlanRequest>,
    ) -> Result<Response<GetQuarantineRecoveryPlanResponse>, Status> {
        ClusterApiService::get_quarantine_recovery_plan(self, request).await
    }

    async fn get_sandbox_snapshot_storage_uri(
        &self,
        request: Request<GetSandboxSnapshotStorageUriRequest>,
    ) -> Result<Response<GetSandboxSnapshotStorageUriResponse>, Status> {
        ClusterApiService::get_sandbox_snapshot_storage_uri(self, request).await
    }

    async fn get_suspend_snapshot_location(
        &self,
        request: Request<GetSuspendSnapshotLocationRequest>,
    ) -> Result<Response<GetSuspendSnapshotLocationResponse>, Status> {
        ClusterApiService::get_suspend_snapshot_location(self, request).await
    }

    async fn get_execution_currency(
        &self,
        request: Request<crate::proto::GetExecutionCurrencyRequest>,
    ) -> Result<Response<crate::proto::GetExecutionCurrencyResponse>, Status> {
        ClusterApiService::get_execution_currency(self, request).await
    }

    async fn fetch_firewall_rules(
        &self,
        request: Request<crate::proto::FetchFirewallRulesRequest>,
    ) -> Result<Response<crate::proto::FetchFirewallRulesResponse>, Status> {
        ClusterApiService::fetch_firewall_rules(self, request).await
    }

    async fn report_firewall_rules(
        &self,
        request: Request<crate::proto::ReportFirewallRulesRequest>,
    ) -> Result<Response<crate::proto::ReportFirewallRulesResponse>, Status> {
        ClusterApiService::report_firewall_rules(self, request).await
    }
}

/// The node cache partition a release's stored binding puts its build in:
/// `None` for the legacy partition, which holds unbound builds and builds bound
/// to the initial environment, or the environment otherwise. Compared as the
/// stored text, so a binding that doesn't parse is its own partition.
fn release_cache_partition(environment: Option<&str>) -> Option<&str> {
    environment.filter(|environment| {
        *environment
            != pplx_space_execution_catalog::catalog::initial_environment_reference().to_string()
    })
}

/// The spelling template-manager keys its cached builds, release pins and GC
/// protections on: a bare digest gains its `sha256:` prefix, as the
/// manager's pull records it. The latest listing and the warm-pool set name
/// one release per digest, which can be the bare spelling's, so returning
/// `template_releases.hash` as stored would leave that build unpinned and
/// unprotected on the node. A value that doesn't parse goes out as stored.
fn cached_build_hash(hash: String) -> String {
    hash.parse::<pplx_space_content_digest::ContentHash>()
        .map_or(hash, |parsed| parsed.to_string())
}

/// Whether a reported SSH host key and fingerprint describe the same Ed25519
/// key. Both may be absent, but not one without the other. The first one stored
/// stays, so a key no client could use must not get there.
fn ssh_host_key_matches_fingerprint(
    caps: &pplx_space_guest_config::ObservedGuestCapabilities,
) -> bool {
    use base64::Engine as _;
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
    use sha2::Digest as _;

    /// RFC 8709: the key type and the length of the 32 bytes that follow.
    const ED25519_PREFIX: &[u8] = b"\0\0\0\x0bssh-ed25519\0\0\0\x20";

    match (&caps.ssh_host_key_public, &caps.ssh_host_key_fingerprint) {
        (None, None) => true,
        (Some(public), Some(fingerprint)) => public
            .strip_prefix("ssh-ed25519 ")
            .and_then(|blob| STANDARD.decode(blob).ok())
            .filter(|blob| blob.len() == ED25519_PREFIX.len() + 32)
            .filter(|blob| blob.starts_with(ED25519_PREFIX))
            .is_some_and(|blob| {
                let digest = STANDARD_NO_PAD.encode(sha2::Sha256::digest(blob));
                fingerprint.strip_prefix("SHA256:") == Some(digest.as_str())
            }),
        _ => false,
    }
}
