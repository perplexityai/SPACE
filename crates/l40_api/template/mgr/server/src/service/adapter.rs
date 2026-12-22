use super::*;

#[tonic::async_trait]
impl TemplateManager for TemplateManagerService {
    async fn create_pool(
        &self,
        request: Request<CreatePoolRequest>,
    ) -> Result<Response<CreatePoolResponse>, Status> {
        TemplateManagerService::create_pool(self, request).await
    }

    async fn delete_pool(
        &self,
        request: Request<DeletePoolRequest>,
    ) -> Result<Response<DeletePoolResponse>, Status> {
        TemplateManagerService::delete_pool(self, request).await
    }

    async fn pool_status(
        &self,
        request: Request<PoolStatusRequest>,
    ) -> Result<Response<PoolStatusResponse>, Status> {
        TemplateManagerService::pool_status(self, request).await
    }

    async fn delete_template(
        &self,
        request: Request<DeleteTemplateRequest>,
    ) -> Result<Response<DeleteTemplateResponse>, Status> {
        let service = self.clone();
        run_to_completion("delete_template", async move {
            TemplateManagerService::delete_template(&service, request).await
        })
        .await
    }

    async fn delete_idle_template(
        &self,
        request: Request<crate::proto::DeleteIdleTemplateRequest>,
    ) -> Result<Response<crate::proto::DeleteIdleTemplateResponse>, Status> {
        TemplateManagerService::delete_idle_template(self, request).await
    }

    async fn list_templates(
        &self,
        request: Request<ListTemplatesRequest>,
    ) -> Result<Response<ListTemplatesResponse>, Status> {
        TemplateManagerService::list_templates(self, request).await
    }

    async fn register_template(
        &self,
        request: Request<RegisterTemplateRequest>,
    ) -> Result<Response<RegisterTemplateResponse>, Status> {
        let service = self.clone();
        run_to_completion("register_template", async move {
            TemplateManagerService::register_template(&service, request).await
        })
        .await
    }

    type ExportTemplateStream = TemplateExportStream;

    async fn export_template(
        &self,
        request: Request<ExportTemplateRequest>,
    ) -> Result<Response<Self::ExportTemplateStream>, Status> {
        TemplateManagerService::export_template(self, request).await
    }

    async fn import_template(
        &self,
        request: Request<tonic::Streaming<crate::proto::ImportTemplateRequest>>,
    ) -> Result<Response<crate::proto::ImportTemplateResponse>, Status> {
        let service = self.clone();
        run_to_completion("import_template", async move {
            TemplateManagerService::import_template(&service, request).await
        })
        .await
    }

    async fn get_template(
        &self,
        request: Request<crate::proto::GetTemplateRequest>,
    ) -> Result<Response<crate::proto::GetTemplateResponse>, Status> {
        TemplateManagerService::get_template(self, request).await
    }

    async fn get_template_network_policy(
        &self,
        request: Request<crate::proto::GetTemplateNetworkPolicyRequest>,
    ) -> Result<Response<crate::proto::GetTemplateNetworkPolicyResponse>, Status> {
        TemplateManagerService::get_template_network_policy(self, request).await
    }

    async fn update_template_settings(
        &self,
        request: Request<UpdateTemplateSettingsRequest>,
    ) -> Result<Response<UpdateTemplateSettingsResponse>, Status> {
        TemplateManagerService::update_template_settings(self, request).await
    }

    async fn update_template_snapshot_policy(
        &self,
        request: Request<UpdateTemplateSnapshotPolicyRequest>,
    ) -> Result<Response<UpdateTemplateSnapshotPolicyResponse>, Status> {
        TemplateManagerService::update_template_snapshot_policy(self, request).await
    }

    async fn delete_template_build(
        &self,
        request: Request<crate::proto::DeleteTemplateBuildRequest>,
    ) -> Result<Response<crate::proto::DeleteTemplateBuildResponse>, Status> {
        let service = self.clone();
        run_to_completion("delete_template_build", async move {
            TemplateManagerService::delete_template_build(&service, request).await
        })
        .await
    }

    async fn get_capabilities(
        &self,
        request: Request<crate::proto::GetCapabilitiesRequest>,
    ) -> Result<Response<crate::proto::GetCapabilitiesResponse>, Status> {
        self.authorize_peer(&request, "GetCapabilities", ALLOW_TEMPLATE_OBSERVER)?;
        Ok(Response::new(crate::proto::GetCapabilitiesResponse {
            // `probe_release_partition` (`volume.rs`) reads a twin's own
            // metadata.json and binds the shared manifest to it.
            reads_twin_metadata: true,
        }))
    }
}

/// Run an RPC that holds a template build's claim as its own task, so a
/// caller that cancels or times out can't drop the claim while the blocking
/// disk or DB work it guards keeps running.
async fn run_to_completion<T: Send + 'static>(
    operation: &'static str,
    rpc: impl std::future::Future<Output = Result<T, Status>> + Send + 'static,
) -> Result<T, Status> {
    use tracing::Instrument as _;
    tokio::spawn(rpc.in_current_span())
        .await
        .map_err(|error| Status::internal(format!("{operation} task: {error}")))?
}
