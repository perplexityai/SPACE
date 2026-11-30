//! Node template-write annotation reconciliation for warm-pool releases.

use k8s_openapi::api::core::v1::Node;
use kube::{
    Api,
    api::{ListParams, Patch, PatchParams},
};
use pplx_space_cluster_pool::PoolConfig;
use pplx_space_sandbox_pod::{
    SandboxPodConfigValues, TEMPLATE_PRESENT_LABEL_VALUE, TemplateEnvironmentWrite,
    template_presence_label_key_for, template_write_annotation_key_for,
};
use pplx_space_template_model::{TemplateArtifactDigest, TemplateReference};

use super::{PoolEnvironmentRead, ReconcileSummary, Reconciler, TimedIoError, WarmPoolError};

impl Reconciler {
    /// Ask every sandbox node lacking the config's build to write it: the
    /// build bound to `required`, the environment the pods require, or the
    /// digest in any partition.
    pub(super) async fn ensure_template_write_annotations(
        &self,
        config: &PoolConfig,
        required: Option<pplx_space_execution_spec::EnvironmentReference>,
    ) -> Result<TemplateWriteAnnotationSummary, WarmPoolError> {
        let nodes: Api<Node> = Api::all(self.kube.clone());
        let list_params = template_write_node_list_params(&self.pod_config);
        let node_list = nodes.list(&list_params);
        let node_list = self
            .timed_k8s("template-write-node-list", node_list)
            .await?;
        let target = template_write_target(config, required);
        let mut patched = 0;
        let mut failed = 0;

        for node in node_list {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let Some(node_name) = node.metadata.name.as_deref() else {
                continue;
            };
            if !needs_template_write_annotation(&node, &self.pod_config, &target) {
                continue;
            }

            match self
                .timed_k8s(
                    "template-write-node-patch",
                    nodes.patch(
                        node_name,
                        &template_write_annotation_patch_params(),
                        &Patch::Merge(template_write_annotation_patch(
                            &target.annotation_key,
                            &target.annotation_value,
                        )),
                    ),
                )
                .await
            {
                Ok(_) => patched += 1,
                Err(TimedIoError::Shutdown) => return Err(WarmPoolError::Shutdown),
                Err(err) => {
                    failed += 1;
                    tracing::warn!(
                        node = %node_name,
                        annotation = %target.annotation_key,
                        template = %config.template_name,
                        template_release_id = %config.template_release_id,
                        error = %err,
                        "template write annotation patch failed"
                    );
                }
            }
        }

        Ok(TemplateWriteAnnotationSummary { patched, failed })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct TemplateWriteAnnotationSummary {
    patched: usize,
    failed: usize,
}

pub(super) fn template_write_annotation_result(
    config: &PoolConfig,
    result: Result<TemplateWriteAnnotationSummary, WarmPoolError>,
) -> ReconcileSummary {
    match result {
        Ok(annotation_summary) => ReconcileSummary {
            template_write_annotations: annotation_summary.patched,
            failed_required_operations: annotation_summary.failed,
            ..Default::default()
        },
        Err(err) => {
            tracing::warn!(
                config_id = %config.id,
                template_release_id = %config.template_release_id,
                template = %config.template_name,
                error = %err,
                "failed to ensure warm pool template write annotations"
            );
            ReconcileSummary {
                failed_required_operations: 1,
                ..Default::default()
            }
        }
    }
}

pub(super) fn template_write_request(config: &PoolConfig) -> TemplateReference {
    TemplateReference::with_artifact_digest(
        config.template_name.clone(),
        TemplateArtifactDigest::from(config.content_hash),
    )
}

/// The environment the config's pods require, from the gate-on read of their
/// environment: they then run only on a node holding that environment's
/// build, so that's the build a node is asked to write. `None` for unbound
/// work, and for a failed read, which is logged and asks for the
/// environment-less build, as before twins; the create stage books the
/// failure.
pub(super) fn required_pool_environment(
    config: &PoolConfig,
    read: &PoolEnvironmentRead,
) -> Option<pplx_space_execution_spec::EnvironmentReference> {
    match read {
        Ok(environment) => environment
            .filter(|environment| environment.required)
            .map(|environment| environment.reference),
        Err(error) => {
            tracing::warn!(
                pool_config_id = %config.id,
                template_release_id = %config.template_release_id,
                %error,
                "warm pool: the template build's environment could not be read; \
                 asking nodes for the environment-less build"
            );
            None
        }
    }
}

/// What a node is asked to hold for a pool config, and the label saying it
/// does.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct TemplateWriteTarget {
    pub(super) presence_label: String,
    pub(super) annotation_key: String,
    pub(super) annotation_value: String,
    /// The environment an environment write names. Only a node publishing
    /// it is asked: the pods require its label, so a build anywhere else
    /// would be a rootfs no pool pod can use.
    pub(super) environment: Option<pplx_space_execution_spec::EnvironmentReference>,
}

/// The write a node is asked for: with `environment`, the one exact build
/// bound to it, in its cache partition, whose partition presence label says
/// it's there (a twin shares its original's digest, so the partition-less
/// label would match the original too); without, the pool release's digest
/// in any partition, as before twins.
pub(super) fn template_write_target(
    config: &PoolConfig,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> TemplateWriteTarget {
    let request = template_write_request(config);
    let template = config.template_name.as_str();
    let content_hash = config.content_hash.to_string();
    let presence_label = template_presence_label_key_for(template, &content_hash, environment);
    // A pool's write always names its release's digest, so the environment
    // write is built whenever the pods require an environment.
    match environment
        .and_then(|environment| TemplateEnvironmentWrite::new(request.clone(), environment))
    {
        Some(write) => TemplateWriteTarget {
            presence_label,
            annotation_key: write.annotation_key(),
            annotation_value: write.annotation_value(),
            environment: Some(write.environment),
        },
        None => TemplateWriteTarget {
            presence_label,
            annotation_key: template_write_annotation_key_for(&request),
            annotation_value: request.to_string(),
            environment: None,
        },
    }
}

pub(super) fn template_write_node_list_params(config: &SandboxPodConfigValues) -> ListParams {
    ListParams::default().labels(&format!(
        "{}={}",
        config.sandbox_node_selector_key, config.sandbox_node_selector_value
    ))
}

pub(super) fn needs_template_write_annotation(
    node: &Node,
    config: &SandboxPodConfigValues,
    target: &TemplateWriteTarget,
) -> bool {
    let labels = node.metadata.labels.as_ref();
    if labels
        .and_then(|labels| labels.get(&config.sandbox_node_selector_key))
        .map(String::as_str)
        != Some(config.sandbox_node_selector_value.as_str())
    {
        return false;
    }
    // A node that doesn't publish the environment yet is asked on a later
    // reconcile, once it does.
    if let Some(environment) = &target.environment
        && !labels.is_some_and(|labels| {
            pplx_space_sandbox_pod::node_publishes_environment(labels, environment)
        })
    {
        return false;
    }
    if labels
        .and_then(|labels| labels.get(&target.presence_label))
        .map(String::as_str)
        == Some(TEMPLATE_PRESENT_LABEL_VALUE)
    {
        return false;
    }

    node.metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(&target.annotation_key))
        .map(String::as_str)
        != Some(target.annotation_value.as_str())
}

fn template_write_annotation_patch(
    annotation_key: &str,
    annotation_value: &str,
) -> serde_json::Value {
    let annotations = std::collections::BTreeMap::from([(
        annotation_key.to_string(),
        annotation_value.to_string(),
    )]);
    serde_json::json!({
        "metadata": {
            "annotations": annotations,
        },
    })
}

fn template_write_annotation_patch_params() -> PatchParams {
    PatchParams::default()
}
