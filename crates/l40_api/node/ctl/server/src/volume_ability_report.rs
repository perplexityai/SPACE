//! node-ctl's report that this node can serve an S3-backed volume
//! (`NodeCtlStatus.serves_s3_volumes`). The node serves one only when every
//! process that holds a part of it says so and the node's device check passes,
//! each from its own answer: the processes roll out separately, so node-ctl's
//! version says nothing about them.

/// One reading of every input. `None` is not known: not asked, not answered,
/// or an answer that doesn't say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct VolumeParts {
    pub(crate) sandbox_manager: Option<bool>,
    pub(crate) node_manager: Option<bool>,
    pub(crate) node_api: Option<bool>,
    pub(crate) device_check: Option<bool>,
}

/// Where node-ctl reads [`VolumeParts`] from. A trait so a test can stand in
/// for the node's processes.
#[tonic::async_trait]
pub(crate) trait VolumePartSources: Send + Sync {
    async fn read(&self) -> VolumeParts;
}

/// No input is known, so the node reports that it serves no such volume.
pub(crate) struct UnknownVolumeParts;

#[tonic::async_trait]
impl VolumePartSources for UnknownVolumeParts {
    async fn read(&self) -> VolumeParts {
        VolumeParts::default()
    }
}

/// Whether the node serves an S3-backed volume: every input is `Some(true)`.
pub(crate) fn serves_s3_volumes(parts: VolumeParts) -> bool {
    let VolumeParts {
        sandbox_manager,
        node_manager,
        node_api,
        device_check,
    } = parts;
    [sandbox_manager, node_manager, node_api, device_check]
        .into_iter()
        .all(|input| input == Some(true))
}

#[cfg(test)]
mod tests;
