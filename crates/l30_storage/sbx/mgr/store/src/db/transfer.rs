//! The `.transfer.json` binding that snapshot imports in earlier releases
//! wrote into each imported snapshot directory. ListSnapshots and Rollback
//! still read it, so an already-imported snapshot stays bound to the sandbox,
//! template and content hash it was imported for.

use super::*;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct TransferBinding {
    pub sandbox_id: String,
    pub template: String,
    pub content_hash: String,
    pub stream_fingerprint: String,
}

pub fn validate_snapshot_binding(path: &Path, sandbox: &SandboxRow) -> std::io::Result<()> {
    let bytes = match std::fs::read(path.join(".transfer.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let binding: TransferBinding = serde_json::from_slice(&bytes)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    if binding.sandbox_id != sandbox.id
        || binding.template != sandbox.template
        || sandbox.template_hash.as_deref() != Some(binding.content_hash.as_str())
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "transferred snapshot belongs to a different sandbox or template",
        ));
    }
    Ok(())
}
