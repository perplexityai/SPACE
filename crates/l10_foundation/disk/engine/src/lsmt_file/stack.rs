// Ported from AgentENV storage/overlaybd/src/lsmt/file/stack.rs L1-33 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::readwrite::LSMTFile;
use super::types::*;
use crate::lsmt_file::error::Result;
use std::sync::Arc;

use crate::lsmt_file::io::virtual_file::VirtualFile;

pub async fn create_file_rw(args: LayerInfo) -> Result<LSMTFile> {
    LSMTFile::create_with_metadata(
        args.fdata.clone(),
        args.findex.clone(),
        args.virtual_size,
        args.rw_layout,
        args.uuid,
        args.parent_uuid,
        args.user_tag.as_deref(),
    )
    .await
}

/// Do not write an older file object of the same two files after this call, and have no write of
/// it waiting: a write that this file has acknowledged could be lost.
pub async fn open_file_rw(
    fdata: Arc<dyn VirtualFile>,
    findex: Option<Arc<dyn VirtualFile>>,
) -> Result<LSMTFile> {
    LSMTFile::open(fdata, findex, None, vec![]).await
}
