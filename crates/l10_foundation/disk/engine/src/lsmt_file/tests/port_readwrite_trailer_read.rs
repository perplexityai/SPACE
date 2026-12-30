//! Tests of `open` of the read-write file where the read of the last block of the data
//! file fails or is short: the open ends with that error and does not take the block for
//! one that is no trailer.

use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use crate::lsmt_file::error::{Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum LastBlock {
    Fails,
    Short,
}

/// The data file of an upper, whose read of the last block fails or is short.
struct BadLastBlock {
    data: Arc<dyn VirtualFile>,
    read: LastBlock,
}

#[async_trait]
impl VirtualFile for BadLastBlock {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let block = self.data.read_at(offset, len).await?;
        if offset + BLOCK != self.data.size().await? {
            return Ok(block);
        }
        match self.read {
            LastBlock::Fails => bail!("the read of the last block failed"),
            LastBlock::Short => Ok(block.slice(..100)),
        }
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.data.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.data.size().await
    }
}

/// Opens a sealed upper for writes through a data file with that read of its last block.
async fn open_sealed(read: LastBlock, message: &str) {
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    file.write_at(0, &[7u8; BLOCK as usize]).await.unwrap();
    file.close_seal().await.unwrap();
    drop(file);

    let data = Arc::new(BadLastBlock {
        data: upper.data.clone(),
        read,
    });
    let opened = LSMTFile::open(data, Some(upper.index.clone()), None, vec![]).await;
    assert_message(&refused(opened), message);
}

#[tokio::test]
async fn open_ends_with_the_error_of_the_read_of_the_last_block() {
    open_sealed(LastBlock::Fails, "the read of the last block failed").await;
}

#[tokio::test]
async fn open_refuses_a_short_read_of_the_last_block() {
    open_sealed(
        LastBlock::Short,
        "failed to read the last block of the data file: 100 of 4096 bytes",
    )
    .await;
}
