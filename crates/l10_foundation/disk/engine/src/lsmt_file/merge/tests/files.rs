//! The file object of the tests of the copy step: a file in memory that keeps a list of its
//! reads and of its writes, and that can be told to do one call wrong.

use crate::lsmt_file::error::{FileError, Result};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use async_trait::async_trait;
use bytes::Bytes;
use std::future::Future;
use std::sync::Mutex;

/// One read or one write of a [`MemFile`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Call {
    /// The byte offset of the call.
    pub(super) offset: u64,
    /// The bytes that the caller asked for or gave.
    pub(super) len: usize,
}

/// What a [`MemFile`] does wrong, in one call. The calls of a kind count from 0.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fault {
    /// The read with this number gives `count` bytes and no more.
    ReadGives { call: usize, count: usize },
    /// The read with this number fails.
    ReadFails { call: usize },
    /// The write with this number keeps the first `count` bytes, or all of them when it got
    /// fewer, and reports `count`.
    WriteTakes { call: usize, count: usize },
    /// The write with this number fails and keeps nothing.
    WriteFails { call: usize },
    /// Each sync fails.
    SyncFails,
}

/// A file in memory. A write past its end makes it longer, and the bytes between read as
/// zeros, as in a file of a file system.
pub(super) struct MemFile {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<Call>>,
    writes: Mutex<Vec<Call>>,
    /// The addresses of the buffers of the writes.
    addresses: Mutex<Vec<usize>>,
    fault: Option<Fault>,
    /// The count of writes before each sync.
    syncs: Mutex<Vec<usize>>,
}

impl MemFile {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
            reads: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
            addresses: Mutex::new(Vec::new()),
            fault: None,
            syncs: Mutex::new(Vec::new()),
        }
    }

    /// A file with no byte.
    pub(super) fn empty() -> Self {
        Self::new(Vec::new())
    }

    pub(super) fn with_fault(mut self, fault: Fault) -> Self {
        self.fault = Some(fault);
        self
    }

    /// The bytes of the file.
    pub(super) fn bytes(&self) -> Vec<u8> {
        self.bytes.lock().unwrap().clone()
    }

    /// The size of the file in bytes.
    pub(super) fn len(&self) -> u64 {
        u64::try_from(self.bytes.lock().unwrap().len()).unwrap()
    }

    /// The reads of the file, in the order of the calls.
    pub(super) fn reads(&self) -> Vec<Call> {
        self.reads.lock().unwrap().clone()
    }

    /// The writes of the file, in the order of the calls.
    pub(super) fn writes(&self) -> Vec<Call> {
        self.writes.lock().unwrap().clone()
    }

    /// For each sync, in the order of the calls, the count of writes before it.
    pub(super) fn writes_at_each_sync(&self) -> Vec<usize> {
        self.syncs.lock().unwrap().clone()
    }

    /// The addresses of the buffers that the writes got, in the order of the calls.
    pub(super) fn write_addresses(&self) -> Vec<usize> {
        self.addresses.lock().unwrap().clone()
    }
}

#[async_trait]
impl VirtualFile for MemFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let call = {
            let mut reads = self.reads.lock().unwrap();
            reads.push(Call { offset, len });
            reads.len() - 1
        };
        let mut give = len;
        match self.fault {
            Some(Fault::ReadFails { call: wrong }) if wrong == call => {
                return Err(FileError::msg("the test file fails this read"));
            }
            Some(Fault::ReadGives { call: wrong, count }) if wrong == call => give = count,
            _ => {}
        }
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).unwrap().min(bytes.len());
        let end = bytes.len().min(start + give);
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let call = {
            let mut writes = self.writes.lock().unwrap();
            writes.push(Call {
                offset,
                len: data.len(),
            });
            writes.len() - 1
        };
        self.addresses.lock().unwrap().push(data.as_ptr().addr());
        let mut report = data.len();
        match self.fault {
            Some(Fault::WriteFails { call: wrong }) if wrong == call => {
                return Err(FileError::msg("the test file fails this write"));
            }
            Some(Fault::WriteTakes { call: wrong, count }) if wrong == call => report = count,
            _ => {}
        }
        let data = &data[..report.min(data.len())];
        let start = usize::try_from(offset).unwrap();
        let mut bytes = self.bytes.lock().unwrap();
        if bytes.len() < start + data.len() {
            bytes.resize(start + data.len(), 0);
        }
        bytes[start..start + data.len()].copy_from_slice(data);
        Ok(report)
    }

    async fn sync(&self) -> Result<()> {
        if matches!(self.fault, Some(Fault::SyncFails)) {
            return Err(FileError::msg("the test file fails this sync"));
        }
        let writes = self.writes.lock().unwrap().len();
        self.syncs.lock().unwrap().push(writes);
        Ok(())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.len())
    }
}

/// Runs a future of a test that has no async runtime of its own.
pub(super) fn block_on<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(future)
}

/// Passes a value on when a thread may give it to another one. A future of the copy must be
/// one that a caller may spawn on a runtime with more than one thread.
pub(super) fn assert_send<T: Send>(value: T) -> T {
    value
}
