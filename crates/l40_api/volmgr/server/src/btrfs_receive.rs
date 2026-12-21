//! Streaming `S3 -> volmgr -> nodemgr -> btrfs receive` restore path.
//!
//! Downloads `rootfs.btrfs-send` using concurrent ranged S3 GETs (or single GET
//! for small objects), transparently zstd-decompresses inline when zstd magic
//! is present, and streams the resulting bytes over UDS into node-manager's
//! `BtrfsReceiveStream` RPC without writing a staging `rootfs.btrfs-send` file
//! to disk.

use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_artifact_model::StorageUri;
use pplx_space_node_mgr_client::proto as node;
use pplx_space_object_store::{
    DecodeAdmission, DecodeAdmissionError, DecodeGuard, FinishingWrite, ObjectStore,
    ObjectStoreError, ObjectTarget,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::TransferScopeId;
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_store::jobs::JobPriority;
use pplx_space_zstd_stream::{CompletingWrite, MaybeZstdDecodingWriter};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status};

use crate::credentials::{StorageAccess, StorageCredentialError, exchange_credentials};
use crate::executor::StreamPullContext;

/// Target chunk size pushed over UDS to node-manager. Matches `BtrfsSendChunk`
/// framing on the upload side and fits comfortably inside tonic's default 4 MiB
/// message limit while amortizing gRPC frame overhead.
const STREAM_CHUNK_BYTES: usize = 256 * 1024;
/// Bounded backpressure window between S3 decode and `btrfs receive` (~2 MiB).
const CHANNEL_DEPTH: usize = 8;
/// Zstd standard frame magic (RFC 8878 §3.1.1).
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
/// Maximum size of a zstd frame header: 4-byte magic + 1-byte descriptor +
/// 1-byte window + 4-byte dict ID + 8-byte frame content size.
const ZSTD_MAX_FRAME_HEADER_BYTES: usize = 18;
/// Conservative initial decoded-size multiplier when a zstd stream omits
/// `Frame_Content_Size`. Node-manager also dynamically grows disk admission if
/// the decoded stream exceeds this initial estimate.
const ZSTD_CONSERVATIVE_EXPANSION_FACTOR: u64 = 4;
/// Bounded wall-clock budget for a single streamed receive attempt. Kept well
/// below volmgr's 600s gRPC server timeout so slow restores return
/// `DEADLINE_EXCEEDED` cleanly and let `sbx-mgr` fall back to a durable staged
/// pull job instead of losing cancellation/fallback semantics to a transport
/// timeout.
const STREAM_RECEIVE_ATTEMPT_BUDGET: Duration = Duration::from_secs(480);
/// Maximum time to wait for node-manager to acknowledge stream teardown after
/// volmgr drops the request channel on cancellation or deadline expiry.
pub(crate) const TEARDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Retention window for cancelled transfer scopes so late `PullBtrfsReceive`
/// arrivals for a recently cancelled scope fail closed.
const RETIRED_SCOPE_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamReceiveState {
    Active,
    Confirmed,
    Unconfirmed,
}

struct ActiveStreamReceive {
    id: u64,
    subject: SubjectId,
    cancel: CancellationToken,
    done: watch::Receiver<StreamReceiveState>,
}

struct UnconfirmedScopeTeardown {
    subject: SubjectId,
    recorded_at: Instant,
}

#[derive(Default)]
struct ScopeRegistryState {
    next_id: u64,
    active: HashMap<TransferScopeId, Vec<ActiveStreamReceive>>,
    retired: HashMap<TransferScopeId, Instant>,
    unconfirmed_teardowns: HashMap<TransferScopeId, UnconfirmedScopeTeardown>,
}

impl ScopeRegistryState {
    fn prune_retired(&mut self, now: Instant) {
        self.retired
            .retain(|_, retired_at| now.saturating_duration_since(*retired_at) < RETIRED_SCOPE_TTL);
        self.unconfirmed_teardowns.retain(|_, record| {
            now.saturating_duration_since(record.recorded_at) < RETIRED_SCOPE_TTL
        });
    }
}

/// Tracks active streamed `PullBtrfsReceive` RPCs by `TransferScopeId` so
/// scoped `CancelTransfer` requests can atomically authorize, cancel, await
/// teardown, and reject late arrivals for the cancelled scope.
#[derive(Clone, Default)]
pub(crate) struct StreamReceiveScopeRegistry {
    state: Arc<Mutex<ScopeRegistryState>>,
    idle: Arc<tokio::sync::Notify>,
}

pub(crate) struct ActiveStreamReceiveGuard {
    state: Arc<Mutex<ScopeRegistryState>>,
    idle: Arc<tokio::sync::Notify>,
    scope: TransferScopeId,
    subject: SubjectId,
    id: u64,
    done_tx: watch::Sender<StreamReceiveState>,
    teardown_confirmed: bool,
}

impl ActiveStreamReceiveGuard {
    /// Mark that a downstream node-manager `BtrfsReceiveStream` RPC has been
    /// started; from this point on, dropping the guard without calling
    /// `confirm_teardown` records an unconfirmed teardown for the scope.
    fn mark_receive_started(&mut self) {
        self.teardown_confirmed = false;
    }

    fn confirm_teardown(&mut self) {
        self.teardown_confirmed = true;
    }
}

impl Drop for ActiveStreamReceiveGuard {
    fn drop(&mut self) {
        let final_state = if self.teardown_confirmed {
            StreamReceiveState::Confirmed
        } else {
            StreamReceiveState::Unconfirmed
        };
        let mut became_idle = false;
        if let Ok(mut guard) = self.state.lock() {
            if let Some(entries) = guard.active.get_mut(&self.scope) {
                entries.retain(|entry| entry.id != self.id);
                if entries.is_empty() {
                    guard.active.remove(&self.scope);
                }
            }
            if !self.teardown_confirmed {
                let now = Instant::now();
                guard.retired.insert(self.scope, now);
                guard.unconfirmed_teardowns.insert(
                    self.scope,
                    UnconfirmedScopeTeardown {
                        subject: self.subject.clone(),
                        recorded_at: now,
                    },
                );
            }
            became_idle = guard.active.is_empty();
        }
        let _ = self.done_tx.send(final_state);
        if became_idle {
            self.idle.notify_waiters();
        }
    }
}

pub(crate) struct ScopeCancelWait {
    scope: TransferScopeId,
    waiters: Vec<watch::Receiver<StreamReceiveState>>,
    already_unconfirmed: bool,
}

struct CancelTokenOnDrop {
    token: CancellationToken,
    armed: bool,
}

impl CancelTokenOnDrop {
    fn new(token: CancellationToken) -> Self {
        Self { token, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelTokenOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}

impl StreamReceiveScopeRegistry {
    pub(crate) fn register(
        &self,
        scope: TransferScopeId,
        subject: SubjectId,
    ) -> Result<(CancellationToken, ActiveStreamReceiveGuard), Status> {
        let now = Instant::now();
        let mut guard = self
            .state
            .lock()
            .map_err(|_| Status::internal("stream receive scope registry poisoned"))?;
        guard.prune_retired(now);
        if guard.retired.contains_key(&scope) || guard.unconfirmed_teardowns.contains_key(&scope) {
            return Err(Status::cancelled(format!(
                "transfer scope {scope} was cancelled"
            )));
        }
        let id = guard.next_id;
        guard.next_id = guard.next_id.wrapping_add(1);
        let cancel = CancellationToken::new();
        let (done_tx, done_rx) = watch::channel(StreamReceiveState::Active);
        guard
            .active
            .entry(scope)
            .or_default()
            .push(ActiveStreamReceive {
                id,
                subject: subject.clone(),
                cancel: cancel.clone(),
                done: done_rx,
            });
        Ok((
            cancel,
            ActiveStreamReceiveGuard {
                state: Arc::clone(&self.state),
                idle: Arc::clone(&self.idle),
                scope,
                subject,
                id,
                done_tx,
                teardown_confirmed: true,
            },
        ))
    }

    pub(crate) async fn wait_for_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let is_empty = match self.state.lock() {
                Ok(guard) => guard.active.is_empty(),
                Err(_) => return false,
            };
            if is_empty {
                return true;
            }
            if tokio::time::timeout_at(deadline, &mut notified)
                .await
                .is_err()
            {
                return false;
            }
        }
    }

    /// Atomically authorize every active stream receive (and any recorded
    /// unconfirmed teardown) in `scope`, cancel and retire `scope`, and return
    /// a handle to await completion and surface unconfirmed teardowns.
    ///
    /// When `scope` has no active stream receives or unconfirmed teardowns,
    /// only peers allowed to start sandbox restore receives
    /// (`allow_retire_when_empty`) retire the empty scope so non-sandbox peers
    /// (such as template-manager) cannot pre-retire arbitrary restore scopes.
    pub(crate) fn begin_cancel_scope(
        &self,
        scope: TransferScopeId,
        allow_retire_when_empty: bool,
        mut authorize: impl FnMut(&SubjectId) -> Result<(), Status>,
    ) -> Result<ScopeCancelWait, Status> {
        let now = Instant::now();
        let mut guard = self
            .state
            .lock()
            .map_err(|_| Status::internal("stream receive scope registry poisoned"))?;
        guard.prune_retired(now);

        if let Some(unconfirmed) = guard.unconfirmed_teardowns.get(&scope) {
            authorize(&unconfirmed.subject)?;
        }
        if let Some(entries) = guard.active.get(&scope) {
            for entry in entries {
                authorize(&entry.subject)?;
            }
            let waiters = entries
                .iter()
                .map(|entry| {
                    entry.cancel.cancel();
                    entry.done.clone()
                })
                .collect();
            guard.retired.insert(scope, now);
            let already_unconfirmed = guard.unconfirmed_teardowns.contains_key(&scope);
            return Ok(ScopeCancelWait {
                scope,
                waiters,
                already_unconfirmed,
            });
        }

        let already_unconfirmed = guard.unconfirmed_teardowns.contains_key(&scope);
        if allow_retire_when_empty || already_unconfirmed {
            guard.retired.insert(scope, now);
        }
        Ok(ScopeCancelWait {
            scope,
            waiters: Vec::new(),
            already_unconfirmed,
        })
    }

    pub(crate) async fn wait_for_cancelled_scope(wait: ScopeCancelWait) -> Result<(), Status> {
        let mut unconfirmed = wait.already_unconfirmed;
        for mut done in wait.waiters {
            match done
                .wait_for(|state| *state != StreamReceiveState::Active)
                .await
            {
                Ok(state) => {
                    if *state != StreamReceiveState::Confirmed {
                        unconfirmed = true;
                    }
                }
                Err(_) => {
                    unconfirmed = true;
                }
            }
        }
        if unconfirmed {
            return Err(Status::aborted(format!(
                "transfer scope {} stream receive teardown was not confirmed before timeout",
                wait.scope
            )));
        }
        Ok(())
    }
}

/// Estimate decoded btrfs stream bytes for initial node-manager disk admission.
///
/// For uncompressed streams this is the exact object size. For zstd frames that
/// declare `Frame_Content_Size` (RFC 8878 §3.1.1.1.4) this uses the declared
/// decoded size; for streaming zstd frames without a declared content size it
/// falls back to a conservative expansion multiple, with node-manager growing
/// the reservation dynamically if decoded bytes exceed the initial estimate.
pub(crate) fn estimate_decoded_stream_bytes(probe: &[u8], wire_size: u64) -> u64 {
    if probe.get(..4) != Some(ZSTD_MAGIC.as_slice()) {
        return wire_size;
    }
    let conservative = wire_size.saturating_mul(ZSTD_CONSERVATIVE_EXPANSION_FACTOR);
    let Some(&descriptor) = probe.get(4) else {
        return conservative;
    };
    let fcs_flag = descriptor >> 6;
    let single_segment = (descriptor & 0x20) != 0;
    let dict_id_flag = descriptor & 0x03;
    let window_desc_len = usize::from(!single_segment);
    let dict_id_len = match dict_id_flag {
        0 => 0,
        1 => 1,
        2 => 2,
        _ => 4,
    };
    let fcs_offset = 5 + window_desc_len + dict_id_len;
    let decoded = match (fcs_flag, single_segment) {
        (0, false) => None,
        (0, true) => probe.get(fcs_offset).map(|&b| u64::from(b)),
        (1, _) => probe
            .get(fcs_offset..fcs_offset + 2)
            .and_then(|s| <[u8; 2]>::try_from(s).ok())
            .map(|b| u64::from(u16::from_le_bytes(b)) + 256),
        (2, _) => probe
            .get(fcs_offset..fcs_offset + 4)
            .and_then(|s| <[u8; 4]>::try_from(s).ok())
            .map(|b| u64::from(u32::from_le_bytes(b))),
        (3, _) => probe
            .get(fcs_offset..fcs_offset + 8)
            .and_then(|s| <[u8; 8]>::try_from(s).ok())
            .map(u64::from_le_bytes),
        _ => None,
    };
    match decoded {
        Some(size) => size.max(wire_size),
        None => conservative,
    }
}

struct StreamReceiveAdmission {
    ctx: StreamPullContext,
    priority: JobPriority,
}

#[async_trait::async_trait]
impl DecodeAdmission for StreamReceiveAdmission {
    async fn admit(&self, _object_size: u64) -> Result<Option<DecodeGuard>, DecodeAdmissionError> {
        let permit = self
            .ctx
            .acquire_codec(self.priority)
            .await
            .map_err(DecodeAdmissionError::admission)?;
        Ok(Some(Box::new(permit)))
    }
}

struct ChunkChannelWriter {
    tx: mpsc::Sender<node::BtrfsReceiveStreamRequest>,
    buf: Vec<u8>,
    bytes_sent: Arc<AtomicU64>,
}

impl ChunkChannelWriter {
    fn new(tx: mpsc::Sender<node::BtrfsReceiveStreamRequest>, bytes_sent: Arc<AtomicU64>) -> Self {
        Self {
            tx,
            buf: Vec::with_capacity(STREAM_CHUNK_BYTES),
            bytes_sent,
        }
    }

    fn flush_chunk(&mut self) -> std::io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(STREAM_CHUNK_BYTES));
        let len = chunk.len() as u64;
        self.tx
            .blocking_send(node::BtrfsReceiveStreamRequest {
                payload: Some(node::btrfs_receive_stream_request::Payload::Chunk(chunk)),
            })
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "node-manager closed btrfs receive stream",
                )
            })?;
        self.bytes_sent.fetch_add(len, Ordering::Relaxed);
        Ok(())
    }
}

impl Write for ChunkChannelWriter {
    fn write(&mut self, mut src: &[u8]) -> std::io::Result<usize> {
        let total = src.len();
        while !src.is_empty() {
            let space = STREAM_CHUNK_BYTES.saturating_sub(self.buf.len());
            let take = src.len().min(space);
            let Some((head, tail)) = src.split_at_checked(take) else {
                break;
            };
            self.buf.extend_from_slice(head);
            src = tail;
            if self.buf.len() >= STREAM_CHUNK_BYTES {
                self.flush_chunk()?;
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_chunk()
    }
}

impl CompletingWrite for ChunkChannelWriter {
    fn complete(mut self) -> std::io::Result<()> {
        self.flush_chunk()?;
        drop(self.tx);
        Ok(())
    }
}

fn identity_sink(
    writer: ChunkChannelWriter,
    _decompressed: bool,
) -> std::io::Result<ChunkChannelWriter> {
    Ok(writer)
}

type ZstdToNode = MaybeZstdDecodingWriter<
    ChunkChannelWriter,
    ChunkChannelWriter,
    fn(ChunkChannelWriter, bool) -> std::io::Result<ChunkChannelWriter>,
>;

struct PendingHeader {
    tx: mpsc::Sender<node::BtrfsReceiveStreamRequest>,
    header: node::BtrfsReceiveStreamHeader,
    wire_size: u64,
    probe: Vec<u8>,
}

struct StreamToNodeSink {
    pending_header: Option<PendingHeader>,
    inner: ZstdToNode,
}

impl StreamToNodeSink {
    fn new(
        tx: mpsc::Sender<node::BtrfsReceiveStreamRequest>,
        header: node::BtrfsReceiveStreamHeader,
        wire_size: u64,
        bytes_sent: Arc<AtomicU64>,
    ) -> Self {
        let header_tx = tx.clone();
        let writer = ChunkChannelWriter::new(tx, bytes_sent);
        Self {
            pending_header: Some(PendingHeader {
                tx: header_tx,
                header,
                wire_size,
                probe: Vec::with_capacity(ZSTD_MAX_FRAME_HEADER_BYTES),
            }),
            inner: MaybeZstdDecodingWriter::with_sink_selector(writer, true, identity_sink),
        }
    }

    fn emit_pending_header(&mut self) -> std::io::Result<()> {
        let Some(mut pending) = self.pending_header.take() else {
            return Ok(());
        };
        pending.header.expected_stream_bytes =
            estimate_decoded_stream_bytes(&pending.probe, pending.wire_size);
        pending
            .tx
            .blocking_send(node::BtrfsReceiveStreamRequest {
                payload: Some(node::btrfs_receive_stream_request::Payload::Header(
                    pending.header,
                )),
            })
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "node-manager closed btrfs receive stream before header",
                )
            })?;
        drop(pending.tx);
        if !pending.probe.is_empty() {
            self.inner.write_all(&pending.probe)?;
        }
        Ok(())
    }
}

impl Write for StreamToNodeSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut rest = buf;
        if let Some(pending) = self.pending_header.as_mut() {
            let need = ZSTD_MAX_FRAME_HEADER_BYTES.saturating_sub(pending.probe.len());
            let take = rest.len().min(need);
            if let Some((head, tail)) = rest.split_at_checked(take) {
                pending.probe.extend_from_slice(head);
                rest = tail;
            }
            let header_ready = pending.probe.len() >= ZSTD_MAX_FRAME_HEADER_BYTES
                || (pending.probe.len() >= 4
                    && pending.probe.get(..4) != Some(ZSTD_MAGIC.as_slice()));
            if header_ready {
                self.emit_pending_header()?;
            } else {
                return Ok(buf.len());
            }
        }
        if !rest.is_empty() {
            self.inner.write_all(rest)?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl FinishingWrite for StreamToNodeSink {
    fn finish(mut self: Box<Self>) -> std::io::Result<bool> {
        self.emit_pending_header()?;
        self.inner.finish()
    }
}

fn map_store_error(err: ObjectStoreError) -> Status {
    match err {
        ObjectStoreError::NotFound { .. } => Status::not_found(err.to_string()),
        ObjectStoreError::PermissionDenied { .. } => Status::permission_denied(err.to_string()),
        ObjectStoreError::DecodeAdmission(err) => Status::aborted(err.to_string()),
        other => Status::unavailable(format!("stream btrfs pull failed: {other}")),
    }
}

/// Preserve terminal credential-manager rejections (`PermissionDenied`,
/// `ResourceExhausted`, `Cancelled`, `Unauthenticated`, `InvalidArgument`,
/// `FailedPrecondition`, `NotFound`) instead of downgrading them to
/// `Unavailable` (which would cause `sbx-mgr` to retry via the staged path).
pub(crate) fn map_credential_error(err: StorageCredentialError) -> Status {
    match err {
        StorageCredentialError::Exchange(status) => match status.code() {
            Code::PermissionDenied
            | Code::ResourceExhausted
            | Code::Cancelled
            | Code::Unauthenticated
            | Code::InvalidArgument
            | Code::FailedPrecondition
            | Code::NotFound => *status,
            _ => Status::unavailable(format!("credential exchange failed: {status}")),
        },
        other => Status::unavailable(format!("credential exchange failed: {other}")),
    }
}

fn build_node_header(
    req: &crate::proto::PullBtrfsReceiveRequest,
    expected_stream_bytes: u64,
) -> Result<(TransferScopeId, node::BtrfsReceiveStreamHeader), Status> {
    if req.restore_scope_id.is_empty() {
        return Err(Status::invalid_argument(
            "restore_scope_id is required for streamed btrfs receive",
        ));
    }
    let scope: TransferScopeId = req
        .restore_scope_id
        .parse()
        .map_err(|err| Status::invalid_argument(format!("restore_scope_id: {err}")))?;
    let target = node::InstanceTarget {
        target: Some(node::instance_target::Target::RestoreScopeId(
            scope.to_string(),
        )),
    };
    let environment_build = (!req.environment.is_empty()).then(|| node::EnvironmentTemplateBuild {
        environment: req.environment.clone(),
        content_hash: req.content_hash.clone(),
    });
    Ok((
        scope,
        node::BtrfsReceiveStreamHeader {
            sandbox_id: req.sandbox_id.clone(),
            template_name: req.template_name.clone(),
            content_hash: req.content_hash.clone(),
            target: Some(target),
            environment_build,
            expected_stream_bytes,
        },
    ))
}

/// Returns `true` when `status` is an explicit terminal gRPC response sent by
/// node-manager's handler after releasing the restore target, rather than a
/// client-side transport drop, ambiguous protocol error, or server-side
/// `MethodTimeoutLayer` timeout (`Code::DeadlineExceeded`).
///
/// Tonic attaches an underlying `source()` error (or `Code::Unknown`) when the
/// UDS connection breaks before trailers arrive. Node-manager's RPC timeout
/// layer also returns `Code::DeadlineExceeded` by dropping the handler future
/// while `run_artifact_mutation` may still own the target. In both cases
/// teardown is unconfirmed and volmgr must fail closed rather than allowing
/// staged fallback.
fn is_confirmed_server_status(status: &Status) -> bool {
    std::error::Error::source(status).is_none()
        && !matches!(status.code(), Code::Unknown | Code::DeadlineExceeded)
}

fn is_confirmed_server_teardown<T>(res: &Result<T, Status>) -> bool {
    match res {
        Ok(_) => true,
        Err(status) => is_confirmed_server_status(status),
    }
}

/// Wait for node-manager's `BtrfsReceiveStream` RPC to finish after volmgr
/// drops the request channel. Returns `true` only when node-manager sent an
/// explicit gRPC response or status within `timeout`; returns `false` on
/// timeout, task panic, or client-side transport failure where server-side
/// release is unconfirmed.
async fn drain_node_receive_teardown<T>(
    mut receive_task: tokio::task::JoinHandle<Result<T, Status>>,
    timeout: Duration,
) -> bool {
    match tokio::time::timeout(timeout, &mut receive_task).await {
        Ok(Ok(rpc_result)) => is_confirmed_server_teardown(&rpc_result),
        Ok(Err(_)) => false,
        Err(_) => {
            receive_task.abort();
            let _ = receive_task.await;
            false
        }
    }
}

fn is_fallback_eligible(code: Code) -> bool {
    matches!(
        code,
        Code::Unimplemented
            | Code::FailedPrecondition
            | Code::InvalidArgument
            | Code::Unavailable
            | Code::DeadlineExceeded
    )
}

fn teardown_outcome_status(intended: Status, teardown_confirmed: bool) -> Status {
    if teardown_confirmed || !is_fallback_eligible(intended.code()) {
        intended
    } else {
        // Non-fallback status so sbx-mgr never races a still-active
        // node-manager receive with a staged BtrfsReceiveInstance call, while
        // preserving terminal non-fallback statuses such as NotFound and
        // PermissionDenied unchanged.
        Status::aborted(format!(
            "{}; node-manager receive teardown was not confirmed before timeout",
            intended.message()
        ))
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "supervised task takes owned copies of all receive inputs so it outlives handler cancellation"
)]
async fn run_supervised_pull_btrfs_receive(
    stream_pull: StreamPullContext,
    pull_permit_fut: impl std::future::Future<Output = pplx_space_volmgr_store::jobs::PriorityPermit>
    + Send
    + 'static,
    node_manager: Option<pplx_space_node_mgr_client::NodeManagerGrpcClient>,
    teardown_timeout: Duration,
    subject: SubjectId,
    uri: StorageUri,
    req: crate::proto::PullBtrfsReceiveRequest,
    scope: TransferScopeId,
    base_header: node::BtrfsReceiveStreamHeader,
    scope_cancel: CancellationToken,
    mut scope_guard: ActiveStreamReceiveGuard,
    _admission: crate::service::TransferAdmissionLease,
) -> Result<crate::proto::PullBtrfsReceiveResponse, Status> {
    let attempt_deadline = tokio::time::Instant::now() + STREAM_RECEIVE_ATTEMPT_BUDGET;

    let _pull_permit = tokio::select! {
        biased;
        () = scope_cancel.cancelled() => {
            return Err(Status::cancelled(format!(
                "transfer scope {scope} was cancelled"
            )));
        }
        () = tokio::time::sleep_until(attempt_deadline) => {
            return Err(Status::deadline_exceeded(
                "streamed btrfs receive exceeded attempt budget",
            ));
        }
        permit = pull_permit_fut => permit,
    };

    let creds = match stream_pull.static_credentials() {
        Some(creds) => creds.clone(),
        None => tokio::select! {
            biased;
            () = scope_cancel.cancelled() => {
                return Err(Status::cancelled(format!(
                    "transfer scope {scope} was cancelled"
                )));
            }
            () = tokio::time::sleep_until(attempt_deadline) => {
                return Err(Status::deadline_exceeded(
                    "streamed btrfs receive exceeded attempt budget",
                ));
            }
            res = exchange_credentials(
                &uri.bucket,
                &uri.key_prefix,
                false,
                &subject,
                StorageAccess::Read,
            ) => {
                res.map_err(map_credential_error)?
            }
        },
    };

    let mut node_client = match node_manager {
        Some(client) => client,
        None => tokio::select! {
            biased;
            () = scope_cancel.cancelled() => {
                return Err(Status::cancelled(format!(
                    "transfer scope {scope} was cancelled"
                )));
            }
            () = tokio::time::sleep_until(attempt_deadline) => {
                return Err(Status::deadline_exceeded(
                    "streamed btrfs receive exceeded attempt budget",
                ));
            }
            res = pplx_space_node_mgr_client::connect_once() => {
                res.map_err(|err| Status::unavailable(format!("connect node-manager: {err}")))?
            }
        },
    };

    let (tx, rx) = mpsc::channel::<node::BtrfsReceiveStreamRequest>(CHANNEL_DEPTH);
    scope_guard.mark_receive_started();
    let mut receive_task = tokio::spawn(async move {
        node_client
            .btrfs_receive_stream(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
    });

    let target = ObjectTarget {
        bucket: &uri.bucket,
        key: &uri.key_prefix,
        region: &uri.region,
        endpoint: uri.endpoint.as_deref(),
        path_style: uri.path_style,
    };
    let admission = StreamReceiveAdmission {
        ctx: stream_pull.clone(),
        priority: JobPriority::new(req.priority),
    };
    let stream_bytes = Arc::new(AtomicU64::new(0));
    let stream_bytes_sink = Arc::clone(&stream_bytes);
    let header_template = base_header;

    let store: Arc<dyn ObjectStore> = stream_pull.store();
    let download_fut = store.get_streamed_to_writer(
        &creds,
        target,
        &admission,
        Box::new(move |wire_size| {
            Ok(Box::new(StreamToNodeSink::new(
                tx,
                header_template,
                wire_size,
                stream_bytes_sink,
            )))
        }),
    );

    let download_outcome = tokio::select! {
        biased;
        () = scope_cancel.cancelled() => {
            // Dropping download_fut closes `tx`; wait for node-manager to tear
            // down `btrfs receive` before `scope_guard` drops.
            Err(Status::cancelled(format!(
                "transfer scope {scope} was cancelled"
            )))
        }
        () = tokio::time::sleep_until(attempt_deadline) => {
            Err(Status::deadline_exceeded(
                "streamed btrfs receive exceeded attempt budget",
            ))
        }
        res = download_fut => Ok(res),
    };

    let download_result = match download_outcome {
        Ok(result) => result,
        Err(status) => {
            let confirmed = drain_node_receive_teardown(receive_task, teardown_timeout).await;
            if confirmed {
                scope_guard.confirm_teardown();
            }
            return Err(teardown_outcome_status(status, confirmed));
        }
    };

    match download_result {
        Ok((wire_bytes, decoded)) => {
            let receive_resp = tokio::select! {
                biased;
                () = scope_cancel.cancelled() => {
                    let confirmed = drain_node_receive_teardown(receive_task, teardown_timeout).await;
                    if confirmed {
                        scope_guard.confirm_teardown();
                    }
                    return Err(teardown_outcome_status(
                        Status::cancelled(format!("transfer scope {scope} was cancelled")),
                        confirmed,
                    ));
                }
                () = tokio::time::sleep_until(attempt_deadline) => {
                    let confirmed = drain_node_receive_teardown(receive_task, teardown_timeout).await;
                    if confirmed {
                        scope_guard.confirm_teardown();
                    }
                    return Err(teardown_outcome_status(
                        Status::deadline_exceeded(
                            "streamed btrfs receive exceeded attempt budget",
                        ),
                        confirmed,
                    ));
                }
                join = &mut receive_task => {
                    let resp = join.map_err(|err| Status::internal(format!("btrfs receive task join: {err}")))?;
                    match resp {
                        Ok(ok) => {
                            scope_guard.confirm_teardown();
                            ok
                        }
                        Err(node_status) => {
                            let confirmed = is_confirmed_server_status(&node_status);
                            if confirmed {
                                scope_guard.confirm_teardown();
                            }
                            return Err(teardown_outcome_status(node_status, confirmed));
                        }
                    }
                }
            };
            let _ = receive_resp;
            let delivered = stream_bytes.load(Ordering::Relaxed);
            tracing::info!(
                sandbox_id = %req.sandbox_id,
                s3_uri = %req.s3_uri,
                wire_bytes,
                stream_bytes = delivered,
                zstd_decoded = decoded,
                "streamed btrfs-send directly from object store to node-manager"
            );
            Ok(crate::proto::PullBtrfsReceiveResponse {
                wire_bytes,
                stream_bytes: delivered,
            })
        }
        Err(store_err) => {
            // Prefer node-manager's exact gRPC status only when the storage
            // write failed with BrokenPipe (meaning node-manager closed the
            // UDS stream early) and node-manager sent an explicit gRPC status.
            // Unrelated storage errors such as NotFound or PermissionDenied
            // must always be preserved unchanged.
            let is_pipe_break = matches!(
                &store_err,
                ObjectStoreError::Io(io_err) if io_err.kind() == std::io::ErrorKind::BrokenPipe
            );
            if is_pipe_break {
                match tokio::time::timeout(teardown_timeout, &mut receive_task).await {
                    Ok(Ok(Err(node_status))) => {
                        let confirmed = is_confirmed_server_status(&node_status);
                        if confirmed {
                            scope_guard.confirm_teardown();
                        }
                        return Err(teardown_outcome_status(node_status, confirmed));
                    }
                    Ok(Ok(Ok(_))) => {
                        scope_guard.confirm_teardown();
                        return Err(map_store_error(store_err));
                    }
                    Ok(Err(_)) => {
                        return Err(teardown_outcome_status(map_store_error(store_err), false));
                    }
                    Err(_) => {
                        receive_task.abort();
                        let _ = receive_task.await;
                        return Err(teardown_outcome_status(map_store_error(store_err), false));
                    }
                }
            }
            let confirmed = drain_node_receive_teardown(receive_task, teardown_timeout).await;
            if confirmed {
                scope_guard.confirm_teardown();
            }
            Err(teardown_outcome_status(
                map_store_error(store_err),
                confirmed,
            ))
        }
    }
}

impl crate::service::VolumeManagerService {
    pub(crate) async fn execute_pull_btrfs_receive(
        &self,
        subject: &SubjectId,
        uri: &StorageUri,
        req: crate::proto::PullBtrfsReceiveRequest,
        admission: crate::service::TransferAdmissionLease,
    ) -> Result<crate::proto::PullBtrfsReceiveResponse, Status> {
        let _sandbox_id: SandboxId = req
            .sandbox_id
            .parse()
            .map_err(|err| Status::invalid_argument(format!("sandbox_id: {err}")))?;
        let (scope, base_header) = build_node_header(&req, 0)?;
        let (scope_cancel, scope_guard) = self
            .stream_receive_scopes
            .register(scope, subject.clone())?;

        // If this gRPC handler future is dropped early (client disconnect or
        // server timeout), `CancelTokenOnDrop` triggers cancellation while the
        // spawned supervised task retains `scope_guard` and `admission` until
        // node-manager finishes teardown.
        let mut cancel_on_drop = CancelTokenOnDrop::new(scope_cancel.clone());
        let pull_permit_fut = self
            .worker
            .acquire_kind_permit(crate::service::PULL_KIND, JobPriority::new(req.priority));
        let supervised = tokio::spawn(run_supervised_pull_btrfs_receive(
            self.stream_pull.clone(),
            pull_permit_fut,
            self.node_manager.clone(),
            self.stream_teardown_timeout,
            subject.clone(),
            uri.clone(),
            req,
            scope,
            base_header,
            scope_cancel,
            scope_guard,
            admission,
        ));
        let result = supervised
            .await
            .map_err(|err| Status::internal(format!("stream btrfs receive task join: {err}")))?;
        cancel_on_drop.disarm();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_node_header_requires_valid_restore_scope_id() {
        let scope = TransferScopeId::new();
        let base = crate::proto::PullBtrfsReceiveRequest {
            subject_id: "sandbox:sbx-1".to_string(),
            s3_uri: "s3://bucket/key".to_string(),
            sandbox_id: "sbx-1".to_string(),
            template_name: "default".to_string(),
            content_hash: "sha256:abcd".to_string(),
            restore_scope_id: scope.to_string(),
            environment: "env-a".to_string(),
            priority: 1,
        };
        let (parsed_scope, header) = build_node_header(&base, 4096).expect("restore scope header");
        assert_eq!(parsed_scope, scope);
        assert_eq!(header.expected_stream_bytes, 4096);
        assert!(matches!(
            header.target.and_then(|t| t.target),
            Some(node::instance_target::Target::RestoreScopeId(id)) if id == scope.to_string()
        ));
        assert_eq!(
            header
                .environment_build
                .as_ref()
                .map(|e| e.environment.as_str()),
            Some("env-a")
        );

        let mut empty_scope = base.clone();
        empty_scope.restore_scope_id.clear();
        let err = build_node_header(&empty_scope, 0).unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let mut invalid_scope = base;
        invalid_scope.restore_scope_id = "not-a-uuid".to_string();
        let err = build_node_header(&invalid_scope, 0).unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    #[test]
    fn map_credential_error_preserves_terminal_exchange_codes() {
        for terminal in [
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::Cancelled,
            Code::Unauthenticated,
            Code::InvalidArgument,
            Code::FailedPrecondition,
            Code::NotFound,
        ] {
            let mapped = map_credential_error(StorageCredentialError::Exchange(Box::new(
                Status::new(terminal, "denied"),
            )));
            assert_eq!(mapped.code(), terminal);
        }

        for transient in [Code::Unavailable, Code::DeadlineExceeded, Code::Internal] {
            let mapped = map_credential_error(StorageCredentialError::Exchange(Box::new(
                Status::new(transient, "retryable"),
            )));
            assert_eq!(mapped.code(), Code::Unavailable);
        }
        assert_eq!(
            map_credential_error(StorageCredentialError::UnexpectedPayload).code(),
            Code::Unavailable
        );
    }

    #[test]
    fn unconfirmed_teardown_downgrades_fallback_statuses_to_non_fallback_aborted() {
        let confirmed = teardown_outcome_status(Status::deadline_exceeded("budget"), true);
        assert_eq!(confirmed.code(), Code::DeadlineExceeded);

        for fallback in [
            Status::deadline_exceeded("budget"),
            Status::unavailable("transient"),
            Status::failed_precondition("mismatch"),
            Status::invalid_argument("bad"),
            Status::unimplemented("old node"),
        ] {
            assert_eq!(
                teardown_outcome_status(fallback, false).code(),
                Code::Aborted,
                "fallback-eligible status must downgrade to Aborted on unconfirmed teardown"
            );
        }

        // Terminal non-fallback statuses must be preserved even when teardown
        // timed out.
        for terminal in [
            Status::not_found("missing"),
            Status::permission_denied("denied"),
            Status::cancelled("cancelled"),
            Status::resource_exhausted("disk full"),
        ] {
            let expected = terminal.code();
            assert_eq!(
                teardown_outcome_status(terminal, false).code(),
                expected,
                "terminal status {expected:?} must be preserved on unconfirmed teardown"
            );
        }
    }

    #[test]
    fn map_store_error_maps_decode_admission_closed_to_non_fallback_aborted() {
        let admission_err = ObjectStoreError::DecodeAdmission(DecodeAdmissionError::admission(
            std::io::Error::other("codec admission closed"),
        ));
        assert_eq!(map_store_error(admission_err).code(), Code::Aborted);

        assert_eq!(
            map_store_error(ObjectStoreError::NotFound {
                key: "k".to_string(),
            })
            .code(),
            Code::NotFound
        );
        assert_eq!(
            map_store_error(ObjectStoreError::PermissionDenied {
                message: "denied".to_string(),
            })
            .code(),
            Code::PermissionDenied
        );
    }

    #[test]
    fn is_confirmed_server_status_rejects_transport_and_unknown_errors() {
        let transport_err = Status::from_error(Box::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "uds reset",
        )));
        assert!(
            !is_confirmed_server_status(&transport_err),
            "client-side transport error must not count as confirmed server teardown"
        );
        assert!(!is_confirmed_server_status(&Status::unknown("ambiguous")));

        assert!(is_confirmed_server_status(&Status::cancelled(
            "server cancelled"
        )));
        assert!(is_confirmed_server_status(&Status::failed_precondition(
            "server rejected"
        )));
        assert!(is_confirmed_server_status(&Status::unavailable(
            "server busy"
        )));
    }

    #[test]
    fn estimate_decoded_stream_bytes_handles_raw_zstd_fcs_and_streaming_zstd() {
        let raw = b"btrfs-stream\x00\x01\x00\x00\x00";
        assert_eq!(estimate_decoded_stream_bytes(raw, 123_456), 123_456);

        // Single-shot zstd encode embeds Frame_Content_Size in the frame header.
        let payload = vec![b'A'; 512 * 1024];
        let compressed_with_fcs = zstd::bulk::compress(&payload, 3).expect("bulk zstd compress");
        assert!(compressed_with_fcs.len() < payload.len() / 10);
        assert_eq!(
            estimate_decoded_stream_bytes(&compressed_with_fcs, compressed_with_fcs.len() as u64),
            payload.len() as u64,
            "zstd frame with declared Frame_Content_Size must reserve decoded bytes"
        );

        // Streaming zstd frame omits Frame_Content_Size; estimate must scale up
        // conservatively above compressed wire_size.
        let compressed_stream =
            zstd::stream::encode_all(payload.as_slice(), 3).expect("stream zstd compress");
        let wire_size = compressed_stream.len() as u64;
        assert_eq!(
            estimate_decoded_stream_bytes(&compressed_stream, wire_size),
            wire_size * ZSTD_CONSERVATIVE_EXPANSION_FACTOR,
        );
    }

    #[tokio::test]
    async fn scope_registry_cancels_active_receives_waits_for_teardown_and_rejects_late_arrivals() {
        let registry = StreamReceiveScopeRegistry::default();
        let scope = TransferScopeId::new();
        let subject: SubjectId = "sandbox:019e9000-0000-7000-8000-000000000099"
            .parse()
            .expect("subject");

        let (cancel, guard) = registry
            .register(scope, subject.clone())
            .expect("register active scope");

        let waiters = registry
            .begin_cancel_scope(scope, true, |_| Ok(()))
            .expect("begin_cancel_scope");
        let wait_task = tokio::spawn(StreamReceiveScopeRegistry::wait_for_cancelled_scope(
            waiters,
        ));

        cancel.cancelled().await;
        tokio::task::yield_now().await;
        assert!(
            !wait_task.is_finished(),
            "cancel_scope must wait until active receive teardown completes"
        );

        drop(guard);
        wait_task
            .await
            .expect("wait task join")
            .expect("confirmed cancel ok");

        let late = registry.register(scope, subject);
        assert!(
            matches!(late, Err(status) if status.code() == Code::Cancelled),
            "late arrival for cancelled scope must fail closed with Cancelled"
        );
    }

    #[tokio::test]
    async fn empty_scope_cancel_from_non_sandbox_peer_does_not_retire_scope() {
        let registry = StreamReceiveScopeRegistry::default();
        let scope = TransferScopeId::new();
        let subject: SubjectId = "sandbox:019e9000-0000-7000-8000-000000000099"
            .parse()
            .expect("subject");

        let wait = registry
            .begin_cancel_scope(scope, false, |_| Ok(()))
            .expect("non-sandbox empty scope cancel is a no-op");
        assert!(wait.waiters.is_empty());
        assert!(!wait.already_unconfirmed);

        // Subsequent sandbox receive for the same scope must still be admitted.
        let (_cancel, _guard) = registry
            .register(scope, subject)
            .expect("empty non-sandbox cancel must not retire future sandbox scopes");
    }

    #[test]
    fn confirmed_server_status_rejects_unknown_and_deadline_exceeded() {
        assert!(is_confirmed_server_status(&Status::invalid_argument(
            "bad stream"
        )));
        assert!(is_confirmed_server_status(&Status::failed_precondition(
            "already exists"
        )));
        assert!(!is_confirmed_server_status(&Status::unknown("broken")));
        assert!(
            !is_confirmed_server_status(&Status::deadline_exceeded("rpc timeout")),
            "node-manager MethodTimeoutLayer DeadlineExceeded must be treated as unconfirmed teardown"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_to_node_sink_emits_decoded_header_then_bounded_chunks() {
        let payload: Vec<u8> = (0..(STREAM_CHUNK_BYTES * 2 + 137))
            .map(|i| (i % 251) as u8)
            .collect();
        let compressed = zstd::bulk::compress(&payload, 1).expect("bulk zstd compress");
        let scope = TransferScopeId::new();
        let base_header = node::BtrfsReceiveStreamHeader {
            sandbox_id: "sbx-1".to_string(),
            template_name: "default".to_string(),
            content_hash: "sha256:abcd".to_string(),
            target: Some(node::InstanceTarget {
                target: Some(node::instance_target::Target::RestoreScopeId(
                    scope.to_string(),
                )),
            }),
            environment_build: None,
            expected_stream_bytes: 0,
        };

        for (wire, expect_decoded, expect_reserved) in [
            (payload.clone(), false, payload.len() as u64),
            (compressed, true, payload.len() as u64),
        ] {
            let (tx, mut rx) = mpsc::channel(CHANNEL_DEPTH);
            let bytes_sent = Arc::new(AtomicU64::new(0));
            let sent_clone = Arc::clone(&bytes_sent);
            let header = base_header.clone();
            let wire_size = wire.len() as u64;

            let writer_task = tokio::task::spawn_blocking(move || {
                let mut sink: Box<dyn FinishingWrite> =
                    Box::new(StreamToNodeSink::new(tx, header, wire_size, sent_clone));
                for slice in wire.chunks(32 * 1024) {
                    sink.write_all(slice)?;
                }
                sink.finish()
            });

            let first = rx.recv().await.expect("header message");
            match first.payload {
                Some(node::btrfs_receive_stream_request::Payload::Header(h)) => {
                    assert_eq!(h.expected_stream_bytes, expect_reserved);
                }
                other => panic!("expected header first, got {other:?}"),
            }

            let mut received = Vec::new();
            let mut max_chunk = 0usize;
            while let Some(msg) = rx.recv().await {
                match msg.payload {
                    Some(node::btrfs_receive_stream_request::Payload::Chunk(chunk)) => {
                        max_chunk = max_chunk.max(chunk.len());
                        received.extend_from_slice(&chunk);
                    }
                    other => panic!("unexpected payload: {other:?}"),
                }
            }

            let decoded = writer_task
                .await
                .expect("writer join")
                .expect("sink finish");
            assert_eq!(decoded, expect_decoded);
            assert!(max_chunk <= STREAM_CHUNK_BYTES);
            assert_eq!(bytes_sent.load(Ordering::Relaxed), payload.len() as u64);
            assert_eq!(received, payload);
        }
    }
}
