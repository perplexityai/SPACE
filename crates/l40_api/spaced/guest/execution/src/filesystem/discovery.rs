//! Path resolution and bounded tree walks.

use std::fs::Metadata;
use std::io;
use std::path::Path;

use futures_util::StreamExt;
use pplx_space_guest_process::GuestPath;
use pplx_space_spaced_guest_file_discovery as discovery;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    FileInfo, StatResponse, WalkEvent, WalkRequest, walk_event::Event,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::Status;

use super::map_io_error;
use super::metadata::{file_info, path_to_string};
use crate::GuestWalkStream;

pub(super) async fn canonicalize(
    path: GuestPath,
    slot: OwnedSemaphorePermit,
    tasks: &TaskTracker,
) -> Result<StatResponse, Status> {
    tasks
        .spawn_blocking(move || {
            let _slot = slot;
            let (path, metadata) = discovery::canonicalize(Path::new(path.expose()))
                .map_err(map_io_error)?
                .ok_or_else(|| Status::aborted("path changed during resolution"))?;
            Ok(StatResponse {
                info: Some(file_info(&path, &metadata, None)?),
                resolved: true,
            })
        })
        .await
        .map_err(|error| Status::internal(format!("path resolution failed: {error}")))?
}

pub(super) async fn walk(
    root: GuestPath,
    request: &WalkRequest,
    slot: OwnedSemaphorePermit,
    tasks: &TaskTracker,
    shutdown: CancellationToken,
) -> Result<GuestWalkStream, Status> {
    let walk = discovery::Walk::new(request)?;
    tokio::fs::symlink_metadata(root.expose())
        .await
        .map_err(map_io_error)?;
    let (tx, rx) = mpsc::channel(32);
    // A separate terminal status cannot be lost behind a full entry queue.
    let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
    tasks.spawn_blocking(move || {
        let _slot = slot;
        let mut visitor = StreamVisitor { tx, shutdown };
        let result = walk
            .run(Path::new(root.expose()), &mut visitor)
            .and_then(|summary| visitor.send(Event::Summary(summary)));
        let _ = completion_tx.send(result);
    });
    Ok(Box::pin(super::terminal::with_completion(
        tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok),
        completion_rx,
    )))
}

struct StreamVisitor {
    tx: mpsc::Sender<WalkEvent>,
    shutdown: CancellationToken,
}

impl StreamVisitor {
    /// Waits for the reader, but not past shutdown: a stalled reader must not
    /// hold up the drain.
    fn send(&self, event: Event) -> Result<(), Status> {
        let event = WalkEvent { event: Some(event) };
        tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => Err(Status::unavailable("file walk cancelled")),
                sent = self.tx.send(event) => {
                    sent.map_err(|_| Status::cancelled("file walk reader is gone"))
                }
            }
        })
    }
}

impl discovery::Visitor for StreamVisitor {
    fn describe(&self, path: &Path, metadata: &Metadata) -> Result<FileInfo, Status> {
        // A target this protocol cannot spell is reported as a link with no
        // target, so one such link does not end the walk.
        let symlink_target = metadata
            .is_symlink()
            .then(|| std::fs::read_link(path).ok())
            .flatten()
            .and_then(|target| path_to_string(&target).ok());
        file_info(path, metadata, symlink_target)
    }

    fn io_status(&self, error: io::Error) -> Status {
        map_io_error(error)
    }

    fn cancelled(&self) -> bool {
        self.shutdown.is_cancelled() || self.tx.is_closed()
    }

    fn deliver(&mut self, entry: FileInfo) -> Result<(), Status> {
        self.send(Event::Entry(entry))
    }
}
