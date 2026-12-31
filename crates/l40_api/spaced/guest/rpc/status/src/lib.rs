//! gRPC statuses that the guest's execution service and its file watcher
//! share: the errno-to-status mapping for I/O errors, and the marker for an
//! admission refusal.

use std::time::Duration;

use tonic::Status;

/// Mark an admission refusal before any execution work started.
pub fn refused(status: Status) -> Status {
    pplx_space_common_grpc::refused_before_start(status, Duration::from_secs(1))
}

pub fn map_io_error(error: std::io::Error) -> Status {
    if let Some(raw) = error.raw_os_error() {
        match raw {
            libc::ENOENT => return Status::not_found(error.to_string()),
            libc::EEXIST => return Status::already_exists(error.to_string()),
            libc::EACCES | libc::EPERM | libc::EROFS => {
                return Status::permission_denied(error.to_string());
            }
            libc::ENOSPC | libc::EDQUOT => {
                let mut status = Status::resource_exhausted(error.to_string());
                status.metadata_mut().insert(
                    pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
                    tonic::metadata::MetadataValue::from_static(
                        pplx_space_guest_process::status::GUEST_STORAGE_FULL,
                    ),
                );
                return status;
            }
            libc::EISDIR | libc::ENOTDIR | libc::EXDEV | libc::ELOOP | libc::ENOEXEC => {
                return Status::failed_precondition(error.to_string());
            }
            // A non-recursive remove of a directory that still has entries:
            // the path's state refuses it, as on the Windows guest.
            libc::ENOTEMPTY => return Status::failed_precondition(error.to_string()),
            // Invalid request content (EINVAL), an overlong path or path
            // component (ENAMETOOLONG), or an exec argv/env exceeding the
            // kernel's limits (E2BIG) is caller input, not a server fault.
            libc::EINVAL | libc::ENAMETOOLONG | libc::E2BIG => {
                return Status::invalid_argument(error.to_string());
            }
            // EBADMSG from the kernel signals on-device corruption; DataLoss
            // distinguishes it from generic Internal in connect codes and
            // telemetry. Retry behavior is unchanged: no layer retries
            // Internal or DataLoss.
            libc::EBADMSG => return Status::data_loss(error.to_string()),
            // A path that cannot be read as a file: opening a socket (ENXIO),
            // or seeking a FIFO or terminal (ESPIPE). The path's kind refuses
            // the request, as a directory's does; the reason tells it from a
            // hop's refusal with the same code.
            // Darwin uses a distinct socket-only EOPNOTSUPP, unlike Linux.
            raw if matches!(raw, libc::ENXIO | libc::ESPIPE)
                || (cfg!(target_os = "macos") && raw == libc::EOPNOTSUPP) =>
            {
                let mut status = Status::failed_precondition(error.to_string());
                status.metadata_mut().insert(
                    pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
                    tonic::metadata::MetadataValue::from_static(
                        pplx_space_guest_process::status::GUEST_PATH_REFUSED,
                    ),
                );
                return status;
            }
            _ => {}
        }
    }

    match error.kind() {
        std::io::ErrorKind::NotFound => Status::not_found(error.to_string()),
        std::io::ErrorKind::PermissionDenied => Status::permission_denied(error.to_string()),
        std::io::ErrorKind::InvalidInput => Status::invalid_argument(error.to_string()),
        std::io::ErrorKind::AlreadyExists => Status::already_exists(error.to_string()),
        _ => Status::internal(error.to_string()),
    }
}

#[cfg(test)]
mod tests;
