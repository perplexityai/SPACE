//! Linux/Unix guest access controller owned by `spaced-guest-svc`.
//!
//! Manages SPACE-owned privilege elevation grants via `/etc/sudoers.d/00-space-guest-access`
//! and cleans up legacy workload sudoers drop-ins and sudo timestamps when disabled.

use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use pplx_space_guest_access::PrivilegeElevation;
use pplx_space_guest_process::GuestUserName;
use tokio::sync::Mutex;
use tonic::Status;

const DEFAULT_SUDOERS_DIR: &str = "/etc/sudoers.d";
const SPACE_SUDOERS_DROPIN: &str = "00-space-guest-access";
const DEFAULT_SUDO_TIMESTAMP_DIRS: &[&str] = &["/run/sudo/ts", "/var/db/sudo/lectured"];
const SUDOERS_FILE_MODE: u32 = 0o440;

pub(super) struct GuestAccessController {
    sudoers_dir: PathBuf,
    sudo_timestamp_dirs: Vec<PathBuf>,
    workload_user: GuestUserName,
    applied_generation: AtomicU64,
    apply_lock: Mutex<()>,
}

impl GuestAccessController {
    pub(super) fn new(workload_user: GuestUserName) -> Self {
        Self::with_paths(
            PathBuf::from(DEFAULT_SUDOERS_DIR),
            DEFAULT_SUDO_TIMESTAMP_DIRS
                .iter()
                .map(PathBuf::from)
                .collect(),
            workload_user,
        )
    }

    pub(super) fn with_paths(
        sudoers_dir: PathBuf,
        sudo_timestamp_dirs: Vec<PathBuf>,
        workload_user: GuestUserName,
    ) -> Self {
        Self {
            sudoers_dir,
            sudo_timestamp_dirs,
            workload_user,
            applied_generation: AtomicU64::new(0),
            apply_lock: Mutex::new(()),
        }
    }

    pub(super) async fn apply(
        &self,
        privilege_elevation: PrivilegeElevation,
        generation: u64,
    ) -> Result<u64, Status> {
        let _guard = self.apply_lock.lock().await;
        let sudoers_dir = self.sudoers_dir.clone();
        let sudo_timestamp_dirs = self.sudo_timestamp_dirs.clone();
        let workload_user = self.workload_user.clone();

        tokio::task::spawn_blocking(move || {
            apply_blocking(
                &sudoers_dir,
                &sudo_timestamp_dirs,
                &workload_user,
                privilege_elevation,
                generation,
            )
        })
        .await
        .map_err(|error| Status::internal(format!("guest access task failed: {error}")))??;

        self.applied_generation.store(generation, Ordering::Release);
        Ok(generation)
    }

    #[cfg(test)]
    pub(super) fn applied_generation(&self) -> u64 {
        self.applied_generation.load(Ordering::Acquire)
    }
}

fn apply_blocking(
    sudoers_dir: &std::path::Path,
    sudo_timestamp_dirs: &[PathBuf],
    workload_user: &GuestUserName,
    privilege_elevation: PrivilegeElevation,
    generation: u64,
) -> Result<(), Status> {
    let dropin_path = sudoers_dir.join(SPACE_SUDOERS_DROPIN);
    match privilege_elevation {
        PrivilegeElevation::Enabled => {
            std::fs::create_dir_all(sudoers_dir).map_err(|error| {
                Status::internal(format!(
                    "creating sudoers directory {}: {error}",
                    sudoers_dir.display()
                ))
            })?;
            let temp_name = format!(
                ".{SPACE_SUDOERS_DROPIN}.tmp.{}.{generation}",
                std::process::id()
            );
            let temp_path = sudoers_dir.join(temp_name);
            let rule = format!("{} ALL=(ALL) NOPASSWD:ALL\n", workload_user.as_str());
            let write_result = (|| -> std::io::Result<()> {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .mode(SUDOERS_FILE_MODE)
                    .open(&temp_path)?;
                file.write_all(rule.as_bytes())?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(&temp_path, &dropin_path)?;
                Ok(())
            })();
            if let Err(error) = write_result {
                let _ = std::fs::remove_file(&temp_path);
                return Err(Status::internal(format!(
                    "writing sudoers drop-in {}: {error}",
                    dropin_path.display()
                )));
            }
            Ok(())
        }
        PrivilegeElevation::Disabled => {
            remove_if_present(&dropin_path)?;
            // Clean up any legacy image-provided drop-in for the workload user
            // so `disabled` converges regardless of prior image state.
            let legacy_dropin_path = sudoers_dir.join(workload_user.as_str());
            remove_if_present(&legacy_dropin_path)?;
            for dir in sudo_timestamp_dirs {
                let ts_path = dir.join(workload_user.as_str());
                let _ = std::fs::remove_file(&ts_path);
                let _ = std::fs::remove_dir_all(&ts_path);
            }
            Ok(())
        }
    }
}

fn remove_if_present(path: &std::path::Path) -> Result<(), Status> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Status::internal(format!(
            "removing sudoers drop-in {}: {error}",
            path.display()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[tokio::test]
    async fn enable_and_disable_manage_dropin_and_cleanup_legacy() {
        let root = tempfile::tempdir().expect("tempdir");
        let sudoers_dir = root.path().join("sudoers.d");
        let ts_dir = root.path().join("ts");
        std::fs::create_dir_all(&sudoers_dir).expect("create sudoers.d");
        std::fs::create_dir_all(&ts_dir).expect("create ts");

        let legacy_dropin = sudoers_dir.join("user");
        std::fs::write(&legacy_dropin, "user ALL=(ALL) NOPASSWD:ALL\n").expect("seed legacy");
        let ts_file = ts_dir.join("user");
        std::fs::write(&ts_file, b"ts").expect("seed timestamp");

        let controller = GuestAccessController::with_paths(
            sudoers_dir.clone(),
            vec![ts_dir],
            GuestUserName::parse("user").expect("valid user"),
        );
        assert_eq!(controller.applied_generation(), 0);

        // Disabling removes legacy drop-in and timestamp even before any enable.
        let gen1 = controller
            .apply(PrivilegeElevation::Disabled, 1)
            .await
            .expect("disable succeeds");
        assert_eq!(gen1, 1);
        assert_eq!(controller.applied_generation(), 1);
        assert!(!legacy_dropin.exists());
        assert!(!ts_file.exists());
        assert!(!sudoers_dir.join(SPACE_SUDOERS_DROPIN).exists());

        // Enabling writes the SPACE-owned drop-in with mode 0440.
        let gen2 = controller
            .apply(PrivilegeElevation::Enabled, 2)
            .await
            .expect("enable succeeds");
        assert_eq!(gen2, 2);
        let dropin = sudoers_dir.join(SPACE_SUDOERS_DROPIN);
        assert_eq!(
            std::fs::read_to_string(&dropin).expect("read dropin"),
            "user ALL=(ALL) NOPASSWD:ALL\n"
        );
        let mode = std::fs::metadata(&dropin)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, SUDOERS_FILE_MODE);

        // Disabling again removes the SPACE-owned drop-in idempotently.
        controller
            .apply(PrivilegeElevation::Disabled, 3)
            .await
            .expect("second disable succeeds");
        assert!(!dropin.exists());
        assert_eq!(controller.applied_generation(), 3);
    }
}
