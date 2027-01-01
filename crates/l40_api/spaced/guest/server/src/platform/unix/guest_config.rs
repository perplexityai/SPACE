//! Linux/Unix guest configuration controller owned by `spaced-guest-svc`.
//!
//! Applies declarative guest OS settings (starting with `access.privilege_elevation`
//! via `/etc/sudoers.d/90-space-guest-access`) and cleans up legacy workload sudoers
//! drop-ins and sudo timestamps when disabled.

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pplx_space_guest_config::PrivilegeElevation;
use pplx_space_guest_process::GuestUserName;
use tokio::sync::Mutex;
use tonic::Status;

const DEFAULT_SUDOERS_DIR: &str = "/etc/sudoers.d";
const SPACE_SUDOERS_DROPIN: &str = "90-space-guest-access";
const DEFAULT_SUDO_TIMESTAMP_DIRS: &[&str] =
    &["/run/sudo/ts", "/var/db/sudo/ts", "/var/lib/sudo/ts"];
const SUDOERS_FILE_MODE: u32 = 0o440;

pub(super) enum Generation {
    Access(u64),
    Confinement(u64),
}

pub(super) struct GuestConfigController {
    sudoers_dir: PathBuf,
    sudo_timestamp_dirs: Vec<PathBuf>,
    workload_user: GuestUserName,
    applied_generation: Arc<AtomicU64>,
    /// Newest generation that started to apply, even if it failed.
    attempted_generation: Arc<AtomicU64>,
    apply_lock: Arc<Mutex<()>>,
}

impl GuestConfigController {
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
            applied_generation: Arc::new(AtomicU64::new(0)),
            attempted_generation: Arc::new(AtomicU64::new(0)),
            apply_lock: Arc::new(Mutex::new(())),
        }
    }

    #[cfg(test)]
    pub(super) async fn apply_privilege_elevation(
        &self,
        privilege_elevation: PrivilegeElevation,
        generation: u64,
    ) -> Result<u64, Status> {
        self.apply(privilege_elevation, Generation::Access(generation), |_| {
            Ok(())
        })
        .await
    }

    /// Apply every guest setting of `generation` under one lock, or none of
    /// them when a newer generation came first. `apply_rest` covers the
    /// settings other than `privilege_elevation`. It is told whether elevation
    /// was changed: if not, it may take access away but not give any. Returns
    /// the generation in effect.
    pub(super) async fn apply(
        &self,
        privilege_elevation: PrivilegeElevation,
        revision: Generation,
        apply_rest: impl FnOnce(bool) -> Result<(), Status> + Send + 'static,
    ) -> Result<u64, Status> {
        let guard = Arc::clone(&self.apply_lock).lock_owned().await;
        let sudoers_dir = self.sudoers_dir.clone();
        let sudo_timestamp_dirs = self.sudo_timestamp_dirs.clone();
        let workload_user = self.workload_user.clone();
        let applied_generation = Arc::clone(&self.applied_generation);
        let attempted_generation = Arc::clone(&self.attempted_generation);

        let applied = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            // Both operations serialize access changes, but only the manager
            // advances the access fence. The execution service owns the
            // profile generation and pinned maximum, including after a lost reply.
            let generation = match revision {
                Generation::Access(generation) => {
                    let current = applied_generation.load(Ordering::Acquire);
                    if generation < current {
                        return Ok::<u64, Status>(current);
                    }
                    if generation < attempted_generation.fetch_max(generation, Ordering::AcqRel) {
                        return Err(Status::aborted("a newer guest config came first"));
                    }
                    generation
                }
                Generation::Confinement(generation) => generation,
            };
            let elevation = apply_blocking(
                &sudoers_dir,
                &sudo_timestamp_dirs,
                &workload_user,
                privilege_elevation,
                generation,
            );
            let rest = apply_rest(elevation.is_ok());
            elevation.and(rest)?;
            if matches!(revision, Generation::Access(_)) {
                applied_generation.store(generation, Ordering::Release);
            }
            Ok::<u64, Status>(generation)
        })
        .await
        .map_err(|error| Status::internal(format!("guest config task failed: {error}")))??;

        Ok(applied)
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
                file.set_permissions(std::fs::Permissions::from_mode(SUDOERS_FILE_MODE))?;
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
            let legacy_dropin_path = sudoers_dir.join(workload_user.as_str());
            remove_if_present(&legacy_dropin_path)?;
            for dir in sudo_timestamp_dirs {
                let ts_path = dir.join(workload_user.as_str());
                remove_timestamp_best_effort(&ts_path);
            }
            Ok(())
        }
    }
}

fn remove_timestamp_best_effort(path: &std::path::Path) {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            tracing::warn!(
                path = %path.display(),
                error = %error,
                "failed to inspect sudo timestamp path during disable"
            );
            return;
        }
    };
    let result = if metadata.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    if let Err(error) = result
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            path = %path.display(),
            error = %error,
            "failed to remove sudo timestamp path during disable"
        );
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

        let controller = GuestConfigController::with_paths(
            sudoers_dir.clone(),
            vec![ts_dir],
            GuestUserName::parse("user").expect("valid user"),
        );
        assert_eq!(controller.applied_generation(), 0);

        let gen1 = controller
            .apply_privilege_elevation(PrivilegeElevation::Disabled, 1)
            .await
            .expect("disable succeeds");
        assert_eq!(gen1, 1);
        assert_eq!(controller.applied_generation(), 1);
        assert!(!legacy_dropin.exists());
        assert!(!ts_file.exists());
        assert!(!sudoers_dir.join(SPACE_SUDOERS_DROPIN).exists());

        let gen2 = controller
            .apply_privilege_elevation(PrivilegeElevation::Enabled, 2)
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

        controller
            .apply_privilege_elevation(PrivilegeElevation::Disabled, 3)
            .await
            .expect("second disable succeeds");
        assert!(!dropin.exists());
        assert_eq!(controller.applied_generation(), 3);
    }

    #[tokio::test]
    async fn the_rest_learns_of_a_failed_sudo_change() {
        let file = tempfile::NamedTempFile::new().expect("tempfile");
        let controller = GuestConfigController::with_paths(
            // Not a directory, so nothing in it can be written or removed.
            file.path().to_path_buf(),
            Vec::new(),
            GuestUserName::parse("user").expect("valid user"),
        );
        for (elevation, generation, told) in [
            (PrivilegeElevation::Enabled, 1, Some(false)),
            (PrivilegeElevation::Disabled, 3, Some(false)),
            // Late: generation 3 failed, but it was newer.
            (PrivilegeElevation::Disabled, 2, None),
        ] {
            let elevation_changed = Arc::new(std::sync::Mutex::new(None));
            let seen = Arc::clone(&elevation_changed);
            controller
                .apply(elevation, Generation::Access(generation), move |changed| {
                    *seen.lock().expect("lock") = Some(changed);
                    Ok(())
                })
                .await
                .expect_err("sudo cannot be changed");
            assert_eq!(
                *elevation_changed.lock().expect("lock"),
                told,
                "generation {generation}"
            );
            assert_eq!(controller.applied_generation(), 0);
        }
    }

    /// A disable that overtook a slower enable must win: the older request may
    /// touch neither sudo nor the settings applied with it.
    #[tokio::test]
    async fn an_older_generation_changes_nothing() {
        let root = tempfile::tempdir().expect("tempdir");
        let controller = GuestConfigController::with_paths(
            root.path().to_path_buf(),
            Vec::new(),
            GuestUserName::parse("user").expect("valid user"),
        );
        let ssh_enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let set_ssh = |enabled| {
            let ssh_enabled = Arc::clone(&ssh_enabled);
            move |_| {
                ssh_enabled.store(enabled, Ordering::Release);
                Ok(())
            }
        };

        for (privilege, generation, ssh) in [
            (PrivilegeElevation::Disabled, 2, false),
            (PrivilegeElevation::Enabled, 1, true),
        ] {
            let applied = controller
                .apply(privilege, Generation::Access(generation), set_ssh(ssh))
                .await
                .expect("apply succeeds");
            assert_eq!(applied, 2);
        }
        assert!(!ssh_enabled.load(Ordering::Acquire));
        assert!(!root.path().join(SPACE_SUDOERS_DROPIN).exists());
    }
}
