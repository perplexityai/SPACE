//! A session-scoped job per execution, never a login item or an automatically
//! respawned VM. The label and socket are unique to one durable activation.
use pplx_space_public_api::OperationId;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::process::Command;
use tonic::Status;

#[derive(Clone)]
pub(super) struct Job {
    pub generation: OperationId,
    pub socket: PathBuf,
    plist: PathBuf,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum State {
    Absent,
    Running,
    Inactive,
}

impl Job {
    pub fn new(generation: OperationId, socket: PathBuf, jobs: &Path) -> Self {
        Self {
            generation,
            socket,
            plist: jobs.join(format!("{generation}.plist")),
        }
    }
    fn label(&self) -> String {
        format!(
            "ai.perplexity.space.local.{}",
            self.generation.as_uuid().simple()
        )
    }
    fn domain() -> String {
        format!("gui/{}", nix::unistd::geteuid())
    }
    fn target(&self) -> String {
        format!("{}/{}", Self::domain(), self.label())
    }

    async fn ctl(args: &[&str]) -> Result<std::process::Output, Status> {
        tokio::time::timeout(
            Duration::from_secs(10),
            Command::new("/bin/launchctl")
                .args(args)
                .env("LC_ALL", "C")
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| Status::unavailable("launchctl timed out"))?
        .map_err(|e| Status::unavailable(format!("launchctl: {e}")))
    }
    fn checked(out: std::process::Output) -> Result<(), Status> {
        if out.status.success() {
            return Ok(());
        }
        Err(Status::unavailable(format!(
            "launchctl {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        )))
    }
    pub async fn state(&self) -> Result<State, Status> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let out = Self::ctl(&["print", &self.target()]).await?;
            if out.status.code() == Some(113) {
                return Ok(State::Absent);
            }
            if !out.status.success() {
                Self::checked(out)?;
                unreachable!()
            }
            if let Some(state) = self.registered_state(&String::from_utf8_lossy(&out.stdout))? {
                return Ok(state);
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::unavailable(
                    "launchd job state is inconclusive; execution was not replaced",
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    fn registered_state(&self, detail: &str) -> Result<Option<State>, Status> {
        let field = |name: &str| {
            detail.lines().find_map(|line| {
                let (key, value) = line.strip_prefix('\t')?.split_once(" = ")?;
                (key == name).then_some(value)
            })
        };
        if field("path").map(Path::new) != Some(self.plist.as_path()) {
            return Err(Status::failed_precondition(
                "launchd job definition does not match this deployment",
            ));
        }
        // A registered one-shot job also remains listed after its process exits.
        // Match only top-level fields, not pid/state of nested resource coalitions.
        if field("pid")
            .and_then(|v| v.parse::<u32>().ok())
            .is_some_and(|p| p > 0)
        {
            Ok(Some(State::Running))
        } else if field("state") == Some("not running")
            && field("runs")
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|n| n > 0)
        {
            Ok(Some(State::Inactive))
        } else {
            // Registered but not yet spawned, transitioning, or an unknown print format.
            Ok(None)
        }
    }
    pub async fn launch(&self, executable: &Path, args: &[&Path]) -> Result<(), Status> {
        fn string(s: &str) -> String {
            format!(
                "<string>{}</string>",
                s.replace('&', "&amp;")
                    .replace('<', "&lt;")
                    .replace('>', "&gt;")
            )
        }
        let mut argv = String::new();
        for p in std::iter::once(executable).chain(args.iter().copied()) {
            argv.push_str(&string(
                p.to_str()
                    .ok_or_else(|| Status::invalid_argument("job path is not UTF-8"))?,
            ));
        }
        let content = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><plist version="1.0"><dict><key>Label</key>{}<key>ProgramArguments</key><array>{argv}</array><key>RunAtLoad</key><true/><key>KeepAlive</key><false/><key>ExitTimeOut</key><integer>20</integer></dict></plist>"#,
            string(&self.label())
        );
        // One private directory, fixed generation, atomic publication before bootstrap.
        let tmp = self.plist.with_extension("tmp");
        tokio::fs::write(&tmp, content)
            .await
            .map_err(super::manager::io_error)?;
        tokio::fs::rename(tmp, &self.plist)
            .await
            .map_err(super::manager::io_error)?;
        Self::checked(
            Self::ctl(&[
                "bootstrap",
                &Self::domain(),
                self.plist
                    .to_str()
                    .ok_or_else(|| Status::invalid_argument("invalid plist path"))?,
            ])
            .await?,
        )
    }
    pub async fn unregister(&self) -> Result<(), Status> {
        if self.state().await? != State::Absent {
            Self::checked(Self::ctl(&["bootout", &self.target()]).await?)?;
        }
        Ok(())
    }
    /// Old running jobs do not perform the lifetime handshake. Check their
    /// immutable launch arguments, not the version of the current controller.
    pub async fn has_grace(&self) -> Result<bool, Status> {
        Ok(tokio::fs::read_to_string(&self.plist)
            .await
            .map_err(super::manager::io_error)?
            .contains("<string>--controller-grace</string>"))
    }
    pub async fn expired_cleanly(&self) -> Result<bool, Status> {
        match tokio::fs::read(self.socket.with_extension("clean")).await {
            Ok(record) => Ok(record == crate::grace::receipt(self.generation.as_uuid()).as_bytes()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(super::manager::io_error(e)),
        }
    }
    pub async fn terminate(&self) -> Result<(), Status> {
        Self::checked(Self::ctl(&["kill", "SIGTERM", &self.target()]).await?)
    }
    pub async fn remove_files(&self) -> Result<(), Status> {
        for path in [
            &self.plist,
            &self.socket.with_extension("clean"),
            &self.socket.with_extension("idle"),
            &self.socket.with_extension("done-tmp"),
        ] {
            match tokio::fs::remove_file(path).await {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                result => result.map_err(super::manager::io_error)?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn only_the_assigned_generations_clean_expiry_means_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let job = Job::new(
            OperationId::new(),
            dir.path().join("worker.sock"),
            dir.path(),
        );
        let clean = job.socket.with_extension("clean");
        assert!(!job.expired_cleanly().await.unwrap());
        for invalid in [
            "drained\n".into(),
            "partial".into(),
            crate::grace::receipt(OperationId::new().as_uuid()),
        ] {
            tokio::fs::write(&clean, invalid).await.unwrap();
            assert!(!job.expired_cleanly().await.unwrap());
        }
        tokio::fs::write(clean, crate::grace::receipt(job.generation.as_uuid()))
            .await
            .unwrap();
        assert!(job.expired_cleanly().await.unwrap());
    }
    #[test]
    fn only_owned_top_level_job_evidence_identifies_an_execution() {
        let job = Job::new(
            OperationId::new(),
            "/tmp/test.sock".into(),
            Path::new("/tmp/jobs"),
        );
        for (detail, expected) in [
            ("\tstate = running\n\tpid = 42", Some(State::Running)),
            (
                "\tstate = not running\n\truns = 1\n\t\tpid = 42",
                Some(State::Inactive),
            ),
            ("\tstate = not running\n\truns = 0", None),
            ("\tstate = spawn scheduled\n\t\tpid = 42", None),
            ("\tunknown = layout", None),
        ] {
            assert_eq!(
                job.registered_state(&format!("\tpath = {}\n{detail}", job.plist.display()))
                    .unwrap(),
                expected
            );
        }
        assert_eq!(
            job.registered_state("\tpath = /some/other/job.plist\n\tpid = 42")
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }
}
