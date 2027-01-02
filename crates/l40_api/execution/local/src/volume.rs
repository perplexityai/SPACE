use super::*;
use pplx_space_policy_decision::{Action, Decision, PathPolicy, Target};
use std::path::Path;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Eq, PartialEq)]
pub struct Directory {
    pub root: PathBuf,
    pub access: Access,
}

#[derive(Clone)]
pub struct Attachment {
    pub id: Uuid,
    pub name: String,
    pub directory: Directory,
    pub revision: u64,
}

impl Record {
    pub(super) fn paths(&self) -> Result<PathPolicy> {
        let mut rights = PathPolicy::default();
        let mut add = |action, target, path: &Path, decision| {
            rights
                .add(action, target, path, decision)
                .map_err(|_| Error::Denied)
        };
        for program in &self.context.programs {
            add(Action::Execute, Target::Exact, program, Decision::Allow)?;
        }
        for action in [Action::Read, Action::Write] {
            add(action, Target::Tree, &self.path, Decision::Allow)?;
            for grant in self.attached.values() {
                if action == Action::Read || grant.directory.access == Access::ReadWrite {
                    add(action, Target::Tree, &grant.directory.root, Decision::Allow)?;
                }
            }
            for path in &self.context.protected {
                add(action, Target::Tree, path, Decision::Deny)?;
            }
        }
        for path in &self.context.protected {
            add(Action::Execute, Target::Tree, path, Decision::Deny)?;
        }
        Ok(rights)
    }

    pub(super) async fn validate_roots(&self) -> Result<()> {
        for path in &self.context.protected {
            if !path.is_absolute()
                || path.to_str().is_none()
                || path.parent().is_none()
                || !pplx_space_policy_decision::valid_path(path)
            {
                return Err(Error::Denied);
            }
        }
        for grant in self.attached.values() {
            self.validate_directory(&grant.directory).await?;
        }
        self.paths()?;
        Ok(())
    }

    async fn validate_directory(&self, directory: &Directory) -> Result<()> {
        let root = &directory.root;
        if !self.context.directories.iter().any(|limit| {
            limit.root == *root
                && (limit.access == Access::ReadWrite || directory.access == Access::ReadOnly)
        }) || !root.is_absolute()
            || root.parent().is_none()
            || root.to_str().is_none()
            || root.starts_with(&self.path)
            || self.path.starts_with(root)
            || self.context.protected.iter().any(|p| root.starts_with(p))
            || (directory.access == Access::ReadWrite
                && self.context.programs.iter().any(|p| p.starts_with(root)))
            || tokio::fs::canonicalize(root).await?.as_os_str() != root.as_os_str()
            || !tokio::fs::metadata(root).await?.is_dir()
        {
            return Err(Error::Denied);
        }
        Ok(())
    }

    pub(super) fn profile_paths(&self, command: &mut Vec<String>, profile: &mut String) {
        for (i, grant) in self.attached.values().enumerate() {
            command.extend([
                "-D".into(),
                format!("V{i}={}", grant.directory.root.display()),
            ]);
            let ops = match grant.directory.access {
                Access::ReadOnly => "file-read*",
                Access::ReadWrite => "file-read* file-write*",
            };
            profile.push_str(&format!("(allow {ops} (subpath (param \"V{i}\")))\n"));
        }
        for (i, denied) in self.context.protected.iter().enumerate() {
            command.extend(["-D".into(), format!("D{i}={}", denied.display())]);
            profile.push_str(&format!(
                "(deny file-read* file-write* process-exec (subpath (param \"D{i}\")))\n"
            ));
        }
    }
}

impl Sandbox {
    pub async fn revision(&self) -> u64 {
        self.record.lock().await.context.revision
    }

    /// A live addition changes future starts only. The caller cannot choose
    /// a root outside the authenticated session's maximum grants.
    pub async fn attach_volume(&self, name: &str, directory: Directory) -> Result<Attachment> {
        let mut record = self.record.lock().await;
        record.context.check()?;
        if !matches!(record.state, State::Stopped | State::Running)
            || name.is_empty()
            || record.objects.values().any(|a| a.name == name)
            || name.len() > 128
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            || record.attached.values().any(|a| {
                a.name == name
                    || a.directory.root.starts_with(&directory.root)
                    || directory.root.starts_with(&a.directory.root)
            })
        {
            return Err(Error::Denied);
        }
        record.validate_directory(&directory).await?;
        record.context.check()?;
        let attachment = Attachment {
            id: Uuid::now_v7(),
            name: name.into(),
            directory,
            revision: record.context.revision,
        };
        record.attached.insert(attachment.id, attachment.clone());
        Ok(attachment)
    }

    /// Fixed profiles cannot be narrowed in place. Retire the generation
    /// before accepting new work; never replay an interrupted command.
    pub async fn detach_volume(&self, id: Uuid) -> Result<()> {
        let mut record = self.record.lock().await;
        if let Some(object) = record.objects.remove(&id) {
            object.revoked.cancel();
            return Ok(());
        }
        if !record.attached.contains_key(&id) {
            return Err(Error::Denied);
        }
        let running = record.state == State::Running;
        record.stop().await?;
        record.attached.remove(&id);
        if running {
            record.start().await?;
        }
        Ok(())
    }

    /// Apply a replacement from the trusted session resolver. Drop attachments
    /// so a prior user selection cannot silently become a grant in a new revision.
    pub async fn update_policy(&self, next: Context) -> Result<()> {
        let mut record = self.record.lock().await;
        if next.principal != record.context.principal || next.revision <= record.context.revision {
            return Err(Error::Denied);
        }
        let running = record.state == State::Running;
        record.stop().await?;
        record.attached.clear();
        record.objects.clear();
        record.context = next;
        record.context.check()?;
        if running {
            record.start().await?;
        }
        Ok(())
    }
}
