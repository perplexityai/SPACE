use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Component, Path};

use serde::Serialize;

use super::RegistryError;

pub struct EcrPullAuth {
    registry: String,
    authorization_token: String,
}

pub struct EcrAuthDirectory(tempfile::TempDir);

#[derive(Serialize)]
struct HostsFile<'a> {
    server: String,
    capabilities: [&'static str; 2],
    header: HostsHeader<'a>,
}

#[derive(Serialize)]
struct HostsHeader<'a> {
    #[serde(rename = "Authorization")]
    authorization: &'a str,
}

impl EcrPullAuth {
    /// `registry` is the registry host as [`oci_spec::distribution::Reference::registry`] returns
    /// it. [`Self::materialize`] uses it as one directory name and as the `https://` server.
    pub fn new(registry: String, authorization_token: String) -> Self {
        Self {
            registry,
            authorization_token,
        }
    }

    /// Fails with [`RegistryError::RegistryNotPathComponent`] when `registry` is not exactly one
    /// normal path component.
    pub fn materialize(
        &self,
        root: &Path,
        prefix: &str,
    ) -> Result<EcrAuthDirectory, RegistryError> {
        let mut components = Path::new(&self.registry).components();
        let is_one_component = matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(name)), None) if name == self.registry.as_str()
        );
        if !is_one_component {
            return Err(RegistryError::RegistryNotPathComponent);
        }
        let directory = tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(root)
            .map_err(|source| RegistryError::EcrAuthDirectory {
                path: root.to_path_buf(),
                source,
            })?;
        let registry_dir = directory.path().join(&self.registry);
        fs::create_dir(&registry_dir).map_err(|source| RegistryError::EcrAuthDirectory {
            path: registry_dir.clone(),
            source,
        })?;
        let hosts_path = registry_dir.join("hosts.toml");
        let authorization = format!("Basic {}", self.authorization_token);
        let contents = toml::to_string(&HostsFile {
            server: format!("https://{}", self.registry),
            capabilities: ["pull", "resolve"],
            header: HostsHeader {
                authorization: &authorization,
            },
        })
        .map_err(|source| RegistryError::EcrAuthSerialization { source })?;
        let mut hosts_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&hosts_path)
            .map_err(|source| RegistryError::EcrAuthFile {
                path: hosts_path.clone(),
                source,
            })?;
        hosts_file
            .write_all(contents.as_bytes())
            .map_err(|source| RegistryError::EcrAuthFile {
                path: hosts_path,
                source,
            })?;
        Ok(EcrAuthDirectory(directory))
    }
}

impl EcrAuthDirectory {
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}
