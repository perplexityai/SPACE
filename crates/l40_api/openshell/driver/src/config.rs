//! Runtime configuration for the SPACE OpenShell compute driver.

use std::path::PathBuf;

/// Default SPACE template advertised as the driver's default sandbox image.
pub const DEFAULT_SANDBOX_IMAGE: &str = "seed:latest";

/// Configuration errors returned when validating [`DriverConfig`].
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("socket_path must not be empty")]
    EmptySocketPath,
    #[error("space_api_endpoint must start with http:// or https:// and include a host")]
    InvalidSpaceApiEndpoint,
    #[error("default_image must not be empty")]
    EmptyDefaultImage,
}

/// Configuration supplied by CLI flags or environment variables so each
/// deployment environment (local, experimental, demo) injects its own Unix
/// socket path and SPACE native API endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriverConfig {
    /// Local Unix domain socket path where the gRPC `ComputeDriver` listens.
    pub socket_path: PathBuf,
    /// Base URL for the SPACE native API (for example `https://api.space.example`).
    pub space_api_endpoint: String,
    /// Default SPACE sandbox template advertised in `GetCapabilities`.
    pub default_image: String,
    /// Whether the OpenShell Gateway manages sandbox stop/start across restarts.
    pub gateway_manages_lifecycle: bool,
}

impl DriverConfig {
    /// Constructs a [`DriverConfig`] with sensible defaults for optional fields.
    #[must_use]
    pub fn new(socket_path: PathBuf, space_api_endpoint: String) -> Self {
        Self {
            socket_path,
            space_api_endpoint,
            default_image: DEFAULT_SANDBOX_IMAGE.to_owned(),
            gateway_manages_lifecycle: true,
        }
    }

    /// Validates all required configuration fields before binding the socket.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.socket_path.as_os_str().is_empty() {
            return Err(ConfigError::EmptySocketPath);
        }
        let endpoint = self.space_api_endpoint.trim();
        let rest = endpoint
            .strip_prefix("https://")
            .or_else(|| endpoint.strip_prefix("http://"))
            .ok_or(ConfigError::InvalidSpaceApiEndpoint)?;
        if rest.is_empty() || rest.starts_with('/') || rest.chars().any(char::is_whitespace) {
            return Err(ConfigError::InvalidSpaceApiEndpoint);
        }
        if self.default_image.trim().is_empty() {
            return Err(ConfigError::EmptyDefaultImage);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_config_passes_validation() {
        let cfg = DriverConfig::new(
            PathBuf::from("/tmp/openshell-space.sock"),
            "https://space.example.invalid".to_owned(),
        );
        assert_eq!(cfg.validate(), Ok(()));
        assert_eq!(cfg.default_image, DEFAULT_SANDBOX_IMAGE);
        assert!(cfg.gateway_manages_lifecycle);
    }

    #[test]
    fn empty_socket_path_is_rejected() {
        let cfg = DriverConfig::new(PathBuf::new(), "http://127.0.0.1:8080".to_owned());
        assert_eq!(cfg.validate(), Err(ConfigError::EmptySocketPath));
    }

    #[test]
    fn invalid_space_api_endpoints_are_rejected() {
        for bad in [
            "",
            "ftp://example.com",
            "https://",
            "https:///path",
            "http://a b",
        ] {
            let cfg = DriverConfig::new(PathBuf::from("/tmp/d.sock"), bad.to_owned());
            assert_eq!(
                cfg.validate(),
                Err(ConfigError::InvalidSpaceApiEndpoint),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn empty_default_image_is_rejected() {
        let mut cfg = DriverConfig::new(
            PathBuf::from("/tmp/d.sock"),
            "http://127.0.0.1:8080".to_owned(),
        );
        cfg.default_image = "   ".to_owned();
        assert_eq!(cfg.validate(), Err(ConfigError::EmptyDefaultImage));
    }
}
