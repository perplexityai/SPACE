/// Which workers take part in firewall rules delivery. Every service that
/// reads the switch reads it here, so they agree on what turns it on: a
/// rollout target the Internal API doesn't enroll can never fetch, and its
/// rollout never completes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Enrollment {
    /// No enrollment predicate is approved: every worker is refused.
    #[default]
    Unapproved,
    /// Every live Kubernetes worker.
    EveryWorker,
}

impl Enrollment {
    /// `1`, `true`, `yes`, `on` or `enabled`, in any case, turns it on; unset
    /// or anything else keeps it off.
    pub const ENV: &'static str = "SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED";

    pub fn from_enabled(enabled: bool) -> Self {
        if enabled {
            Self::EveryWorker
        } else {
            Self::Unapproved
        }
    }

    /// Read once at startup.
    pub fn from_env() -> Self {
        let raw = std::env::var(Self::ENV).ok();
        let enrollment = Self::from_enabled(pplx_space_env_vars::env_flag(raw.as_deref(), false));
        // An unrecognized value reads as off, so record the decision next to
        // what each replica was given.
        tracing::info!(
            setting = Self::ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            every_worker_enrolled = enrollment == Self::EveryWorker,
            "firewall rules enrollment"
        );
        enrollment
    }
}
