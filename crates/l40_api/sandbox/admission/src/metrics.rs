//! The metric families the per-client limiters emit. Their names keep the
//! `sandbox.api.` prefix they had in space-api; `client_live_cap` is also
//! emitted by the cluster controller, whose public-operation dispatcher builds
//! its own live cap.

use pplx_space_substrate::metrics::sandbox::api::ClientIdTag;

/// The per-client live cap: how many sandboxes with a live runtime one
/// client key may hold at once.
pub mod client_live_cap {
    use pplx_space_metrics_emit::{counter, tag};

    /// The cap's verdict for one check.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Decision {
        Admitted,
        Rejected,
    }

    impl Decision {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Admitted => "admitted",
                Self::Rejected => "rejected",
            }
        }
    }

    /// Why the cap reached its decision. Every fail-open reason accompanies
    /// an `admitted` decision.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Reason {
        /// Counted, and under the cap.
        UnderCap,
        /// Counted, and at the count cap.
        AtCap,
        /// Summed declared memory, and over the memory cap.
        AtMemoryCap,
        /// The activation's own sandbox was already pending: renewed.
        AlreadyPending,
        /// The pending set kept moving under the check; refused after the
        /// last pass.
        Contended,
        /// The shared Redis store failed; the cap fails open.
        StoreUnavailable,
        /// A cap is configured but there's no usable Redis store.
        Misconfigured,
        /// The substrate has no per-client inventory.
        Unsupported,
        /// The pod reflector hasn't finished its initial list.
        PodCacheCold,
        /// The pod reflector can't be trusted, so the check counted the
        /// pending set alone and admitted. A refusal there is `at_cap`.
        PodCacheStale,
        /// A cap is configured but activation client attribution is off, so
        /// no pod carries a client label to count.
        AttributionDisabled,
    }

    impl Reason {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::UnderCap => "under_cap",
                Self::AtCap => "at_cap",
                Self::AtMemoryCap => "at_memory_cap",
                Self::AlreadyPending => "already_pending",
                Self::Contended => "contended",
                Self::StoreUnavailable => "store_unavailable",
                Self::Misconfigured => "misconfigured",
                Self::Unsupported => "unsupported",
                Self::PodCacheCold => "pod_cache_cold",
                Self::PodCacheStale => "pod_cache_stale",
                Self::AttributionDisabled => "attribution_disabled",
            }
        }
    }

    /// Where the check ran: reserved before any token was spent, or a
    /// read-only pre-check before a deferred charge.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Check {
        Reserve,
        Precheck,
    }

    impl Check {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Reserve => "reserve",
                Self::Precheck => "precheck",
            }
        }
    }

    /// One cap decision. `client_key` is the resolved key, which the key set
    /// bounds; never pass a raw client id.
    pub fn decision(check: Check, decision: Decision, reason: Reason, client_key: &str) {
        counter(
            "sandbox.api.client_live_cap.decision",
            1,
            &[
                tag("check", check.as_str()),
                tag("decision", decision.as_str()),
                tag("reason", reason.as_str()),
                tag("client_key", client_key),
            ],
        );
    }
}

/// Metrics for the space-api per-client concurrency limiter, which caps how
/// many sandbox create, fork, reconnect and resume operations a single client
/// (identified by the `X-Client-ID` header) may have in flight at once.
pub mod client_limit {
    use super::ClientIdTag;
    use pplx_space_metrics_emit::{counter, gauge, tag};

    /// Which control-plane-touching operation the limiter is gating.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Operation {
        Create,
        Fork,
        Reconnect,
        /// ECW resume: a restore of a paused (SPACE-suspended) sandbox.
        Resume,
    }

    impl Operation {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Create => "create",
                Self::Fork => "fork",
                Self::Reconnect => "reconnect",
                Self::Resume => "resume",
            }
        }
    }

    impl std::fmt::Display for Operation {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }

    /// The limiter's verdict for one request. `WouldReject` is the observe-mode
    /// counterpart of `Rejected`: the request was admitted anyway, but it would
    /// have been rejected under enforcement.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Decision {
        Admitted,
        Rejected,
        WouldReject,
    }

    impl Decision {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Admitted => "admitted",
                Self::Rejected => "rejected",
                Self::WouldReject => "would_reject",
            }
        }
    }

    impl std::fmt::Display for Decision {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }

    /// Why the limiter reached its decision.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum Reason {
        /// Admitted with capacity to spare.
        None,
        /// The client is at its concurrent-operation cap.
        ConcurrencyFull,
        /// The limiter is turned off (env kill-switch or a zero cap), so every
        /// request is admitted without tracking a slot.
        Disabled,
        /// The shared Redis store was reachable but a runtime op failed; the
        /// limiter fails open (admits). Accompanies an `admitted` decision —
        /// alert on a sustained rate.
        StoreUnavailable,
        /// The limiter is enabled but has no usable Redis store (missing/invalid
        /// `SPACE_REDIS_URL`), so it admits everything for the process lifetime.
        /// Accompanies an `admitted` decision — page on it: the guardrail is
        /// silently absent.
        Misconfigured,
    }

    impl Reason {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::None => "none",
                Self::ConcurrencyFull => "concurrency_full",
                Self::Disabled => "disabled",
                Self::StoreUnavailable => "store_unavailable",
                Self::Misconfigured => "misconfigured",
            }
        }
    }

    impl std::fmt::Display for Reason {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }

    /// Whether the request was tracked in its own client bucket. Requests
    /// without an `X-Client-ID`, or with one the allowlist doesn't list, share
    /// a single `unspecified` bucket. [`decision`] derives it from the bounded
    /// [`ClientIdTag`]; the raw header value never becomes a tag.
    #[derive(Debug, Clone, Copy, Eq, PartialEq)]
    pub enum ClientScope {
        Client,
        Unspecified,
    }

    impl ClientScope {
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Client => "client",
                Self::Unspecified => "unspecified",
            }
        }
    }

    impl std::fmt::Display for ClientScope {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }

    impl From<ClientIdTag> for ClientScope {
        fn from(client_id: ClientIdTag) -> Self {
            if client_id.has_own_bucket() {
                Self::Client
            } else {
                Self::Unspecified
            }
        }
    }

    /// One limiter verdict, tagged with the bounded `client_id` so an observe
    /// or enforce rollout can be read per caller. `client_scope` is derived
    /// from it, so the two can't disagree.
    pub fn decision(
        operation: Operation,
        decision: Decision,
        reason: Reason,
        client_id: ClientIdTag,
    ) {
        counter(
            "sandbox.api.client_concurrency.decision",
            1,
            &[
                tag("operation", operation.as_str()),
                tag("decision", decision.as_str()),
                tag("reason", reason.as_str()),
                tag("client_scope", ClientScope::from(client_id).as_str()),
                tag("client_id", client_id.as_str()),
            ],
        );
    }

    /// Liveness tick for the per-client concurrency limiter, written on a timer
    /// rather than on a gated request.
    ///
    /// The per-client sibling of
    /// `sandbox::admission::cluster_heartbeat`, which documents the
    /// mechanism and its limits; the counter it breaks the silence of is
    /// [`decision`], written only when a request is actually gated.
    pub fn heartbeat() {
        counter("sandbox.api.client_concurrency.heartbeat", 1, &[]);
    }

    /// The acquiring client's cluster-wide in-flight slot count at admit time,
    /// sampled per admit. A single untagged gauge, so it reflects whichever
    /// client (or the shared `unspecified` bucket) last admitted — not a total
    /// across clients or a per-replica count.
    pub fn in_flight(value: usize) {
        gauge(
            "sandbox.api.client_concurrency.in_flight",
            value as f64,
            &[],
        );
    }
}
