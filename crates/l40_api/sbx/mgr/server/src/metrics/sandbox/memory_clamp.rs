//! `sandbox.memory.clamped` counts guests given less memory than they asked
//! for. The API admits no more than the deployment's memory ceiling, which
//! is set to the nodes' guest maximum, so any increment means the two have
//! drifted apart: a ceiling raised on the API before the nodes, a node
//! group with a smaller maximum, a sandbox whose stored size predates a
//! lowered maximum, or a `sandbox.toml` `max_memory_mib` below the node's.
//! Alert on it above zero. `cap` names the limit that cut the request and
//! `operation` what applied it: a cold boot (`start`), counted once the VM
//! has launched, or a live resize (`update`), counted once node-manager has
//! applied the limit. A start or resize that fails first counts nothing. The
//! sandbox-manager log line `clamped sandbox guest memory` names the sandbox
//! and both sizes.

use pplx_space_metrics_emit::{counter, metric_vocabulary, tag};

metric_vocabulary! {
    /// The limit that cut a sandbox's requested guest memory.
    MemoryClampCap {
        /// The node's guest maximum, `sandbox_cgroup_memory_mib` less headroom.
        Node => "node",
        /// `max_memory_mib` in this node's `sandbox.toml`.
        SandboxConfig => "sandbox_config",
    }
}

metric_vocabulary! {
    /// What applied the clamped size.
    MemoryClampOperation {
        Start => "start",
        Update => "update",
    }
}

pub(crate) fn clamped(cap: MemoryClampCap, operation: MemoryClampOperation) {
    counter(
        "sandbox.memory.clamped",
        1,
        &[tag("cap", cap), tag("operation", operation)],
    );
}
