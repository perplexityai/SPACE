//! node-ctl's orphan-inventory metric: what node-manager's read-only orphan
//! scan found on this node.

use pplx_space_metrics_emit::{gauge, metric_vocabulary, tag};

metric_vocabulary!(
    /// The orphan kinds that can still affect sandbox networking.
    OrphanInventoryKind {
        /// An untracked sandbox runtime process.
        Process => "process",
        /// An `sns-*` network namespace no slot owns.
        Namespace => "namespace",
        /// A sandbox veth the root forward chain still names but that no
        /// longer exists.
        NftRule => "nft_rule",
    }
);

/// `node_ctl.orphan_inventory.entries`: orphan entries of `kind` across one
/// walk of node-manager's orphan scan; one orphaned sandbox can contribute
/// several. Information only: nothing acts on it. All three kinds, zeros
/// included, are sent once per walk that completes without errors, so read the
/// latest point over a window longer than a walk: no point means unknown.
pub fn entries(kind: OrphanInventoryKind, entries: usize) {
    gauge(
        "node_ctl.orphan_inventory.entries",
        entries as f64,
        &[tag("kind", kind)],
    );
}
