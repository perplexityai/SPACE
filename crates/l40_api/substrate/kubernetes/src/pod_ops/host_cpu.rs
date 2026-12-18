//! Host-CPU-aware restore placement: the capture CPU a restore pod must
//! require and the published CPUs it stays off.

use super::*;

impl KubernetesSubstrate {
    /// The capture host CPU a restore pod must require so it lands only where
    /// the snapshot's vCPU state can be loaded, or `None` to render no CPU
    /// constraint. Always `None` while
    /// [`SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV`](pplx_space_sandbox_pod::SANDBOX_RESTORE_HOST_CPU_PLACEMENT_ENABLED_ENV)
    /// is off, which also leaves the source-aware shortlist unfiltered.
    ///
    /// Only a restore from a remote full snapshot gets one. A disk-only
    /// restore (a `stopped` sandbox, a stopped evacuation's re-placement, or a
    /// cold-boot runtime upgrade) carries no vCPU state. A local-only
    /// restore has no storage URI and is pre-bound to the node that holds its
    /// bytes, so there's no snapshot row to read and no other node to choose.
    /// A snapshot with no recorded CPU is constrained by the live label of
    /// the node that uploaded it while that node is still in the cluster
    /// ([`Self::capture_host_cpu`]), and stays unconstrained otherwise.
    /// An evacuation's cohort pin, a required environment, and the node-group
    /// set narrow which nodes count, since the pod builder ANDs all of them
    /// with the CPU term.
    ///
    /// The capture CPU becomes a `NotIn` exclusion of every published identity
    /// that can't load it ([`Self::host_cpu_exclusions`]), which leaves
    /// unlabeled nodes eligible. It's withheld unless the node cache shows at
    /// least one node a restore pod could land on whose CPU can load it
    /// ([`Self::restore_schedulable_node_exists`]), so a cluster whose
    /// node-ctl hasn't published labels yet, or that has lost every host able
    /// to load it, keeps today's unconstrained placement rather than leaving
    /// every such restore `Unschedulable`. A cold cache withholds it for the
    /// same reason: it can't show that any node qualifies.
    ///
    /// The check is for existence, not capacity. When every node the pod may
    /// use (those whose CPU can load it, and unlabeled ones) is full, the pod stays
    /// `Unschedulable`, and the cross-node re-drive keeps the term, so the
    /// restore waits for one of them. That's deliberate. The identity can't
    /// tell which CPU pairs load each other's state (a CPU whose MSR set is a
    /// superset of another's can load that one's state, but not the reverse),
    /// so every unequal identity is excluded unless the configured
    /// [`HostCpuCompatibility`](pplx_space_host_cpu::HostCpuCompatibility)
    /// lists it as a loader. A restore that lands on a host that can't load it
    /// fails on every retry, while one that waits succeeds once capacity
    /// frees. Listing a known one-way pair removes the wait for that pair.
    ///
    /// The exclusion is fixed when the pod is built, so it only covers CPUs
    /// some node published by then. A node whose CPU model the fleet has never
    /// published, joining while a restore waits, isn't excluded, and the
    /// restore can bind there and fail. node-ctl labels a node before it
    /// advertises network-slot capacity, so a joining node of a published CPU
    /// is excluded unless its label write fails.
    pub(crate) async fn restore_host_cpu_requirement(
        &self,
        sandbox: &Sandbox,
        context: &PodCreateContext<'_>,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<&PodEnvironment>,
    ) -> Result<Option<HostCpu>, SubstrateError> {
        if !self
            .k8s
            .sandbox_pod_config
            .restore_host_cpu_placement_enabled
        {
            return Ok(None);
        }
        let storage_uri = match context {
            PodCreateContext::Restore(RestoreContext::UserRestore {
                suspend_restore_storage_uri: Some(storage_uri),
                runtime_upgrade: None,
                ..
            }) => *storage_uri,
            PodCreateContext::Restore(RestoreContext::Evacuation {
                suspend_restore_storage_uri: Some(storage_uri),
                stopped_materialization: None,
                ..
            }) => *storage_uri,
            _ => return Ok(None),
        };
        if sandbox.lifecycle.parse::<SandboxLifecycle>() == Ok(SandboxLifecycle::Stopped) {
            return Ok(None);
        }
        // Checked before the snapshot read: a cluster whose nodes publish no
        // CPU at all can't have a qualifying node, whatever the snapshot says.
        let bounds =
            RestorePlacementBounds::for_context(context, node_group_placement, environment);
        if !self.restore_schedulable_node_exists(bounds, |node| node_host_cpu(node).is_some()) {
            return Ok(None);
        }
        let Some(host_cpu) = self
            .store
            .snapshot_capture_host(sandbox.id, storage_uri)
            .await?
            .and_then(|capture| self.capture_host_cpu(&capture))
        else {
            return Ok(None);
        };
        if !self.restore_schedulable_node_exists(bounds, |node| self.node_can_load(node, &host_cpu))
        {
            // Debug, not warn: this fires on every restore of such a snapshot
            // for as long as no reachable node has its CPU, which a fleet
            // change can make the norm, and which nodes carry which value is
            // directly visible on the Node objects.
            tracing::debug!(
                sandbox_id = %sandbox.id,
                %host_cpu,
                node_cache_ready = self.k8s.caches.nodes_ready(),
                "no schedulable node's CPU can load the snapshot's capture host CPU; restoring \
                 without a CPU constraint"
            );
            return Ok(None);
        }
        Ok(Some(host_cpu))
    }

    /// The CPU identities a restore pod built from `context` stays off:
    /// [`Self::host_cpu_exclusions`] of [`Self::restore_host_cpu_requirement`].
    /// Empty renders no CPU constraint.
    pub(super) async fn restore_excluded_host_cpus(
        &self,
        sandbox: &Sandbox,
        context: &PodCreateContext<'_>,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<&PodEnvironment>,
    ) -> Result<Vec<HostCpu>, SubstrateError> {
        let capture = self
            .restore_host_cpu_requirement(sandbox, context, node_group_placement, environment)
            .await?;
        Ok(self.host_cpu_exclusions(capture.as_ref()))
    }

    /// Whether `node` publishes a CPU that can load state captured on
    /// `capture`. An unlabeled node doesn't count: it isn't known to.
    fn node_can_load(&self, node: &Node, capture: &HostCpu) -> bool {
        node_host_cpu(node).is_some_and(|host| self.host_cpu_can_load(capture, &host))
    }

    /// Whether a host of CPU `host` can load state captured on `capture`, per
    /// the configured compatibility list.
    fn host_cpu_can_load(&self, capture: &HostCpu, host: &HostCpu) -> bool {
        self.k8s
            .sandbox_pod_config
            .host_cpu_compatibility
            .can_load(capture, host)
    }

    /// The CPU identities a restore pod for `capture` stays off: every
    /// identity a node in the cache publishes that can't load `capture`'s
    /// state (anything but `capture` itself and the loaders the configured
    /// [`HostCpuCompatibility`](pplx_space_host_cpu::HostCpuCompatibility)
    /// lists for it), sorted. Empty when `capture` is `None` or no labeled
    /// node is excluded. Rendered as `NotIn`, the exclusion leaves unlabeled
    /// nodes eligible, so a node node-ctl hasn't labeled yet, or can't, still
    /// takes restores as it did before the label.
    pub(crate) fn host_cpu_exclusions(&self, capture: Option<&HostCpu>) -> Vec<HostCpu> {
        let Some(capture) = capture else {
            return Vec::new();
        };
        self.k8s
            .caches
            .nodes
            .state()
            .iter()
            .filter_map(|node| node_host_cpu(node))
            .filter(|host_cpu| !self.host_cpu_can_load(capture, host_cpu))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Whether the node cache shows a node a restore pod could land on that
    /// also satisfies `matches`: schedulable, carrying the sandbox node
    /// selector, not placement-blocked when that exclusion is rendered, inside
    /// `node_group_placement`'s candidate set, publishing a required
    /// `environment`, and carrying `extra_required_label` (an evacuation's
    /// cohort pin) when those are given, and without a `NoSchedule` or
    /// `NoExecute` taint the pod's tolerations don't cover. Those are the
    /// constraints the pod builder renders alongside the CPU term, so a
    /// matching node failing any of them can't host the pod. `false` while the
    /// cache is cold, since it can't show that any node qualifies.
    fn restore_schedulable_node_exists(
        &self,
        bounds: RestorePlacementBounds<'_>,
        matches: impl Fn(&Node) -> bool,
    ) -> bool {
        if !self.k8s.caches.nodes_ready() {
            return false;
        }
        let RestorePlacementBounds {
            node_group_placement,
            environment,
            extra_required_label,
            extra_tolerations,
        } = bounds;
        // The tolerations the pod builder renders for a restore: the
        // evacuation's, plus the dedicated-group one when the placement
        // targets dedicated capacity. Restores never carry a node-pool pin.
        let mut tolerations = extra_tolerations.to_vec();
        tolerations.extend(node_group_placement.and_then(NodeGroupPlacement::dedicated_toleration));
        let config = &self.k8s.sandbox_pod_config;
        let selector = config.base_node_selector();
        self.k8s
            .caches
            .nodes
            .find(|node| {
                adapter::node_schedulable(node)
                    && selector.matches(node)
                    && (!config.ssd_headroom_tier_affinity
                        || adapter::node_not_placement_blocked(node))
                    && node_group_placement.is_none_or(|placement| {
                        node_group_label(node).is_some_and(|group| placement.admits_group(group))
                    })
                    && environment.filter(|env| env.required).is_none_or(|env| {
                        node.metadata.labels.as_ref().is_some_and(|labels| {
                            pplx_space_sandbox_pod::node_publishes_environment(
                                labels,
                                &env.reference,
                            )
                        })
                    })
                    && extra_required_label.is_none_or(|(key, value)| {
                        node.metadata
                            .labels
                            .as_ref()
                            .and_then(|labels| labels.get(key))
                            .is_some_and(|label| label == value)
                    })
                    && node_taints_tolerated(node, &tolerations)
                    && matches(node)
            })
            .is_some()
    }

    /// The CPU that captured a snapshot: the recorded identity (on the row
    /// itself or an earlier ready backup of the same immutable artifact), else
    /// the live [`HOST_CPU_LABEL`] of the node that uploaded it when no other
    /// node uploaded the same artifact and the snapshot is not a fork. The
    /// label is only taken from a Node object created before the snapshot's
    /// second: node names derive from the instance's IP, so a replacement
    /// instance can reuse the uploader's name, and its Node object is newer
    /// than the snapshot. `None` means unknown.
    fn capture_host_cpu(
        &self,
        capture: &pplx_space_snapshot_store::capture_host::SnapshotCaptureHostRow,
    ) -> Option<HostCpu> {
        let recorded = capture
            .recorded_host_cpu
            .as_deref()
            .and_then(|value| match HostCpu::parse(value) {
                Ok(host_cpu) => Some(host_cpu),
                Err(error) => {
                    tracing::warn!(
                        recorded = %value,
                        %error,
                        "ignoring an invalid recorded snapshot capture host CPU"
                    );
                    None
                }
            });
        recorded.or_else(|| {
            let node = self
                .k8s
                .caches
                .node_by_name(capture.source_node_name.as_deref()?)?;
            let created = node.metadata.creation_timestamp.as_ref()?.0.as_second();
            // `creationTimestamp` has whole-second precision, so a Node from
            // the snapshot's own second is ambiguous and doesn't count.
            ((created as f64) < capture.snapshot_epoch_seconds.floor())
                .then(|| node_host_cpu(&node))
                .flatten()
        })
    }
}
