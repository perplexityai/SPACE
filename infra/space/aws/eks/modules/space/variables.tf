variable "controller_chart_repositories" {
  description = "Optional Helm repository overrides for clusters that pull controller charts from a mirror."
  type = object({
    cluster_autoscaler = optional(string, "https://kubernetes.github.io/autoscaler")
    external_secrets   = optional(string, "https://charts.external-secrets.io")
  })
  default  = {}
  nullable = false
}

variable "aws_region" {
  description = "AWS region for the cluster"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment name"
  type        = string
}

variable "sibling_stack_prefix" {
  description = "Resource-name prefix the sibling infra/space/aws/postgres and infra/space/aws/elasticache stacks use in this environment (their `prefix` input). Deterministic Secrets Manager names for the RDS credentials, Redis connection string, and DB bootstrap-role credentials are derived from it."
  type        = string

  validation {
    condition     = trimspace(var.sibling_stack_prefix) != ""
    error_message = "sibling_stack_prefix must not be empty."
  }
}

variable "name_prefix" {
  description = "Prefix for cluster and related resources"
  type        = string
  default     = "space"
}

variable "cluster_id" {
  description = "Cluster identity that distinguishes multiple clusters sharing one environment. environment selects the DD_ENV / Environment-tag posture, while cluster_id selects the physical cluster: e.g. two production clusters can both run with environment=prod but cluster_id prod-a and prod-b. Feeds local.name (name_prefix joined with cluster_id), which names every cluster-scoped AWS resource (EKS cluster, IAM roles, node groups, ALB), so co-located clusters in one account don't collide. Defaults to environment so single-cluster environments need not set it."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.cluster_id == null ? true : trimspace(var.cluster_id) != ""
    error_message = "cluster_id must be null or non-empty."
  }
}

variable "kubernetes_version" {
  description = "Kubernetes minor version for the EKS control plane, e.g. \"1.36\". Required with no default: an omitted version resolves to the AWS default, which is not necessarily the newest offered version, so a new cluster would silently land on whatever AWS defaults to that month. Choose a supported control-plane version and compatible worker AMIs separately; this input does not select a worker AMI."
  type        = string

  validation {
    condition     = can(regex("^[0-9]+\\.[0-9]+$", var.kubernetes_version))
    error_message = "kubernetes_version must be a MAJOR.MINOR string such as \"1.36\"."
  }
}

variable "control_plane_scaling_tier" {
  description = "EKS Provisioned Control Plane scaling tier. Controls API request concurrency, pod scheduling rate, and cluster database size. Valid values: standard, tier-xl, tier-2xl, tier-4xl, tier-8xl."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.control_plane_scaling_tier == null ? true : contains(["standard", "tier-xl", "tier-2xl", "tier-4xl", "tier-8xl"], var.control_plane_scaling_tier)
    error_message = "control_plane_scaling_tier must be null or one of: standard, tier-xl, tier-2xl, tier-4xl, tier-8xl."
  }
}

variable "worker_subnet_pools" {
  description = "Secondary-subnet pools to discover by space.pplx.net/subnet-pool tag, with an exact expected membership count. A non-empty map must identify exactly one default pool for existing worker MNGs; other entries are available to explicitly selected future MNGs. Changing that default replaces the subnet attachment of every existing worker-shaped MNG and must be handled as an explicit node migration."
  type = map(object({
    default_for_existing_mngs = optional(bool, false)
    expected_subnet_count     = number
  }))
  default = {}

  validation {
    condition = alltrue([
      for name in keys(var.worker_subnet_pools) :
      length(name) <= 63 &&
      can(regex("^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$", name))
    ])
    error_message = "worker_subnet_pools keys must be non-empty lowercase DNS labels no longer than 63 characters."
  }

  validation {
    condition = alltrue([
      for pool in values(var.worker_subnet_pools) :
      pool.expected_subnet_count >= 1 &&
      floor(pool.expected_subnet_count) == pool.expected_subnet_count
    ])
    error_message = "Each worker_subnet_pools expected_subnet_count must be an integer of at least one."
  }

  validation {
    condition = (
      length(var.worker_subnet_pools) == 0 ||
      length([for pool in values(var.worker_subnet_pools) : pool if pool.default_for_existing_mngs]) == 1
    )
    error_message = "A non-empty worker_subnet_pools map must mark exactly one pool default_for_existing_mngs."
  }
}

variable "availability_zones" {
  description = "Availability zones where EKS node groups should run"
  type        = list(string)

  validation {
    condition     = length(var.availability_zones) > 0
    error_message = "availability_zones must include at least one availability zone."
  }
}

variable "cluster_public_access_cidrs" {
  description = "CIDR ranges allowed to access the public EKS endpoint"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "cluster_endpoint_public_access" {
  description = "Whether the EKS API endpoint is publicly reachable"
  type        = bool
  default     = false
}

variable "cluster_endpoint_private_access" {
  description = "Whether the EKS API endpoint is privately reachable from the VPC"
  type        = bool
  default     = true
}

variable "cluster_log_retention_days" {
  description = "Retention period for EKS control plane logs"
  type        = number
  default     = 30
}

variable "enabled_cluster_log_types" {
  description = "Enabled EKS control plane log types"
  type        = list(string)
  default = [
    "api",
    "audit",
    "authenticator",
    "controllerManager",
    "scheduler",
  ]
}

variable "cluster_addons" {
  description = <<-EOT
    The EKS addons to install, each mapped to the exact version to pin it at.

    One map rather than a list plus a sibling version map, because an addon
    without a version and a version without an addon are both mistakes nobody
    should be able to write. Required with no default: an omitted
    `addon_version` does not track the AWS default, since EKS resolves the
    default once at cluster-*create* time and never advances it, so an unpinned
    fleet freezes each cluster on whatever was default the day it was created.

    The calling root must choose addon versions compatible with its EKS
    version; this module does not enforce a fleet-wide version floor.
  EOT
  type        = map(string)

  validation {
    condition = alltrue([
      for version in values(var.cluster_addons) :
      can(regex("^v[0-9]+\\.[0-9]+\\.[0-9]+-eksbuild\\.[0-9]+$", version))
    ])
    error_message = "Every cluster_addons value must be a full EKS addon version such as \"v1.23.0-eksbuild.1\"."
  }

  # The credmgr-authority, db-client, and rollout-mng Pod Identity associations
  # are unconditional; without the agent on the nodes they apply cleanly and
  # then hand those pods no credentials.
  validation {
    condition     = contains(keys(var.cluster_addons), "eks-pod-identity-agent")
    error_message = "cluster_addons must include eks-pod-identity-agent: this module's Pod Identity associations deliver no credentials without it."
  }
}

variable "coredns_configuration_values" {
  description = "Optional JSON object string passed unchanged to the EKS coredns addon as its configuration_values; it must satisfy the pinned addon version's configuration schema. Null stops managing EKS's stored optional/computed configuration; it does not clear it, so it plans no change on an existing cluster. \"{}\" replaces the stored configuration with an empty one, returning the addon to its EKS defaults. Requires coredns in cluster_addons when non-null."
  type        = string
  default     = null

  validation {
    condition     = var.coredns_configuration_values == null || can(keys(jsondecode(var.coredns_configuration_values)))
    error_message = "coredns_configuration_values must be null or a JSON object string such as \"{}\"."
  }

  # Without the addon nothing receives the value, and the plan would drop it
  # without saying so.
  validation {
    condition     = var.coredns_configuration_values == null || contains(keys(var.cluster_addons), "coredns")
    error_message = "coredns_configuration_values is set, but cluster_addons does not include coredns."
  }
}

variable "metrics_server_resources" {
  description = "Optional memory request and limit override for the EKS metrics-server addon. Once applied, retain the block: roll back by setting the pinned version's reviewed defaults, then update that retained default pair with future addon version bumps. Null stops managing EKS's stored optional/computed configuration; it does not clear it."
  type = object({
    memory_request = string
    memory_limit   = string
  })
  default = null
}

variable "vpc_cni_enable_prefix_delegation" {
  description = "Whether to enable prefix delegation for the aws-vpc-cni addon."
  type        = bool
  default     = false
}

variable "vpc_cni_minimum_ip_target" {
  description = "Minimum number of total IPs to allocate per node for the aws-vpc-cni addon."
  type        = number
}

variable "vpc_cni_warm_ip_target" {
  description = "Free IPs to retain for VPC CNI growth beyond the minimum allocation. Null leaves WARM_IP_TARGET unset; with a positive minimum IP target, this prevents further pool growth and WARM_ENI_TARGET is ignored."
  type        = number
  default     = null

  validation {
    condition     = var.vpc_cni_warm_ip_target == null ? true : var.vpc_cni_warm_ip_target > 0 && floor(var.vpc_cni_warm_ip_target) == var.vpc_cni_warm_ip_target
    error_message = "vpc_cni_warm_ip_target must be a positive integer when set."
  }
}

variable "vpc_cni_node_agent_resources" {
  description = "Memory requested and limited for the VPC CNI network-policy agent on every node."
  type = object({
    memory_request = string
    memory_limit   = string
  })
  default = {
    memory_request = "256Mi"
    memory_limit   = "8Gi"
  }

  validation {
    condition = try(
      can(regex("^[1-9][0-9]*(Mi|Gi)$", var.vpc_cni_node_agent_resources.memory_request)) &&
      can(regex("^[1-9][0-9]*(Mi|Gi)$", var.vpc_cni_node_agent_resources.memory_limit)) &&
      (endswith(var.vpc_cni_node_agent_resources.memory_request, "Gi") ? tonumber(trimsuffix(var.vpc_cni_node_agent_resources.memory_request, "Gi")) * 1024 : tonumber(trimsuffix(var.vpc_cni_node_agent_resources.memory_request, "Mi"))) <=
      (endswith(var.vpc_cni_node_agent_resources.memory_limit, "Gi") ? tonumber(trimsuffix(var.vpc_cni_node_agent_resources.memory_limit, "Gi")) * 1024 : tonumber(trimsuffix(var.vpc_cni_node_agent_resources.memory_limit, "Mi"))),
      false,
    )
    error_message = "VPC CNI node-agent memory_request and memory_limit must use positive Mi/Gi values, with request no greater than limit."
  }
}

variable "aws_load_balancer_controller_resources" {
  description = "Optional AWS Load Balancer Controller memory reservation and limit override."
  type = object({
    memory_request = string
    memory_limit   = string
  })
  default = null

  validation {
    condition = alltrue([
      for resources in var.aws_load_balancer_controller_resources[*] : try(
        can(regex("^[1-9][0-9]*(Mi|Gi)$", resources.memory_request)) &&
        can(regex("^[1-9][0-9]*(Mi|Gi)$", resources.memory_limit)) &&
        (endswith(resources.memory_request, "Gi") ? tonumber(trimsuffix(resources.memory_request, "Gi")) * 1024 : tonumber(trimsuffix(resources.memory_request, "Mi"))) <=
        (endswith(resources.memory_limit, "Gi") ? tonumber(trimsuffix(resources.memory_limit, "Gi")) * 1024 : tonumber(trimsuffix(resources.memory_limit, "Mi"))),
        false,
      )
    ])
    error_message = "AWS Load Balancer Controller memory_request and memory_limit must use positive Mi/Gi values, with request no greater than limit."
  }
}

variable "hostname" {
  description = "SPACE UI ingress hostname"
  type        = string
}

variable "api_hostname" {
  description = "SPACE native API ingress hostname"
  type        = string
}

variable "ecw_api_hostname" {
  description = "E2B-compatible API ingress hostname"
  type        = string
}

variable "ecw_hostname" {
  description = "E2B-compatible base hostname for ECW sandbox traffic"
  type        = string
}

variable "external_dns_records_enabled" {
  description = "Whether to run external-dns for the SPACE ingress: installs external-dns and its IAM role, looks up internal_dns_zone_id, and associates that zone with the cluster VPC. Requires the zone, so it defaults off."
  type        = bool
  default     = false
  nullable    = false

  validation {
    condition = !var.external_dns_records_enabled || try(
      var.internal_dns_zone_id != "" && trimspace(var.internal_dns_zone_id) == var.internal_dns_zone_id,
      false,
    )
    error_message = "internal_dns_zone_id must name the Route53 zone, without surrounding whitespace, when external_dns_records_enabled is true."
  }
}

variable "cluster_autoscaler_enabled" {
  description = "Whether to run cluster-autoscaler on the serving general node group (general_serving_node_group), bounded by each group's own min and max size as Terraform applies them. When the per-AZ groups serve, it scales all of them with --balance-similar-node-groups, so a scale-up goes to the zones with the fewest nodes. A scale-down picks nodes by utilization and can leave the zones uneven until the next scale-up. The serving pool's min is its recorded floor (general_min_size, general_blue_green_node_group.recorded_active_size, or each zone's min_size), and the parked pools' is zero. It never touches any other pool."
  type        = bool
  default     = false
  nullable    = false
}

variable "cluster_autoscaler_memory_mib" {
  description = "cluster-autoscaler's memory request and limit, in MiB. Read only when cluster_autoscaler_enabled, which requires it."
  type        = number
  default     = null

  validation {
    condition     = !var.cluster_autoscaler_enabled || try(floor(var.cluster_autoscaler_memory_mib) == var.cluster_autoscaler_memory_mib && var.cluster_autoscaler_memory_mib >= 256, false)
    error_message = "cluster_autoscaler_memory_mib must be set when cluster_autoscaler_enabled, to a whole number of MiB, at least 256."
  }
}

variable "cluster_autoscaler_scale_down_enabled" {
  description = "Whether cluster-autoscaler may remove serving general nodes it finds unneeded. Off, it still adds nodes for Pending pods and still removes instances that never registered or failed to create. Read only when cluster_autoscaler_enabled."
  type        = bool
  default     = false
  nullable    = false
}

variable "cluster_autoscaler_max_graceful_termination_sec" {
  description = "The longest grace period, in seconds, cluster-autoscaler gives a pod it evicts to scale down a serving general node. A pod with a shorter terminationGracePeriodSeconds keeps its own. Null leaves the upstream default, 600. Read only when cluster_autoscaler_enabled."
  type        = number
  default     = null
}

variable "cluster_autoscaler_new_pod_scale_up_delay" {
  description = "How old a Pending pod must be before cluster-autoscaler adds a node for it, as a duration such as \"90s\". Null leaves the upstream default, 0s. Read only when cluster_autoscaler_enabled."
  type        = string
  default     = null
}

variable "cluster_service_cidr" {
  description = "Kubernetes service CIDR used when bootstrapping custom AMIs"
  type        = string
  default     = "172.20.0.0/16"
}

variable "node_instance_metadata_hop_limit" {
  description = "IMDSv2 PUT response hop limit for EKS node group launch templates. The general, general-2, per-AZ general and cred-authority node groups, and builders when they run the EKS-managed AMI, stay on their launch-template version, so a change reaches their nodes only once they're moved onto the new one (see aws_eks_node_group.managed in the eks-cluster module)."
  type        = number
  default     = 2
}

variable "s3_read_bucket_names" {
  description = "S3 bucket names that SPACE workloads should be able to read from"
  type        = list(string)
  default     = []
}

variable "workers_instance_types" {
  description = "EC2 instance types for the workers node group; use bare metal SKUs for Firecracker hosts"
  type        = list(string)
  default     = ["m5d.metal"]
}

variable "workers_min_size" {
  description = "Minimum size of the workers node group"
  type        = number
  default     = 1
}

variable "workers_max_size" {
  description = "Maximum size of the workers node group"
  type        = number
  default     = 6
}

variable "workers_desired_size" {
  description = "Desired size of the workers node group"
  type        = number
  default     = 2
}

variable "workers_capacity_type" {
  description = "Capacity type for the workers node group"
  type        = string
  default     = "ON_DEMAND"
}

variable "workers_capacity_reservation_preference" {
  description = "Optional EC2 Capacity Reservation preference for the workers node group launch template. Leave null when targeting a Capacity Reservation resource group with fallback semantics."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.workers_capacity_reservation_preference == null ? true : contains(["capacity-reservations-only", "none", "open"], var.workers_capacity_reservation_preference)
    error_message = "workers_capacity_reservation_preference must be null, capacity-reservations-only, none, or open."
  }
}

variable "workers_capacity_reservation_resource_group_arn" {
  description = "Optional EC2 Capacity Reservation resource group ARN for the workers node group launch template; defaults to the space pool from capacity reservations remote state when configured"
  type        = string
  default     = null
  nullable    = true
}

variable "workers_disk_size_gib" {
  description = "Root disk size for the workers node group"
  type        = number
  default     = 100
}

variable "workers_ami_id" {
  description = "Custom AMI ID for the worker node groups; custom AMIs must include EKS bootstrap tooling. A worker AMI selector is required: this, or one of workers_ami_git_sha and workers_ami_name_pattern (mutually exclusive), which this overrides. When a lookup selector is also set, this must be known at plan time."
  type        = string
  default     = null
  nullable    = true

  # Every worker MNG (workers-cgnat, workers-1, the rollout cohorts, the
  # workers-N capacity groups) is `ami_type = "CUSTOM"` on the shared worker launch template. With no
  # selector, workers-cgnat is silently filtered out of `rollout_managed` and
  # the others fail at apply with a launch template that has no image.
  validation {
    condition = anytrue([
      try(trimspace(var.workers_ami_id) != "", false),
      try(trimspace(var.workers_ami_git_sha) != "", false),
      try(trimspace(var.workers_ami_name_pattern) != "", false),
    ])
    error_message = "Set one non-empty worker AMI selector: workers_ami_id, workers_ami_git_sha, or workers_ami_name_pattern. Every worker node group runs a custom AMI."
  }

  validation {
    condition     = var.workers_ami_id == null ? true : trimspace(var.workers_ami_id) != ""
    error_message = "workers_ami_id must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "workers_ami_name_pattern" {
  description = "Optional name pattern used to resolve the most recent workers AMI when workers_ami_id is unset"
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = !(var.workers_ami_name_pattern != null && var.workers_ami_git_sha != null)
    error_message = "workers_ami_name_pattern and workers_ami_git_sha are mutually exclusive; set only one AMI lookup selector."
  }

  validation {
    condition     = var.workers_ami_name_pattern == null ? true : trimspace(var.workers_ami_name_pattern) != ""
    error_message = "workers_ami_name_pattern must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "workers_ami_git_sha" {
  description = "Optional Git SHA tag used to resolve a workers AMI when workers_ami_id is unset"
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.workers_ami_git_sha == null ? true : trimspace(var.workers_ami_git_sha) != ""
    error_message = "workers_ami_git_sha must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "workers_labels" {
  description = "Additional labels to add to workers nodes"
  type        = map(string)
  default     = {}
  # `null` means unset, not a null map: without this, a tfvars setting
  # `workers_labels = null` makes the `keys()` below fail with Terraform's
  # "argument must not be null" and the validation's own message is never
  # reached.
  nullable = false

  # Merged into this module's worker-MNG label surfaces: the legacy
  # workers-cgnat pool, workers-1 and the rollout cohorts
  # (`local.worker_rollout_labels`), and the `workers-N` capacity groups
  # (`worker_capacity.tf`). `local.worker_rollout_labels` merges it *last*,
  # so a key set here wins over the literal label map rather than losing to
  # it. Worker MNGs a calling root declares itself
  # (a canary group, smoke or test nodes) carry their own labels and never
  # merge this variable, so this validation does not fence them; the root has
  # to hold them to the same contract.
  #
  # The invariant is that **no Terraform writes the node-group boundary
  # label** — stated this way on purpose. "The labeler is its only writer"
  # holds only while the default group is the only row in `node_groups`; the
  # labeler suppresses all label writes once a second group exists, and a
  # later group's label comes from an admin-credentialed patch instead.
  validation {
    condition = !contains(
      keys(var.workers_labels),
      "node-restriction.kubernetes.io/space-node-group",
    )
    error_message = "workers_labels must not set node-restriction.kubernetes.io/space-node-group: no Terraform in this stack may declare the node-group boundary label, which the control plane writes per node."
  }
}

variable "workers_taints" {
  description = "Taints for every worker node group: workers-cgnat, workers-1, the workers_rollout_cohorts targets, and the workers-N capacity groups"
  type = list(object({
    effect = string
    key    = string
    value  = string
  }))
  default = []
}

variable "workers_service_account_name" {
  description = "Service account name for worker workloads"
  type        = string
  default     = "workers"
}

variable "workers_service_account_namespace" {
  description = "Service account namespace for worker workloads"
  type        = string
  default     = "space"
}

# Per-cohort inputs for in-flight workers-N rollouts (two-MNG blue/green
# pattern) live here while
# the rollout is active and are dropped from this stack's variables on
# the rollout's cleanup PR. The promoted steady-state worker MNG consumes `workers_min_size`
# / `workers_desired_size` / `workers_max_size` / `workers_labels`
# inputs that the legacy `workers-cgnat` pool used. "Headroom" and the
# cohort taint are both rollout-time concepts and do not appear on a
# promoted steady-state pool.
#
# `workers_1_headroom_count` and `workers_1_cohort_taint_value` are the
# per-cohort inputs for a cluster's `workers-cgnat -> workers-1`
# rollout. They are only used while `workers_cgnat_retired = false` and
# are dropped again in the rollout cleanup PR after workers-1 is promoted
# to steady state. Later rollouts onto a fresh workers-N MNG go through
# `workers_rollout_cohorts` below instead of a per-index variable set.
variable "workers_1_headroom_count" {
  description = "Initial rollout headroom (`H`) for the `workers-cgnat -> workers-1` migration. Setting this to a non-null value creates the target `workers-1` MNG at `min=0, desired=H, max=H` while the legacy MNG still exists. Leave null outside an active rollout window."
  type        = number
  default     = null
  nullable    = true

  validation {
    condition     = var.workers_1_headroom_count == null ? true : var.workers_1_headroom_count >= 1
    error_message = "workers_1_headroom_count must be null or at least 1."
  }
}

variable "workers_1_cohort_taint_value" {
  description = "Rollout cohort value for the `workers-1` target MNG. Must match `clusterController.drainEvacuationPlacement.cohortValue` while the rollout is in flight."
  type        = string
  default     = "1"

  validation {
    condition     = length(var.workers_1_cohort_taint_value) > 0
    error_message = "workers_1_cohort_taint_value must be non-empty."
  }
}

# Sizing and taint for workers-1 itself, separate from the steady-state
# `workers_*` triple. After workers-1 has been the source of a later
# rollout, it sits at zero as that rollout's rollback artifact while the
# promoted cohort carries the fleet, so the triple no longer describes it.
# `rollout-mng` ignores live scaling changes, so these record intent in
# tfvars and only take effect when the MNG is created.
variable "workers_1_min_size" {
  description = "Minimum size recorded for the workers-1 MNG. Null keeps the default: `workers_min_size` once workers_cgnat_retired, 0 during the workers-cgnat rollout. Terraform ignores live scaling changes on workers-1, so changing this plans no update on an existing MNG."
  type        = number
  default     = null

  validation {
    condition     = var.workers_1_min_size == null ? true : var.workers_1_min_size >= 0 && floor(var.workers_1_min_size) == var.workers_1_min_size
    error_message = "workers_1_min_size must be null or a whole number of nodes, at least 0."
  }
}

variable "workers_1_desired_size" {
  description = "Desired size recorded for the workers-1 MNG. Null keeps the default: `workers_desired_size` once workers_cgnat_retired, `workers_1_headroom_count` during the workers-cgnat rollout. Terraform ignores live scaling changes on workers-1, so changing this plans no update on an existing MNG."
  type        = number
  default     = null

  validation {
    condition     = var.workers_1_desired_size == null ? true : var.workers_1_desired_size >= 0 && floor(var.workers_1_desired_size) == var.workers_1_desired_size
    error_message = "workers_1_desired_size must be null or a whole number of nodes, at least 0."
  }
}

variable "workers_1_max_size" {
  description = "Maximum size recorded for the workers-1 MNG. Null keeps the default: `workers_max_size` once workers_cgnat_retired, `workers_1_headroom_count` during the workers-cgnat rollout. EKS requires a maximum of at least 1, so a workers-1 held at zero records `min_size = desired_size = 0` with this at 1 or more. Terraform ignores live scaling changes on workers-1, so changing this plans no update on an existing MNG."
  type        = number
  default     = null

  validation {
    condition     = var.workers_1_max_size == null ? true : var.workers_1_max_size >= 1 && floor(var.workers_1_max_size) == var.workers_1_max_size
    error_message = "workers_1_max_size must be null or a whole number of nodes, at least 1; EKS rejects a node group maximum of 0."
  }

  # Checks the sizes rollout.tf resolves, defaults included, so a partial
  # override such as `workers_1_desired_size = 0` alone can't leave the
  # inherited `workers_min_size` above it.
  validation {
    condition = (
      var.workers_1_min_size != null || var.workers_1_desired_size != null || var.workers_1_max_size != null
      ) ? (
      coalesce(var.workers_1_min_size, var.workers_cgnat_retired ? var.workers_min_size : 0) <= coalesce(var.workers_1_desired_size, var.workers_cgnat_retired ? var.workers_desired_size : coalesce(var.workers_1_headroom_count, 0)) &&
      coalesce(var.workers_1_desired_size, var.workers_cgnat_retired ? var.workers_desired_size : coalesce(var.workers_1_headroom_count, 0)) <= coalesce(var.workers_1_max_size, var.workers_cgnat_retired ? var.workers_max_size : coalesce(var.workers_1_headroom_count, 0))
    ) : true
    error_message = "With the workers_1 sizing inputs applied over their defaults, workers-1 must satisfy min_size <= desired_size <= max_size."
  }
}

variable "workers_1_rollback_cohort_taint_value" {
  description = "Cohort taint and label value to put back on workers-1 after workers_cgnat_retired, for a rollback from a workers_rollout_cohorts target onto workers-1. Null, the default, leaves workers-1 untainted; setting it back to null drops the taint and cohort label from the MNG configuration. EKS removes the label from live nodes, but nodes registered while it was set keep the taint until it's removed from them directly (`rollout-mng/README.md`). Must differ from every workers_rollout_cohorts cohort value, so evacuation pods pinned to one cohort can't land on the other. While workers_cgnat_retired is false, workers-1 takes workers_1_cohort_taint_value instead and this is ignored."
  type        = string
  default     = null

  validation {
    condition     = var.workers_1_rollback_cohort_taint_value == null ? true : trimspace(var.workers_1_rollback_cohort_taint_value) != ""
    error_message = "workers_1_rollback_cohort_taint_value must be null or non-empty."
  }

  validation {
    condition = var.workers_1_rollback_cohort_taint_value == null ? true : !contains(
      [for cohort in values(var.workers_rollout_cohorts) : cohort.cohort_taint_value],
      var.workers_1_rollback_cohort_taint_value,
    )
    error_message = "workers_1_rollback_cohort_taint_value must differ from every workers_rollout_cohorts cohort_taint_value."
  }
}

# Target cohorts for worker rollouts; see `module "workers_rollout_cohort"` in rollout.tf.
variable "workers_rollout_cohorts" {
  description = <<-EOT
    Target worker MNGs for blue/green rollouts after workers_cgnat_retired, keyed by MNG name (`workers-N`, N >= 2, not a worker_capacity_groups key). Empty, the default, creates nothing.

    Each entry launches from the shared worker launch template's latest version when it's created, with workers-1's subnets, instance types, capacity type, labels and taints, so a cohort carries a launch template delta only. Changing workers_instance_types, workers_capacity_type or the default worker subnet set (the tier-discovered secondary subnets, or the worker_subnet_pools entry marked default_for_existing_mngs) replaces workers-1 and every cohort. A workers_capacity_type change also replaces every worker_capacity_groups entry, and a subnet change replaces any entry whose resolved subnets change. Bumping the template updates every unpinned worker_capacity_groups entry in place. Each entry joins the cluster-controller and rollout-orchestrator worker IAM scope. Create a target at `min_size = 0` and `desired_size = max_size = H`, the headroom, with a `cohort_taint_value` matching `clusterController.drainEvacuationPlacement.cohortValue` (by convention the MNG's index as a string, `"2"` for `workers-2`); the orchestrator resizes it from there. The rollout-mng module ignores live scaling and launch template changes, so later edits to the sizing record intent in tfvars without planning an update. The cleanup after promotion sets `cohort_taint_value = null`, which drops the taint and cohort label from the MNG configuration; nodes registered before that apply keep the taint until it's removed from them directly (`rollout-mng/README.md`).

    `cohort_taint_value` has no default, so each entry states whether it's tainted. Renaming or removing an entry replaces or destroys its MNG. Each entry's ASG gets the worker common tags plus `Name` and `NodeGroup`, keyed by entry name as the capacity groups' are, so adding one is a single apply.
  EOT
  type = map(object({
    min_size           = optional(number, 0)
    desired_size       = number
    max_size           = number
    cohort_taint_value = string
  }))
  default  = {}
  nullable = false

  validation {
    condition = alltrue([
      for name in keys(var.workers_rollout_cohorts) :
      can(regex("^workers-(?:[2-9]|[1-9][0-9]+)$", name))
    ])
    error_message = "workers_rollout_cohorts keys must be workers-N MNG names with N of 2 or more; workers-1 is declared separately."
  }

  validation {
    condition     = length(setintersection(keys(var.workers_rollout_cohorts), keys(var.worker_capacity_groups))) == 0
    error_message = "workers_rollout_cohorts keys must not reuse a worker_capacity_groups name; capacity groups and rollout cohorts share the workers-N namespace."
  }

  validation {
    condition     = length(var.workers_rollout_cohorts) == 0 || var.workers_cgnat_retired
    error_message = "workers_rollout_cohorts needs workers_cgnat_retired = true; the workers-cgnat to workers-1 rollout uses workers_1_headroom_count."
  }

  validation {
    condition = alltrue([
      for cohort in values(var.workers_rollout_cohorts) :
      anytrue([cohort.min_size == null, cohort.desired_size == null, cohort.max_size == null]) ? false : (
        floor(cohort.min_size) == cohort.min_size &&
        floor(cohort.desired_size) == cohort.desired_size &&
        floor(cohort.max_size) == cohort.max_size &&
        0 <= cohort.min_size &&
        cohort.min_size <= cohort.desired_size &&
        cohort.desired_size <= cohort.max_size &&
        cohort.max_size >= 1
      )
    ])
    error_message = "Each workers_rollout_cohorts entry needs whole-number sizes with 0 <= min_size <= desired_size <= max_size and max_size >= 1."
  }

  validation {
    condition = alltrue([
      for cohort in values(var.workers_rollout_cohorts) :
      cohort.cohort_taint_value == null ? true : trimspace(cohort.cohort_taint_value) != ""
    ])
    error_message = "Each workers_rollout_cohorts cohort_taint_value must be null or non-empty."
  }

  validation {
    condition = length(compact([for cohort in values(var.workers_rollout_cohorts) : cohort.cohort_taint_value])) == length(distinct(compact([
      for cohort in values(var.workers_rollout_cohorts) : cohort.cohort_taint_value
    ])))
    error_message = "workers_rollout_cohorts cohort_taint_value values must be distinct, so evacuation pods pin to exactly one cohort."
  }
}

# Set to `true` once an environment has finished its workers-cgnat →
# workers-1 rollout and the legacy MNG can be retired in this stack.
# Flipping to `true` cascades the destruction of
# `aws_eks_node_group.rollout_managed["workers-cgnat"]`, the per-pool IAM
# role + policy attachments, and the service-account role. The legacy LT
# itself is preserved via a `moved` block in `node_groups.tf` (its
# identity has to survive so `module.workers_1` can keep referencing it
# without rolling), so the AWS-side LT name keeps its `workers-cgnat-`
# prefix until the next workers-N rollout produces a fresh per-cohort
# LT.
#
# Keep the legacy MNG cordoned + drained to zero before flipping this to
# `true`; the rollout-mng module's `ignore_changes` covers the scaling
# triple, so Terraform's apply doesn't itself drain nodes.
variable "workers_cgnat_retired" {
  description = "Whether the legacy `workers-cgnat` MNG has been retired for this environment. Default `false` keeps the MNG, its IAM role, and per-pool service-account role in place. On an existing cluster, set `true` only after the workers-cgnat → workers-1 rollout completes and the legacy MNG has been drained to zero nodes. A new cluster can start with `true`, running workers-1 as its steady-state pool and never creating the legacy MNG."
  type        = bool
  default     = false
}

variable "worker_capacity_groups" {
  description = "Optional permanent worker MNGs for capacity expansion. Keys reserve entries in the cluster-wide generic workers-N sequence after workers-1; a later rollout must use an index above every allocated capacity or rollout MNG. Every group starts at min=0 and desired=0, uses the normal worker launch template and identity, and has a Terraform-enforced ceiling below 100 nodes. An optional availability_zone narrows a named subnet pool to exactly one subnet in that zone. Splitting MNGs does not bound the scheduler's cross-group feasible set; validate placement before the total matching worker fleet exceeds 100. An optional launch_template_version pins the group to that version of the shared worker launch template; null, the default, tracks the latest version and is what empty or dormant groups should keep. A pin must not exceed the template's latest version. Pin every populated group to the version it runs so a template change reaches only unpinned groups. Changing a populated group's pin, or a template change on a populated unpinned group, starts an EKS managed node group update of the whole group; the comment at the top of worker_capacity.tf describes its effect and the alternatives."
  type = map(object({
    instance_types          = list(string)
    subnet_pool             = optional(string)
    availability_zone       = optional(string)
    max_size                = optional(number, 99)
    launch_template_version = optional(string)
  }))
  default = {}

  validation {
    condition = alltrue([
      for name in keys(var.worker_capacity_groups) :
      can(regex("^workers-(?:[2-9]|[1-9][0-9]+)$", name))
    ])
    error_message = "worker_capacity_groups keys must continue the generic workers-N sequence at workers-2 or later."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      length(group.instance_types) > 0 &&
      alltrue([for instance_type in group.instance_types : trimspace(instance_type) != ""])
    ])
    error_message = "Each worker capacity group must declare at least one non-empty instance type."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      group.max_size >= 1 && group.max_size <= 99 && floor(group.max_size) == group.max_size
    ])
    error_message = "Each worker capacity group max_size must be a whole number between 1 and 99."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      group.subnet_pool == null ? true : trimspace(group.subnet_pool) != ""
    ])
    error_message = "worker capacity subnet_pool values must be null or non-empty."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      group.availability_zone == null ? true : trimspace(group.availability_zone) != ""
    ])
    error_message = "worker capacity availability_zone values must be null or non-empty."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      group.availability_zone == null || group.subnet_pool != null
    ])
    error_message = "A worker capacity availability_zone requires a named subnet_pool."
  }

  validation {
    condition = alltrue([
      for group in values(var.worker_capacity_groups) :
      group.launch_template_version == null ? true : can(regex("^[1-9][0-9]*$", group.launch_template_version))
    ])
    error_message = "A worker capacity launch_template_version must be null or a launch template version number such as \"3\"."
  }
}

variable "builders_instance_types" {
  description = "EC2 instance types for the builders node group; use bare metal SKUs for template builders"
  type        = list(string)
  default     = ["m5d.metal"]
}

variable "builders_min_size" {
  description = "Minimum size of the builders node group"
  type        = number
  default     = 1
}

variable "builders_max_size" {
  description = "Maximum size of the builders node group"
  type        = number
  default     = 3
}

variable "builders_desired_size" {
  description = "Desired size of the builders node group"
  type        = number
  default     = 1
}

variable "builders_capacity_type" {
  description = "Capacity type for the builders node group"
  type        = string
  default     = "ON_DEMAND"
}

variable "builders_capacity_reservation_preference" {
  description = "Optional EC2 Capacity Reservation preference for the builders node group launch template. Leave null when targeting a Capacity Reservation resource group with fallback semantics."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.builders_capacity_reservation_preference == null ? true : contains(["capacity-reservations-only", "none", "open"], var.builders_capacity_reservation_preference)
    error_message = "builders_capacity_reservation_preference must be null, capacity-reservations-only, none, or open."
  }
}

variable "builders_launch_template_version" {
  description = "Optional version of the builders launch template the builders node group runs. Null, the default, tracks the latest version, so any change to the builders template or bootstrap replaces the builder nodes on the next apply. A version number, at most the template's latest, holds the group there: a template change then only publishes a new version, and moving the pin replaces the builders as an EKS managed node group update (see the comment at the top of worker_capacity.tf). What a replacement needs depends on the builders' update strategy: DEFAULT launches it before terminating the node it replaces, so it needs a spare instance of the builder type in the same availability zone; MINIMAL terminates first, leaving the group a node short until the replacement joins."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.builders_launch_template_version == null ? true : can(regex("^[1-9][0-9]*$", var.builders_launch_template_version))
    error_message = "builders_launch_template_version must be null or a launch template version number."
  }
}

variable "builders_capacity_reservation_resource_group_arn" {
  description = "Optional EC2 Capacity Reservation resource group ARN for the builders node group launch template; defaults to the space pool from capacity reservations remote state when configured"
  type        = string
  default     = null
  nullable    = true
}

variable "builders_update_strategy" {
  description = <<-EOT
    EKS update strategy for the builders node group when a launch template or
    AMI change rolls it. `MINIMAL` (the default) drains and terminates a
    builder before launching its replacement, so a roll never needs capacity
    beyond the group's size: a small bare-metal group whose instances come
    from a fully used capacity reservation can roll. `MINIMAL` avoids a
    builder gap only with more than one builder: the group replaces one node
    at a time (max_unavailable = 1) while the others keep serving builds, so
    set `builders_min_size` and `builders_desired_size` to at least 2 to roll
    without a gap. A single-node group has no builder until its replacement
    joins. `DEFAULT` launches the replacement first, which keeps a builder up
    throughout but needs a spare instance of the same type in the old node's
    Availability Zone; without one the roll fails and EKS rolls it back. Never
    null: EKS cannot clear a strategy once set, so null would plan a diff on
    every run.

    Upgrade: an existing builders group keeps its nodes when the strategy
    changes and rolls under `MINIMAL` at its next roll. On a single-node
    group, template build submissions then fail as unavailable until the
    replacement joins, so callers must retry them; run at least two builders
    to avoid that. Set `DEFAULT` to keep the previous behavior, but only where
    a spare instance of the same type is available in the group's Availability
    Zones.

    Apply a strategy change on its own, before any launch template or AMI
    change to the group. In a combined apply the provider updates the node
    group version first, so the roll runs under the old strategy, and if it
    fails the strategy change is never sent.
  EOT
  type        = string
  default     = "MINIMAL"
  nullable    = false

  validation {
    condition     = contains(["DEFAULT", "MINIMAL"], var.builders_update_strategy)
    error_message = "builders_update_strategy must be DEFAULT or MINIMAL."
  }
}

variable "builders_disk_size_gib" {
  description = "Root disk size for the builders node group"
  type        = number
  default     = 100
}

variable "builders_ami_id" {
  description = "Optional custom AMI ID for the builders node group; custom AMIs must include EKS bootstrap tooling. Null runs the EKS-managed AMI. Whether it's null decides which node-group resource the builders pool uses, so a non-null value must be known at plan time."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.builders_ami_id == null ? true : trimspace(var.builders_ami_id) != ""
    error_message = "builders_ami_id must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "builders_ami_name_pattern" {
  description = "Optional name pattern used to resolve the most recent builders AMI when builders_ami_id is unset"
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = !(var.builders_ami_name_pattern != null && var.builders_ami_git_sha != null)
    error_message = "builders_ami_name_pattern and builders_ami_git_sha are mutually exclusive; set only one AMI lookup selector."
  }

  validation {
    condition     = var.builders_ami_name_pattern == null ? true : trimspace(var.builders_ami_name_pattern) != ""
    error_message = "builders_ami_name_pattern must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "builders_ami_git_sha" {
  description = "Optional Git SHA tag used to resolve a builders AMI when builders_ami_id is unset"
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.builders_ami_git_sha == null ? true : trimspace(var.builders_ami_git_sha) != ""
    error_message = "builders_ami_git_sha must be null or non-empty; an empty value is not the same as unset."
  }
}

variable "builders_labels" {
  description = "Additional labels to add to builders nodes"
  type        = map(string)
  default     = {}
}

variable "builders_taints" {
  description = "Taints for builder nodes"
  type = list(object({
    effect = string
    key    = string
    value  = string
  }))
  default = [
    {
      effect = "NO_SCHEDULE"
      key    = "space.pplx.net/workload"
      value  = "builders"
    },
  ]
}

variable "builders_service_account_name" {
  description = "Service account name for builder workloads"
  type        = string
  default     = "builders"
}

variable "builders_service_account_namespace" {
  description = "Service account namespace for builder workloads"
  type        = string
  default     = "space"
}

variable "builder_ecr_pull_repository_arns" {
  description = "Exact private ECR repositories the build-manager IRSA role may pull as template inputs"
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for arn in var.builder_ecr_pull_repository_arns :
      can(regex("^arn:[^:]+:ecr:[^:]+:[0-9]{12}:repository/.+$", arn))
    ])
    error_message = "builder_ecr_pull_repository_arns must contain ECR repository ARNs."
  }
}

variable "general_instance_types" {
  description = "EC2 instance types for the general node group"
  type        = list(string)
  default     = ["m7i.large"]
}

variable "general_min_size" {
  description = "Minimum size of the general node group while general_serving_node_group names it, and, beside general-2 or the per-AZ groups, its recorded floor; zero while another group serves unless staged with an explicit scaling_config.min_size."
  type        = number
  default     = 1
}

variable "general_max_size" {
  description = "Maximum size of the general node group"
  type        = number
  default     = 4
}

variable "general_desired_size" {
  description = "Desired size of the general node group at creation; afterwards it moves through the EKS API or cluster-autoscaler, and Terraform ignores it."
  type        = number
  default     = 2
}

variable "general_capacity_type" {
  description = "Capacity type for the general node group"
  type        = string
  default     = "ON_DEMAND"
}

variable "general_disk_size_gib" {
  description = "Root disk size for the general node group"
  type        = number
  default     = 80
}

variable "general_labels" {
  description = "Additional labels to add to general-purpose nodes"
  type        = map(string)
  default     = {}
}

variable "general_taints" {
  description = "Taints for general-purpose nodes"
  type = list(object({
    effect = string
    key    = string
    value  = string
  }))
  default = []
}

variable "general_blue_green_node_group" {
  description = "Optional permanent general-2 MNG used for additive blue/green swaps. recorded_active_size is the pool's size at creation, its min_size while general_serving_node_group names it (zero when parked unless staged with an explicit scaling_config.min_size), and the floor capacity checks use. min_size and max_size are applied by Terraform (max_size is capped at max(20, general_max_size) so general-2 can match a larger cluster's general pool ceiling while keeping the 20-node guard on smaller clusters); desired_size is left to operators or, while the pool serves, cluster-autoscaler. general_staging_node_group can stage it fenced (empty by default, or pre-sized via scaling_config) instead. node_group_tags are extra tags for the general-2 node group resource only, merged over common_tags: its launch template, instances, volumes and role keep their tags, the module's Name tag can't be set, and changing them is an in-place tag update that doesn't roll its nodes."
  type = object({
    instance_types       = list(string)
    recorded_active_size = number
    max_size             = number
    node_group_tags      = optional(map(string), {})
  })
  default = null

  validation {
    # Nested conditionals rather than `&&`: Terraform before 1.12 evaluates
    # both operands even when the left side is false.
    condition = var.general_blue_green_node_group == null ? true : (
      var.general_blue_green_node_group.instance_types == null ? false : (
        length(var.general_blue_green_node_group.instance_types) != 1 ? false : (
          var.general_blue_green_node_group.instance_types[0] == null ? false : (
            trimspace(var.general_blue_green_node_group.instance_types[0]) == "" ? false : (
              anytrue([
                var.general_blue_green_node_group.recorded_active_size == null,
                var.general_blue_green_node_group.max_size == null,
                ]) ? false : (
                floor(var.general_blue_green_node_group.recorded_active_size) == var.general_blue_green_node_group.recorded_active_size &&
                floor(var.general_blue_green_node_group.max_size) == var.general_blue_green_node_group.max_size &&
                var.general_blue_green_node_group.recorded_active_size >= 1 &&
                var.general_blue_green_node_group.recorded_active_size <= var.general_blue_green_node_group.max_size &&
                var.general_blue_green_node_group.max_size <= max(20, var.general_max_size == null ? 0 : var.general_max_size)
              )
            )
          )
        )
      )
    )
    error_message = "general_blue_green_node_group must select exactly one instance type and use whole numbers with 1 <= recorded_active_size <= max_size <= max(20, general_max_size)."
  }

  validation {
    condition     = var.general_blue_green_node_group == null ? true : !contains(keys(var.general_blue_green_node_group.node_group_tags), "Name")
    error_message = "general_blue_green_node_group.node_group_tags can't set Name; the module sets general-2's canonical Name tag."
  }
}

variable "general_per_az_node_groups" {
  description = "Optional general MNGs, one per availability zone and each in that zone's private subnet only, named general-<zone>. They run on general's launch template and node role, with its labels and taints, so general workloads move onto them without a Helm change. A single-zone group has no other zone to rebalance into, so EC2 Auto Scaling's AZRebalance never terminates one of its nodes. zones maps each zone to its group's min_size and max_size. min_size is the group's size at creation, its minimum while general_serving_node_group is general-per-az (zero otherwise), and the floor capacity checks use. Size each zone explicitly. Over three zones, a min_size of ceil(min/3) each keeps at least a pool-wide floor; a max_size of floor(max/3) each stays within a pool-wide ceiling, and ceil(max/3) can exceed it by up to two nodes. Terraform applies each group's minimum and max_size; its desired size is left to operators or, while the groups serve, cluster-autoscaler. Changing instance_types destroys every group and its nodes before recreating it, since the fixed names rule out creating the new group first. The plan refuses it until, in earlier applies, general or general-2 serves (declared again if need be) and each per-AZ group is drained and scaled to zero through EKS. general_capacity_type replaces these groups the same way, and general and general-2 with them, so it has no safe path while any general group serves. Declaring this makes every plan read the cluster's node groups from AWS, to refuse removing a general group that still runs nodes or that cluster-autoscaler still discovers. Setting it back to null turns those reads off, so that removal isn't checked unless general is retired: park the groups by hand first. Don't put this module behind a module-level depends_on, which defers the reads and fails the plan."
  type = object({
    instance_types = list(string)
    zones = map(object({
      min_size = number
      max_size = number
    }))
  })
  default = null

  validation {
    condition = var.general_per_az_node_groups == null ? true : (
      length(var.general_per_az_node_groups.instance_types) == 1 &&
      trimspace(var.general_per_az_node_groups.instance_types[0]) != ""
    )
    error_message = "general_per_az_node_groups must select exactly one instance type, shared by every zone, so cluster-autoscaler can balance across the groups."
  }

  validation {
    condition = var.general_per_az_node_groups == null ? true : (
      length(var.general_per_az_node_groups.zones) >= 2 &&
      alltrue([for zone in keys(var.general_per_az_node_groups.zones) : contains(var.availability_zones, zone)])
    )
    error_message = "general_per_az_node_groups.zones must name at least two zones, each one of availability_zones."
  }

  validation {
    condition = var.general_per_az_node_groups == null ? true : alltrue([
      for zone in values(var.general_per_az_node_groups.zones) :
      floor(zone.min_size) == zone.min_size && floor(zone.max_size) == zone.max_size &&
      zone.min_size >= 1 && zone.min_size <= zone.max_size && zone.max_size <= 20
    ])
    error_message = "Each zone in general_per_az_node_groups must use whole numbers with 1 <= min_size <= max_size <= 20."
  }
}

variable "general_serving_node_group" {
  description = "General MNG that is currently intended to serve SPACE workloads: general, general-2, or general-per-az for the whole general_per_az_node_groups set. Keep this aligned with the cutover so capacity checks use the live node shape. cluster-autoscaler, where enabled, scales these groups and only these, so changing it retargets the autoscaler in the same apply."
  type        = string
  default     = "general"

  validation {
    condition = contains(["general", "general-2", "general-per-az"], var.general_serving_node_group) && (
      var.general_serving_node_group != "general-2" ||
      var.general_blue_green_node_group != null
      ) && (
      var.general_serving_node_group != "general-per-az" ||
      var.general_per_az_node_groups != null
    )
    error_message = "general_serving_node_group must be general, general-2 when general_blue_green_node_group is declared, or general-per-az when general_per_az_node_groups is declared."
  }
}

variable "general_node_group_retired" {
  description = "Whether the original `general` MNG has been removed, leaving general-2 or the per-AZ groups as the general pool. Its launch template, node IAM role, and service-account role stay, because the other general groups run on the first two. Set `true` only once another general group serves and general is drained and parked at zero nodes. The plan fails while general's ASG still wants or runs any instance, and on a cluster that doesn't exist yet: a new cluster comes up with general, because the cluster's addons wait only on node groups inside module.eks. Those checks read AWS at plan time, so while retiring, don't put this module behind a module-level depends_on, which defers the reads and fails the plan."
  type        = bool
  default     = false
  nullable    = false

  validation {
    condition     = !var.general_node_group_retired || var.general_serving_node_group != "general"
    error_message = "general_node_group_retired needs general_serving_node_group = \"general-2\" or \"general-per-az\"."
  }
}

variable "general_service_account_name" {
  description = "Service account name for general workloads"
  type        = string
  default     = "general"
}

variable "general_service_account_namespace" {
  description = "Service account namespace for general workloads"
  type        = string
  default     = "space"
}

variable "bootstrap_bucket" {
  description = "S3 bucket for bootstrap artifacts (shim binary, database migrator, etc.)"
  type        = string
}

variable "template_artifacts_bucket" {
  description = "S3 bucket for rootfs template artifacts"
  type        = string
}

variable "snapshots_bucket" {
  description = "S3 bucket for suspend-snapshot uploads from sbx-mgr"
  type        = string
}

variable "eks_cluster_tags" {
  description = "Additional tags to apply only to the EKS cluster"
  type        = map(string)
  default     = {}
}

variable "worker_asg_tag_propagation_enabled" {
  description = "Propagate worker common tags to the workers-cgnat, workers-1, and additional_worker_asg_names ASGs. That propagation's for_each is keyed by ASG names that exist only after those node groups are created, so it must be false for any apply that creates one: a fresh cluster's first apply, and on an existing cluster any apply that adds workers-1 (setting workers_1_headroom_count, or setting workers_cgnat_retired = true on a cluster that never set it) or a new additional_worker_asg_names entry. Defaults off so a fresh cluster plans; set true and re-apply once the node groups exist. The workers-N capacity groups and the workers_rollout_cohorts targets are keyed by name and always get their tags."
  type        = bool
  default     = false
  nullable    = false
}

variable "cluster_admin_principal_arns" {
  description = "Additional IAM principal ARNs that should receive EKS cluster-admin access"
  type        = list(string)
  default     = []
}

variable "ci_smoke_test_role_name" {
  description = "IAM role name for the CI smoke-test role, which gets namespace-scoped Kubernetes access; required when ci_smoke_test_trusted_principal_arns is non-empty."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.ci_smoke_test_role_name == null ? true : trimspace(var.ci_smoke_test_role_name) != ""
    error_message = "ci_smoke_test_role_name must be null or non-empty."
  }

  validation {
    condition     = length(var.ci_smoke_test_trusted_principal_arns) == 0 || var.ci_smoke_test_role_name != null
    error_message = "ci_smoke_test_role_name must be set when ci_smoke_test_trusted_principal_arns is set. The module doesn't pick a default: a role's name can't change without replacing it, so a default is a name every caller would be stuck with."
  }
}

variable "ci_smoke_test_trusted_principal_arns" {
  description = "IAM principal ARNs, typically a CI system's role, trusted to assume the smoke-test Kubernetes access role. Empty creates no role."
  type        = list(string)
  default     = []
}

variable "ci_smoke_test_namespaces" {
  description = "Kubernetes namespaces where the CI smoke-test role receives AmazonEKSAdminPolicy access"
  type        = list(string)
  default     = ["space"]

  validation {
    condition = length(var.ci_smoke_test_namespaces) > 0 && alltrue([
      for namespace in var.ci_smoke_test_namespaces : length(trimspace(namespace)) > 0
    ])
    error_message = "ci_smoke_test_namespaces must contain at least one non-empty namespace name."
  }
}

variable "ci_helm_deploy_role_name" {
  description = "IAM role name created in-account for Helm deploys run from outside it, by a CI system or an operator; required when ci_helm_deploy_trusted_principal_arn is set."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.ci_helm_deploy_role_name == null ? true : trimspace(var.ci_helm_deploy_role_name) != ""
    error_message = "ci_helm_deploy_role_name must be null or non-empty."
  }

  validation {
    condition     = var.ci_helm_deploy_trusted_principal_arn == null || var.ci_helm_deploy_role_name != null
    error_message = "ci_helm_deploy_role_name must be set when ci_helm_deploy_trusted_principal_arn is set; IAM role names are account-global, so the module does not pick one."
  }
}

variable "ci_helm_deploy_trusted_principal_arn" {
  description = "Optional AWS principal ARN allowed to assume the Helm deploy role"
  type        = string
  default     = null
  nullable    = true
}

variable "ci_helm_deploy_external_id" {
  description = "Optional external ID required when assuming the Helm deploy role"
  type        = string
  default     = null
  nullable    = true
}

variable "cred_authority_node_count" {
  description = "Node count (min = desired, max one more) for the dedicated cred-authority pool that hosts credmgr-authority. Terraform applies min and max whenever they change but desired only at creation, and the plan refuses bounds that don't contain the live desired size. So on an existing pool, change it one step at a time. To grow, raise the pool's desired size by one through the EKS API, then raise this. To shrink, lower this by one, then drain one of the pool's nodes and terminate it with `aws autoscaling terminate-instance-in-auto-scaling-group --should-decrement-desired-capacity`. Defaults to 1 for clusters without live authority traffic; set 2 on clusters with live authority traffic so the two authority replicas spread across nodes."
  type        = number
  default     = 1

  validation {
    condition     = var.cred_authority_node_count >= 1
    error_message = "cred_authority_node_count must be at least 1."
  }
}

variable "cred_authority_instance_types" {
  description = "EC2 instance types for the dedicated cred-authority pool. The default suits clusters without live authority traffic; clusters with it match the general pool's size so the aws-eks-nodeagent's per-node memory footprint (several GiB, growing with sandbox churn until the upstream network-policy-agent leak is fixed) leaves headroom for the authority replicas. Changing this replaces the managed node group."
  type        = list(string)
  default     = ["m7i.large"]
}

variable "mitm_root_ca_external_secret_enabled" {
  description = "Sync the space-mitm-root-ca Secrets Manager value (the public MITM root CA, sourced from the certificates stack in mitm_root_ca.tf) into the space namespace, where the space-build-manager chart mounts it into seed builds. On only where the certificates stack has a root; the Secrets Manager read grant does not depend on this."
  type        = bool
  default     = false
}

variable "credmgr_authority_s3_access_enabled" {
  description = "Grant the credmgr authority the S3 access it vends to forwarding node-local credmgr agents (template artifact pull and publish, snapshot transfers) and create its S3 vend role. Disable only on a cluster whose node-local credmgr doesn't forward to the authority; if a forwarding cluster disables it, the credentials the authority vends carry no S3 access and template and snapshot operations fail."
  type        = bool
  default     = true
  nullable    = false
}

variable "credmgr_authority_tls_external_secret_enabled" {
  description = "Sync the credmgr-authority server-TLS keypair into the space namespace. Terraform creates that Secrets Manager secret on every cluster (credmgr_authority_tls.tf), so this tracks whether space-credmgr-authority is deployed here rather than whether the value exists — off leaves no synced secret that nothing mounts."
  type        = bool
  default     = false
}

variable "credmgr_intermediate_key_broker_token_external_secret_enabled" {
  description = "Sync the shared bearer the credmgr authority presents to the intermediate-key broker. Its Secrets Manager secret is populated out-of-band and is not Terraform-created, so this stays off until it exists; flip it on together with space-credmgr-authority.intermediateKeyBroker.enabled and the matching token on the broker side."
  type        = bool
  default     = false
}

variable "cluster_smoke_ecw_api_key_external_secret_enabled" {
  description = "Sync this cluster's in-cluster smoke ECW API key into the space namespace as secret/space-smoke. The calling root creates the Secrets Manager container but not its value: the key is minted against this cluster's control plane out of band, and an ExternalSecret pointed at an unpopulated secret reports SecretSyncError. Flip it on once the key exists; the in-cluster smoke Job cannot start without it."
  type        = bool
  default     = false
}

variable "network_credential_smoke_enabled" {
  description = "Provision the fixed testing credential for the network-credential smoke. Requires network_credential_smoke_org_id."
  type        = bool
  default     = false
}

variable "network_credential_smoke_org_id" {
  description = "Organization the network-credential smoke runs as. Tags the smoke fixture space-org-id=<org> so that organization's reader-role session can read it (credmgr_secrets_reader.tf). Required when network_credential_smoke_enabled is true."
  type        = string
  default     = null

  validation {
    condition     = var.network_credential_smoke_org_id == null || can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.network_credential_smoke_org_id))
    error_message = "network_credential_smoke_org_id must be a lowercase organization UUID."
  }
}

variable "cluster_smoke_slack_webhook_external_secret_enabled" {
  description = "Sync the Slack webhook the in-cluster smoke Job posts its own run summary to. Independent of the key gate above: a cluster can run the smoke and report through logs, its summary artifact, and its metrics without ever posting to Slack. Off until the webhook value is in this account."
  type        = bool
  default     = false
}

# Why the empty string rather than the `null` + `nullable = true` shape
# load_test_api_key_secret_id uses: that one is consumed by a `count` on a
# whole module, where a null never reaches an attribute. This one flows into
# an external_secrets entry whose `remote_key` is a non-optional string, so a
# null would have to be coalesced back to "" before the grant's trimspace saw
# it — two spellings of unset instead of one.
variable "eppo_secret_id" {
  description = "AWS Secrets Manager secret ID holding the SPACE Eppo SDK key as JSON with an EPPO_SDK_KEY field, synced into secret/space-eppo. Account-level and shared by every cluster in the account; no stack creates it, so a new cluster names the one its account already has rather than expecting a per-cluster secret to appear. Naming one is also the gate: empty is the provider-free deployment, where the space-eppo ExternalSecret does not render and no Secrets Manager grant is derived for it. Defaulted here rather than in the root stack: this module is reusable, so omitting the input means provider-free, while the root keeps it required so each new cluster it declares states its choice."
  type        = string
  # Not nullable, or `null` would be the second spelling of unset the
  # note above says this shape avoids — and it would fail inside
  # `trimspace` rather than through the error_message below.
  nullable = false
  default  = ""

  validation {
    condition     = var.eppo_secret_id == trimspace(var.eppo_secret_id)
    error_message = "eppo_secret_id must be either empty — the provider-free deployment, which renders no space-eppo ExternalSecret — or a trimmed Secrets Manager secret name. A whitespace-only or space-padded value is neither: it is non-empty, so the entry renders, and the external-secrets read grant is interpolated from the same string."
  }
}
