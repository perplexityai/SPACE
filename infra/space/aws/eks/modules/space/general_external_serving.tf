variable "external_general_node_group" {
  description = <<-EOT
    Opt-in serving override for an already existing externally managed general
    EKS node group (static literal name and positive integer recorded_floor).
    Null, the default, adds no AWS reads and preserves all existing behavior.

    Keep general_serving_node_group on the previous single-pool internal
    preference ("general" or "general-2") so that pool retains its rollback
    min_size floor, launch template, and IAM role. Roll back by setting this
    variable back to null.

    Callers pass only a static name and floor (never attributes of a
    root-declared node group) to avoid a root-to-module dependency cycle. Don't
    put this module behind a module-level depends_on while enabled, because
    deferred plan-time AWS reads fail the plan. When enabled,
    cluster-autoscaler discovery and least-privilege IAM target solely this
    external group and its single ASG, so the external node group must ignore
    scaling_config[0].desired_size drift in Terraform (matching the internal
    general pools) to avoid reverting cluster-autoscaler scale-ups on later
    applies. Before enabling: warm the group, remove any staging/rollout-cohort
    NO_SCHEDULE/NO_EXECUTE taints in an earlier apply, suspend AZRebalance on
    its ASG, and independently verify Kubernetes Ready nodes and AZ coverage
    (running EC2 instances prove AWS capacity only, not kubelet readiness or
    zone spread).
  EOT
  type = object({
    name           = string
    recorded_floor = number
  })
  default = null

  validation {
    condition = var.external_general_node_group == null ? true : try(
      can(regex("^[0-9A-Za-z][A-Za-z0-9-_]{0,62}$", var.external_general_node_group.name)),
      false,
    )
    error_message = "external_general_node_group.name must be a valid EKS node group name (1-63 alphanumeric, hyphen, or underscore characters, starting with an alphanumeric character)."
  }

  validation {
    condition = var.external_general_node_group == null ? true : try(
      !contains(
        concat(
          ["general", "general-2", "general-per-az", "builders", "cred-authority", "workers-cgnat", "workers-1"],
          [for zone in var.availability_zones : "general-${zone}"],
          [for zone in keys(try(var.general_per_az_node_groups.zones, {})) : "general-${zone}"],
          keys(var.workers_rollout_cohorts),
          keys(var.worker_capacity_groups),
        ),
        var.external_general_node_group.name,
      ) && !can(regex("^general(-2|-[a-z]{2}(-[a-z]+)+-[0-9]+([a-z]|-[a-z]+-[0-9]+[a-z]))?$", var.external_general_node_group.name)),
      false,
    )
    error_message = "external_general_node_group.name must not name a module-owned node group."
  }

  validation {
    condition = var.external_general_node_group == null ? true : try(
      var.external_general_node_group.recorded_floor >= 1 &&
      var.external_general_node_group.recorded_floor == floor(var.external_general_node_group.recorded_floor),
      false,
    )
    error_message = "external_general_node_group.recorded_floor must be a positive whole number."
  }

  validation {
    condition     = var.external_general_node_group == null || var.general_staging_node_group == null
    error_message = "external_general_node_group cannot be combined with general_staging_node_group; finish or withdraw internal staging first."
  }

  validation {
    condition     = var.external_general_node_group == null || contains(["general", "general-2"], var.general_serving_node_group)
    error_message = "external_general_node_group requires general_serving_node_group to name a single internal rollback pool (\"general\" or \"general-2\"), not \"general-per-az\"."
  }

  validation {
    condition     = var.external_general_node_group == null || var.general_serving_node_group != "general" || var.general_min_size >= 1
    error_message = "external_general_node_group requires general_min_size >= 1 when general_serving_node_group is \"general\" so the internal rollback pool keeps a positive capacity floor."
  }
}

locals {
  external_general_enabled             = var.external_general_node_group != null
  effective_general_serving_node_group = local.external_general_enabled ? var.external_general_node_group.name : var.general_serving_node_group
  external_node_group_hosts_addons     = local.effective_general_serving_node_group != "general"
  configured_general_taint_keys        = [for taint in var.general_taints : "${taint.key}=${taint.value == null ? "" : taint.value}:${taint.effect}"]

  external_general_cluster_exists = local.external_general_enabled ? contains(data.aws_eks_clusters.external_general[0].names, local.name) : false
  external_general_exists         = local.external_general_cluster_exists ? contains(data.aws_eks_node_groups.external_general[0].names, var.external_general_node_group.name) : false
  external_general_rollback_live  = local.external_general_cluster_exists ? contains(data.aws_eks_node_groups.external_general[0].names, var.general_serving_node_group) : false
  external_general_asg_names = local.external_general_exists ? flatten([
    for r in data.aws_eks_node_group.external_general[0].resources : [
      for asg in r.autoscaling_groups : asg.name if trimspace(asg.name) != ""
    ]
  ]) : []
  external_general_asg_name = length(local.external_general_asg_names) == 1 ? local.external_general_asg_names[0] : null

  # Detect any undeclared internal general group still present in EKS (even
  # when retiring_general_checked is false, e.g. dropping general-2 beside a
  # retained general) and any ForceNew replacement of the single-pool rollback
  # group during the external serving apply.
  external_general_undeclared_internal_groups = local.external_general_cluster_exists ? [
    for name in data.aws_eks_node_groups.external_general[0].names : name
    if can(regex(local.general_node_group_name_pattern, name)) && !contains(local.declared_general_node_group_names, name)
  ] : []
  external_general_rollback_replacing = length(data.aws_eks_node_group.external_general_rollback) == 1 ? (
    tolist(data.aws_eks_node_group.external_general_rollback[0].instance_types) != tolist(var.general_serving_node_group == "general-2" ? var.general_blue_green_node_group.instance_types : local.node_pools.general.instance_types) ||
    data.aws_eks_node_group.external_general_rollback[0].capacity_type != local.node_pools.general.capacity_type ||
    data.aws_eks_node_group.external_general_rollback[0].ami_type != "AL2023_x86_64_STANDARD" ||
    toset(data.aws_eks_node_group.external_general_rollback[0].subnet_ids) != toset(local.node_pools.general.subnet_ids)
  ) : false

  external_general_node_group_target = local.external_general_enabled ? {
    arn            = try(data.aws_eks_node_group.external_general[0].arn, "")
    asg_names      = local.external_general_asg_name == null ? [] : [local.external_general_asg_name]
    scaling_config = try(data.aws_eks_node_group.external_general[0].scaling_config, [])
  } : null

  # References all three gated lookups so module.controllers waits on their
  # postconditions before reconciling cluster-autoscaler and controller charts.
  external_general_ready = local.external_general_enabled ? (
    try(data.aws_eks_node_group.external_general[0].arn != "", false) &&
    try(data.aws_autoscaling_group.external_general[0].arn != "", false) &&
    try(length(data.aws_instances.external_general[0].ids) >= var.external_general_node_group.recorded_floor, false)
  ) : false
}

# Looked up by local.name rather than module.eks so plan-time checks run even
# when module.eks has pending changes, matching retiring_general in
# node_groups.tf. All reads are count = 0 on the default null path.
data "aws_eks_clusters" "external_general" {
  count = local.external_general_enabled ? 1 : 0

  lifecycle {
    postcondition {
      condition     = contains(self.names, local.name)
      error_message = "external_general_node_group requires an existing cluster, and cluster ${local.name} was not found."
    }
  }
}

data "aws_eks_node_groups" "external_general" {
  count        = local.external_general_cluster_exists ? 1 : 0
  cluster_name = local.name

  lifecycle {
    postcondition {
      condition     = contains(self.names, var.external_general_node_group.name)
      error_message = "external_general_node_group.name ${var.external_general_node_group.name} does not exist in cluster ${local.name}; create and warm it before switching serving."
    }
  }
}

data "aws_eks_node_group" "external_general_rollback" {
  count           = local.external_general_rollback_live ? 1 : 0
  cluster_name    = local.name
  node_group_name = var.general_serving_node_group
}

data "aws_eks_node_group" "external_general" {
  count           = local.external_general_exists ? 1 : 0
  cluster_name    = local.name
  node_group_name = var.external_general_node_group.name

  lifecycle {
    postcondition {
      condition     = self.status == "ACTIVE"
      error_message = "External general node group ${self.node_group_name} has status ${coalesce(self.status, "unknown")}; it must be ACTIVE before serving."
    }
    postcondition {
      condition     = try(self.labels["space.pplx.net/node-pool"] == "general", false)
      error_message = "External general node group ${self.node_group_name} must carry label space.pplx.net/node-pool=general so general controllers and workloads can schedule on it."
    }
    postcondition {
      condition = length([
        for taint in self.taints : taint
        if contains(["NO_SCHEDULE", "NO_EXECUTE"], taint.effect) &&
        !contains(local.configured_general_taint_keys, "${taint.key}=${taint.value == null ? "" : taint.value}:${taint.effect}")
      ]) == 0
      error_message = "External general node group ${self.node_group_name} carries extra NO_SCHEDULE or NO_EXECUTE taint(s) not in var.general_taints; remove staging or rollout-cohort fences in an earlier apply before switching serving."
    }
    postcondition {
      condition = length(flatten([
        for r in self.resources : [for asg in r.autoscaling_groups : asg.name if trimspace(asg.name) != ""]
      ])) == 1
      error_message = "External general node group ${self.node_group_name} must report exactly one non-empty Auto Scaling group."
    }
    postcondition {
      condition = try(
        length(self.scaling_config) == 1 &&
        self.scaling_config[0].min_size >= var.external_general_node_group.recorded_floor &&
        self.scaling_config[0].desired_size >= var.external_general_node_group.recorded_floor &&
        self.scaling_config[0].desired_size >= self.scaling_config[0].min_size &&
        self.scaling_config[0].desired_size <= self.scaling_config[0].max_size,
        false,
      )
      error_message = "External general node group ${self.node_group_name} must have EKS scaling_config with min_size >= ${var.external_general_node_group.recorded_floor} and min_size <= desired_size <= max_size."
    }
  }
}

data "aws_autoscaling_group" "external_general" {
  count = local.external_general_asg_name != null ? 1 : 0
  name  = local.external_general_asg_name

  lifecycle {
    postcondition {
      condition = (
        anytrue([for t in self.tag : t.key == "eks:cluster-name" && t.value == local.name]) &&
        anytrue([for t in self.tag : t.key == "eks:nodegroup-name" && t.value == var.external_general_node_group.name])
      )
      error_message = "External general ASG ${self.name} must carry EKS ownership tags eks:cluster-name=${local.name} and eks:nodegroup-name=${var.external_general_node_group.name}."
    }
    postcondition {
      condition = (
        self.min_size >= var.external_general_node_group.recorded_floor &&
        self.desired_capacity >= var.external_general_node_group.recorded_floor &&
        self.desired_capacity >= self.min_size &&
        self.desired_capacity <= self.max_size
      )
      error_message = "External general ASG ${self.name} must have live min_size >= ${var.external_general_node_group.recorded_floor} and min_size <= desired_capacity <= max_size."
    }
    postcondition {
      condition     = contains(self.suspended_processes, "AZRebalance")
      error_message = "External general ASG ${self.name} must suspend AZRebalance before transferring cluster-autoscaler discovery so EC2 Auto Scaling cannot terminate general nodes without honoring PodDisruptionBudgets."
    }
  }
}

# Running EC2 instances prove AWS launched at least recorded_floor hosts, not
# that kubelet registered them Ready or that AZ coverage is balanced; verify
# those independently before switching live workloads.
data "aws_instances" "external_general" {
  count                = local.external_general_asg_name != null ? 1 : 0
  instance_tags        = { "aws:autoscaling:groupName" = local.external_general_asg_name }
  instance_state_names = ["running"]

  lifecycle {
    postcondition {
      condition     = length(self.ids) >= var.external_general_node_group.recorded_floor
      error_message = "External general ASG ${local.external_general_asg_name} reports ${length(self.ids)} running EC2 instance(s), below recorded_floor ${var.external_general_node_group.recorded_floor}. Running EC2 instances are AWS-side capacity evidence only; independently verify Kubernetes Ready nodes and AZ coverage before switching."
    }
  }
}
