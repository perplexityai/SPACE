variable "general_staging_node_group" {
  description = <<-EOT
    Opt-in staging mode for a general MNG that doesn't serve: general-2 beside
    a serving general or per-AZ set, or general returning beside a serving
    general-2 or per-AZ set (general_node_group_retired = false declares it
    again). Null, the default, leaves every group as it is.

    The staged group runs on general's launch template, role, subnets and
    labels, as it would serving, with these differences:
    - Its sizes are min_size 0, desired_size 0 and max_size 1, whatever
      general_min_size, general_desired_size, general_max_size or
      general-2's recorded_active_size and max_size say, so it comes up
      empty. Those inputs keep deciding the serving group's sizes.
    - It carries cohort_taint with effect NO_SCHEDULE on top of
      general_taints, so a node it does launch only runs pods that tolerate
      the taint.
    - It's created on release_version, an AL2023 x86_64 standard EKS AMI
      release for kubernetes_version, such as "1.36.1-20260801". The plan
      reads that release's public SSM parameter and fails unless it names
      exactly this release, so the planning role needs ssm:GetParameter on
      it. The release applies only when this apply creates the group:
      staging a group that already exists keeps its release, with a check
      warning when it differs, and changing it later doesn't roll the group.
      A kubernetes_version change fails validation until release_version
      names a release for the new version or staging is withdrawn, and
      neither moves a staged group that already exists.

    The staged group can't be general_serving_node_group, so cluster-autoscaler
    never discovers or scales it and the capacity checks never count it. To
    serve from it, set this back to null first, then follow the serve and
    switch steps on aws_eks_node_group.general_blue_green. Don't stage a
    group in the change that stops it serving: until that apply lands,
    cluster-autoscaler can still grow it, and the size cap would then shrink
    it. When the target group already exists in EKS, the plan refuses staging
    unless live min_size is 0, its backing ASGs no longer carry the
    cluster-autoscaler discovery tag, its EKS/ASG desired sizes are 0, and no
    non-terminated EC2 instances remain (including desired_size = 1); incomplete
    AWS evidence fails closed. When the target group does not yet exist, those
    live group lookups do not run, so additive empty-group creation stays
    unblocked. Switch serving away and empty the group first, then stage it.

    Before the apply that creates the group, setting this back to null
    withdraws it and gives the plan it had before. Once the group exists,
    null lifts its taint and size cap in place without rolling its nodes;
    removing the group itself goes through general_node_group_retired or
    general_blue_green_node_group. Empty it first: the removal guard on
    general_serving_node_group refuses removing any module-managed general pool
    (general, general-2, or general-<zone>) that still carries autoscaler
    discovery or wants/runs instances, even when general serves with no per-AZ
    groups.

    A staged general-2 takes its ownership tags from
    general_blue_green_node_group.node_group_tags.
  EOT
  type = object({
    name            = string
    release_version = string
    cohort_taint = object({
      key   = string
      value = string
    })
  })
  default = null

  validation {
    condition = var.general_staging_node_group == null ? true : (
      var.general_staging_node_group.name == "general-2" ? var.general_blue_green_node_group != null :
      var.general_staging_node_group.name == "general" ? !var.general_node_group_retired : false
    )
    error_message = "general_staging_node_group.name must be general-2 with general_blue_green_node_group declared, or general with general_node_group_retired = false."
  }

  validation {
    condition     = var.general_staging_node_group == null ? true : var.general_staging_node_group.name != var.general_serving_node_group
    error_message = "general_staging_node_group can't stage the group general_serving_node_group names. Serve from another group, or set general_staging_node_group to null."
  }

  validation {
    condition = var.general_staging_node_group == null ? true : (
      can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+-[0-9]{8}$", var.general_staging_node_group.release_version)) &&
      startswith(var.general_staging_node_group.release_version, "${var.kubernetes_version}.")
    )
    error_message = "general_staging_node_group.release_version must be an EKS AMI release for kubernetes_version, such as \"${var.kubernetes_version}.1-20260801\"."
  }

  validation {
    condition = var.general_staging_node_group == null ? true : (
      can(regex("^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$", var.general_staging_node_group.cohort_taint.key)) &&
      can(regex("^([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?$", var.general_staging_node_group.cohort_taint.value)) &&
      !contains([for taint in var.general_taints : taint.key], var.general_staging_node_group.cohort_taint.key)
    )
    error_message = "general_staging_node_group.cohort_taint needs a Kubernetes taint key and value, and a key general_taints doesn't already use."
  }
}

locals {
  general_staging_target = var.general_staging_node_group == null ? null : var.general_staging_node_group.name
  general_staging_taints = var.general_staging_node_group == null ? [] : [{
    effect = "NO_SCHEDULE"
    key    = var.general_staging_node_group.cohort_taint.key
    value  = var.general_staging_node_group.cohort_taint.value
  }]
  # The staged group's sizes: empty, with room for one node.
  general_staging_sizes = { min_size = 0, desired_size = 0, max_size = 1 }
}

# Confirms the release exists for the AMI type both general groups run
# (AL2023_x86_64_STANDARD), so a mistyped release fails the plan rather than
# CreateNodegroup. The parameter is public and named by the release's
# Kubernetes version and date; its value is the full release, so the
# postcondition also refuses a wrong patch number on a real date.
data "aws_ssm_parameter" "general_staging_release" {
  count = var.general_staging_node_group == null ? 0 : 1

  name = format(
    "/aws/service/eks/optimized-ami/%s/amazon-linux-2023/x86_64/standard/amazon-eks-node-al2023-x86_64-standard-%s-v%s/release_version",
    var.kubernetes_version,
    var.kubernetes_version,
    split("-", var.general_staging_node_group.release_version)[1],
  )

  lifecycle {
    postcondition {
      condition     = self.insecure_value == var.general_staging_node_group.release_version
      error_message = "general_staging_node_group.release_version ${var.general_staging_node_group.release_version} isn't an AL2023 x86_64 standard EKS AMI release: that date's release is ${self.insecure_value}."
    }
  }
}

locals {
  # Null unless staging. Taken from the checked parameter, so the staged
  # group's creation waits on the check and runs exactly that release.
  general_staging_release_version = one(data.aws_ssm_parameter.general_staging_release[*].insecure_value)
}

# A warning, like the release check on the core pools in eks-cluster: a
# general-2 that already exists keeps the release it runs.
locals {
  general_2_off_staging_release = local.general_staging_target == "general-2" ? [
    for group in aws_eks_node_group.general_blue_green : coalesce(group.release_version, "none")
    if group.release_version != var.general_staging_node_group.release_version
  ] : []
}

check "general_staging_release_on_general_2" {
  assert {
    condition     = length(local.general_2_off_staging_release) == 0
    error_message = "general-2 already exists on AMI release ${join(", ", local.general_2_off_staging_release)}, not general_staging_node_group.release_version, and an apply doesn't move it; the release applies only when the group is created."
  }
}

# When general_staging_node_group targets a group EKS already reports, verify
# live AWS state before allowing the plan: serving ownership and autoscaler
# discovery must already have been released in an earlier apply (live min_size
# 0 and no live discovery tag), and occupancy must be zero (desired size 0 on
# EKS and its backing ASGs, and zero non-terminated EC2 instances, including
# desired_size = 1). When the target group is absent, these lookups do not run.
locals {
  general_staging_existing_names = local.general_staging_target == null ? toset([]) : toset([
    for name in local.general_live_node_group_names : name
    if name == local.general_staging_target
  ])
}

data "aws_eks_node_group" "general_staging" {
  for_each = local.general_staging_existing_names

  cluster_name    = local.name
  node_group_name = each.value
}

locals {
  general_staging_asg_names_by_group = {
    for name, group in data.aws_eks_node_group.general_staging : name => flatten([
      for r in coalesce(try(group.resources, null), []) : [
        for asg in coalesce(try(r.autoscaling_groups, null), []) : asg.name
      ]
    ])
  }
  general_staging_asg_names = toset([
    for asg_name in flatten(values(local.general_staging_asg_names_by_group)) : asg_name
    if try(trimspace(asg_name) != "", false)
  ])
}

data "aws_autoscaling_group" "general_staging" {
  for_each = local.general_staging_asg_names

  name = each.value
}

data "aws_instances" "general_staging" {
  for_each = local.general_staging_asg_names

  instance_tags = {
    "aws:autoscaling:groupName" = each.value
  }
  instance_state_names = ["pending", "running", "shutting-down", "stopping", "stopped"]
}

locals {
  # Fail closed when staging an existing group lacks complete EKS, ASG, tag, or EC2 evidence.
  general_staging_incomplete_evidence = [
    for name, group in data.aws_eks_node_group.general_staging : name
    if(
      try(group.scaling_config[0].min_size, null) == null ||
      try(group.scaling_config[0].desired_size, null) == null ||
      try(group.resources, null) == null ||
      length(coalesce(try(group.resources, null), [])) == 0 ||
      !alltrue([
        for r in coalesce(try(group.resources, null), []) :
        try(r.autoscaling_groups, null) != null && length(coalesce(try(r.autoscaling_groups, null), [])) > 0
      ]) ||
      length(local.general_staging_asg_names_by_group[name]) == 0 ||
      !alltrue([
        for asg_name in local.general_staging_asg_names_by_group[name] : (
          try(trimspace(asg_name) != "", false) &&
          try(data.aws_autoscaling_group.general_staging[asg_name].min_size, null) != null &&
          try(data.aws_autoscaling_group.general_staging[asg_name].desired_capacity, null) != null &&
          try(data.aws_autoscaling_group.general_staging[asg_name].tag, null) != null &&
          alltrue([for tag in coalesce(try(data.aws_autoscaling_group.general_staging[asg_name].tag, null), []) : try(tag.key, null) != null]) &&
          try(data.aws_instances.general_staging[asg_name].ids, null) != null
        )
      ])
    )
  ]

  # Refuses staging an outgoing group in the same change that transfers serving
  # ownership (live min_size still positive and/or live cluster-autoscaler
  # discovery tag still present) and refuses stale discovery tags.
  general_staging_not_released = [
    for name, group in data.aws_eks_node_group.general_staging : name
    if !contains(local.general_staging_incomplete_evidence, name) && (
      try(group.scaling_config[0].min_size, 0) != 0 ||
      anytrue([
        for asg_name in local.general_staging_asg_names_by_group[name] : (
          try(data.aws_autoscaling_group.general_staging[asg_name].min_size, 0) != 0 ||
          anytrue([
            for tag in coalesce(try(data.aws_autoscaling_group.general_staging[asg_name].tag, null), []) :
            try(tag.key, null) == module.controllers.cluster_autoscaler_discovery_tag_key
          ])
        )
      ])
    )
  ]

  # Refuses staging an existing group with any desired or non-terminated
  # capacity, including desired_size = 1 or transitioning instances at desired 0.
  general_staging_occupied = [
    for name, group in data.aws_eks_node_group.general_staging : name
    if !contains(local.general_staging_incomplete_evidence, name) && (
      try(group.scaling_config[0].desired_size, 0) != 0 ||
      anytrue([
        for asg_name in local.general_staging_asg_names_by_group[name] : (
          try(data.aws_autoscaling_group.general_staging[asg_name].desired_capacity, 0) != 0 ||
          length(coalesce(try(data.aws_instances.general_staging[asg_name].ids, null), [])) > 0
        )
      ])
    )
  ]
}
