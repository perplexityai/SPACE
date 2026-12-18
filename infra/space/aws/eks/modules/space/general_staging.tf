variable "general_staging_node_group" {
  description = <<-EOT
    Opt-in staging mode for a general MNG that doesn't serve: general-2 beside
    a serving general or per-AZ set, or general returning beside a serving
    general-2 or per-AZ set (general_node_group_retired = false declares it
    again). Null, the default, leaves every group as it is.

    The staged group runs on general's launch template, role, subnets and
    labels, as it would serving, with these differences:
    - By default (when scaling_config is omitted or null), its sizes are
      min_size 0, desired_size 0 and max_size 1, whatever general_min_size,
      general_desired_size, general_max_size or general-2's
      recorded_active_size and max_size say, so it comes up empty. Setting
      scaling_config opts into explicit min_size, desired_size and max_size
      for the staged group independent of the serving group (including
      min_size < desired_size and full serving capacity up to the staged
      group's serving max_size), while leaving the serving group's inputs
      unchanged. Because desired_size is held by ignore_changes,
      scaling_config.desired_size applies only when this apply creates the
      group: staging an existing group ignores the requested desired_size
      (with a check warning when live desired_size differs) and fails the plan
      if refreshed desired_size falls outside [min_size, max_size]. As with
      any bound edit, Terraform sends the refreshed desired_size whenever
      min_size or max_size changes, so re-plan immediately before applying
      after any EKS resize.
    - It carries cohort_taint with effect NO_SCHEDULE on top of
      general_taints, so any node it launches only runs pods that tolerate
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
    it. Switch serving away and empty the group first, then stage it.

    Before the apply that creates the group, setting this back to null
    withdraws it and gives the plan it had before. Once the group exists,
    null lifts its taint and staging bounds in place without rolling its
    nodes (scaling_config.max_size is capped at the group's serving max_size,
    so lifting staging never lowers max_size while the serving ceiling stays
    unchanged; while another group still serves, min_size returns to zero). To
    abort a populated staged group,
    lower min_size to zero, drain and scale its live desired_size to zero
    through EKS, then drop scaling_config or remove the group through
    general_node_group_retired or general_blue_green_node_group. Empty it
    first: the check that refuses removing a group that still runs instances
    covers only the cases the comment before
    data.aws_eks_clusters.retiring_general lists, and dropping general-2
    while general serves with no per-AZ groups isn't one.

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
    scaling_config = optional(object({
      min_size     = number
      desired_size = number
      max_size     = number
    }))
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

  validation {
    # Nested conditionals rather than `&&`: Terraform before 1.12 evaluates
    # both operands even when the left side is false.
    condition = var.general_staging_node_group == null ? true : (
      var.general_staging_node_group.scaling_config == null ? true : (
        anytrue([
          var.general_staging_node_group.scaling_config.min_size == null,
          var.general_staging_node_group.scaling_config.desired_size == null,
          var.general_staging_node_group.scaling_config.max_size == null,
          ]) ? false : (
          floor(var.general_staging_node_group.scaling_config.min_size) == var.general_staging_node_group.scaling_config.min_size &&
          floor(var.general_staging_node_group.scaling_config.desired_size) == var.general_staging_node_group.scaling_config.desired_size &&
          floor(var.general_staging_node_group.scaling_config.max_size) == var.general_staging_node_group.scaling_config.max_size &&
          var.general_staging_node_group.scaling_config.min_size >= 0 &&
          var.general_staging_node_group.scaling_config.min_size <= var.general_staging_node_group.scaling_config.desired_size &&
          var.general_staging_node_group.scaling_config.desired_size <= var.general_staging_node_group.scaling_config.max_size &&
          var.general_staging_node_group.scaling_config.max_size >= 1
        )
      )
    )
    error_message = "general_staging_node_group.scaling_config must use whole numbers with 0 <= min_size <= desired_size <= max_size and max_size >= 1."
  }

  validation {
    # Nested conditionals rather than `||`: Terraform before 1.12 evaluates
    # both operands even when the left side is true.
    condition = var.general_staging_node_group == null ? true : (
      var.general_staging_node_group.scaling_config == null ? true : (
        var.general_staging_node_group.scaling_config.max_size == null ? true : (
          var.general_staging_node_group.name == "general-2" ? (
            var.general_blue_green_node_group == null ? true : (
              var.general_blue_green_node_group.max_size == null ? true : (
                var.general_staging_node_group.scaling_config.max_size <= var.general_blue_green_node_group.max_size
              )
            )
            ) : var.general_staging_node_group.name == "general" ? (
            var.general_max_size == null ? false : (
              var.general_staging_node_group.scaling_config.max_size <= var.general_max_size
            )
          ) : true
        )
      )
    )
    error_message = "general_staging_node_group.scaling_config.max_size requires a non-null serving max_size and can't exceed it (general_blue_green_node_group.max_size for general-2, general_max_size for general), or lifting staging would fail or lower max_size."
  }
}

locals {
  general_staging_target = var.general_staging_node_group == null ? null : var.general_staging_node_group.name
  general_staging_taints = var.general_staging_node_group == null ? [] : [{
    effect = "NO_SCHEDULE"
    key    = var.general_staging_node_group.cohort_taint.key
    value  = var.general_staging_node_group.cohort_taint.value
  }]
  # Default staged sizes: empty, with room for one node. Explicit
  # scaling_config opts into pre-sizing the fenced staged group.
  general_staging_sizes = var.general_staging_node_group == null ? {
    min_size     = 0
    desired_size = 0
    max_size     = 1
    } : (
    var.general_staging_node_group.scaling_config != null ? var.general_staging_node_group.scaling_config : {
      min_size     = 0
      desired_size = 0
      max_size     = 1
    }
  )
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

# A warning: desired_size is held by ignore_changes on both general and
# general-2, so scaling_config.desired_size decides only what a newly created
# group comes up with. Staging an existing group at another desired_size leaves
# its live size untouched.
locals {
  general_staging_off_desired_size = local.general_staging_target == null ? [] : [
    for name, group in local.general_node_groups : "${name} (live ${group.scaling_config[0].desired_size}, requested ${local.general_staging_sizes.desired_size})"
    if name == local.general_staging_target && group.scaling_config[0].desired_size != local.general_staging_sizes.desired_size
  ]
}

check "general_staging_desired_size" {
  assert {
    condition     = length(local.general_staging_off_desired_size) == 0
    error_message = "Staged node group ${join(", ", local.general_staging_off_desired_size)} already exists at another desired_size; Terraform ignores general_staging_node_group.scaling_config.desired_size on update (it applies only on creation), and any min_size/max_size edit sends the refreshed desired_size, so resize through the EKS API and re-plan immediately before applying."
  }
}
