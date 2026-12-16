variable "node_group_tags" {
  description = <<-EOT
    Extra tags for a pool's EKS node group resource, keyed by node pool name.
    They're merged over `common_tags` on that node group only: the pool's
    launch template, the instances and volumes it launches, its node IAM role
    and every other pool keep their tags. EKS doesn't copy node group tags to
    the group's Auto Scaling group or nodes. The canonical `Name` tag is the
    module's and can't be set here. Changing a group's tags is an in-place tag
    update that doesn't roll its nodes.
  EOT
  type        = map(map(string))
  default     = {}
  nullable    = false

  validation {
    condition = alltrue([
      for name in keys(var.node_group_tags) :
      contains(keys(var.node_pools), name) && !try(var.node_pools[name].launch_template_and_role_only, false)
    ])
    error_message = "node_group_tags keys must name node_pools entries that create a node group (not launch_template_and_role_only)."
  }

  validation {
    condition     = alltrue([for tags in values(var.node_group_tags) : !contains(keys(tags), "Name")])
    error_message = "node_group_tags can't set Name; the module sets each node group's canonical Name tag."
  }
}

locals {
  node_group_tags = {
    for name in keys(var.node_pools) : name => merge(
      var.common_tags,
      lookup(var.node_group_tags, name, {}),
      { Name = "${var.name}-${name}" },
    )
  }
}
