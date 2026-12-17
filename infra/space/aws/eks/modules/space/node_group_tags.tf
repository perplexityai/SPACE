variable "node_group_tags" {
  description = <<-EOT
    Extra tags for the EKS node groups `module.eks` creates from
    `local.core_node_pools`, keyed by pool name. See the eks-cluster module's
    node_group_tags input: they apply to the node group resource only and
    can't set Name. The node groups this module declares itself (the worker
    capacity groups, the rollout-managed group, general-2 and the per-AZ
    general groups) don't take them. Once `general_node_group_retired` is
    true, `general` has no node group, so remove any `general` entry first.
  EOT
  type        = map(map(string))
  default     = {}
  nullable    = false
}
