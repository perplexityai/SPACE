variable "node_group_tags" {
  description = "Extra tags for the EKS node group of a node pool this module passes to the eks-cluster module, keyed by pool name. See that module's node_group_tags input: they apply to the node group resource only and can't set Name."
  type        = map(map(string))
  default     = {}
  nullable    = false
}
