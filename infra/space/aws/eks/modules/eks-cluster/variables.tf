# Every input is a value, never a name to look up. The module reads no remote
# state and makes no account, VPC, subnet, or AMI lookups, so a root with no
# access to the target account can still plan it; see examples/minimal.

variable "name" {
  description = "Cluster name, and the prefix of every resource name the module creates (IAM roles, security groups, launch templates, the control-plane log group)"
  type        = string

  validation {
    condition     = trimspace(var.name) != ""
    error_message = "name must not be empty."
  }
}

variable "vpc_id" {
  description = "VPC the cluster and node security groups are created in"
  type        = string
}

variable "subnet_ids" {
  description = "Subnets the EKS control plane places its network interfaces in"
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) >= 2
    error_message = "EKS requires subnets in at least two availability zones."
  }
}

variable "common_tags" {
  description = "Tags applied to every resource"
  type        = map(string)
  default     = {}
}

variable "kubernetes_version" {
  description = "Kubernetes minor version for the EKS control plane"
  type        = string
}

variable "control_plane_scaling_tier" {
  description = "EKS Provisioned Control Plane scaling tier; null leaves the block out, so clusters that never opt in produce no diff"
  type        = string
  default     = null
}

variable "cluster_endpoint_private_access" {
  description = "Whether the EKS API endpoint is reachable from inside the VPC"
  type        = bool
  default     = true
}

variable "cluster_endpoint_public_access" {
  description = "Whether the EKS API endpoint is reachable from the internet"
  type        = bool
  default     = false
}

variable "cluster_public_access_cidrs" {
  description = "CIDRs allowed to reach the public EKS API endpoint"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "cluster_log_retention_days" {
  description = "Retention for the control-plane CloudWatch log group"
  type        = number
  default     = 30
}

variable "enabled_cluster_log_types" {
  description = "EKS control-plane log types to ship to CloudWatch"
  type        = list(string)
  default     = ["api", "audit", "authenticator", "controllerManager", "scheduler"]
}

variable "eks_cluster_tags" {
  description = "Tags applied only to the EKS cluster resource, on top of common_tags"
  type        = map(string)
  default     = {}
}

variable "cluster_addons" {
  description = "EKS addon name to the exact version to pin it at. vpc-cni and kube-proxy install before the node groups, because a node can't become Ready without a CNI; every other addon installs after them. Required with no default: an unset addon_version doesn't track the AWS default, since EKS resolves it once at cluster creation and never advances it."
  type        = map(string)

  validation {
    condition = alltrue([
      for version in values(var.cluster_addons) :
      can(regex("^v[0-9]+\\.[0-9]+\\.[0-9]+-eksbuild\\.[0-9]+$", version))
    ])
    error_message = "Every cluster_addons value must be a full EKS addon version such as \"v1.23.0-eksbuild.1\"."
  }

  # Node roles deliberately lack AmazonEKS_CNI_Policy; the CNI's permissions
  # reach it only through the vpc-cni addon's IRSA role. Without the addon,
  # nodes can't assign pod IPs and never become Ready.
  validation {
    condition     = contains(keys(var.cluster_addons), "vpc-cni")
    error_message = "cluster_addons must include vpc-cni: node roles carry no CNI policy, so nodes need the addon's IRSA role to become Ready."
  }
}

variable "cluster_addon_configuration_values" {
  description = "EKS addon name to its configuration_values JSON; an addon absent from the map gets the addon default"
  type        = map(string)
  default     = {}
}

variable "iam_role_permissions_boundary" {
  description = "Managed policy ARN set as the permissions boundary of every IAM role the module creates (the cluster role, each node role, and the VPC CNI role). For a caller whose own IAM grant only allows creating roles under a fixed boundary; null creates them without one."
  type        = string
  default     = null
}

variable "cluster_admin_principal_arns" {
  description = "IAM principals granted AmazonEKSClusterAdminPolicy through EKS access entries"
  type        = list(string)
  default     = []
}

variable "node_instance_metadata_hop_limit" {
  description = "IMDSv2 PUT response hop limit on every node launch template; 2 lets pods on the node network reach IMDS. A custom-AMI pool rolls onto a change, and an EKS-managed-AMI pool's node group stays on its old launch-template version until it's moved (see aws_eks_node_group.managed)."
  type        = number
  default     = 2
}

variable "node_pools" {
  description = <<-EOT
    Managed node groups, keyed by node group name. Each pool gets its own node
    IAM role, launch template, and managed node group.

    `ami_id` null runs the EKS-managed AMI named by `ami_type` (x86_64 AL2023
    by default; `AL2023_ARM_64_STANDARD` for Graviton instance types); set, the
    group runs that AMI as `CUSTOM`, `ami_type` is ignored, and
    `node_pool_user_data` must carry the pool's bootstrap script. `additional_policy_arns` keys must be known at plan time; their
    values may not be. For a pool with no `ami_id`, `min_size` and
    `max_size` are applied whenever they change, and `desired_size` at creation
    only: afterwards it moves through the EKS API or a cluster-autoscaler the
    caller runs on the group, and Terraform ignores it. Such a pool's node
    group also stays on its launch-template version, so a template change
    doesn't roll it; the comment on `aws_eks_node_group.managed` gives the
    ways to move it. A custom-AMI pool keeps all three sizes and its launch
    template version under Terraform, and a template change rolls it unless
    `launch_template_version` pins it. `launch_template_version` applies to a
    custom-AMI pool only: null tracks the template's latest version; a number
    keeps the group on that version, so a template change only publishes a new
    version, and must not exceed the template's latest version. Moving a pin
    on a group with nodes starts an EKS managed node group update of the
    whole group; the comment at the top of the space module's
    `worker_capacity.tf` describes its effect on the group's nodes.
    `update_strategy` is the group's rolling-update strategy: null leaves
    EKS's default, which launches replacements before draining; `MINIMAL`
    drains first, so a roll never runs more nodes than the group's size.
    `release_version` applies to an EKS-managed-AMI pool only: the AMI
    release, such as `1.36.1-20260801`, its node group is created with. Null
    takes the newest release for the cluster's version. It's read at creation
    only, like `desired_size`, so changing it never rolls an existing group.

    `launch_template_and_role_only` true keeps only the pool's launch template,
    node IAM role, and the role's policy attachments, and creates no node
    group, so a node group declared outside this module can run on them (the
    `launch_templates` and `node_role_arns` outputs). The pool's node-group
    fields (sizes, instance and capacity types, labels, taints, subnets,
    `update_strategy`) are then unused.
  EOT
  type = map(object({
    instance_types                          = list(string)
    capacity_type                           = string
    min_size                                = number
    desired_size                            = number
    max_size                                = number
    disk_size_gib                           = number
    labels                                  = map(string)
    taints                                  = list(object({ key = string, value = string, effect = string }))
    subnet_ids                              = list(string)
    ami_id                                  = optional(string)
    ami_type                                = optional(string, "AL2023_x86_64_STANDARD")
    capacity_reservation_preference         = optional(string)
    capacity_reservation_resource_group_arn = optional(string)
    additional_security_group_ids           = optional(list(string), [])
    additional_policy_arns                  = optional(map(string), {})
    volume_tags                             = optional(map(string), {})
    update_strategy                         = optional(string)
    launch_template_version                 = optional(string)
    release_version                         = optional(string)
    launch_template_and_role_only           = optional(bool, false)
  }))
  default = {}

  validation {
    condition = alltrue([
      for pool in values(var.node_pools) : pool.launch_template_version == null ? true : can(regex("^[1-9][0-9]*$", pool.launch_template_version))
    ])
    error_message = "A node pool's launch_template_version must be null or a launch template version number."
  }

  validation {
    condition = alltrue([
      for pool in values(var.node_pools) : pool.launch_template_version == null || pool.ami_id != null
    ])
    error_message = "launch_template_version applies only to a custom-AMI pool (ami_id set); an EKS-managed-AMI pool's node group already stays on its launch-template version."
  }

  validation {
    condition = alltrue([
      for pool in values(var.node_pools) : pool.release_version == null || (
        pool.ami_id == null && can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+-[0-9]{8}$", pool.release_version))
      )
    ])
    error_message = "A node pool's release_version must be null, or, on an EKS-managed-AMI pool (no ami_id), an EKS AMI release such as \"1.36.1-20260801\"."
  }

  validation {
    condition = alltrue([
      for pool in values(var.node_pools) : pool.update_strategy == null ? true : contains(["DEFAULT", "MINIMAL"], pool.update_strategy)
    ])
    error_message = "A node pool's update_strategy must be null, \"DEFAULT\" or \"MINIMAL\"."
  }

  # Deployment-backed addons (coredns, metrics-server, ...) install after this
  # module's node groups and can't become healthy with no node to run on.
  validation {
    condition = alltrue([
      for name in keys(var.cluster_addons) : contains(["vpc-cni", "kube-proxy"], name)
      ]) || var.external_node_group_hosts_addons || anytrue([
      for pool in values(var.node_pools) : !pool.launch_template_and_role_only && pool.desired_size > 0
    ])
    error_message = "Addons other than vpc-cni and kube-proxy need a node pool with a node group and desired_size above zero to schedule on: one in this module, or one declared outside it with external_node_group_hosts_addons set."
  }
}

variable "external_node_group_hosts_addons" {
  description = "Whether a node group the caller declares outside this module, on a pool's launch template and role, has nodes the deployment-backed addons (coredns, metrics-server, ...) can schedule on. Set it when that group is the only such capacity, so the addon check in node_pools counts it. This module can't wait for that group: the group takes its cluster name from this module's outputs, so the addons only become healthy once it has nodes."
  type        = bool
  default     = false
  nullable    = false
}

variable "node_group_update_timeout" {
  description = "How long Terraform waits for a node group update, such as a roll to a new launch template, before giving up. A caller whose apply runs under a shorter job limit should lower it, or the job is killed mid-apply with the state lock held."
  type        = string
  default     = "5h"
  nullable    = false
}

# Separate from node_pools on purpose. A bootstrap script embeds the cluster's
# endpoint and CA, which this module outputs; inside node_pools, that dependency
# would reach every consumer of the pool map, including the node IAM roles,
# which would then wait for the cluster to exist.
variable "node_pool_user_data" {
  description = "Node pool name to its user data, plain text. Required for every pool with an ami_id: its bootstrap script. Optional for a pool without one: a MIME multi-part archive EKS merges with its own"
  type        = map(string)
  default     = {}

  validation {
    condition = alltrue([
      for name, pool in var.node_pools : pool.ami_id == null || contains(keys(var.node_pool_user_data), name)
    ])
    error_message = "Every node pool with an ami_id needs an entry in node_pool_user_data."
  }

  # EKS merges an EKS-managed AMI's user data with its own and refuses anything
  # but MIME, but only when a group is created or moved onto the template.
  validation {
    condition = alltrue([
      for name, user_data in var.node_pool_user_data : !contains(keys(var.node_pools), name) ? true : (
        var.node_pools[name].ami_id != null || startswith(user_data, "MIME-Version:")
      )
    ])
    error_message = "A node pool without an ami_id takes node_pool_user_data only as a MIME multi-part archive that begins with a MIME-Version header."
  }
}

variable "cluster_admin_principals_ready" {
  description = "Readiness token for cluster_admin_principal_arns principals the caller creates in the same apply. Pass an expression that stays unknown until they exist so the access entries wait for them; the default suits principals that already exist."
  type        = bool
  default     = true
  nullable    = false
}
