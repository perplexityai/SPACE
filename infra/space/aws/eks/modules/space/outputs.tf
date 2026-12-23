output "cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "cluster_endpoint" {
  description = "EKS API server endpoint"
  value       = module.eks.cluster_endpoint
}

output "cluster_oidc_issuer" {
  description = "OIDC issuer URL for IRSA"
  value       = module.eks.cluster_oidc_issuer
}

output "oidc_provider_arn" {
  description = "IAM OIDC provider ARN for root-owned Kubernetes integrations"
  value       = module.eks.oidc_provider_arn
}

output "oidc_issuer_host" {
  description = "OIDC issuer host and path used in IAM trust-policy conditions"
  value       = local.oidc_issuer_hostpath
}

output "external_secrets_operator_ready" {
  description = "Readiness token for root-owned releases that create External Secrets resources"
  value       = module.controllers.ready
}

output "controllers_ready" {
  description = "Readiness token for root-owned releases that must follow every cluster controller release, not only External Secrets"
  value       = true

  depends_on = [module.controllers]
}

output "private_subnet_ids" {
  description = "Private subnet IDs used by the cluster"
  value       = local.private_subnet_ids
}

output "secondary_private_subnet_ids" {
  description = "Secondary private subnet IDs selected for existing worker MNGs"
  value       = local.secondary_private_subnet_ids
}

output "shared_vpc_id" {
  description = "VPC ID containing the EKS cluster"
  value       = data.aws_vpc.shared.id
}

output "node_group_role_arns" {
  description = "IAM role ARNs for node groups"
  value = merge(
    module.eks.node_role_arns,
    { for name, role in aws_iam_role.node : name => role.arn },
  )
}

output "service_account_role_arns" {
  description = "IRSA role ARNs keyed by node pool. The `workers-cgnat` key is preserved across the workers-cgnat → workers-1 retirement so consumers that resolve the workers ServiceAccount's IRSA annotation from this map don't break; the underlying role is the hoisted standalone `aws_iam_role.workers_service_account`."
  value = merge(
    {
      for name, role in aws_iam_role.service_account : name => role.arn
    },
    {
      "workers-cgnat" = aws_iam_role.workers_service_account.arn
    },
  )
}

output "service_account_annotations" {
  description = "Service accounts and role ARNs to annotate in Kubernetes. The `workers-cgnat` key is preserved across retirement (see `service_account_role_arns`)."
  value = merge(
    {
      for name, role in aws_iam_role.service_account : name => {
        namespace = local.node_pools[name].service_account.namespace
        name      = local.node_pools[name].service_account.name
        role_arn  = role.arn
      }
    },
    {
      "workers-cgnat" = {
        namespace = var.workers_service_account_namespace
        name      = var.workers_service_account_name
        role_arn  = aws_iam_role.workers_service_account.arn
      }
    },
  )
}

output "general_node_security_group_id" {
  description = "Additional security group ID attached only to the general node group."
  value       = aws_security_group.general_nodes.id
}

output "general_serving_node_group" {
  description = "Effective general MNG currently serving SPACE workloads: external_general_node_group.name when set, otherwise general_serving_node_group."
  value       = local.effective_general_serving_node_group

  precondition {
    # Existing single-pool environments retain their positive-capacity gate.
    # Blue/green and per-AZ configurations additionally enforce the
    # operator-recorded floor on every serving group. When
    # external_general_node_group is active, this continues to verify that the
    # internal rollback pool retains its floor.
    condition = alltrue([
      for name, group in local.internal_serving_general_node_groups :
      group.scaling_config[0].min_size >= local.internal_serving_general_node_group_floors[name]
    ])
    error_message = "The recorded general_serving_node_group must be live and, for blue/green and per-AZ configurations, meet its recorded capacity floor."
  }

  # As module.eks checks for its managed groups: a serving switch raises the
  # incoming group's minimum to its floor, and EKS refuses one above the live
  # desired size partway through the apply, so this refuses the plan instead.
  precondition {
    condition     = length(local.general_node_groups_outside_bounds) == 0
    error_message = "The live desired size of ${join(", ", local.general_node_groups_outside_bounds)} is outside the min_size and max_size this plan sets, and EKS refuses those bounds. Move the live group to the new bounds through the EKS API, in the order the comment on aws_eks_node_group.managed in the eks-cluster module gives, and re-plan; or change the configured sizes, which for a group being created or replaced are its creation sizes."
  }

  precondition {
    condition     = length(local.retiring_general_incomplete_evidence) == 0
    error_message = "Cannot safely remove general node group(s) (${join(", ", local.retiring_general_incomplete_evidence)}): AWS returned incomplete node group, Auto Scaling group, or EC2 instance evidence. Verify the group's EKS status, backing ASG, and running instances before removing it."
  }

  precondition {
    condition     = length(local.retiring_general_occupied) == 0
    error_message = "Removing a general node group (${join(", ", local.retiring_general_occupied)}) deletes it, and it still wants or runs instances. Drain its nodes, scale it to zero through EKS and wait for its nodes to leave, then remove it."
  }

  # A group whose ASG still carries the discovery tag is one cluster-autoscaler
  # may scale until the apply that removes it, and balancing scales the
  # smallest group up first, so a group parked at plan time can have nodes
  # again by the apply. The tag is read live, so a plan that moves serving off
  # the group in the same apply doesn't pass.
  precondition {
    condition     = length(local.retiring_general_discovered) == 0
    error_message = "Removing a general node group that cluster-autoscaler still discovers (${join(", ", local.retiring_general_discovered)} among those being removed) lets it scale the group up again before the apply deletes it. Move general_serving_node_group off the group in an earlier apply, then park it and remove it."
  }

  precondition {
    condition     = length(local.general_per_az_replacing) == 0 || (var.general_serving_node_group != "general-per-az" && local.general_per_az_replacing_safe)
    error_message = "Changing the instance type, capacity type, AMI type or subnet of ${join(", ", keys(local.general_per_az_replacing))} replaces it, and EKS deletes the old group with its nodes before the new one exists. For instance_types, serve from general or general-2 in an earlier apply, so cluster-autoscaler no longer discovers these groups, then drain them and scale them to zero through EKS, then change it. general_capacity_type also sets general's and general-2's capacity type and replaces them too, so it has no safe path while any general group serves."
  }

  precondition {
    condition     = !var.general_node_group_retired || try(contains(data.aws_eks_clusters.retiring_general.names, local.name), false)
    error_message = "general_node_group_retired retires a general that exists, and cluster ${local.name} doesn't exist yet. Create it with general, cut over to general-2 or the per-AZ groups, park general at zero, then retire it."
  }

  precondition {
    condition     = length(local.general_staging_incomplete_evidence) == 0
    error_message = "Cannot safely stage existing general node group (${join(", ", local.general_staging_incomplete_evidence)}): AWS returned incomplete node group, Auto Scaling group, or EC2 instance evidence. Verify the group's EKS status, backing ASG, and instances before staging it."
  }

  precondition {
    condition     = length(local.general_staging_not_released) == 0
    error_message = "Cannot stage existing general node group (${join(", ", local.general_staging_not_released)}) while it is still serving or discovered by cluster-autoscaler (live min_size > 0 or discovery tag still present). Transfer general_serving_node_group off the group in an earlier apply, then empty it before setting general_staging_node_group."
  }

  precondition {
    condition     = length(local.general_staging_occupied) == 0
    error_message = "Cannot stage existing general node group (${join(", ", local.general_staging_occupied)}) while it still wants or runs instances (including desired_size = 1 or transitioning EC2 instances). Drain its nodes, scale it to zero through EKS and wait for all instances to terminate, then stage it."
  }

  precondition {
    condition = !local.external_general_enabled || (
      length(local.external_general_undeclared_internal_groups) == 0 &&
      !local.external_general_rollback_replacing &&
      length(data.aws_eks_node_group.retiring_general) == 0 &&
      length(local.general_per_az_replacing) == 0
    )
    error_message = "Do not retire or replace an internal general node group in the same apply as external_general_node_group; complete the external serving handoff and internal lifecycle transitions in separate applies."
  }
}

output "general_serving_min_size" {
  description = "Configured minimum of the serving general group: the lower of the external group's live EKS and ASG minimums when external_general_node_group is set, otherwise the largest configured minimum among the declared internal general groups (the serving group's floor, or the largest zone floor while the per-AZ groups serve, since the parked groups' minimums are zero). A root-owned DaemonSet that must roll on the general pool gates on this; for internal serving, referencing it also orders the consumer after a module-managed floor update, whereas with external_general_node_group set the output reads existing EKS/ASG state by static name and does not depend on a pending external resource update (order against the external node group explicitly or apply floor changes first)."
  value = local.external_general_enabled ? (
    try(min(local.external_general_node_group_target.scaling_config[0].min_size, data.aws_autoscaling_group.external_general[0].min_size), null)
  ) : max([for group in values(local.general_node_groups) : group.scaling_config[0].min_size]...)
}

output "external_node_group_hosts_addons" {
  description = "Whether deployment-backed EKS addons rely on a general node group declared outside module.eks (general-2, general-per-az, or an active external_general_node_group)."
  value       = local.external_node_group_hosts_addons
}

output "vpc_cni_service_account_role_arn" {
  description = "IAM role ARN used by the kube-system/aws-node ServiceAccount for Amazon VPC CNI EC2 ENI/IP permissions."
  value       = module.eks.vpc_cni_role_arn
}

output "credential_manager_role_arn" {
  description = "ARN of the node-local credential manager's IAM role. The role has no AWS permissions and the module keeps it free of managed policies; it is exported so a calling root can verify that."
  value       = module.credential_manager_iam.role_arn
}

output "credential_manager_service_account_annotations" {
  description = "Annotation map that binds the node-local credential manager's ServiceAccount to its IAM role. The role has no AWS permissions, so the node agent works without this annotation; it authenticates to the credential authority with a Kubernetes projected token."
  value       = module.credential_manager_iam.service_account_annotations
}

output "db_client_pod_identity_role_arns" {
  description = "IAM role ARNs keyed by SPACE DB client workload for EKS Pod Identity."
  value = {
    for name, role in aws_iam_role.db_client_pod_identity : name => role.arn
  }
}

output "db_client_pod_identity_association_ids" {
  description = "EKS Pod Identity association IDs keyed by SPACE DB client workload."
  value = {
    for name, association in aws_eks_pod_identity_association.db_client : name => association.association_id
  }
}

output "cluster_controller_asg_terminate_policy_name" {
  description = "Inline policy on the cluster-controller Pod Identity role granting autoscaling:TerminateInstanceInAutoScalingGroup and autoscaling:SuspendProcesses on worker ASGs."
  value       = aws_iam_role_policy.cluster_controller_asg_terminate.name
}

output "cluster_controller_asg_describe_policy_name" {
  description = "Inline policy on the cluster-controller Pod Identity role granting autoscaling:DescribeAutoScalingInstances (Resource=* per AWS, which does not support resource-level scoping for this action)."
  value       = aws_iam_role_policy.cluster_controller_asg_describe.name
}

output "cluster_controller_eks_nodegroup_manage_policy_name" {
  description = "Inline policy on the cluster-controller Pod Identity role granting eks:DescribeNodegroup and eks:UpdateNodegroupConfig on the worker EKS nodegroup(s)."
  value       = aws_iam_role_policy.cluster_controller_eks_nodegroup_manage.name
}

output "space_hostname" {
  description = "Internal hostname for the SPACE UI ingress"
  value       = var.hostname
}

output "space_api_hostname" {
  description = "Internal hostname for the SPACE API ingress"
  value       = var.api_hostname
}

output "space_public_ingress_alb_name" {
  description = "Deterministic AWS load balancer name for the SPACE public ingress ALB"
  value       = local.public_ingress_alb_name
}

output "space_ecw_api_hostname" {
  description = "E2B-compatible hostname for the SPACE API ingress"
  value       = var.ecw_api_hostname
}

output "space_ecw_hostname" {
  description = "E2B-compatible base hostname for ECW sandbox traffic"
  value       = var.ecw_hostname
}

output "cluster_certificate_authority_data" {
  description = "Base64 cluster CA, for the root's Kubernetes-facing provider configuration"
  value       = module.eks.cluster_certificate_authority_data
}

# For worker MNGs the root declares beside this module: they share the
# module's worker launch template, node role, subnets, and tags.
output "workers_launch_template_id" {
  description = "Shared worker launch template id"
  value       = aws_launch_template.workers.id
}

output "workers_launch_template_latest_version" {
  description = "Shared worker launch template latest version"
  value       = aws_launch_template.workers.latest_version
}

output "workers_pool_node_role_arn" {
  description = "Shared workers-pool node role ARN, or null while the pool is disabled. Its policies and EKS access entry are attached before this value resolves, so an MNG created from it can register nodes."
  value       = one(aws_iam_role.workers_pool[*].arn)

  depends_on = [
    aws_iam_role_policy_attachment.workers_pool_managed,
    aws_iam_role_policy_attachment.workers_pool_s3_read,
    aws_eks_access_entry.workers_pool,
  ]
}

output "workers_shared_identity_needed" {
  description = "Whether the shared workers-pool role exists in this configuration"
  value       = local.workers_shared_identity_needed
}

output "worker_common_tags" {
  description = "Tags every worker MNG carries"
  value       = local.worker_common_tags
}

output "credmgr_s3_vend_role_arn" {
  description = "ARN of the S3-only role the credmgr authority assumes to vend S3 credentials; the chart's s3VendRoleArn. Null when credmgr_authority_s3_access_enabled is false."
  value       = one(aws_iam_role.credmgr_s3_vend[*].arn)
}

output "credmgr_secrets_reader_role_arn" {
  description = "ARN of the role the credmgr authority assumes per organization to read that organization's tagged Secrets Manager secrets; the authority's SPACE_CREDMGR_SECRETS_MANAGER_ROLE_ARN."
  value       = aws_iam_role.credmgr_secrets_reader.arn
}
