# Mocked tests for external_general_node_group (no AWS credentials required):
#   terraform -chdir=infra/space/aws/eks/modules/space init -backend=false
#   terraform -chdir=infra/space/aws/eks/modules/space test

mock_provider "aws" {
  mock_data "aws_caller_identity" { defaults = { account_id = "111111111111" } }
  mock_data "aws_partition" { defaults = { partition = "aws" } }
  mock_data "aws_vpc" { defaults = { id = "vpc-0123456789abcdef0" } }
  mock_data "aws_subnet" { defaults = { id = "subnet-0123456789abcdef0" } }
  mock_data "aws_subnets" { defaults = { ids = ["subnet-0123456789abcdef0", "subnet-0123456789abcdef1"] } }
  mock_data "aws_iam_policy_document" { defaults = { json = "{}" } }
  mock_data "aws_ssm_parameter" { defaults = { insecure_value = "1.36.1-20260801" } }
  mock_data "aws_eks_clusters" { defaults = { names = ["space-dev"] } }
  mock_data "aws_eks_node_groups" { defaults = { names = ["general-2", "general-ext"] } }
  mock_data "aws_eks_node_group" {
    defaults = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = []
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  mock_data "aws_autoscaling_group" {
    defaults = {
      arn                 = "arn:aws:autoscaling:us-east-1:111111111111:autoScalingGroup:uuid:autoScalingGroupName/asg-general-ext"
      min_size            = 7
      desired_capacity    = 7
      max_size            = 8
      suspended_processes = ["AZRebalance"]
      tag = [
        { key = "eks:cluster-name", value = "space-dev", propagate_at_launch = false },
        { key = "eks:nodegroup-name", value = "general-ext", propagate_at_launch = false },
      ]
    }
  }
  mock_data "aws_instances" { defaults = { ids = ["i-1", "i-2", "i-3", "i-4", "i-5", "i-6", "i-7"] } }
  mock_resource "aws_eks_cluster" {
    defaults = {
      arn                   = "arn:aws:eks:us-east-1:111111111111:cluster/space-dev"
      certificate_authority = [{ data = "Y2E=" }]
      identity              = [{ oidc = [{ issuer = "https://oidc.example.test/id/TEST" }] }]
    }
  }
  mock_resource "aws_iam_policy" { defaults = { arn = "arn:aws:iam::111111111111:policy/test" } }
  mock_resource "aws_eks_node_group" {
    defaults = {
      arn       = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-2/blue-id"
      resources = [{ autoscaling_groups = [{ name = "asg-general-2" }] }]
    }
  }
  mock_resource "aws_iam_role" { defaults = { arn = "arn:aws:iam::111111111111:role/test" } }
  mock_resource "aws_iam_openid_connect_provider" { defaults = { arn = "arn:aws:iam::111111111111:oidc-provider/oidc.example.test/id/TEST" } }
  mock_resource "aws_launch_template" { defaults = { id = "lt-0123456789abcdef0", latest_version = 3 } }
}

mock_provider "helm" {}
mock_provider "tls" {
  mock_data "tls_certificate" { defaults = { certificates = [{ sha1_fingerprint = "0000000000000000000000000000000000000000" }] } }
}

variables {
  environment                             = "dev"
  sibling_stack_prefix                    = "test"
  kubernetes_version                      = "1.36"
  availability_zones                      = ["us-east-1a", "us-east-1b"]
  vpc_cni_minimum_ip_target               = 10
  hostname                                = "space.example.test"
  api_hostname                            = "api.example.test"
  ecw_api_hostname                        = "ecw-api.example.test"
  ecw_hostname                            = "ecw.example.test"
  bootstrap_bucket                        = "test-bootstrap"
  template_artifacts_bucket               = "test-templates"
  snapshots_bucket                        = "test-snapshots"
  common_tags                             = { Environment = "dev" }
  hosting_ecr_repository_arns             = { api = "arn:aws:ecr:us-east-1:111111111111:repository/test" }
  postgres_connection_string_secret_name  = "test/pg"
  postgres_database_resource_id           = "db-TEST"
  charts_dir                              = "../../charts"
  cluster_smoke_ecw_api_key_secret_name   = "test/ecw"
  cluster_smoke_slack_webhook_secret_name = "test/slack"
  workers_ami_id                          = "ami-0123456789abcdef0"
  builders_ami_id                         = "ami-0123456789abcdef1"
  cluster_autoscaler_enabled              = true
  cluster_autoscaler_memory_mib           = 512
  cluster_addons                          = { "vpc-cni" = "v1.23.0-eksbuild.1", "kube-proxy" = "v1.36.0-eksbuild.1", "coredns" = "v1.12.0-eksbuild.1", "eks-pod-identity-agent" = "v1.3.0-eksbuild.1" }
  general_blue_green_node_group           = { instance_types = ["m7i.large"], recorded_active_size = 6, max_size = 8 }
  general_serving_node_group              = "general-2"
  general_node_group_retired              = true
}

run "default_null_compat" {
  command = apply
  assert {
    condition     = length(data.aws_eks_clusters.external_general) == 0 && length(data.aws_eks_node_group.external_general) == 0 && length(data.aws_eks_node_group.external_general_rollback) == 0 && output.general_serving_node_group == "general-2" && output.general_serving_min_size == 6 && output.external_node_group_hosts_addons
    error_message = "Default null path must perform zero external lookups and preserve general-2 serving."
  }
  assert {
    condition     = tolist(keys(local.serving_general_node_groups)) == tolist(["general-2"]) && one(local.serving_general_node_groups["general-2"].asg_names) == "asg-general-2"
    error_message = "Default path must keep cluster-autoscaler target on general-2."
  }
}

run "external_serving_positive_and_rollback_floor" {
  command = apply
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  assert {
    condition     = output.general_serving_node_group == "general-ext" && output.general_serving_min_size == 7 && output.external_node_group_hosts_addons && aws_eks_node_group.general_blue_green[0].scaling_config[0].min_size == 6
    error_message = "External override must expose live serving name/floor and preserve general-2 rollback floor."
  }
  assert {
    condition     = tolist(keys(local.serving_general_node_groups)) == tolist(["general-ext"]) && local.serving_general_node_groups["general-ext"].arn == "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id" && one(local.serving_general_node_groups["general-ext"].asg_names) == "asg-general-ext"
    error_message = "Serving target passed to controllers must contain solely the external node group and ASG."
  }
}

run "external_serving_min_size_clamps_to_live_asg" {
  command = apply
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_autoscaling_group.external_general
    values = {
      arn                 = "arn:aws:autoscaling:us-east-1:111111111111:autoScalingGroup:uuid:autoScalingGroupName/asg-general-ext"
      min_size            = 6
      desired_capacity    = 7
      max_size            = 8
      suspended_processes = ["AZRebalance"]
      tag = [
        { key = "eks:cluster-name", value = "space-dev", propagate_at_launch = false },
        { key = "eks:nodegroup-name", value = "general-ext", propagate_at_launch = false },
      ]
    }
  }
  assert {
    condition     = output.general_serving_min_size == 6
    error_message = "general_serving_min_size must report min(EKS min_size, live ASG min_size)."
  }
}

run "external_serving_allows_valueless_configured_taint" {
  command = apply
  variables {
    general_taints              = [{ key = "dedicated", value = "", effect = "NO_SCHEDULE" }]
    external_general_node_group = { name = "general-ext", recorded_floor = 6 }
  }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = [{ key = "dedicated", value = "", effect = "NO_SCHEDULE" }]
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  assert {
    condition     = output.general_serving_node_group == "general-ext"
    error_message = "Empty-valued taints matching var.general_taints must be accepted."
  }
}

run "external_serving_over_general_sets_addon_flag" {
  command = apply
  variables {
    general_blue_green_node_group = null
    general_serving_node_group    = "general"
    general_node_group_retired    = false
    general_min_size              = 2
    general_desired_size          = 2
    general_instance_types        = ["m7i.large"]
    builders_desired_size         = 0
    external_general_node_group   = { name = "general-ext", recorded_floor = 6 }
  }
  override_data {
    target = data.aws_eks_node_groups.external_general
    values = { names = ["general", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-ext"] }
  }
  assert {
    condition     = output.general_serving_node_group == "general-ext" && output.external_node_group_hosts_addons
    error_message = "External serving override over internal general must set external_node_group_hosts_addons."
  }
}

run "rollback_to_blue" {
  command = apply
  variables { external_general_node_group = null }
  assert {
    condition     = output.general_serving_node_group == "general-2" && output.general_serving_min_size == 6 && tolist(keys(local.serving_general_node_groups)) == tolist(["general-2"])
    error_message = "Clearing external_general_node_group must roll back serving and discovery to general-2."
  }
}

run "reject_module_owned_name" {
  command = plan
  variables { external_general_node_group = { name = "general-2", recorded_floor = 6 } }
  expect_failures = [var.external_general_node_group]
}

run "reject_non_integer_floor" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 2.5 } }
  expect_failures = [var.external_general_node_group]
}

run "reject_zero_general_rollback_floor" {
  command = plan
  variables {
    general_blue_green_node_group = null
    general_serving_node_group    = "general"
    general_node_group_retired    = false
    general_min_size              = 0
    general_desired_size          = 0
    external_general_node_group   = { name = "general-ext", recorded_floor = 6 }
  }
  expect_failures = [var.external_general_node_group]
}

run "reject_staging_conflict" {
  command = plan
  variables {
    general_node_group_retired  = false
    general_staging_node_group  = { name = "general", release_version = "1.36.1-20260801", cohort_taint = { key = "space.pplx.net/rollout-cohort", value = "general" } }
    external_general_node_group = { name = "general-ext", recorded_floor = 6 }
  }
  expect_failures = [var.external_general_node_group]
}

run "reject_per_az_transition" {
  command = plan
  variables {
    general_per_az_node_groups  = { instance_types = ["m7i.large"], zones = { "us-east-1a" = { min_size = 3, max_size = 4 }, "us-east-1b" = { min_size = 3, max_size = 4 } } }
    general_serving_node_group  = "general-per-az"
    external_general_node_group = { name = "general-ext", recorded_floor = 6 }
  }
  expect_failures = [var.external_general_node_group]
}

run "reject_missing_cluster" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_clusters.external_general
    values = { names = [] }
  }
  expect_failures = [data.aws_eks_clusters.external_general]
}

run "reject_missing_group" {
  command = plan
  variables { external_general_node_group = { name = "general-missing", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_groups.external_general
    values = { names = ["general-2"] }
  }
  expect_failures = [data.aws_eks_node_groups.external_general]
}

run "reject_inactive_group" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "CREATING"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = []
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  expect_failures = [data.aws_eks_node_group.external_general]
}

run "reject_missing_pool_label" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "workload" = "general" }
      taints         = []
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  expect_failures = [data.aws_eks_node_group.external_general]
}

run "reject_ambiguous_asg" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = []
      resources      = [{ autoscaling_groups = [{ name = "asg-a" }, { name = "asg-b" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  expect_failures = [data.aws_eks_node_group.external_general]
}

run "reject_extra_scheduling_taint" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = [{ key = "space.pplx.net/rollout-cohort", value = "general-ext", effect = "NO_SCHEDULE" }]
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  expect_failures = [data.aws_eks_node_group.external_general]
}

run "reject_extra_no_execute_taint" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_group.external_general
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general-ext/ext-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = [{ key = "space.pplx.net/drain", value = "", effect = "NO_EXECUTE" }]
      resources      = [{ autoscaling_groups = [{ name = "asg-general-ext" }] }]
      scaling_config = [{ min_size = 7, desired_size = 7, max_size = 8 }]
    }
  }
  expect_failures = [data.aws_eks_node_group.external_general]
}

run "reject_az_rebalance_active" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_autoscaling_group.external_general
    values = {
      arn                 = "arn:aws:autoscaling:us-east-1:111111111111:autoScalingGroup:uuid:autoScalingGroupName/asg-general-ext"
      min_size            = 7
      desired_capacity    = 7
      max_size            = 8
      suspended_processes = []
      tag = [
        { key = "eks:cluster-name", value = "space-dev", propagate_at_launch = false },
        { key = "eks:nodegroup-name", value = "general-ext", propagate_at_launch = false },
      ]
    }
  }
  expect_failures = [data.aws_autoscaling_group.external_general]
}

run "reject_asg_floor_below_recorded" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_autoscaling_group.external_general
    values = {
      arn                 = "arn:aws:autoscaling:us-east-1:111111111111:autoScalingGroup:uuid:autoScalingGroupName/asg-general-ext"
      min_size            = 5
      desired_capacity    = 7
      max_size            = 8
      suspended_processes = ["AZRebalance"]
      tag = [
        { key = "eks:cluster-name", value = "space-dev", propagate_at_launch = false },
        { key = "eks:nodegroup-name", value = "general-ext", propagate_at_launch = false },
      ]
    }
  }
  expect_failures = [data.aws_autoscaling_group.external_general]
}

run "reject_wrong_asg_tags" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_autoscaling_group.external_general
    values = {
      arn                 = "arn:aws:autoscaling:us-east-1:111111111111:autoScalingGroup:uuid:autoScalingGroupName/asg-general-ext"
      min_size            = 7
      desired_capacity    = 7
      max_size            = 8
      suspended_processes = ["AZRebalance"]
      tag                 = [{ key = "eks:cluster-name", value = "other-cluster", propagate_at_launch = false }]
    }
  }
  expect_failures = [data.aws_autoscaling_group.external_general]
}

run "reject_inadequate_running_instances" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_instances.external_general
    values = { ids = ["i-1", "i-2", "i-3"] }
  }
  expect_failures = [data.aws_instances.external_general]
}

run "reject_concurrent_retirement" {
  command = plan
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  override_data {
    target = data.aws_eks_node_groups.external_general
    values = { names = ["general", "general-2", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_group.retiring_general
    values = {
      resources      = [{ autoscaling_groups = [{ name = "asg-general" }] }]
      scaling_config = [{ min_size = 0, desired_size = 0, max_size = 8 }]
    }
  }
  override_data {
    target = data.aws_autoscaling_group.retiring_general
    values = { min_size = 0, desired_capacity = 0, tag = [] }
  }
  override_data {
    target = data.aws_instances.retiring_general
    values = { ids = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "reject_concurrent_general_2_removal_when_general_retained" {
  command = plan
  variables {
    general_blue_green_node_group = null
    general_serving_node_group    = "general"
    general_node_group_retired    = false
    general_min_size              = 2
    general_desired_size          = 2
    general_instance_types        = ["m7i.large"]
    builders_desired_size         = 0
    external_general_node_group   = { name = "general-ext", recorded_floor = 6 }
  }
  override_data {
    target = data.aws_eks_node_groups.external_general
    values = { names = ["general", "general-2", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_group.retiring_general
    values = {
      resources      = [{ autoscaling_groups = [{ name = "asg-general-2" }] }]
      scaling_config = [{ min_size = 0, desired_size = 0, max_size = 8 }]
    }
  }
  override_data {
    target = data.aws_autoscaling_group.retiring_general
    values = { min_size = 0, desired_capacity = 0, tag = [] }
  }
  override_data {
    target = data.aws_instances.retiring_general
    values = { ids = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "reject_concurrent_rollback_group_replacement" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m7i.xlarge"], recorded_active_size = 6, max_size = 8 }
    external_general_node_group   = { name = "general-ext", recorded_floor = 6 }
  }
  expect_failures = [output.general_serving_node_group]
}

run "reject_concurrent_rollback_instance_type_reorder" {
  command = plan
  variables {
    general_blue_green_node_group = null
    general_serving_node_group    = "general"
    general_node_group_retired    = false
    general_min_size              = 2
    general_desired_size          = 2
    general_instance_types        = ["m6i.large", "m7i.large"]
    builders_desired_size         = 0
    external_general_node_group   = { name = "general-ext", recorded_floor = 6 }
  }
  override_data {
    target = data.aws_eks_node_groups.external_general
    values = { names = ["general", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-ext"] }
  }
  override_data {
    target = data.aws_eks_node_group.external_general_rollback
    values = {
      arn            = "arn:aws:eks:us-east-1:111111111111:nodegroup/space-dev/general/base-id"
      ami_type       = "AL2023_x86_64_STANDARD"
      capacity_type  = "ON_DEMAND"
      instance_types = ["m7i.large", "m6i.large"]
      subnet_ids     = ["subnet-0123456789abcdef0"]
      status         = "ACTIVE"
      labels         = { "space.pplx.net/node-pool" = "general", "workload" = "general" }
      taints         = []
      resources      = [{ autoscaling_groups = [{ name = "asg-general" }] }]
      scaling_config = [{ min_size = 2, desired_size = 2, max_size = 8 }]
    }
  }
  expect_failures = [output.general_serving_node_group]
}

run "acyclic_caller_enable" {
  command = apply
  module { source = "./tests/acyclic_caller" }
  variables { external_general_node_group = { name = "general-ext", recorded_floor = 6 } }
  assert {
    condition     = output.summary.serving_name == "general-ext" && output.summary.serving_min_size == 7 && output.summary.addons_external
    error_message = "Root-to-module integration must apply acyclically with external serving enabled."
  }
}

run "acyclic_caller_rollback" {
  command = apply
  module { source = "./tests/acyclic_caller" }
  variables { external_general_node_group = null }
  assert {
    condition     = output.summary.serving_name == "general-2" && output.summary.serving_min_size == 6 && output.summary.addons_external
    error_message = "Root-to-module integration must roll back acyclically when external override is cleared."
  }
}
