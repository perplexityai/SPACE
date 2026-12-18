# Regression tests for general node-group removal and staging lifecycle guards.
# Runs against mocked providers with no AWS credentials:
#   terraform -chdir=infra/space/aws/eks/modules/space init -backend=false
#   terraform -chdir=infra/space/aws/eks/modules/space test

mock_provider "aws" {
  mock_data "aws_caller_identity" { defaults = { account_id = "111111111111" } }
  mock_data "aws_region" { defaults = { region = "us-east-1" } }
  mock_data "aws_partition" { defaults = { partition = "aws" } }
  mock_data "aws_vpc" { defaults = { id = "vpc-0123456789abcdef0", cidr_block = "10.0.0.0/16" } }
  mock_data "aws_subnets" { defaults = { ids = ["subnet-0123456789abcdef0", "subnet-0123456789abcdef1"] } }
  mock_data "aws_subnet" { defaults = { id = "subnet-0123456789abcdef0", cidr_block = "10.0.1.0/24" } }
  mock_data "aws_ssm_parameter" { defaults = { value = "1.33.0-20260101", insecure_value = "1.33.0-20260101" } }
  mock_data "aws_iam_policy_document" { defaults = { json = "{}" } }
  mock_data "aws_eks_clusters" { defaults = { names = ["space-test"] } }
  mock_data "aws_eks_node_groups" { defaults = { names = ["general", "general-3"] } }
  mock_data "aws_eks_node_group" {
    defaults = {
      scaling_config = [{ desired_size = 0, max_size = 1, min_size = 0 }]
      resources      = [{ autoscaling_groups = [{ name = "asg-parked" }] }]
    }
  }
  mock_data "aws_autoscaling_group" { defaults = { min_size = 0, desired_capacity = 0, tag = [] } }
  mock_data "aws_instances" { defaults = { ids = [] } }
  mock_resource "aws_eks_cluster" {
    defaults = {
      arn                   = "arn:aws:eks:us-east-1:111111111111:cluster/space-test"
      endpoint              = "https://eks.example.com"
      certificate_authority = [{ data = "Y2E=" }]
      identity              = [{ oidc = [{ issuer = "https://oidc.example.com/id/TEST" }] }]
    }
  }
  mock_resource "aws_iam_role" { defaults = { arn = "arn:aws:iam::111111111111:role/test" } }
  mock_resource "aws_iam_policy" { defaults = { arn = "arn:aws:iam::111111111111:policy/test" } }
  mock_resource "aws_iam_openid_connect_provider" { defaults = { arn = "arn:aws:iam::111111111111:oidc-provider/oidc.example.com/id/TEST" } }
  mock_resource "aws_eks_node_group" { defaults = { release_version = "1.33.0-20260101" } }
  mock_resource "aws_launch_template" { defaults = { id = "lt-0123456789abcdef0", latest_version = 1 } }
}

mock_provider "helm" {}

mock_provider "tls" {
  mock_data "tls_certificate" { defaults = { certificates = [{ sha1_fingerprint = "0000000000000000000000000000000000000000" }] } }
}

variables {
  environment                             = "test"
  sibling_stack_prefix                    = "test"
  kubernetes_version                      = "1.33"
  availability_zones                      = ["us-east-1a", "us-east-1b"]
  cluster_addons                          = { "vpc-cni" = "v1.23.0-eksbuild.1", "kube-proxy" = "v1.23.0-eksbuild.1", "eks-pod-identity-agent" = "v1.3.0-eksbuild.1" }
  workers_ami_id                          = "ami-0123456789abcdef0"
  vpc_cni_minimum_ip_target               = 10
  hostname                                = "space.example.com"
  api_hostname                            = "api.example.com"
  ecw_api_hostname                        = "ecw-api.example.com"
  ecw_hostname                            = "ecw.example.com"
  bootstrap_bucket                        = "test-bootstrap"
  template_artifacts_bucket               = "test-templates"
  snapshots_bucket                        = "test-snapshots"
  common_tags                             = { Environment = "test" }
  hosting_ecr_repository_arns             = {}
  postgres_connection_string_secret_name  = "test/postgres"
  postgres_database_resource_id           = "db-TEST1234"
  charts_dir                              = "../../charts"
  cluster_smoke_ecw_api_key_secret_name   = "test/ecw-key"
  cluster_smoke_slack_webhook_secret_name = "test/slack"
  external_dns_records_enabled            = false
}

# Fresh bootstrap before cluster creation skips ListNodegroups and passes.
run "fresh_cluster_bootstrap_allowed" {
  command = apply
  override_data {
    target = data.aws_eks_clusters.retiring_general
    values = { names = [] }
  }
  assert {
    condition     = length(data.aws_eks_node_groups.retiring_general) == 0
    error_message = "Fresh bootstrap must skip ListNodegroups when the cluster does not exist yet."
  }
}

# Untouched defaults ignore independently managed general-3 with zero per-group reads.
run "untouched_defaults_ignores_independent_pool" {
  command = apply
  assert {
    condition = (
      length(data.aws_eks_node_group.retiring_general) == 0 &&
      length(data.aws_autoscaling_group.retiring_general) == 0 &&
      length(data.aws_instances.retiring_general) == 0 &&
      length(data.aws_eks_node_group.general_per_az_live) == 0 &&
      length(data.aws_eks_node_group.general_staging) == 0 &&
      length(data.aws_autoscaling_group.general_staging) == 0 &&
      length(data.aws_instances.general_staging) == 0
    )
    error_message = "Untouched defaults must not describe independently managed pools, per-AZ groups, or staging groups."
  }
}

# Removing general-2 while general serves and general_per_az_node_groups is null
# refuses desired > 0, transitioning instances, stale discovery, or incomplete evidence.
run "refuse_removing_general_2_with_desired_instances" {
  command = plan
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-3"] }
  }
  override_data {
    target = data.aws_eks_node_group.retiring_general["general-2"]
    values = { scaling_config = [{ desired_size = 1, max_size = 2, min_size = 0 }], resources = [{ autoscaling_groups = [{ name = "asg-general-2" }] }] }
  }
  override_data {
    target = data.aws_autoscaling_group.retiring_general["asg-general-2"]
    values = { min_size = 0, desired_capacity = 0, tag = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_removing_general_2_with_transitioning_instance" {
  command = plan
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_instances.retiring_general["asg-parked"]
    values = { ids = ["i-0123456789abcdef0"] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_removing_general_2_with_stale_discovery_tag" {
  command = plan
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_autoscaling_group.retiring_general["asg-parked"]
    values = { min_size = 0, desired_capacity = 0, tag = [{ key = "space.pplx.net/cluster-autoscaler/space-test", value = "owned" }] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_removing_general_2_with_incomplete_evidence" {
  command = plan
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_eks_node_group.retiring_general["general-2"]
    values = { scaling_config = [{ desired_size = 0, max_size = 1, min_size = 0 }], resources = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

# Staging absent general-2 succeeds with zero live group reads; steady-state
# replan succeeds once parked, while live serving/occupied/incomplete states fail.
run "allow_staging_absent_general_2" {
  command = apply
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  assert {
    condition     = length(data.aws_eks_node_group.general_staging) == 0
    error_message = "Staging an absent group must not require live group reads."
  }
}

run "allow_steady_state_replan_staging_parked_general_2" {
  command = apply
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-3"] }
  }
  assert {
    condition     = local.general_staging_existing_names == toset(["general-2"])
    error_message = "Steady-state replan of staged general-2 must inspect only general-2."
  }
}

run "refuse_same_change_handoff_staging_general_2" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general"
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_eks_node_group.general_staging["general-2"]
    values = { scaling_config = [{ desired_size = 0, max_size = 10, min_size = 2 }], resources = [{ autoscaling_groups = [{ name = "asg-general-2" }] }] }
  }
  override_data {
    target = data.aws_autoscaling_group.general_staging["asg-general-2"]
    values = { min_size = 2, desired_capacity = 0, tag = [{ key = "space.pplx.net/cluster-autoscaler/space-test", value = "owned" }] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_staging_existing_general_2_desired_one" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_eks_node_group.general_staging["general-2"]
    values = { scaling_config = [{ desired_size = 0, max_size = 1, min_size = 0 }], resources = [{ autoscaling_groups = [{ name = "asg-general-2" }] }] }
  }
  override_data {
    target = data.aws_autoscaling_group.general_staging["asg-general-2"]
    values = { min_size = 0, desired_capacity = 1, tag = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_staging_existing_general_2_stale_discovery" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_autoscaling_group.general_staging["asg-parked"]
    values = { min_size = 0, desired_capacity = 0, tag = [{ key = "space.pplx.net/cluster-autoscaler/space-test", value = "owned" }] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_staging_existing_general_2_incomplete_evidence" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_staging_node_group    = { name = "general-2", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_autoscaling_group.general_staging["asg-parked"]
    values = { min_size = 0, desired_capacity = null, tag = [] }
  }
  override_data {
    target = data.aws_instances.general_staging["asg-parked"]
    values = { ids = null }
  }
  expect_failures = [output.general_serving_node_group]
}

run "allow_removing_parked_released_general_2" {
  command = apply
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-3"] }
  }
  assert {
    condition     = local.retiring_general_names == toset(["general-2"])
    error_message = "Only general-2 should be inspected as retiring, never general-3."
  }
}

# Switch serving to general-2 and retire parked general, then verify reverse-direction
# staging of general (absent creation, safe replan, same-change handoff, draining node).
run "allow_retiring_parked_general_while_general_2_serves" {
  command = apply
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general-2"
    general_node_group_retired    = true
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-3"] }
  }
  assert {
    condition     = local.retiring_general_names == toset(["general"])
    error_message = "Retiring general must inspect only general, not general-3."
  }
}

run "allow_staging_absent_general" {
  command = apply
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general-2"
    general_staging_node_group    = { name = "general", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general-2", "general-3"] }
  }
  assert {
    condition     = length(data.aws_eks_node_group.general_staging) == 0
    error_message = "Staging an absent returning general group must not require live group reads."
  }
}

run "allow_safe_handoff_staging_parked_general" {
  command = apply
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general-2"
    general_staging_node_group    = { name = "general", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2", "general-3"] }
  }
  assert {
    condition     = local.general_staging_existing_names == toset(["general"])
    error_message = "Staging existing parked general must inspect only general."
  }
}

run "refuse_same_change_handoff_staging_general" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general-2"
    general_staging_node_group    = { name = "general", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
    cluster_autoscaler_enabled    = false
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_eks_node_group.general_staging["general"]
    values = { scaling_config = [{ desired_size = 0, max_size = 10, min_size = 2 }], resources = [{ autoscaling_groups = [{ name = "asg-general" }] }] }
  }
  override_data {
    target = data.aws_autoscaling_group.general_staging["asg-general"]
    values = { min_size = 2, desired_capacity = 0, tag = [] }
  }
  expect_failures = [output.general_serving_node_group]
}

run "refuse_staging_existing_general_transitioning_instance" {
  command = plan
  variables {
    general_blue_green_node_group = { instance_types = ["m5.large"], max_size = 10, recorded_active_size = 2 }
    general_serving_node_group    = "general-2"
    general_staging_node_group    = { name = "general", release_version = "1.33.0-20260101", cohort_taint = { key = "space.pplx.net/cohort", value = "staging" } }
  }
  override_data {
    target = data.aws_eks_node_groups.retiring_general
    values = { names = ["general", "general-2"] }
  }
  override_data {
    target = data.aws_instances.general_staging["asg-parked"]
    values = { ids = ["i-0123456789abcdef1"] }
  }
  expect_failures = [output.general_serving_node_group]
}
