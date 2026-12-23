# Mocked tests for the node-local credential manager's IAM role (no AWS
# credentials required):
#   terraform -chdir=infra/space/aws/eks/modules/space init -backend=false
#   terraform -chdir=infra/space/aws/eks/modules/space test -filter=tests/credential_manager_node_role.tftest.hcl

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

# The mocked provider gives every policy one ARN. Distinct ARNs let the tests
# tell which policy each attachment carries.
override_resource {
  target = aws_iam_policy.template_artifacts_pull
  values = { arn = "arn:aws:iam::111111111111:policy/template-artifacts-pull" }
}
override_resource {
  target = aws_iam_policy.builder_template_artifacts_publish
  values = { arn = "arn:aws:iam::111111111111:policy/template-artifacts-publish" }
}
override_resource {
  target = aws_iam_policy.snapshots_rw
  values = { arn = "arn:aws:iam::111111111111:policy/snapshots-rw" }
}

run "node_role_has_no_managed_policies" {
  command = apply
  assert {
    condition     = aws_iam_role_policy_attachments_exclusive.credential_manager_node.role_name == "space-dev-credmgr-sa"
    error_message = "The exclusive-attachments guard must target the node-local credential manager's role."
  }
  assert {
    condition     = length(aws_iam_role_policy_attachments_exclusive.credential_manager_node.policy_arns) == 0
    error_message = "The node-local credential manager's role must allow no managed policies."
  }
}

run "authority_vend_role_keeps_storage_policies" {
  command = apply
  assert {
    condition = (
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_template_artifacts_pull[*].role) == "space-dev-credmgr-s3-vend" &&
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_template_artifacts_publish[*].role) == "space-dev-credmgr-s3-vend" &&
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_snapshots_rw[*].role) == "space-dev-credmgr-s3-vend"
    )
    error_message = "The authority's S3-only vend role must keep template pull, template publish and snapshot access."
  }
  assert {
    condition = (
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_template_artifacts_pull[*].policy_arn) == "arn:aws:iam::111111111111:policy/template-artifacts-pull" &&
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_template_artifacts_publish[*].policy_arn) == "arn:aws:iam::111111111111:policy/template-artifacts-publish" &&
      one(aws_iam_role_policy_attachment.credmgr_s3_vend_snapshots_rw[*].policy_arn) == "arn:aws:iam::111111111111:policy/snapshots-rw"
    )
    error_message = "Each vend-role attachment must carry its own storage policy."
  }
}

run "vend_role_follows_authority_s3_switch" {
  command = apply
  variables { credmgr_authority_s3_access_enabled = false }
  assert {
    condition     = length(aws_iam_role.credmgr_s3_vend) == 0 && length(aws_iam_role_policy_attachments_exclusive.credential_manager_node.policy_arns) == 0
    error_message = "Turning off the authority's S3 access must not move storage policies onto the node-local role."
  }
}
