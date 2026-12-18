# Synthetic calling-root fixture proving acyclic integration when a root
# declares an external general node group from module.space outputs and passes
# a static external_general_node_group override back into module.space.

terraform {
  required_version = ">= 1.9.0"

  required_providers {
    aws  = { source = "hashicorp/aws", version = ">= 6.40.0" }
    helm = { source = "hashicorp/helm", version = ">= 2.17.0" }
    tls  = { source = "hashicorp/tls", version = ">= 4.2.1" }
  }
}

variable "external_general_node_group" {
  type = object({
    name           = string
    recorded_floor = number
  })
  default = null
}

module "space" {
  source = "../.."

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
  charts_dir                              = abspath("${path.module}/../../../../charts")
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
  external_general_node_group             = var.external_general_node_group
}

resource "aws_launch_template" "external_general" {
  name_prefix            = "${module.space.cluster_name}-general-ext-"
  vpc_security_group_ids = [module.space.general_node_security_group_id]
}

resource "aws_eks_node_group" "external_general" {
  cluster_name    = module.space.cluster_name
  node_group_name = "general-ext"
  node_role_arn   = module.space.node_group_role_arns["general"]
  subnet_ids      = module.space.private_subnet_ids
  instance_types  = ["m7i.large"]
  labels = {
    "space.pplx.net/node-pool" = "general"
    "workload"                 = "general"
  }
  launch_template {
    id      = aws_launch_template.external_general.id
    version = aws_launch_template.external_general.latest_version
  }
  scaling_config {
    min_size     = 7
    desired_size = 7
    max_size     = 8
  }

  lifecycle {
    ignore_changes = [scaling_config[0].desired_size]
  }
}

output "summary" {
  value = {
    serving_name     = module.space.general_serving_node_group
    serving_min_size = module.space.general_serving_min_size
    addons_external  = module.space.external_node_group_hosts_addons
    controllers      = module.space.controllers_ready
  }
}
