# Workload identity for the credential-manager DaemonSet. See
# `modules/credential_manager_iam/README.md` for the cross-cloud story.
#
# The node-local credential manager is a forwarding agent. It authenticates to
# the credential authority with a Kubernetes projected token and needs no AWS
# permissions of its own. Storage credentials for template artifacts and
# snapshots come from the authority (credmgr_authority_kms.tf,
# credmgr_s3_vend.tf), not from this role.
#
# The role stays so that a calling root's references to it remain valid. It
# carries no storage access, because every node that runs the DaemonSet can
# assume it.
module "credential_manager_iam" {
  source = "../credential_manager_iam"

  oidc_provider_arn    = module.eks.oidc_provider_arn
  oidc_issuer_host     = local.oidc_issuer_hostpath
  namespace            = "space"
  service_account_name = "space-credential-manager"
  role_name            = "${local.name}-credmgr-sa"
  tags                 = var.common_tags
}

# Keep the node-resident role free of managed policies. On each apply Terraform
# detaches any managed policy found on the role, whether it was attached in
# this module, in a calling root or by hand. A policy attached to this role in
# configuration therefore shows up as a plan diff that never settles.
resource "aws_iam_role_policy_attachments_exclusive" "credential_manager_node" {
  role_name   = module.credential_manager_iam.role_name
  policy_arns = []
}
