output "role_arn" {
  value       = aws_iam_role.this.arn
  description = "ARN of the credmgr workload identity role."
}

output "role_name" {
  value       = aws_iam_role.this.name
  description = "Name of the IAM role. The owning stack uses it to keep the role free of managed policies."
}

output "service_account_annotations" {
  value = {
    "eks.amazonaws.com/role-arn" = aws_iam_role.this.arn
  }
  description = "Cloud-specific annotation map to set on the credmgr Kubernetes ServiceAccount. The chart consumes this opaquely; the parallel module on GKE/AKS would emit a different key with the same shape."
}
