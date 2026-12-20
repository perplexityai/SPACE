# A module that only names "provider" mid-line passes.
resource "terraform_data" "provider" {
  input = "provider \"aws\" {}"
}
