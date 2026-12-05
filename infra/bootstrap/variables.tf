variable "project_id" {
  type        = string
  description = "GCP project that owns the Terraform state bucket."
}

variable "region" {
  type    = string
  default = "europe-west1"
}
