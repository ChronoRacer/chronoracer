terraform {
  backend "local" {
    path = "terraform.prod.tfstate"
  }

  required_version = ">= 1.16.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.40.0"
    }
  }
}
