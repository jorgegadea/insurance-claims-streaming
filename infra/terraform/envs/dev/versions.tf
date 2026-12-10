terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }

  # Local state by default (personal account, one operator). For a team: copy
  # backend.tf.example to backend.tf (S3 backend with native lock file).
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = "insurance-claims-streaming"
      Environment = var.environment
      ManagedBy   = "terraform"
      Repository  = "github.com/jorgegadea/insurance-claims-streaming"
    }
  }
}
