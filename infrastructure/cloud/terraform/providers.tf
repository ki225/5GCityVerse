terraform {
  required_version = "~> 1.15.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.50.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "5GCityVerse"
      Environment = var.environment
      Terraform   = "true"
    }
  }
}

# CloudFront-scoped WAFv2 resources must be created in us-east-1.
provider "aws" {
  alias  = "us_east_1"
  region = "us-east-1"

  default_tags {
    tags = {
      Project     = "5GCityVerse"
      Environment = var.environment
      Terraform   = "true"
    }
  }
}
