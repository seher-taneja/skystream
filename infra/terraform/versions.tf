terraform {
  required_version = ">= 1.17.3, < 1.18.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.70.0"
    }
  }
}

# Region from docs/design.md ("Region us-east-1"). No credentials are needed for validate.
provider "aws" {
  region = "us-east-1"
}
