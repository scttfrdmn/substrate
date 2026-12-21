variable "region" {
  description = "Region the resources are created in."
  type        = string
  default     = "us-east-1"
}

variable "peer_region" {
  description = "Region of the VPC the peering connection reaches."
  type        = string
  default     = "us-west-2"
}

variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "substrate-tf"
}
