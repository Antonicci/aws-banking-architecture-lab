variable "aws_region" {
  description = "AWS region for a disposable sandbox"
  type        = string
  default     = "sa-east-1"
}

variable "name_prefix" {
  description = "Resource name prefix"
  type        = string
  default     = "banking-lab-dev"
}
