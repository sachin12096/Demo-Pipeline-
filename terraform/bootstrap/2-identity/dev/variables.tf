variable "subscription_id" {
  type        = string
  description = "The Azure subscription ID where resources will be created."
  default     = "ba05e776-0fa7-4531-945d-4b5813d1a37d"
}

variable "tenant_id" {
  type        = string
  description = "The Azure tenant ID where resources will be created."
  default     = "555c5f0e-96a4-4ff9-a638-069d8fc44f48"
}

variable "location" {
  type        = string
  description = "The Azure region where resources will be created."
  default     = "eastus2"
}
