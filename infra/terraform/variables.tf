variable "subscription_id" {
  type        = string
  description = "Azure subscription to deploy into"
}

variable "location" {
  type    = string
  default = "switzerlandnorth"
}

variable "lake_storage_account_name" {
  type        = string
  description = "Globally unique, 3-24 lowercase letters and digits"
}
