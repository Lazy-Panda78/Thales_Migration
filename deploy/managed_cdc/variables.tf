variable "project" {
  description = "Google Cloud project that receives these resources."
  type        = string
}

variable "location" {
  description = "Region of the streams and the bucket. Choose the region of the Spanner instance."
  type        = string
}

variable "name" {
  description = "Prefix of all resource names."
  type        = string
  default     = "migration-cdc"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.name))
    error_message = "Use 3 to 21 lowercase letters, digits and hyphens, starting with a letter."
  }
}

variable "bucket" {
  description = "Globally unique name of the bucket for change files."
  type        = string
}

variable "delete_files_after_days" {
  description = "Delete change files after this many days. Null keeps them until you delete the bucket."
  type        = number
  default     = null
  validation {
    condition     = var.delete_files_after_days == null ? true : var.delete_files_after_days >= 14
    error_message = "A file must outlive any interruption of the worker; use at least 14 days."
  }
}

variable "create_connection_profiles" {
  description = "Set to true once the MySQL password is stored in the secret (second apply)."
  type        = bool
  default     = false
}

variable "mysql_host" {
  description = "Host name or address of the MySQL server as Datastream reaches it."
  type        = string
}

variable "mysql_port" {
  type    = number
  default = 3306
}

variable "mysql_user" {
  description = "Replication user: REPLICATION SLAVE, REPLICATION CLIENT and SELECT."
  type        = string
}

variable "mysql_ca_certificate" {
  description = "PEM certificate of the CA that signed the MySQL server certificate. Null connects without verification."
  type        = string
  default     = null
}

variable "private_connection" {
  description = "Full name of an existing Datastream private connection. Null uses the public addresses of Datastream."
  type        = string
  default     = null
}

variable "spanner_instance" {
  type    = string
  default = null
}

variable "spanner_database" {
  description = "Target database to which the worker gets access. Null skips the grant."
  type        = string
  default     = null
}

variable "azure_tenant_id" {
  description = "Set this to let an Azure managed identity act as the worker without a key file."
  type        = string
  default     = null
}

variable "azure_identity_object_id" {
  description = "Object (principal) ID of the managed identity."
  type        = string
  default     = ""
}

variable "azure_audience" {
  description = "Application ID URI for which the managed identity requests its token."
  type        = string
  default     = ""
}
