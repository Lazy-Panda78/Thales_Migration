# Google Cloud resources for managed MySQL CDC: Datastream -> Cloud Storage -> migration worker.
# The application creates and controls the streams itself, one per migration. See backend/docs/MANAGED_CDC.md.

terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0, < 9.0"
    }
  }
}

provider "google" {
  project = var.project
  region  = var.location
}

resource "google_project_service" "apis" {
  for_each = toset([
    "datastream.googleapis.com",
    "monitoring.googleapis.com",
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
  ])
  service            = each.value
  disable_on_destroy = false
}

# ---------------------------------------------------------------- bucket for change files
resource "google_storage_bucket" "changes" {
  name                        = var.bucket
  location                    = var.location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  # Files are the only copy of a change until it is applied. They are deleted by age only when you ask for it.
  dynamic "lifecycle_rule" {
    for_each = var.delete_files_after_days == null ? [] : [var.delete_files_after_days]
    content {
      condition { age = lifecycle_rule.value }
      action { type = "Delete" }
    }
  }
}

data "google_project" "this" {
  project_id = var.project
}

locals {
  # Created by Google when the Datastream API is turned on.
  datastream_agent = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-datastream.iam.gserviceaccount.com"
}

resource "google_storage_bucket_iam_member" "datastream" {
  for_each = toset(["roles/storage.objectViewer", "roles/storage.objectCreator", "roles/storage.legacyBucketReader"])
  bucket   = google_storage_bucket.changes.name
  role     = each.value
  member   = local.datastream_agent

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- source password (its value never enters Terraform)
resource "google_secret_manager_secret" "mysql" {
  secret_id = "${var.name}-mysql-password"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_iam_member" "datastream" {
  secret_id = google_secret_manager_secret.mysql.id
  role      = "roles/secretmanager.secretAccessor"
  member    = local.datastream_agent
}

# ---------------------------------------------------------------- connection profiles
resource "google_datastream_connection_profile" "mysql" {
  count                 = var.create_connection_profiles ? 1 : 0
  connection_profile_id = "${var.name}-mysql"
  display_name          = "${var.name} MySQL source"
  location              = var.location

  mysql_profile {
    hostname                       = var.mysql_host
    port                           = var.mysql_port
    username                       = var.mysql_user
    secret_manager_stored_password = "${google_secret_manager_secret.mysql.id}/versions/latest"

    dynamic "ssl_config" {
      for_each = var.mysql_ca_certificate == null ? [] : [var.mysql_ca_certificate]
      content { ca_certificate = ssl_config.value }
    }
  }

  dynamic "private_connectivity" {
    for_each = var.private_connection == null ? [] : [var.private_connection]
    content { private_connection = private_connectivity.value }
  }

  depends_on = [google_secret_manager_secret_iam_member.datastream]
}

resource "google_datastream_connection_profile" "bucket" {
  count                 = var.create_connection_profiles ? 1 : 0
  connection_profile_id = "${var.name}-bucket"
  display_name          = "${var.name} change files"
  location              = var.location

  gcs_profile {
    bucket    = google_storage_bucket.changes.name
    root_path = "/"
  }

  depends_on = [google_storage_bucket_iam_member.datastream]
}

# ---------------------------------------------------------------- identity of the migration worker
resource "google_service_account" "worker" {
  account_id   = "${var.name}-worker"
  display_name = "Migration worker (${var.name})"
}

resource "google_project_iam_custom_role" "streams" {
  role_id     = replace("${var.name}_stream_operator", "-", "_")
  title       = "Change stream operator (${var.name})"
  description = "Create, start, pause and inspect Datastream streams. Cannot read or change connection secrets."
  permissions = [
    "datastream.connectionProfiles.get",
    "datastream.operations.get",
    "datastream.streams.create",
    "datastream.streams.get",
    "datastream.streams.update",
  ]
}

resource "google_project_iam_member" "worker" {
  for_each = {
    streams = google_project_iam_custom_role.streams.id
    metrics = "roles/monitoring.viewer"
  }
  project = var.project
  role    = each.value
  member  = google_service_account.worker.member
}

resource "google_storage_bucket_iam_member" "worker" {
  bucket = google_storage_bucket.changes.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.worker.member
}

resource "google_spanner_database_iam_member" "worker" {
  count    = var.spanner_database == null ? 0 : 1
  instance = var.spanner_instance
  database = var.spanner_database
  role     = "roles/spanner.databaseAdmin" # the worker also deploys the schema
  member   = google_service_account.worker.member
}

# ---------------------------------------------------------------- optional: sign in from Azure without a key file
resource "google_iam_workload_identity_pool" "azure" {
  count                     = var.azure_tenant_id == null ? 0 : 1
  workload_identity_pool_id = "${var.name}-azure"
}

resource "google_iam_workload_identity_pool_provider" "azure" {
  count                              = var.azure_tenant_id == null ? 0 : 1
  workload_identity_pool_id          = google_iam_workload_identity_pool.azure[0].workload_identity_pool_id
  workload_identity_pool_provider_id = "azure"
  attribute_mapping                  = { "google.subject" = "assertion.sub" }
  attribute_condition                = "assertion.sub == '${var.azure_identity_object_id}'"
  oidc {
    issuer_uri        = "https://sts.windows.net/${var.azure_tenant_id}/"
    allowed_audiences = [var.azure_audience]
  }
}

resource "google_service_account_iam_member" "azure" {
  count              = var.azure_tenant_id == null ? 0 : 1
  service_account_id = google_service_account.worker.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principal://iam.googleapis.com/${google_iam_workload_identity_pool.azure[0].name}/subject/${var.azure_identity_object_id}"
}
