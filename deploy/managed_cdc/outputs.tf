output "secret" {
  description = "Store the MySQL password here before the second apply."
  value       = google_secret_manager_secret.mysql.secret_id
}

output "worker_service_account" {
  value = google_service_account.worker.email
}

output "environment" {
  description = "Settings for the API and the worker."
  value = {
    DATASTREAM_PROJECT             = var.project
    DATASTREAM_LOCATION            = var.location
    DATASTREAM_SOURCE_PROFILE      = "${var.name}-mysql"
    DATASTREAM_DESTINATION_PROFILE = "${var.name}-bucket"
    CDC_BUCKET                     = google_storage_bucket.changes.name
  }
}
