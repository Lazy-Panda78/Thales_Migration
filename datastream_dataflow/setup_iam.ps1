<#
.SYNOPSIS
  Grants least-privilege IAM roles required for Datastream + Dataflow -> Cloud Spanner
  in modern GCP projects where the Compute Engine default SA has no default roles.
#>
param(
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$BucketName = "thales-datastream-cdc-project-e5f241e4",
  [string]$GcloudConfig = "cloud"
)

$ErrorActionPreference = "Stop"

$projectNumber = gcloud --configuration=$GcloudConfig projects describe $ProjectId --format="value(projectNumber)"
$computeSa = "serviceAccount:$projectNumber-compute@developer.gserviceaccount.com"
$datastreamSa = "serviceAccount:service-$projectNumber@gcp-sa-datastream.iam.gserviceaccount.com"

$computeRoles = @(
  "roles/dataflow.worker",
  "roles/spanner.databaseAdmin",
  "roles/pubsub.subscriber",
  "roles/pubsub.viewer",
  "roles/datastream.viewer",
  "roles/logging.logWriter",
  "roles/monitoring.metricWriter"
)

Write-Host "=== Granting Dataflow worker roles to $computeSa ===" -ForegroundColor Cyan
foreach ($role in $computeRoles) {
  Write-Host "  -> $role"
  gcloud --configuration=$GcloudConfig projects add-iam-policy-binding $ProjectId `
    --member=$computeSa --role=$role --condition=None --quiet | Out-Null
  if ($LASTEXITCODE -ne 0) { throw "Failed to bind $role" }
}

Write-Host "`n=== Granting bucket objectAdmin to Dataflow & Datastream SAs ===" -ForegroundColor Cyan
foreach ($sa in @($computeSa, $datastreamSa)) {
  Write-Host "  -> $sa"
  gcloud --configuration=$GcloudConfig storage buckets add-iam-policy-binding "gs://$BucketName" `
    --member=$sa --role="roles/storage.objectAdmin" --project=$ProjectId | Out-Null
  if ($LASTEXITCODE -ne 0) { throw "Failed to bind bucket IAM for $sa" }
}

Write-Host "`n=== IAM Setup Complete ===" -ForegroundColor Green
