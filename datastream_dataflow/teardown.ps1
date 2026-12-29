<#
.SYNOPSIS
  Stops/cancels paid Datastream, Dataflow, and Cloud SQL resources to prevent ongoing billing.
  Never touches Cloud Spanner instance or databases.

.PARAMETER DeleteCloudSql
  Permanently delete the temporary Cloud SQL instance instead of just stopping it (recommended after demo to avoid $0/disk storage charges).
.PARAMETER DeleteDatastream
  Delete the Datastream stream and connection profiles after pausing.
#>
param(
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$Region = "asia-south1",
  [string]$SqlInstance = "thales-mysql-cdc-src",
  [string]$StreamName = "mysql-to-spanner-cdc",
  [string]$DataflowJobPrefix = "datastream-to-spanner-cdc",
  [string]$GcloudConfig = "cloud",
  [switch]$DeleteCloudSql,
  [switch]$DeleteDatastream
)

Write-Host "=== 1. Cancelling active Dataflow jobs matching '$DataflowJobPrefix' ===" -ForegroundColor Cyan
$jobs = gcloud --configuration=$GcloudConfig dataflow jobs list `
  --project=$ProjectId --region=$Region --status=active `
  --filter="name:$DataflowJobPrefix" --format="value(JOB_ID)" 2>$null
foreach ($jobId in $jobs) {
  if ($jobId) {
    Write-Host "Cancelling Dataflow job $jobId ..."
    gcloud --configuration=$GcloudConfig dataflow jobs cancel $jobId `
      --project=$ProjectId --region=$Region
  }
}

Write-Host "`n=== 2. Pausing Datastream stream '$StreamName' ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig datastream streams update $StreamName `
  --location=$Region --project=$ProjectId --state=PAUSED --update-mask=state 2>$null
if ($DeleteDatastream) {
  Write-Host "Deleting Datastream stream '$StreamName' ..."
  gcloud --configuration=$GcloudConfig datastream streams delete $StreamName `
    --location=$Region --project=$ProjectId --quiet
}

Write-Host "`n=== 3. Stopping/Deleting Cloud SQL instance '$SqlInstance' ===" -ForegroundColor Cyan
if ($DeleteCloudSql) {
  Write-Host "Deleting Cloud SQL instance '$SqlInstance' (stops all compute & disk charges)..."
  gcloud --configuration=$GcloudConfig sql instances delete $SqlInstance `
    --project=$ProjectId --quiet
} else {
  Write-Host "Stopping Cloud SQL instance '$SqlInstance' (activation-policy=NEVER; small disk charge still applies until deleted)..."
  gcloud --configuration=$GcloudConfig sql instances patch $SqlInstance `
    --project=$ProjectId --activation-policy=NEVER --quiet
}

Write-Host "`n=== Teardown Complete (Spanner untouched) ===" -ForegroundColor Green
