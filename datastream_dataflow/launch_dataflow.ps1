<#
.SYNOPSIS
  Launches the Google-provided Cloud_Datastream_to_Spanner Dataflow Flex Template (streaming CDC).
  Uses the smallest practical worker (n1-standard-1 + Streaming Engine) to minimize credit usage.
  Stop it immediately after testing using .\teardown.ps1!
#>
param(
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$Region = "asia-south1",
  [string]$JobName = "datastream-to-spanner-cdc-" + (Get-Date -Format "yyyyMMdd-HHmmss"),
  [string]$BucketName = "thales-datastream-cdc-project-e5f241e4",
  [string]$Prefix = "mysql-cdc/",
  [string]$StreamName = "mysql-to-spanner-cdc",
  [string]$SubscriptionName = "datastream-cdc-events-sub",
  [string]$SpannerInstance = "thales-migration-dev",
  [string]$SpannerDatabase = "b2b_software_migration",
  [string]$GcloudConfig = "cloud"
)

$ErrorActionPreference = "Stop"

$streamPath = "projects/$ProjectId/locations/$Region/streams/$StreamName"
$subPath = "projects/$ProjectId/subscriptions/$SubscriptionName"
$inputPattern = "gs://$BucketName/$Prefix"
$dlqDir = "gs://$BucketName/dlq/"
$tempLocation = "gs://$BucketName/temp/"
$stagingLocation = "gs://$BucketName/staging/"

Write-Host "Launching Dataflow job '$JobName' in $Region (e2-standard-4, max-workers=1, Streaming Engine)..." -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig dataflow flex-template run $JobName `
  --project=$ProjectId `
  --region=$Region `
  --template-file-gcs-location="gs://dataflow-templates-asia-south1/latest/flex/Cloud_Datastream_to_Spanner" `
  --worker-machine-type="e2-standard-4" `
  --max-workers=1 `
  --enable-streaming-engine `
  --staging-location=$stagingLocation `
  --temp-location=$tempLocation `
  --parameters="inputFilePattern=$inputPattern,gcsPubSubSubscription=$subPath,streamName=$streamPath,instanceId=$SpannerInstance,databaseId=$SpannerDatabase,deadLetterQueueDirectory=$dlqDir,inputFileFormat=avro,runMode=regular"
