<#
.SYNOPSIS
  Creates the regional GCS staging bucket, Pub/Sub topic/subscription, and GCS->Pub/Sub notification
  for Datastream -> Dataflow -> Cloud Spanner in asia-south1.
#>
param(
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$Region = "asia-south1",
  [string]$BucketName = "thales-datastream-cdc-project-e5f241e4",
  [string]$TopicName = "datastream-cdc-events",
  [string]$SubscriptionName = "datastream-cdc-events-sub",
  [string]$Prefix = "mysql-cdc/",
  [string]$GcloudConfig = "cloud"
)

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Creating regional GCS bucket gs://$BucketName ($Region) ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig storage buckets create "gs://$BucketName" `
  --project=$ProjectId --location=$Region --uniform-bucket-level-access

Write-Host "`n=== 2. Creating Pub/Sub topic '$TopicName' and subscription '$SubscriptionName' ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig pubsub topics create $TopicName --project=$ProjectId
gcloud --configuration=$GcloudConfig pubsub subscriptions create $SubscriptionName `
  --project=$ProjectId --topic=$TopicName --ack-deadline=60

Write-Host "`n=== 3. Creating GCS OBJECT_FINALIZE notification -> Pub/Sub (auto-grants GCS publisher role) ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig storage buckets notifications create "gs://$BucketName" `
  --topic=$TopicName --event-types=OBJECT_FINALIZE --object-prefix=$Prefix --project=$ProjectId

Write-Host "`n=== Done! Bucket: gs://$BucketName/$Prefix | Sub: projects/$ProjectId/subscriptions/$SubscriptionName ===" -ForegroundColor Green
