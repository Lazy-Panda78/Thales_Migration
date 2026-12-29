<#
.SYNOPSIS
  Creates Datastream MySQL source profile, GCS destination profile, and CDC-only stream
  targeting b2b_software_migration (features, customers, products, orders).
  Prompts for the dedicated MySQL replication user password interactively (never stored in git).
#>
param(
  [Parameter(Mandatory = $true)][string]$MysqlPublicIp,
  [string]$MysqlPort = "3306",
  [string]$MysqlUser = "datastream",
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$Region = "asia-south1",
  [string]$BucketName = "thales-datastream-cdc-project-e5f241e4",
  [string]$Prefix = "mysql-cdc/",
  [string]$SourceProfile = "mysql-cdc-src-profile",
  [string]$DestProfile = "gcs-cdc-dest-profile",
  [string]$StreamName = "mysql-to-spanner-cdc",
  [string]$GcloudConfig = "cloud"
)

$ErrorActionPreference = "Stop"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$includeJson = Join-Path $scriptDir "mysql_include_objects.json"

$secPwd = Read-Host "Enter password for MySQL user '$MysqlUser'" -AsSecureString
$bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($secPwd)
$plainPwd = [System.Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
[System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)

Write-Host "`n=== 1. Creating Datastream MySQL source profile '$SourceProfile' ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig datastream connection-profiles create $SourceProfile `
  --location=$Region `
  --project=$ProjectId `
  --type=mysql `
  --display-name="Thales MySQL CDC Source" `
  --mysql-hostname=$MysqlPublicIp `
  --mysql-port=$MysqlPort `
  --mysql-username=$MysqlUser `
  --mysql-password=$plainPwd `
  --static-ip-connectivity

$plainPwd = $null

Write-Host "`n=== 2. Creating Datastream GCS destination profile '$DestProfile' ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig datastream connection-profiles create $DestProfile `
  --location=$Region `
  --project=$ProjectId `
  --type=google-cloud-storage `
  --display-name="Thales GCS CDC Staging" `
  --bucket=$BucketName `
  --root-path="/$Prefix"

Write-Host "`n=== 3. Creating CDC-only Datastream stream '$StreamName' (Avro -> GCS) ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig datastream streams create $StreamName `
  --location=$Region `
  --project=$ProjectId `
  --display-name="MySQL to Spanner CDC" `
  --source=$SourceProfile `
  --mysql-source-config=$includeJson `
  --destination=$DestProfile `
  --gcs-destination-config="avro_file_format={},path=/" `
  --backfill-none

Write-Host "`n=== 4. Starting Datastream stream '$StreamName' ===" -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig datastream streams update $StreamName `
  --location=$Region --project=$ProjectId --state=RUNNING --update-mask=state

Write-Host "`n=== Datastream Stream RUNNING! ===" -ForegroundColor Green
