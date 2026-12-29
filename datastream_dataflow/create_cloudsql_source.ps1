<#
.SYNOPSIS
  Creates the smallest practical temporary Cloud SQL MySQL 8.0 source for Datastream CDC testing.
  Authorizes ONLY Google Cloud Datastream's asia-south1 public IPs (plus your optional current IP for SQL setup).
  No passwords are stored in this script or committed to git.
  Remember to run .\teardown.ps1 -DeleteCloudSql immediately after testing!
#>
param(
  [string]$ProjectId = "project-e5f241e4-291d-45a2-97c",
  [string]$Region = "asia-south1",
  [string]$InstanceName = "thales-mysql-cdc-src",
  [string]$ExtraAuthorizedCidr = "",
  [string]$GcloudConfig = "cloud"
)

$ErrorActionPreference = "Stop"

# Official Google Cloud Datastream public IPs for asia-south1 (Mumbai)
$datastreamIps = @(
  "34.93.10.146/32",
  "35.200.143.183/32",
  "34.93.118.120/32",
  "35.200.183.209/32",
  "34.93.102.253/32"
)
if ($ExtraAuthorizedCidr) {
  $datastreamIps += $ExtraAuthorizedCidr
}
$authNetworks = $datastreamIps -join ","

$secPwd = Read-Host "Enter root password for temporary Cloud SQL MySQL instance" -AsSecureString
$bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($secPwd)
$plainPwd = [System.Runtime.InteropServices.Marshal]::PtrToStringAuto($bstr)
[System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)

Write-Host "`nCreating Cloud SQL MySQL 8.0 '$InstanceName' (db-f1-micro, ZONAL, binlog=ROW, $Region)..." -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig sql instances create $InstanceName `
  --project=$ProjectId `
  --region=$Region `
  --database-version=MYSQL_8_0 `
  --edition=ENTERPRISE `
  --tier=db-f1-micro `
  --storage-type=HDD `
  --storage-size=10 `
  --availability-type=ZONAL `
  --backup-start-time=02:00 `
  --enable-bin-log `
  --database-flags="binlog_row_image=full" `
  --authorized-networks=$authNetworks `
  --root-password=$plainPwd
if ($LASTEXITCODE -ne 0) { throw "Cloud SQL instance creation failed." }

$plainPwd = $null

Write-Host "`nCreating database 'b2b_software_migration'..." -ForegroundColor Cyan
gcloud --configuration=$GcloudConfig sql databases create b2b_software_migration `
  --instance=$InstanceName --project=$ProjectId
if ($LASTEXITCODE -ne 0) { throw "Database creation failed." }

Write-Host "`n=== Cloud SQL Instance Ready ===" -ForegroundColor Green
gcloud --configuration=$GcloudConfig sql instances describe $InstanceName `
  --project=$ProjectId --format="table(name,region,state,ipAddresses[0].ipAddress:label=PUBLIC_IP)"
