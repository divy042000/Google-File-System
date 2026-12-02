#Requires -Version 5.1
param(
  [switch]$Build,
  [string]$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
)
$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot

docker info 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
  throw "Docker is not running. Start Docker Desktop first."
}

$args = @("compose", "-f", "docker-compose.yml", "up", "-d")
if ($Build) { $args += "--build" }
Write-Host "docker $($args -join ' ')"
& docker @args
if ($LASTEXITCODE -ne 0) { throw "compose up failed" }

Write-Host "Waiting for auth/gateway health..."
$deadline = (Get-Date).AddMinutes(3)
do {
  Start-Sleep -Seconds 3
  $auth = $false; $gw = $false
  try { if ((Invoke-WebRequest http://127.0.0.1:8081/healthz -UseBasicParsing -TimeoutSec 2).StatusCode -eq 200) { $auth = $true } } catch {}
  try { if ((Invoke-WebRequest http://127.0.0.1:8080/healthz -UseBasicParsing -TimeoutSec 2).StatusCode -eq 200) { $gw = $true } } catch {}
  if ($auth -and $gw) {
    Write-Host "Stack is up. Gateway http://127.0.0.1:8080  Auth http://127.0.0.1:8081  Admin http://127.0.0.1:8080/admin"
    exit 0
  }
} while ((Get-Date) -lt $deadline)

Write-Host "Timed out waiting for health; check: docker compose ps / logs"
exit 1
