#Requires -Version 5.1
<#
.SYNOPSIS
  ShardFS Phase A end-to-end verification (CDC + auth/gateway + optional failover).

.DESCRIPTION
  Brings up the stack (or uses an already-running one), then:
    login -> write (multi-chunk CDC) -> read SHA-256 match -> append -> list -> delete
  Optionally corrupts a replica and kills the primary for failover checks.

.EXAMPLE
  .\scripts\e2e_cdc.ps1
  .\scripts\e2e_cdc.ps1 -SkipBuild -SkipFailover
#>
param(
  [switch]$SkipBuild,
  [switch]$SkipFailover,
  [switch]$SkipCorrupt,
  [string]$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path,
  [string]$AdminUser = $(if ($env:BOOTSTRAP_ADMIN_USER) { $env:BOOTSTRAP_ADMIN_USER } else { "admin" }),
  [string]$AdminPassword = $(if ($env:BOOTSTRAP_ADMIN_PASSWORD) { $env:BOOTSTRAP_ADMIN_PASSWORD } else { "admin-change-me" }),
  [int]$WaitSeconds = 120
)

$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot

function Write-Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }
function Fail($msg) { Write-Host "FAIL: $msg" -ForegroundColor Red; exit 1 }
function Ok($msg) { Write-Host "OK: $msg" -ForegroundColor Green }

Write-Step "Checking Docker"
docker info 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) { Fail "Docker daemon is not running. Start Docker Desktop and retry." }

$compose = @("docker", "compose", "-f", "docker-compose.yml")
if (-not (Test-Path (Join-Path $ProjectRoot "docker-compose.yml"))) {
  Fail "docker-compose.yml not found at $ProjectRoot — run Phase D compose generation first or place the unified compose file."
}

Write-Step "Starting stack"
if (-not $SkipBuild) {
  & $compose[0] $compose[1] $compose[2] $compose[3] up -d --build
} else {
  & $compose[0] $compose[1] $compose[2] $compose[3] up -d
}
if ($LASTEXITCODE -ne 0) { Fail "docker compose up failed" }

Write-Step "Waiting for auth + gateway health (up to ${WaitSeconds}s)"
$deadline = (Get-Date).AddSeconds($WaitSeconds)
$authOk = $false
$gwOk = $false
while ((Get-Date) -lt $deadline) {
  try {
    $r = Invoke-WebRequest -Uri "http://127.0.0.1:8081/healthz" -UseBasicParsing -TimeoutSec 2
    if ($r.StatusCode -eq 200) { $authOk = $true }
  } catch {}
  try {
    $r = Invoke-WebRequest -Uri "http://127.0.0.1:8080/healthz" -UseBasicParsing -TimeoutSec 2
    if ($r.StatusCode -eq 200) { $gwOk = $true }
  } catch {}
  if ($authOk -and $gwOk) { break }
  Start-Sleep -Seconds 3
}
if (-not $authOk) { Fail "auth /healthz not ready" }
if (-not $gwOk) { Fail "gateway /healthz not ready" }
Ok "auth and gateway healthy"

# Give chunk servers time to register + heartbeats
Start-Sleep -Seconds 15

$work = Join-Path $env:TEMP "shardfs_e2e_$(Get-Date -Format 'yyyyMMddHHmmss')"
New-Item -ItemType Directory -Force -Path $work | Out-Null
$tokenDir = Join-Path $work "shardfs_home"
New-Item -ItemType Directory -Force -Path $tokenDir | Out-Null
$src = Join-Path $work "src.bin"
$readBack = Join-Path $work "read.bin"
$appendPiece = Join-Path $work "append.bin"
$remote = "/data/e2e/cdc-demo-$(Get-Date -Format 'yyyyMMddHHmmss').bin"

Write-Step "Generating test payloads (small CDC profile for CI-friendly runs)"
# ~6 MiB random so FastCDC with min=1 avg=2 max=4 MiB yields multiple chunks
$bytes = New-Object byte[] (6MB)
[System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
[IO.File]::WriteAllBytes($src, $bytes)
$appendBytes = New-Object byte[] (512KB)
[System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($appendBytes)
[IO.File]::WriteAllBytes($appendPiece, $appendBytes)
$srcHash = (Get-FileHash -Algorithm SHA256 -Path $src).Hash.ToLowerInvariant()
Ok "src SHA-256=$srcHash"

function Invoke-Client([string[]]$ClientArgs) {
  # --entrypoint avoids BusyBox /bin/login when the first arg is "login".
  $argList = @(
    "compose", "-f", "docker-compose.yml", "run", "--rm",
    "--entrypoint", "/app/gfs-client",
    "-e", "AUTH_URL=http://auth:8081",
    "-e", "GATEWAY_URL=http://gateway:8080",
    "-e", "SHARDFS_PASSWORD=$AdminPassword",
    "-e", "SHARDFS_CHUNKER=cdc",
    "-e", "SHARDFS_MIN_CHUNK_BYTES=1048576",
    "-e", "SHARDFS_AVG_CHUNK_BYTES=2097152",
    "-e", "SHARDFS_MAX_CHUNK_BYTES=4194304",
    "-v", "${work}:/e2e",
    "-v", "${tokenDir}:/root/.shardfs",
    "gfs-client"
  ) + $ClientArgs
  & docker @argList
  if ($LASTEXITCODE -ne 0) { Fail "gfs-client $($ClientArgs -join ' ') failed (exit $LASTEXITCODE)" }
}

Write-Step "Login"
Invoke-Client @("login", $AdminUser, "--password", $AdminPassword)

Write-Step "Write (CDC multi-chunk)"
Invoke-Client @("write", "/e2e/src.bin", $remote)

Write-Step "Read + verify SHA-256"
Invoke-Client @("read", $remote, "/e2e/read.bin")
if (-not (Test-Path $readBack)) { Fail "read output missing" }
$readHash = (Get-FileHash -Algorithm SHA256 -Path $readBack).Hash.ToLowerInvariant()
if ($readHash -ne $srcHash) { Fail "SHA-256 mismatch: want $srcHash got $readHash" }
Ok "read matches source"

Write-Step "Append"
Invoke-Client @("append", $remote, "/e2e/append.bin")

Write-Step "List"
Invoke-Client @("list")

if (-not $SkipCorrupt) {
  Write-Step "Corrupt one replica on chunk_server_3 (best-effort)"
  docker exec chunk_server_container_3 sh -c 'f=$(find /data/chunks -name "*.chunk" 2>/dev/null | head -n 1); if [ -n "$f" ]; then dd if=/dev/urandom of="$f" bs=1 count=64 conv=notrunc 2>/dev/null; echo corrupted "$f"; else echo "no chunk file found"; fi'
  Write-Step "Re-read after corruption (expect failover or still OK via replica)"
  Remove-Item -Force $readBack -ErrorAction SilentlyContinue
  Invoke-Client @("read", $remote, "/e2e/read.bin")
  if (-not (Test-Path $readBack) -or (Get-Item $readBack).Length -le 0) { Fail "post-corrupt read empty" }
  $readHash2 = (Get-FileHash -Algorithm SHA256 -Path $readBack).Hash.ToLowerInvariant()
  Ok "post-corrupt read succeeded (len=$((Get-Item $readBack).Length), sha=$readHash2)"
}

if (-not $SkipFailover) {
  Write-Step "Kill primary master to force standby promotion"
  docker stop master_server_container | Out-Null
  Write-Step "Waiting for standby promotion + gateway rediscovery (up to 90s)"
  $promoDeadline = (Get-Date).AddSeconds(90)
  $listed = $false
  while ((Get-Date) -lt $promoDeadline) {
    Start-Sleep -Seconds 5
    $softArgs = @(
      "compose", "-f", "docker-compose.yml", "run", "--rm",
      "--entrypoint", "/app/gfs-client",
      "-e", "GATEWAY_URL=http://gateway:8080",
      "-v", "${tokenDir}:/root/.shardfs",
      "gfs-client", "list"
    )
    & docker @softArgs | Out-Host
    if ($LASTEXITCODE -eq 0) {
      $listed = $true
      break
    }
    Write-Host "list not ready yet (waiting for promotion)..."
  }
  if (-not $listed) {
    Fail "list after failover did not succeed within 90s"
  }
  Write-Step "Restart old primary"
  docker start master_server_container | Out-Null
  Start-Sleep -Seconds 8
  Ok "failover smoke completed"
}

Write-Step "Delete"
Invoke-Client @("delete", $remote)

Write-Step "Assert disk reclaim after delete (chunk blobs gone)"
Start-Sleep -Seconds 8
$left = 0
foreach ($c in @("chunk_server_container_1","chunk_server_container_2","chunk_server_container_3")) {
  $out = docker exec $c sh -c 'find /data/chunks -name "*.chunk" 2>/dev/null | wc -l' 2>$null
  if ($LASTEXITCODE -eq 0 -and $out) {
    $n = 0
    [void][int]::TryParse(($out | Select-Object -Last 1).ToString().Trim(), [ref]$n)
    $left += $n
  }
}
if ($left -gt 0) {
  Fail "expected 0 chunk files after delete, found $left"
}
Ok "disk reclaim verified (0 .chunk files)"

Write-Step "Dedup shared-hash safety (two identical files; delete one)"
$dupA = "/data/e2e/dedup-a-$(Get-Date -Format 'yyyyMMddHHmmss').bin"
$dupB = "/data/e2e/dedup-b-$(Get-Date -Format 'yyyyMMddHHmmss').bin"
# Same bytes => same CDC hashes so placement is shared.
Invoke-Client @("write", "/e2e/src.bin", $dupA)
Invoke-Client @("write", "/e2e/src.bin", $dupB)
Invoke-Client @("delete", $dupA)
Start-Sleep -Seconds 5
$afterOne = 0
foreach ($c in @("chunk_server_container_1","chunk_server_container_2","chunk_server_container_3")) {
  $out = docker exec $c sh -c 'find /data/chunks -name "*.chunk" 2>/dev/null | wc -l' 2>$null
  if ($LASTEXITCODE -eq 0 -and $out) {
    $n = 0
    [void][int]::TryParse(($out | Select-Object -Last 1).ToString().Trim(), [ref]$n)
    $afterOne += $n
  }
}
if ($afterOne -le 0) {
  Fail "shared chunk disappeared after deleting one of two identical files"
}
Invoke-Client @("read", $dupB, "/e2e/read-dedup.bin")
if (-not (Test-Path (Join-Path $work "read-dedup.bin"))) { Fail "surviving dedup file unreadable" }
Invoke-Client @("delete", $dupB)
Ok "dedup refcount: shared chunk survived first delete"

Ok "Phase F e2e completed successfully"
Write-Host "Work dir: $work"
