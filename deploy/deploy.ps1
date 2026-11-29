<#
.SYNOPSIS
    Deploys StaSi from Windows to the Acer Linux Mint host over SSH/SCP.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\deploy\deploy.ps1 -HostName <HOST_IP> -User <LINUX_USER>
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\deploy\deploy.ps1 -HostName <HOST_IP> -User <LINUX_USER> -IncludeSecrets -FirstSetup
#>

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$HostName,

    [Parameter(Mandatory = $true)]
    [string]$User,

    [string]$RemoteDir = "~/stasi",

    [switch]$IncludeSecrets,

    [switch]$FirstSetup,

    [switch]$NoRestart
)

$ErrorActionPreference = "Stop"
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$Target = "${User}@${HostName}"

Write-Host "=== Deploying StaSi to ${Target}:${RemoteDir} ===" -ForegroundColor Cyan

# Ensure remote directory exists
ssh $Target "mkdir -p ${RemoteDir}"
if ($LASTEXITCODE -ne 0) {
    throw "SSH connection to ${Target} failed with exit code $LASTEXITCODE"
}

# Build tar exclusion list (always exclude local venv, cache, runtime data)
$Excludes = @(
    "--exclude=.venv",
    "--exclude=venv",
    "--exclude=.git",
    "--exclude=.pytest_cache",
    "--exclude=__pycache__",
    "--exclude=*.pyc",
    "--exclude=data",
    "--exclude=logs"
)

if (-not $IncludeSecrets) {
    $Excludes += @(
        "--exclude=.env",
        "--exclude=secrets",
        "--exclude=config/config.yaml",
        "--exclude=config/cameras.yaml"
    )
    Write-Host "Syncing code only (pass -IncludeSecrets to also upload .env, configs, and secrets/token.json)." -ForegroundColor Yellow
} else {
    Write-Host "Syncing code + local configs + secrets/..." -ForegroundColor Green
}

# Create archive on disk first (PowerShell 5.1 corrupts raw binary pipes)
$TempArchive = Join-Path $env:TEMP ("stasi_deploy_" + [guid]::NewGuid().ToString("N") + ".tar.gz")
$RemoteArchive = "/tmp/stasi_deploy.tar.gz"

Push-Location $ProjectRoot
try {
    & tar -czf $TempArchive @Excludes .
    if ($LASTEXITCODE -ne 0) {
        throw "tar archive creation failed with exit code $LASTEXITCODE"
    }

    & scp $TempArchive "${Target}:${RemoteArchive}"
    if ($LASTEXITCODE -ne 0) {
        throw "scp upload failed with exit code $LASTEXITCODE"
    }

    & ssh $Target "tar -xzf ${RemoteArchive} -C ${RemoteDir} && rm -f ${RemoteArchive} && sed -i 's/\r$//' ${RemoteDir}/deploy/setup_linux_host.sh ${RemoteDir}/deploy/stasi.service.template && chmod +x ${RemoteDir}/deploy/*.sh"
    if ($LASTEXITCODE -ne 0) {
        throw "Remote extract failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
    if (Test-Path $TempArchive) {
        Remove-Item $TempArchive -Force -ErrorAction SilentlyContinue
    }
}

if ($FirstSetup) {
    Write-Host "Running first-time Linux Mint host setup (may prompt for sudo password)..." -ForegroundColor Cyan
    ssh -t $Target "chmod +x ${RemoteDir}/deploy/setup_linux_host.sh && bash ${RemoteDir}/deploy/setup_linux_host.sh"
} elseif (-not $NoRestart) {
    Write-Host "Updating Python package and restarting stasi.service..." -ForegroundColor Cyan
    ssh $Target "cd ${RemoteDir} && .venv/bin/pip install -q -e . && (sudo -n systemctl restart stasi.service 2>/dev/null || { pid=`$(systemctl show -p MainPID --value stasi.service); [ `"`$pid`" -gt 0 ] && kill -TERM `"`$pid`" && sleep 6; }) && systemctl --no-pager -n 15 status stasi.service"
}

Write-Host "Deploy finished." -ForegroundColor Green
