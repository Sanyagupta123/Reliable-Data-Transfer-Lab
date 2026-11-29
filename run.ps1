$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $projectRoot
$url = 'http://127.0.0.1:8765'
$existing = Get-NetTCPConnection -LocalPort 8765 -State Listen -ErrorAction SilentlyContinue
if (-not $existing) {
    Write-Host 'Starting ReliableNet server...' -ForegroundColor Cyan
    Start-Process -FilePath 'python' -ArgumentList 'server.py' -WorkingDirectory $projectRoot -WindowStyle Hidden
}
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    try {
        $health = Invoke-RestMethod -Uri "$url/api/health" -TimeoutSec 1
        if ($health.ok) { break }
    } catch { Start-Sleep -Milliseconds 300 }
}
if (-not $health.ok) {
    throw 'ReliableNet did not start. Check that Python is installed and port 8765 is available.'
}
Write-Host "ReliableNet is ready: $url" -ForegroundColor Green
Start-Process $url
