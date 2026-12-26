[CmdletBinding()]
param(
    [string]$HostAddress = '127.0.0.1',
    [int]$Port = 8080
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'

if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    throw 'Run scripts\bootstrap_windows.ps1 first.'
}

if (-not $env:DASHBOARD_DATA_DIR) {
    $env:DASHBOARD_DATA_DIR = Join-Path $repoRoot '.runtime\dev-data'
}
$env:PYTHONPATH = Join-Path $repoRoot 'src'

& $pythonExe -m slurm_dashboard.windows_host.cli --host $HostAddress --port $Port
exit $LASTEXITCODE
