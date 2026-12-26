[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
$browserRoot = Join-Path $repoRoot 'runtime\playwright-browsers'

if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    throw 'Run scripts\bootstrap_windows.ps1 first.'
}

New-Item -ItemType Directory -Path $browserRoot -Force | Out-Null
$env:PLAYWRIGHT_BROWSERS_PATH = $browserRoot

& $pythonExe -m playwright install chromium --only-shell
if ($LASTEXITCODE -ne 0) {
    throw 'Playwright Chromium installation failed.'
}
& $pythonExe -m playwright install --list
