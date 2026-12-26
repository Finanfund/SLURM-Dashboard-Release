[CmdletBinding()]
param(
    [switch]$SkipBrowserInstall
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
$specPath = Join-Path $repoRoot 'packaging\windows\slurm-dashboard-local.spec'
$browserRoot = Join-Path $repoRoot 'runtime\playwright-browsers'

if (-not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    throw 'Run scripts\bootstrap_windows.ps1 first.'
}
if (-not $SkipBrowserInstall) {
    & (Join-Path $PSScriptRoot 'install_playwright.ps1')
    if ($LASTEXITCODE -ne 0) {
        throw 'Bundled Chromium preparation failed.'
    }
}
$headlessShell = Get-ChildItem -LiteralPath $browserRoot -Directory -ErrorAction SilentlyContinue |
    Where-Object { $_.Name -like 'chromium_headless_shell-*' } |
    Select-Object -First 1
if ($null -eq $headlessShell) {
    throw 'Release build requires the project-local Playwright Chromium headless shell.'
}

Push-Location $repoRoot
try {
    & $pythonExe -m PyInstaller --noconfirm --clean $specPath
    if ($LASTEXITCODE -ne 0) {
        throw 'PyInstaller onedir build failed.'
    }
}
finally {
    Pop-Location
}

$exe = Join-Path $repoRoot 'dist\SLURM-Dashboard-Local\SLURM-Dashboard-Local.exe'
if (-not (Test-Path -LiteralPath $exe -PathType Leaf)) {
    throw "Frozen executable not found: $exe"
}
& $exe --help
if ($LASTEXITCODE -ne 0) {
    throw 'Frozen executable smoke test failed.'
}
& $pythonExe (Join-Path $PSScriptRoot 'smoke_windows_release.py') --exe $exe
if ($LASTEXITCODE -ne 0) {
    throw 'Frozen HTTP/static-resource smoke test failed.'
}
$sha256 = [System.Security.Cryptography.SHA256]::Create()
$stream = $null
try {
    $stream = [System.IO.File]::OpenRead($exe)
    $digest = $sha256.ComputeHash($stream)
    [PSCustomObject]@{
        Algorithm = 'SHA256'
        Hash = [System.BitConverter]::ToString($digest).Replace('-', '')
        Path = $exe
    }
}
finally {
    if ($null -ne $stream) {
        $stream.Dispose()
    }
    $sha256.Dispose()
}
