[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$uvExe = Join-Path $repoRoot '.toolchain\uv\uv.exe'

if (-not (Test-Path -LiteralPath $uvExe -PathType Leaf)) {
    throw "Run scripts\bootstrap_windows.ps1 first: $uvExe"
}

Push-Location $repoRoot
try {
    & $uvExe export --locked --no-dev --extra windows --no-emit-project `
        -o requirements-windows.lock
    if ($LASTEXITCODE -ne 0) { throw 'Windows lock export failed.' }

    & $uvExe export --locked --no-dev --extra cluster --no-emit-project `
        -o requirements-cluster.lock
    if ($LASTEXITCODE -ne 0) { throw 'Cluster lock export failed.' }

    & $uvExe export --locked --no-dev --extra build --no-emit-project `
        -o requirements-build.lock
    if ($LASTEXITCODE -ne 0) { throw 'Build lock export failed.' }
}
finally {
    Pop-Location
}

Get-FileHash -Algorithm SHA256 -LiteralPath @(
    (Join-Path $repoRoot 'uv.lock'),
    (Join-Path $repoRoot 'requirements-windows.lock'),
    (Join-Path $repoRoot 'requirements-cluster.lock'),
    (Join-Path $repoRoot 'requirements-build.lock')
) | Select-Object Path,Hash
