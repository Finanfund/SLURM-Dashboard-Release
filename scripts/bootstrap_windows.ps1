[CmdletBinding()]
param(
    [switch]$SkipSync
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$toolchainRoot = Join-Path $repoRoot '.toolchain'
$downloadsRoot = Join-Path $toolchainRoot 'downloads'
$uvRoot = Join-Path $toolchainRoot 'uv'
$pythonRoot = Join-Path $toolchainRoot 'python'
$uvCacheRoot = Join-Path $repoRoot '.uv-cache'
$uvExe = Join-Path $uvRoot 'uv.exe'

$uvVersion = '0.11.31'
$uvArchiveName = 'uv-x86_64-pc-windows-msvc.zip'
$uvArchiveUrl = "https://releases.astral.sh/github/uv/releases/download/$uvVersion/$uvArchiveName"
$uvArchiveSha256 = '410c2fd3126ff621c9450a21cfc200002c7540dc48d130069a8f619cdb0a811b'
$uvArchivePath = Join-Path $downloadsRoot $uvArchiveName

New-Item -ItemType Directory -Path $downloadsRoot -Force | Out-Null
New-Item -ItemType Directory -Path $uvRoot -Force | Out-Null
New-Item -ItemType Directory -Path $pythonRoot -Force | Out-Null
New-Item -ItemType Directory -Path $uvCacheRoot -Force | Out-Null

if (-not (Test-Path -LiteralPath $uvExe -PathType Leaf)) {
    $archiveIsValid = $false
    if (Test-Path -LiteralPath $uvArchivePath -PathType Leaf) {
        $archiveIsValid = (
            (Get-FileHash -LiteralPath $uvArchivePath -Algorithm SHA256).
                Hash.ToLowerInvariant() -eq $uvArchiveSha256
        )
    }
    if (-not $archiveIsValid) {
        $downloadPath = "$uvArchivePath.download"
        if (Test-Path -LiteralPath $downloadPath -PathType Leaf) {
            Remove-Item -LiteralPath $downloadPath -Force
        }
        Invoke-WebRequest -Uri $uvArchiveUrl -OutFile $downloadPath
        $downloadHash = (Get-FileHash -LiteralPath $downloadPath -Algorithm SHA256).
            Hash.ToLowerInvariant()
        if ($downloadHash -ne $uvArchiveSha256) {
            throw "uv archive checksum mismatch: expected $uvArchiveSha256, got $downloadHash"
        }
        Move-Item -LiteralPath $downloadPath -Destination $uvArchivePath -Force
    }
    Expand-Archive -LiteralPath $uvArchivePath -DestinationPath $uvRoot -Force
}

$env:UV_CACHE_DIR = $uvCacheRoot
$env:UV_PYTHON_INSTALL_DIR = $pythonRoot
$env:UV_PYTHON_NO_REGISTRY = '1'
$env:UV_PYTHON_INSTALL_BIN = '0'
$env:UV_NO_MODIFY_PATH = '1'

& $uvExe --version
& $uvExe python install 3.12.13 --managed-python --install-dir $pythonRoot --no-bin
if ($LASTEXITCODE -ne 0) {
    throw 'Project-local CPython installation failed.'
}

if (-not $SkipSync) {
    & $uvExe sync --extra windows --extra dev --extra build
    if ($LASTEXITCODE -ne 0) {
        throw 'Project dependency synchronization failed.'
    }
}

$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not $SkipSync -and -not (Test-Path -LiteralPath $pythonExe -PathType Leaf)) {
    throw "Project virtual environment was not created: $pythonExe"
}

Write-Output "uv=$uvExe"
Write-Output "python_install_root=$pythonRoot"
if (-not $SkipSync) {
    & $pythonExe --version
    Write-Output "venv=$pythonExe"
}
