[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$')]
    [string]$ReleaseId,
    [string]$RuntimeArchive,
    [string]$VendorDirectory,
    [string]$OutputDirectory
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path -LiteralPath (Split-Path -Parent $PSScriptRoot)).Path
$pythonExe = Join-Path $repoRoot '.venv\Scripts\python.exe'
$uvExe = Join-Path $repoRoot '.toolchain\uv\uv.exe'
$requirementsLock = Join-Path $repoRoot 'requirements-cluster.lock'
$buildRoot = Join-Path $repoRoot 'build\cluster'
$distRoot = Join-Path $repoRoot 'dist\cluster'

function Get-Sha256Hex {
    param(
        [Parameter(Mandatory = $true)]
        [string]$LiteralPath
    )

    $stream = [IO.File]::OpenRead($LiteralPath)
    try {
        $hasher = [Security.Cryptography.SHA256]::Create()
        try {
            $bytes = $hasher.ComputeHash($stream)
            return [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
        }
        finally {
            $hasher.Dispose()
        }
    }
    finally {
        $stream.Dispose()
    }
}

if (-not $RuntimeArchive) {
    $RuntimeArchive = Join-Path $repoRoot (
        'runtime\cluster\cpython-3.12.13+20260718-' +
        'x86_64-unknown-linux-gnu-install_only_stripped.tar.gz'
    )
}
if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $distRoot $ReleaseId
}

foreach ($required in @($pythonExe, $uvExe, $requirementsLock, $RuntimeArchive)) {
    if (-not (Test-Path -LiteralPath $required)) {
        throw "Missing cluster build input: $required"
    }
}
if ($VendorDirectory -and -not (Test-Path -LiteralPath $VendorDirectory -PathType Container)) {
    throw "Missing supplied cluster vendor directory: $VendorDirectory"
}

$outputPath = [IO.Path]::GetFullPath($OutputDirectory)
$archivePath = "$outputPath.tar.gz"
$metadataPath = "$outputPath.deployment.json"
foreach ($candidate in @($outputPath, $archivePath, $metadataPath)) {
    if (Test-Path -LiteralPath $candidate) {
        throw "Refusing to overwrite existing release artifact: $candidate"
    }
}

New-Item -ItemType Directory -Path $buildRoot -Force | Out-Null
New-Item -ItemType Directory -Path $distRoot -Force | Out-Null
$temporary = Join-Path $buildRoot ("prepare-" + [guid]::NewGuid().ToString('N'))
$temporaryPath = [IO.Path]::GetFullPath($temporary)
$buildRootPath = [IO.Path]::GetFullPath($buildRoot)
if (-not $temporaryPath.StartsWith($buildRootPath + [IO.Path]::DirectorySeparatorChar)) {
    throw 'Temporary cluster build path escaped the repository build directory.'
}

try {
    $resolvedVendor = $VendorDirectory
    if (-not $resolvedVendor) {
        $resolvedVendor = Join-Path $temporaryPath 'vendor'
        $env:UV_CACHE_DIR = Join-Path $repoRoot '.uv-cache'
        & $uvExe pip install `
            --require-hashes `
            --only-binary ':all:' `
            --python-platform x86_64-unknown-linux-gnu `
            --python-version 3.12 `
            --target $resolvedVendor `
            --requirements $requirementsLock
        if ($LASTEXITCODE -ne 0) {
            throw 'Hash-locked Linux dependency assembly failed.'
        }
    }

    $packageRoot = Join-Path $temporaryPath 'app\slurm_dashboard'
    New-Item -ItemType Directory -Path $packageRoot -Force | Out-Null
    Copy-Item -LiteralPath (Join-Path $repoRoot 'src\slurm_dashboard\__init__.py') `
        -Destination $packageRoot
    Copy-Item -LiteralPath (Join-Path $repoRoot 'src\slurm_dashboard\py.typed') `
        -Destination $packageRoot
    foreach ($package in @('shared', 'cluster_agent')) {
        Copy-Item -LiteralPath (Join-Path $repoRoot "src\slurm_dashboard\$package") `
            -Destination $packageRoot -Recurse
    }
    Get-ChildItem -LiteralPath (Join-Path $temporaryPath 'app') -Recurse -Directory `
        -Filter '__pycache__' |
        Sort-Object { $_.FullName.Length } -Descending |
        Remove-Item -Recurse -Force
    Get-ChildItem -LiteralPath (Join-Path $temporaryPath 'app') -Recurse -File `
        | Where-Object { $_.Extension -in @('.pyc', '.pyo') } |
        Remove-Item -Force
    $preparedEntrypoint = Join-Path $packageRoot 'cluster_agent\cli.py'
    if (-not (Test-Path -LiteralPath $preparedEntrypoint -PathType Leaf)) {
        throw "Prepared Agent entrypoint is missing: $preparedEntrypoint"
    }

    & $pythonExe (Join-Path $repoRoot 'scripts\cluster\assemble_offline_bundle.py') `
        --app (Join-Path $temporaryPath 'app') `
        --vendor $resolvedVendor `
        --python-runtime $RuntimeArchive `
        --launcher (Join-Path $repoRoot 'packaging\cluster\slurm-dashboard-agent') `
        --verifier (Join-Path $repoRoot 'scripts\cluster\verify_bundle_manifest.py') `
        --release-id $ReleaseId `
        --output $outputPath
    if ($LASTEXITCODE -ne 0) { throw 'Cluster bundle assembly failed.' }
    $bundledEntrypoint = Join-Path $outputPath 'app\slurm_dashboard\cluster_agent\cli.py'
    if (-not (Test-Path -LiteralPath $bundledEntrypoint -PathType Leaf)) {
        throw "Bundled Agent entrypoint is missing: $bundledEntrypoint"
    }

    & $pythonExe (Join-Path $repoRoot 'scripts\cluster\create_bundle_manifest.py') `
        --root $outputPath
    if ($LASTEXITCODE -ne 0) { throw 'Cluster bundle manifest creation failed.' }
    & $pythonExe (Join-Path $repoRoot 'scripts\cluster\verify_bundle_manifest.py') `
        --root $outputPath
    if ($LASTEXITCODE -ne 0) { throw 'Cluster bundle manifest verification failed.' }
    & $pythonExe (Join-Path $repoRoot 'scripts\cluster\package_bundle_archive.py') `
        --root $outputPath `
        --output $archivePath
    if ($LASTEXITCODE -ne 0) { throw 'Cluster bundle archive creation failed.' }

    $manifestHash = Get-Sha256Hex -LiteralPath (Join-Path $outputPath 'manifest.json')
    $archiveHash = Get-Sha256Hex -LiteralPath $archivePath
    $metadata = [ordered]@{
        format = 'slurm-dashboard-local-deployment-v1'
        release_id = $ReleaseId
        manifest_sha256 = $manifestHash
        archive_sha256 = $archiveHash
        archive = [IO.Path]::GetFileName($archivePath)
        bundle_directory = [IO.Path]::GetFileName($outputPath)
    }
    $metadata | ConvertTo-Json | Set-Content -LiteralPath $metadataPath -Encoding utf8
    Write-Output ($metadata | ConvertTo-Json -Compress)
}
finally {
    if (
        (Test-Path -LiteralPath $temporaryPath) -and
        $temporaryPath.StartsWith($buildRootPath + [IO.Path]::DirectorySeparatorChar)
    ) {
        Remove-Item -LiteralPath $temporaryPath -Recurse -Force
    }
}
