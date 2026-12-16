param([string] $Pack)

$ErrorActionPreference = 'Stop'
if ($PSBoundParameters.ContainsKey('Pack')) {
    if (-not (Test-Path -LiteralPath $Pack -PathType Container)) {
        throw "Pack directory not found: $Pack"
    }
    $schema = Join-Path $Pack 'contract\sentinel-envelope-v1.0.schema.json'
    if (-not (Test-Path -LiteralPath $schema -PathType Leaf)) {
        throw "Pack schema not found: $schema"
    }
}

$java = Get-Command 'java.exe' -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1 -ExpandProperty Source
if (-not $java) {
    throw 'Java not found on PATH.'
}
$version = & $java --version
if ($LASTEXITCODE -ne 0 -or $version[0] -notmatch '^(?:openjdk|java) (\d+)') {
    throw "Cannot determine Java version from: $java"
}
if ([int]$Matches[1] -lt 17) {
    throw "Java 17 or newer required: $($version[0])"
}
$version | Write-Output

$wrapper = Join-Path $PSScriptRoot 'mvn.ps1'
& powershell.exe -NoProfile -File $wrapper -version
if ($LASTEXITCODE -ne 0) {
    throw "Maven check failed with exit code $LASTEXITCODE."
}
if ($PSBoundParameters.ContainsKey('Pack')) {
    Write-Output "Pack: $Pack"
}
