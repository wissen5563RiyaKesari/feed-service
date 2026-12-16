param(
    [string] $Pack = (Join-Path $PSScriptRoot '..\..\sentinel-pack')
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$scratch = Join-Path $root '.phase0-test'
if (Test-Path -LiteralPath $scratch) {
    throw "Refusing to overwrite existing test directory: $scratch"
}
New-Item -ItemType Directory -Path $scratch | Out-Null

function Assert-True([bool] $Condition, [string] $Message) {
    if (-not $Condition) { throw $Message }
}

function Test-Attributes([string] $Path) {
    $lines = @(Get-Content -LiteralPath $Path)
    return (($lines -ccontains '* text=auto eol=lf') -and
        ($lines -ccontains 'src/test/resources/pack/** -text') -and
        ($lines -ccontains 'src/main/resources/contract/*.json -text'))
}

function Get-Hash([string] $Path) {
    return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash
}

function Invoke-Doctor([string] $PackPath, [string] $Name) {
    $stdout = Join-Path $scratch "$Name.out"
    $stderr = Join-Path $scratch "$Name.err"
    $doctor = Join-Path $PSScriptRoot 'doctor.ps1'
    $arguments = @('-NoProfile', '-File', "`"$doctor`"", '-Pack', "`"$PackPath`"")
    $process = Start-Process -FilePath 'powershell.exe' -ArgumentList $arguments -Wait -PassThru `
        -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    return @{
        ExitCode = $process.ExitCode
        Output = (Get-Content -LiteralPath $stdout -Raw) + (Get-Content -LiteralPath $stderr -Raw)
    }
}

try {
    $attributes = Join-Path $root '.gitattributes'
    Assert-True (Test-Attributes $attributes) 'Missing required attribute rules.'
    $created = (Get-Item -Force -LiteralPath $attributes).CreationTimeUtc
    foreach ($file in @('.editorconfig', '.gitignore', 'pom.xml', 'scripts\doctor.ps1', 'scripts\mvn.ps1')) {
        Assert-True ((Get-Item -Force -LiteralPath (Join-Path $root $file)).CreationTimeUtc -ge $created) `
            "Implementation file predates .gitattributes: $file"
    }
    $badAttributes = Join-Path $scratch 'bad.gitattributes'
    [IO.File]::WriteAllText($badAttributes, "* text=auto eol=lf`n")
    Assert-True (-not (Test-Attributes $badAttributes)) 'Missing data rules were not detected.'
    Write-Output 'V0.1: attribute rules and negative case passed.'

    $files = @(
        'contract\sentinel-envelope-v1.0.schema.json',
        'contract\field_dictionary.csv',
        'contract\validation_rules.csv',
        'kafka\sentinel.feed.sign.jsonl',
        'kafka\sentinel.feed.alert.jsonl',
        'kafka\sentinel.feed.breach.jsonl',
        'expected\expected_outcomes.csv'
    )
    foreach ($file in $files) {
        $source = Join-Path $Pack $file
        $copy = Join-Path (Join-Path $root 'src\test\resources\pack') $file
        Assert-True ((Get-Hash $source) -eq (Get-Hash $copy)) "Fixture differs: $file"
    }
    $schema = Join-Path $root 'src\main\resources\contract\sentinel-envelope-v1.0.schema.json'
    Assert-True ((Get-Hash (Join-Path $Pack $files[0])) -eq (Get-Hash $schema)) 'Main schema differs.'
    $mutated = Join-Path $scratch 'mutated.csv'
    Copy-Item -LiteralPath (Join-Path $Pack $files[6]) -Destination $mutated
    $stream = [IO.File]::Open($mutated, [IO.FileMode]::Append)
    try { $stream.WriteByte(0) } finally { $stream.Dispose() }
    Assert-True ((Get-Hash $mutated) -ne (Get-Hash (Join-Path $Pack $files[6]))) `
        'Changed fixture was not detected.'
    Write-Output 'V0.2: 8 SHA-256 comparisons and negative case passed.'

    $valid = Invoke-Doctor $Pack 'valid'
    Assert-True ($valid.ExitCode -eq 0) "Doctor failed: $($valid.Output)"
    Assert-True ($valid.Output -match '(?m)^(openjdk|java) (?:1[7-9]|[2-9][0-9])' -and
        $valid.Output -match '(?m)^Apache Maven [0-9]') `
        "Doctor did not report Java and Maven versions: $($valid.Output)"
    $missing = Join-Path $scratch 'missing-pack'
    $invalid = Invoke-Doctor $missing 'invalid'
    Assert-True ($invalid.ExitCode -ne 0 -and $invalid.Output.Contains($missing)) `
        "Doctor did not report a missing pack: $($invalid.Output)"
    Write-Output 'V0.3: doctor success and missing-pack rejection passed.'
}
finally {
    Remove-Item -LiteralPath $scratch -Recurse -Force
}
