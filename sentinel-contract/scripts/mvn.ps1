$ErrorActionPreference = 'Stop'

$maven = Get-Command 'mvn.cmd' -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1 -ExpandProperty Source
if (-not $maven) {
    $maven = Get-ChildItem 'C:\Program Files\JetBrains\IntelliJ IDEA*\plugins\maven-plugin\lib\maven3\bin\mvn.cmd' -File -ErrorAction SilentlyContinue |
        Sort-Object FullName -Descending | Select-Object -First 1 -ExpandProperty FullName
}
if (-not $maven -and $env:SENTINEL_MVN) {
    if (-not (Test-Path -LiteralPath $env:SENTINEL_MVN -PathType Leaf)) {
        throw "SENTINEL_MVN does not name a Maven executable: $env:SENTINEL_MVN"
    }
    $maven = $env:SENTINEL_MVN
}
if (-not $maven) {
    throw 'Maven not found. Put mvn.cmd on PATH or set SENTINEL_MVN.'
}

$java = Get-Command 'java.exe' -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1 -ExpandProperty Source
if (-not $java) {
    throw 'Java not found on PATH.'
}
$javaHome = Split-Path -Parent (Split-Path -Parent $java)
if (-not (Test-Path -LiteralPath (Join-Path $javaHome 'bin\javac.exe') -PathType Leaf)) {
    throw "Java on PATH is not a JDK: $java"
}

$previousJavaHome = $env:JAVA_HOME
try {
    $env:JAVA_HOME = $javaHome
    & $maven @args
    exit $LASTEXITCODE
}
finally {
    $env:JAVA_HOME = $previousJavaHome
}
