[CmdletBinding()]
param(
    [string] $RepoRoot = (Join-Path $PSScriptRoot '..')
)

$ErrorActionPreference = 'Stop'
$resolvedRoot = $null

try {
    $resolvedRoot = (Resolve-Path -LiteralPath $RepoRoot -ErrorAction Stop).Path
} catch {
    Write-Error "Repository root does not exist: $RepoRoot" -ErrorAction Continue
    exit 2
}

if (-not (Test-Path -LiteralPath $resolvedRoot -PathType Container)) {
    Write-Error "Repository root is not a directory: $resolvedRoot" -ErrorAction Continue
    exit 2
}

Write-Output "Repository root: $resolvedRoot"

$tools = @(
    @{ Name = 'Java'; Command = 'java' },
    @{ Name = 'Maven'; Command = 'mvn' },
    @{ Name = 'Python 3 launcher'; Command = 'py' },
    @{ Name = 'Docker'; Command = 'docker' },
    @{ Name = 'Git'; Command = 'git' }
)

foreach ($tool in $tools) {
    $command = Get-Command -Name $tool.Command -ErrorAction SilentlyContinue
    if ($command) {
        Write-Output ("{0}: available ({1})" -f $tool.Name, $command.Source)
    } else {
        Write-Output ("{0}: missing" -f $tool.Name)
    }
}

$targetPorts = @(9092, 8085, 1521, 1025, 8025)
if (Get-Command -Name 'Get-NetTCPConnection' -ErrorAction SilentlyContinue) {
    $listeners = @(
        Get-NetTCPConnection -State Listen -ErrorAction Stop |
            Where-Object { $targetPorts -contains [int]$_.LocalPort } |
            Sort-Object LocalPort, OwningProcess
    )

    if ($listeners.Count -eq 0) {
        Write-Output ("Target ports: no conflicts ({0})" -f ($targetPorts -join ', '))
    } else {
        foreach ($listener in $listeners) {
            Write-Output ("Target port conflict: {0} (PID {1})" -f $listener.LocalPort, $listener.OwningProcess)
        }
    }
} else {
    Write-Output 'Target ports: listener probe unavailable (Get-NetTCPConnection is missing)'
}
