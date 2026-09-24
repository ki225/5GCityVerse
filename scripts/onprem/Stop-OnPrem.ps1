param(
    [string]$StateFile = ".tmp\onprem\runtime.json",
    [switch]$KeepState
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot = Resolve-Path (Join-Path $ScriptDir "..\..")
if (-not [System.IO.Path]::IsPathRooted($StateFile)) {
    $StateFile = Join-Path $RepoRoot $StateFile
}

function Get-DescendantProcessIds {
    param([int]$ParentId)
    $children = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$ParentId" -ErrorAction SilentlyContinue)
    $ids = @()
    foreach ($child in $children) {
        $ids += [int]$child.ProcessId
        $ids += Get-DescendantProcessIds -ParentId ([int]$child.ProcessId)
    }
    return $ids
}

function Test-OwnedProcess {
    param([int]$ProcessId, $StartedAt, [long]$StartedAtTicksUtc)
    if (-not $StartedAt -and -not $StartedAtTicksUtc) {
        return $false
    }
    try {
        $process = Get-Process -Id $ProcessId -ErrorAction Stop
        $actual = $process.StartTime.ToUniversalTime()
        if ($StartedAtTicksUtc -gt 0) {
            $expected = [datetime]::new($StartedAtTicksUtc, [System.DateTimeKind]::Utc)
        }
        else {
            $expected = [datetime]::Parse($StartedAt, $null, [System.Globalization.DateTimeStyles]::RoundtripKind).ToUniversalTime()
        }
        return ([math]::Abs(($actual - $expected).TotalSeconds) -lt 2)
    }
    catch {
        return $false
    }
}

function Get-OptionalLong {
    param($Object, [string]$Name)
    $property = $Object.PSObject.Properties[$Name]
    if ($null -eq $property -or $null -eq $property.Value) {
        return 0
    }
    return [long]$property.Value
}

if (-not (Test-Path -LiteralPath $StateFile)) {
    Write-Host "No on-prem runtime state file found at $StateFile"
    exit 0
}

$state = Get-Content -LiteralPath $StateFile -Raw | ConvertFrom-Json
$targets = @()
if ($null -ne $state.frontend.pid) {
    $targets += [pscustomobject]@{ Name = "frontend"; Pid = [int]$state.frontend.pid; StartedAt = $state.frontend.startedAt; StartedAtTicksUtc = Get-OptionalLong -Object $state.frontend -Name "startedAtTicksUtc" }
}
if ($null -ne $state.backend.pid) {
    $targets += [pscustomobject]@{ Name = "backend"; Pid = [int]$state.backend.pid; StartedAt = $state.backend.startedAt; StartedAtTicksUtc = Get-OptionalLong -Object $state.backend -Name "startedAtTicksUtc" }
}

foreach ($target in $targets) {
    if (-not (Test-OwnedProcess -ProcessId $target.Pid -StartedAt $target.StartedAt -StartedAtTicksUtc $target.StartedAtTicksUtc)) {
        Write-Host ("Skipping " + $target.Name + " PID " + $target.Pid + " because it is not the recorded process.")
        continue
    }
    $descendants = @(Get-DescendantProcessIds -ParentId $target.Pid | Select-Object -Unique)
    foreach ($childPid in ($descendants | Sort-Object -Descending)) {
        try {
            Stop-Process -Id $childPid -Force -ErrorAction Stop
            Write-Host ("Stopped child PID " + $childPid + " for " + $target.Name)
        }
        catch {
            Write-Host ("Child PID " + $childPid + " already stopped or could not be stopped.")
        }
    }
    try {
        Stop-Process -Id $target.Pid -Force -ErrorAction Stop
        Write-Host ("Stopped " + $target.Name + " PID " + $target.Pid)
    }
    catch {
        Write-Host ($target.Name + " PID " + $target.Pid + " already stopped or could not be stopped.")
    }
}

if (-not $KeepState) {
    Remove-Item -LiteralPath $StateFile -Force
    Write-Host ("Removed state file " + $StateFile)
}
