param(
    [string]$EnvFile = ".env",
    [string]$BackendHost = "127.0.0.1",
    [int]$BackendPort = 8000,
    [string]$FrontendHost = "127.0.0.1",
    [int]$FrontendPort = 5173,
    [switch]$UseLocalKubernetes,
    [string]$Kubeconfig = ".cache\onprem\kubeconfig",
    [string]$KubeContext = "kind-5gcityverse-onprem",
    [string]$KubectlPath = ".tools\kubectl-1.34.0\kubectl.exe",
    [string]$KubeNamespace = "free5gc",
    [string]$BackendCommand,
    [string]$FrontendCommand,
    [string]$StateFile = ".tmp\onprem\runtime.json",
    [switch]$UseExistingBackend,
    [switch]$PreflightOnly,
    [switch]$Force,
    [int]$ReadinessTimeoutSeconds = 30
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot = Resolve-Path (Join-Path $ScriptDir "..\..")
$StateDir = Join-Path $RepoRoot ".tmp\onprem"
$LogDir = Join-Path $StateDir "logs"
if (-not [System.IO.Path]::IsPathRooted($StateFile)) {
    $StateFile = Join-Path $RepoRoot $StateFile
}

function Read-Dotenv {
    param([string]$Path)
    $result = [ordered]@{}
    if (-not (Test-Path -LiteralPath $Path)) {
        return $result
    }
    foreach ($line in Get-Content -LiteralPath $Path) {
        $trimmed = $line.Trim()
        if ($trimmed.Length -eq 0 -or $trimmed.StartsWith("#")) {
            continue
        }
        $match = [regex]::Match($trimmed, '^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$')
        if (-not $match.Success) {
            continue
        }
        $name = $match.Groups[1].Value
        $value = $match.Groups[2].Value.Trim()
        if (($value.StartsWith('"') -and $value.EndsWith('"')) -or ($value.StartsWith("'") -and $value.EndsWith("'"))) {
            $value = $value.Substring(1, $value.Length - 2)
        }
        $result[$name] = $value
    }
    return $result
}

function Test-PortFree {
    param([string]$HostName, [int]$Port)
    $listener = $null
    try {
        $address = [System.Net.IPAddress]::Parse($HostName)
        $listener = [System.Net.Sockets.TcpListener]::new($address, $Port)
        $listener.Start()
        return $true
    }
    catch {
        return $false
    }
    finally {
        if ($null -ne $listener) {
            $listener.Stop()
        }
    }
}

function Get-PowerShellStartSpec {
    $command = Get-Command pwsh -ErrorAction SilentlyContinue
    if ($command) {
        return @{
            File = $command.Source
            Args = @("-NoProfile", "-Command")
        }
    }
    return @{
        File = (Get-Command powershell.exe -ErrorAction Stop).Source
        Args = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-Command")
    }
}

function Get-ProcessStartIso {
    param([int]$ProcessId)
    try {
        return (Get-Process -Id $ProcessId -ErrorAction Stop).StartTime.ToUniversalTime().ToString("o")
    }
    catch {
        return $null
    }
}

function Get-ProcessStartTicksUtc {
    param([int]$ProcessId)
    try {
        return (Get-Process -Id $ProcessId -ErrorAction Stop).StartTime.ToUniversalTime().Ticks
    }
    catch {
        return $null
    }
}

function Set-ProcessEnv {
    param([hashtable]$Values)
    foreach ($key in $Values.Keys) {
        [Environment]::SetEnvironmentVariable([string]$key, [string]$Values[$key], "Process")
    }
}

function Clear-ProcessEnv {
    param([string[]]$Names)
    foreach ($name in $Names) {
        [Environment]::SetEnvironmentVariable($name, $null, "Process")
    }
}

function Resolve-RepoPathString {
    param([string]$Path)
    if ([System.IO.Path]::IsPathRooted($Path)) {
        return $Path
    }
    return [string](Join-Path $RepoRoot $Path)
}

function Resolve-RequiredPath {
    param(
        [string]$Name,
        [string]$Path
    )
    $candidate = Resolve-RepoPathString -Path $Path
    if (-not (Test-Path -LiteralPath $candidate)) {
        throw "$Name not found at $candidate. Local Kubernetes launch is fail-closed; create the local runtime artifact or omit -UseLocalKubernetes."
    }
    return [string](Resolve-Path -LiteralPath $candidate)
}

function Test-AllowedLocalKubeContext {
    param([string]$Context)
    return $Context -eq "kind-5gcityverse-onprem"
}

function Restore-ProcessEnv {
    param([hashtable]$Original)
    foreach ($key in $Original.Keys) {
        [Environment]::SetEnvironmentVariable([string]$key, $Original[$key], "Process")
    }
}

function Wait-HttpReady {
    param(
        [string]$Name,
        [string]$Url,
        [int]$TimeoutSeconds
    )
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $lastError = $null
    do {
        try {
            $response = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 2
            if ([int]$response.StatusCode -ge 200 -and [int]$response.StatusCode -lt 400) {
                return
            }
            $lastError = "HTTP " + [int]$response.StatusCode
        }
        catch {
            $lastError = $_.Exception.Message
        }
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $deadline)
    throw "$Name readiness failed for $Url after ${TimeoutSeconds}s. Last error: $lastError"
}

function Stop-ManagedProcessTree {
    param($Process)
    if ($null -eq $Process) {
        return
    }
    try {
        $descendants = @(Get-DescendantProcessIds -ParentId $Process.Id | Select-Object -Unique)
        foreach ($childPid in ($descendants | Sort-Object -Descending)) {
            Stop-Process -Id ([int]$childPid) -Force -ErrorAction SilentlyContinue
        }
        Stop-Process -Id $Process.Id -Force -ErrorAction SilentlyContinue
    }
    catch {
    }
}

function Get-DescendantProcessIds {
    param([int]$ParentId)
    $children = @(Get-CimInstance Win32_Process -Filter ("ParentProcessId=" + $ParentId) -ErrorAction SilentlyContinue)
    $ids = @()
    foreach ($child in $children) {
        $ids += [int]$child.ProcessId
        $ids += Get-DescendantProcessIds -ParentId ([int]$child.ProcessId)
    }
    return $ids
}

function Get-ListenerProcess {
    param([string]$HostName, [int]$Port)
    try {
        $connection = Get-NetTCPConnection -LocalAddress $HostName -LocalPort $Port -State Listen -ErrorAction Stop | Select-Object -First 1
        if ($null -eq $connection) {
            return $null
        }
        return Get-Process -Id ([int]$connection.OwningProcess) -ErrorAction Stop
    }
    catch {
        return $null
    }
}

function Test-ProcessAlive {
    param($Process)
    if ($null -eq $Process) {
        return $false
    }
    try {
        Get-Process -Id $Process.Id -ErrorAction Stop | Out-Null
        return $true
    }
    catch {
        return $false
    }
}

function New-RuntimeState {
    param(
        $BackendProcess,
        $FrontendProcess,
        [string]$Status
    )
    return [ordered]@{
        repoRoot = [string]$RepoRoot
        startedAt = (Get-Date).ToUniversalTime().ToString("o")
        status = $Status
        backend = [ordered]@{
            pid = $(if ($BackendProcess) { $BackendProcess.Id } else { $null })
            startedAt = $(if ($BackendProcess) { Get-ProcessStartIso -ProcessId $BackendProcess.Id } else { $null })
            startedAtTicksUtc = $(if ($BackendProcess) { Get-ProcessStartTicksUtc -ProcessId $BackendProcess.Id } else { $null })
            url = "http://${BackendHost}:${BackendPort}"
            healthUrl = "http://${BackendHost}:${BackendPort}/health"
            command = $(if ($BackendProcess) { $BackendCommand } else { "external backend; not managed by launcher" })
            stdout = $backendOut
            stderr = $backendErr
        }
        frontend = [ordered]@{
            pid = $(if ($FrontendProcess) { $FrontendProcess.Id } else { $null })
            startedAt = $(if ($FrontendProcess) { Get-ProcessStartIso -ProcessId $FrontendProcess.Id } else { $null })
            startedAtTicksUtc = $(if ($FrontendProcess) { Get-ProcessStartTicksUtc -ProcessId $FrontendProcess.Id } else { $null })
            url = "http://${FrontendHost}:${FrontendPort}"
            command = $FrontendCommand
            runtimeProfile = "onprem"
            stdout = $frontendOut
            stderr = $frontendErr
        }
    }
}

function Write-RuntimeState {
    param([hashtable]$State)
    $stateDirectory = Split-Path -Parent $StateFile
    New-Item -ItemType Directory -Force -Path $stateDirectory | Out-Null
    $State | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $StateFile -Encoding UTF8
}

Push-Location $RepoRoot
try {
    $resolvedEnvFile = Join-Path $RepoRoot $EnvFile
    if ([System.IO.Path]::IsPathRooted($EnvFile)) {
        $resolvedEnvFile = $EnvFile
    }
    $envValues = Read-Dotenv -Path $resolvedEnvFile
    if ($UseLocalKubernetes -and $UseExistingBackend) {
        throw "-UseLocalKubernetes requires launcher-managed backend startup so CITYVERSE_KUBECONFIG/CITYVERSE_KUBE_CONTEXT can be injected. Stop the existing backend first, then restart without -UseExistingBackend."
    }
    $resolvedKubeconfig = $null
    $resolvedKubectl = $null
    $localKubernetesCheck = [ordered]@{
        enabled = [bool]$UseLocalKubernetes
        kubeconfig = $null
        kubectl = $null
        context = $KubeContext
        namespace = $KubeNamespace
        contextAllowed = $null
        reachable = $null
        message = "disabled"
    }
    if ($UseLocalKubernetes) {
        $localKubernetesCheck.contextAllowed = Test-AllowedLocalKubeContext -Context $KubeContext
        if (-not $localKubernetesCheck.contextAllowed) {
            throw "Refusing Kubernetes context '$KubeContext'. On-prem local runtime requires kind-5gcityverse-onprem."
        }
        $resolvedKubeconfig = Resolve-RequiredPath -Name "Kubeconfig" -Path $Kubeconfig
        $resolvedKubectl = Resolve-RequiredPath -Name "kubectl" -Path $KubectlPath
        $localKubernetesCheck.kubeconfig = $resolvedKubeconfig
        $localKubernetesCheck.kubectl = $resolvedKubectl
        $kubectlOutput = & $resolvedKubectl --kubeconfig $resolvedKubeconfig --context $KubeContext --request-timeout=5s get namespace $KubeNamespace -o name 2>&1
        if ($LASTEXITCODE -eq 0) {
            $localKubernetesCheck.reachable = $true
            $localKubernetesCheck.message = "namespace available"
        }
        else {
            $localKubernetesCheck.reachable = $false
            $localKubernetesCheck.message = ([string]($kubectlOutput -join " "))
        }
    }
    $missing = @()
    if (-not $envValues.Contains("GOOGLE_AI_STUDIO_API_KEY") -or [string]::IsNullOrWhiteSpace([string]$envValues["GOOGLE_AI_STUDIO_API_KEY"])) {
        $missing += "GOOGLE_AI_STUDIO_API_KEY"
    }
    if (-not $envValues.Contains("GEMINI_MODEL") -or [string]::IsNullOrWhiteSpace([string]$envValues["GEMINI_MODEL"])) {
        $envValues["GEMINI_MODEL"] = "gemini-3.6-flash"
    }
    if (-not $BackendCommand) {
        if ($envValues.Contains("ONPREM_BACKEND_COMMAND") -and -not [string]::IsNullOrWhiteSpace([string]$envValues["ONPREM_BACKEND_COMMAND"])) {
            $BackendCommand = [string]$envValues["ONPREM_BACKEND_COMMAND"]
        }
        else {
            $BackendCommand = "python backend/onprem_server.py"
        }
    }
    if (-not $FrontendCommand) {
        if ($envValues.Contains("ONPREM_FRONTEND_COMMAND") -and -not [string]::IsNullOrWhiteSpace([string]$envValues["ONPREM_FRONTEND_COMMAND"])) {
            $FrontendCommand = [string]$envValues["ONPREM_FRONTEND_COMMAND"]
        }
        else {
            $FrontendCommand = "npm run dev -- --host $FrontendHost --port $FrontendPort"
        }
    }

    $preflight = [ordered]@{
        envFile = $resolvedEnvFile
        requiredSecretNames = @("GOOGLE_AI_STUDIO_API_KEY")
        missingSecretNames = $missing
        backendUrl = "http://${BackendHost}:${BackendPort}"
        backendHealthUrl = "http://${BackendHost}:${BackendPort}/health"
        frontendUrl = "http://${FrontendHost}:${FrontendPort}"
        backendMode = $(if ($UseExistingBackend) { "existing" } else { "managed" })
        backendCommand = $BackendCommand
        frontendCommand = $FrontendCommand
        backendPortFree = Test-PortFree -HostName $BackendHost -Port $BackendPort
        frontendPortFree = Test-PortFree -HostName $FrontendHost -Port $FrontendPort
        npmAvailable = [bool](Get-Command npm -ErrorAction SilentlyContinue)
        pythonAvailable = [bool](Get-Command python -ErrorAction SilentlyContinue)
        localKubernetes = $localKubernetesCheck
    }

    if ($preflight.missingSecretNames.Count -gt 0) {
        Write-Host ("Missing required secret names: " + ($preflight.missingSecretNames -join ", "))
    }
    else {
        Write-Host "Required backend secret names present: GOOGLE_AI_STUDIO_API_KEY"
    }
    Write-Host ("Backend:  " + $preflight.backendUrl)
    Write-Host ("Frontend: " + $preflight.frontendUrl)
    Write-Host ("Backend mode: " + $preflight.backendMode)
    Write-Host ("Backend port free:  " + $preflight.backendPortFree)
    Write-Host ("Frontend port free: " + $preflight.frontendPortFree)
    Write-Host ("npm available:    " + $preflight.npmAvailable)
    Write-Host ("python available: " + $preflight.pythonAvailable)
    Write-Host ("Local Kubernetes: " + $preflight.localKubernetes.enabled)
    if ($preflight.localKubernetes.enabled) {
        Write-Host ("Kubernetes context: " + $preflight.localKubernetes.context)
        Write-Host ("Kubernetes namespace: " + $preflight.localKubernetes.namespace)
        Write-Host ("Kubernetes reachable: " + $preflight.localKubernetes.reachable)
    }

    if ($PreflightOnly) {
        if ($preflight.missingSecretNames.Count -gt 0 -or ((-not $UseExistingBackend) -and (-not $preflight.backendPortFree)) -or -not $preflight.frontendPortFree -or -not $preflight.npmAvailable -or ((-not $UseExistingBackend) -and (-not $preflight.pythonAvailable)) -or ($UseLocalKubernetes -and (-not $preflight.localKubernetes.reachable))) {
            exit 1
        }
        exit 0
    }

    if ($preflight.missingSecretNames.Count -gt 0) {
        throw ("Missing required secret names: " + ($preflight.missingSecretNames -join ", "))
    }
    if ((-not $UseExistingBackend) -and (-not $preflight.backendPortFree)) {
        throw "Backend port ${BackendHost}:${BackendPort} is not free."
    }
    if (-not $preflight.frontendPortFree) {
        throw "Frontend port ${FrontendHost}:${FrontendPort} is not free."
    }
    if (-not $preflight.npmAvailable) {
        throw "npm is required for the frontend launcher."
    }
    if ((-not $UseExistingBackend) -and (-not $preflight.pythonAvailable)) {
        throw "python is required for the backend launcher."
    }
    if ($UseLocalKubernetes -and (-not $preflight.localKubernetes.reachable)) {
        throw ("Local Kubernetes preflight failed for context " + $KubeContext + " namespace " + $KubeNamespace + ": " + $preflight.localKubernetes.message)
    }

    New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
    if (Test-Path -LiteralPath $StateFile) {
        if (-not $Force) {
            throw "State file already exists at $StateFile. Run scripts/onprem/Stop-OnPrem.ps1 first, or pass -Force after verifying it is stale."
        }
        Remove-Item -LiteralPath $StateFile -Force
    }

    $managedNames = @([string[]]$envValues.Keys) + @(
        "GEMINI_API_KEY",
        "CITYVERSE_HOST",
        "CITYVERSE_PORT",
        "CITYVERSE_CORS_ORIGINS",
        "ONPREM_HOST",
        "ONPREM_PORT",
        "ONPREM_BACKEND_URL",
        "ONPREM_FRONTEND_URL",
        "VITE_API_URL",
        "VITE_WS_URL",
        "VITE_RUNTIME_PROFILE",
        "VITE_FREE5GC_WEBUI_URL",
        "CITYVERSE_LOCAL_KUBERNETES_ENABLED",
        "CITYVERSE_KUBECONFIG",
        "CITYVERSE_KUBE_CONTEXT",
        "CITYVERSE_KUBECTL",
        "CITYVERSE_KUBE_NAMESPACE"
    )
    $originalEnv = @{}
    foreach ($name in $managedNames | Select-Object -Unique) {
        $originalEnv[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
    }

    $ps = Get-PowerShellStartSpec
    $backendOut = Join-Path $LogDir "backend.out.log"
    $backendErr = Join-Path $LogDir "backend.err.log"
    $frontendOut = Join-Path $LogDir "frontend.out.log"
    $frontendErr = Join-Path $LogDir "frontend.err.log"

    try {
        $backendEnv = @{}
        foreach ($key in $envValues.Keys) {
            $backendEnv[$key] = $envValues[$key]
        }
        $backendEnv["GEMINI_API_KEY"] = $envValues["GOOGLE_AI_STUDIO_API_KEY"]
        $backendEnv["CITYVERSE_HOST"] = $BackendHost
        $backendEnv["CITYVERSE_PORT"] = $BackendPort
        $backendEnv["CITYVERSE_CORS_ORIGINS"] = "http://localhost:${FrontendPort},http://${FrontendHost}:${FrontendPort}"
        $backendEnv["ONPREM_HOST"] = $BackendHost
        $backendEnv["ONPREM_PORT"] = $BackendPort
        $backendEnv["ONPREM_BACKEND_URL"] = "http://${BackendHost}:${BackendPort}"
        $backendEnv["ONPREM_FRONTEND_URL"] = "http://${FrontendHost}:${FrontendPort}"
        $backendEnv["CITYVERSE_LOCAL_KUBERNETES_ENABLED"] = "false"
        if ($UseLocalKubernetes) {
            $backendEnv["CITYVERSE_LOCAL_KUBERNETES_ENABLED"] = "true"
            $backendEnv["CITYVERSE_KUBECONFIG"] = $resolvedKubeconfig
            $backendEnv["CITYVERSE_KUBE_CONTEXT"] = $KubeContext
            $backendEnv["CITYVERSE_KUBECTL"] = $resolvedKubectl
            $backendEnv["CITYVERSE_KUBE_NAMESPACE"] = $KubeNamespace
        }
        $backend = $null
        if (-not $UseExistingBackend) {
            Clear-ProcessEnv -Names $managedNames
            Set-ProcessEnv -Values $backendEnv
            $backendArgs = @($ps.Args) + @($BackendCommand)
            $backend = Start-Process -FilePath $ps.File -ArgumentList $backendArgs -WorkingDirectory $RepoRoot -WindowStyle Hidden -RedirectStandardOutput $backendOut -RedirectStandardError $backendErr -PassThru
        }
        else {
            Wait-HttpReady -Name "Backend" -Url "http://${BackendHost}:${BackendPort}/health" -TimeoutSeconds $ReadinessTimeoutSeconds
        }

        Clear-ProcessEnv -Names $managedNames
        $frontendEnv = @{
            VITE_API_URL = "http://${BackendHost}:${BackendPort}"
            VITE_WS_URL = "ws://${BackendHost}:${BackendPort}/ws"
            VITE_RUNTIME_PROFILE = "onprem"
        }
        if ($envValues.Contains("VITE_FREE5GC_WEBUI_URL")) {
            $frontendEnv["VITE_FREE5GC_WEBUI_URL"] = $envValues["VITE_FREE5GC_WEBUI_URL"]
        }
        Set-ProcessEnv -Values $frontendEnv
        $frontendArgs = @($ps.Args) + @($FrontendCommand)
        $frontend = Start-Process -FilePath $ps.File -ArgumentList $frontendArgs -WorkingDirectory (Join-Path $RepoRoot "frontend") -WindowStyle Hidden -RedirectStandardOutput $frontendOut -RedirectStandardError $frontendErr -PassThru
        Write-RuntimeState -State (New-RuntimeState -BackendProcess $backend -FrontendProcess $frontend -Status "starting")
    }
    finally {
        Restore-ProcessEnv -Original $originalEnv
    }

    Start-Sleep -Milliseconds 500
    try {
        if (-not $UseExistingBackend) {
            Wait-HttpReady -Name "Backend" -Url "http://${BackendHost}:${BackendPort}/health" -TimeoutSeconds $ReadinessTimeoutSeconds
        }
        Wait-HttpReady -Name "Frontend" -Url "http://${FrontendHost}:${FrontendPort}/" -TimeoutSeconds $ReadinessTimeoutSeconds
    }
    catch {
        $backendRecoveryProcess = $backend
        if (-not $UseExistingBackend) {
            $backendListenerProcess = Get-ListenerProcess -HostName $BackendHost -Port $BackendPort
            if ($backendListenerProcess) {
                $backendRecoveryProcess = $backendListenerProcess
            }
        }
        $frontendRecoveryProcess = $frontend
        $frontendListenerProcess = Get-ListenerProcess -HostName $FrontendHost -Port $FrontendPort
        if ($frontendListenerProcess) {
            $frontendRecoveryProcess = $frontendListenerProcess
        }
        Stop-ManagedProcessTree -Process $frontend
        Stop-ManagedProcessTree -Process $backend
        Stop-ManagedProcessTree -Process $frontendRecoveryProcess
        Stop-ManagedProcessTree -Process $backendRecoveryProcess
        Write-Host ("Readiness failed. Backend logs: " + $backendOut + " ; " + $backendErr)
        Write-Host ("Readiness failed. Frontend logs: " + $frontendOut + " ; " + $frontendErr)
        if ((Test-ProcessAlive -Process $frontendRecoveryProcess) -or (Test-ProcessAlive -Process $backendRecoveryProcess)) {
            Write-RuntimeState -State (New-RuntimeState -BackendProcess $backendRecoveryProcess -FrontendProcess $frontendRecoveryProcess -Status "readiness_failed")
            Write-Host ("Recovery state retained: " + $StateFile)
        }
        elseif (Test-Path -LiteralPath $StateFile) {
            Remove-Item -LiteralPath $StateFile -Force
        }
        throw
    }

    $backendStateProcess = $backend
    if (-not $UseExistingBackend) {
        $backendListenerProcess = Get-ListenerProcess -HostName $BackendHost -Port $BackendPort
        if ($backendListenerProcess) {
            $backendStateProcess = $backendListenerProcess
        }
    }
    $frontendStateProcess = $frontend
    $frontendListenerProcess = Get-ListenerProcess -HostName $FrontendHost -Port $FrontendPort
    if ($frontendListenerProcess) {
        $frontendStateProcess = $frontendListenerProcess
    }
    Write-RuntimeState -State (New-RuntimeState -BackendProcess $backendStateProcess -FrontendProcess $frontendStateProcess -Status "ready")

    if ($backend) {
        Write-Host ("Backend ready PID " + $backend.Id + " at http://${BackendHost}:${BackendPort}")
    }
    else {
        Write-Host ("Using ready existing backend at http://${BackendHost}:${BackendPort}")
    }
    Write-Host ("Frontend ready PID " + $frontend.Id + " at http://${FrontendHost}:${FrontendPort}")
    Write-Host ("State: " + $StateFile)
    Write-Host ("Logs:  " + $LogDir)
}
finally {
    Pop-Location
}
