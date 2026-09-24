param(
    [string]$ClusterName = "5gcityverse-onprem",
    [string]$DockerContext = "desktop-linux",
    [string]$RegistryName = "5gcityverse-onprem-registry",
    [int]$RegistryPort = 5002,
    [string]$NodeImage = "kindest/node:v1.34.0@sha256:7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a",
    [int]$WaitSeconds = 180
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = (Resolve-Path (Join-Path $scriptDir "..\..")).Path
$kindPath = Join-Path $repoRoot ".tools\kind-0.30.0\kind.exe"
$kubectlPath = Join-Path $repoRoot ".tools\kubectl-1.34.0\kubectl.exe"
$configPath = Join-Path $repoRoot "k8s\platform\onprem\kind-config.yaml"
$registryHostsPath = Join-Path $repoRoot "k8s\platform\onprem\registry-hosts.toml"
$registryManifestPath = Join-Path $repoRoot "k8s\platform\onprem\local-registry-hosting.yaml"
$stateDir = Join-Path $repoRoot ".cache\onprem"
$kubeconfigPath = Join-Path $stateDir "kubeconfig"
$nodeName = "$ClusterName-control-plane"
$createdHere = $false

foreach ($path in @($kindPath, $kubectlPath, $configPath, $registryHostsPath, $registryManifestPath)) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "Required file not found: $path"
    }
}

New-Item -ItemType Directory -Force -Path $stateDir | Out-Null

function Invoke-Docker {
    & docker --context $DockerContext @args
    if ($LASTEXITCODE -ne 0) {
        throw "docker command failed with exit code $LASTEXITCODE"
    }
}

try {
    $existingNodes = @(& docker --context $DockerContext ps -a --filter "label=io.x-k8s.kind.cluster=$ClusterName" --format '{{.Names}}')
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect existing Docker containers."
    }
    if ($existingNodes.Count -gt 0) {
        throw "Cluster '$ClusterName' already exists; refusing to overwrite it."
    }

    $registryRunning = (& docker --context $DockerContext inspect --format '{{.State.Running}}' $RegistryName 2>$null)
    if ($LASTEXITCODE -ne 0 -or $registryRunning -ne "true") {
        throw "Registry '$RegistryName' must be running before cluster creation."
    }

    $env:KIND_EXPERIMENTAL_PROVIDER = "docker"
    $env:DOCKER_CONTEXT = $DockerContext
    & $kindPath create cluster `
        --name $ClusterName `
        --image $NodeImage `
        --config $configPath `
        --kubeconfig $kubeconfigPath `
        --wait "${WaitSeconds}s"
    if ($LASTEXITCODE -ne 0) {
        throw "kind create cluster failed with exit code $LASTEXITCODE"
    }
    $createdHere = $true

    $registryKindNetwork = (& docker --context $DockerContext inspect --format '{{json .NetworkSettings.Networks.kind}}' $RegistryName)
    if ($LASTEXITCODE -ne 0) {
        throw "Could not inspect registry network membership."
    }
    if ($registryKindNetwork -eq "null") {
        Invoke-Docker network connect kind $RegistryName
    }

    $registryDirectory = "/etc/containerd/certs.d/localhost:$RegistryPort"
    Invoke-Docker exec $nodeName mkdir -p $registryDirectory
    Invoke-Docker cp $registryHostsPath "${nodeName}:${registryDirectory}/hosts.toml"

    $privileged = (& docker --context $DockerContext inspect --format '{{.HostConfig.Privileged}}' $nodeName)
    if ($LASTEXITCODE -ne 0 -or $privileged -ne "true") {
        throw "kind node is not privileged."
    }
    Invoke-Docker exec $nodeName sh -ec 'test -c /dev/net/tun && test -d /lib/modules'

    & $kubectlPath --kubeconfig $kubeconfigPath apply -f $registryManifestPath
    if ($LASTEXITCODE -ne 0) {
        throw "Could not publish the local registry discovery ConfigMap."
    }
    & $kubectlPath --kubeconfig $kubeconfigPath wait --for=condition=Ready node/$nodeName --timeout="${WaitSeconds}s"
    if ($LASTEXITCODE -ne 0) {
        throw "Kubernetes node did not become Ready."
    }

    Write-Host "Cluster: $ClusterName"
    Write-Host "Kubeconfig: $kubeconfigPath"
    & $kubectlPath --kubeconfig $kubeconfigPath get nodes -o wide
}
catch {
    if ($createdHere) {
        Write-Warning "Bootstrap failed after creating '$ClusterName'; removing only that newly-created cluster."
        & $kindPath delete cluster --name $ClusterName
    }
    throw
}
