# Shared settings for up.ps1 / down.ps1. wslc has no compose support yet, so the
# "compose file" is these variables plus the wslc calls in up.ps1.

$ErrorActionPreference = 'Stop'

$Network = 'cartnet'

# KurrentDB: the official docker.kurrent.io image has no confirmed ARM64 build, so on
# ARM64 Windows we use Kurrent's experimental ARM64 tag from Docker Hub.
$KurrentImage = if ($env:PROCESSOR_ARCHITECTURE -eq 'ARM64') {
    'kurrentplatform/kurrentdb:26.0.2-experimental-arm64-10.0-noble'
} else {
    'docker.kurrent.io/kurrent-latest/kurrentdb:latest'
}

$Containers = [ordered]@{
    kurrentdb = @{ Name = 'cart-kurrentdb'; Volume = 'cart-kurrentdb-data' }
    postgres  = @{ Name = 'cart-postgres';  Volume = 'cart-postgres-data' }
    adminer   = @{ Name = 'cart-adminer';   Volume = $null }
}

function Test-WslcObject([string]$Type, [string]$Name) {
    wslc inspect --type $Type $Name *> $null
    return $LASTEXITCODE -eq 0
}

function Get-ContainerStatus([string]$Name) {
    $json = wslc inspect --type container $Name 2>$null
    if ($LASTEXITCODE -ne 0) { return $null }
    return (($json | Out-String | ConvertFrom-Json) | Select-Object -First 1).State.Status
}

function Invoke-Wslc {
    wslc @args
    if ($LASTEXITCODE -ne 0) { throw "wslc $($args -join ' ') failed (exit $LASTEXITCODE)" }
}
