# Shared settings for up.ps1 / down.ps1. wslc has no compose support yet, so the
# "compose file" is these variables plus the wslc calls in up.ps1.
#
# Works on x64 and ARM64 Windows, in PowerShell 7 (pwsh) and Windows PowerShell 5.1.

$ErrorActionPreference = 'Stop'

$Network = 'cartnet'

# The machine's real CPU architecture: AMD64 or ARM64. $env:PROCESSOR_ARCHITECTURE
# describes the current *process*, which is AMD64 for an x64 PowerShell running under
# emulation on an ARM64 PC. The system-wide value in the registry is the native one,
# and that's what the WSL container VM runs as.
function Get-NativeArchitecture {
    $key = 'HKLM:\SYSTEM\CurrentControlSet\Control\Session Manager\Environment'
    $native = (Get-ItemProperty -Path $key -Name PROCESSOR_ARCHITECTURE -ErrorAction SilentlyContinue).PROCESSOR_ARCHITECTURE
    if ($native) { return $native.ToUpperInvariant() }
    if ($env:PROCESSOR_ARCHITEW6432) { return $env:PROCESSOR_ARCHITEW6432.ToUpperInvariant() }
    return $env:PROCESSOR_ARCHITECTURE.ToUpperInvariant()
}

$Architecture = Get-NativeArchitecture

# KurrentDB, pinned to the same version on both architectures so every machine runs
# the same server. Both tags come from Kurrent's Docker Hub repository and have the
# same entrypoint, user, ports and volumes. ARM64 builds are labelled experimental by
# Kurrent. Set KURRENTDB_IMAGE to use a different image.
$KurrentVersion = '26.2.3'
$KurrentImage = if ($env:KURRENTDB_IMAGE) {
    $env:KURRENTDB_IMAGE
} else {
    switch ($Architecture) {
        'AMD64' { "kurrentplatform/kurrentdb:$KurrentVersion-x64-10.0-noble" }
        'ARM64' { "kurrentplatform/kurrentdb:$KurrentVersion-experimental-arm64-10.0-noble" }
        default { throw "Unsupported CPU architecture '$Architecture'. Set KURRENTDB_IMAGE to a KurrentDB image for it." }
    }
}

# postgres and adminer are official multi-architecture images: the right one is pulled automatically.
$PostgresImage = 'postgres:17-alpine'
$AdminerImage = 'adminer:latest'

# Named volumes (volume name → path in the container). Every VOLUME an image declares
# gets a named volume here; otherwise each new container would leave an anonymous one behind.
$Containers = [ordered]@{
    kurrentdb = @{ Name = 'cart-kurrentdb'; Volumes = [ordered]@{ 'cart-kurrentdb-data' = '/var/lib/kurrentdb'; 'cart-kurrentdb-logs' = '/var/log/kurrentdb' } }
    postgres  = @{ Name = 'cart-postgres';  Volumes = [ordered]@{ 'cart-postgres-data' = '/var/lib/postgresql/data' } }
    adminer   = @{ Name = 'cart-adminer';   Volumes = [ordered]@{} }
}

# Runs wslc with stderr discarded and returns stdout. Windows PowerShell 5.1 turns a
# native command's redirected stderr into errors, which 'Stop' would make fatal, so
# the preference is relaxed just for this call.
function Invoke-WslcQuiet {
    $ErrorActionPreference = 'Continue'
    $out = & wslc @args 2>$null
    return $out
}

function Test-WslcObject([string]$Type, [string]$Name) {
    Invoke-WslcQuiet inspect --type $Type $Name | Out-Null
    return $LASTEXITCODE -eq 0
}

function Get-ContainerStatus([string]$Name) {
    $json = Invoke-WslcQuiet inspect --type container $Name
    if ($LASTEXITCODE -ne 0) { return $null }
    return (($json | Out-String | ConvertFrom-Json) | Select-Object -First 1).State.Status
}

function Get-ContainerImage([string]$Name) {
    $json = Invoke-WslcQuiet inspect --type container $Name
    if ($LASTEXITCODE -ne 0) { return $null }
    return (($json | Out-String | ConvertFrom-Json) | Select-Object -First 1).Config.Image
}

# Runs wslc and fails on a non-zero exit. Returns stdout; stderr (e.g. image pull
# progress) goes straight to the console.
function Invoke-Wslc {
    $ErrorActionPreference = 'Continue'
    & wslc @args
    if ($LASTEXITCODE -ne 0) { throw "wslc $($args -join ' ') failed (exit $LASTEXITCODE)" }
}
