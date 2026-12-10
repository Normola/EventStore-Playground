<#
.SYNOPSIS
    Stops and removes the playground's containers.
.DESCRIPTION
    Data volumes are kept by default, so the next up.ps1 sees the same events and
    read models. Pass -Purge to also delete the volumes and the network and start
    from an empty event store.
.EXAMPLE
    ./infra/down.ps1
    ./infra/down.ps1 -Purge
#>
param([switch]$Purge)

. "$PSScriptRoot/_common.ps1"

foreach ($c in $Containers.Values) {
    if (Get-ContainerStatus $c.Name) {
        Write-Host "Removing $($c.Name)"
        Invoke-WslcQuiet stop $c.Name | Out-Null
        Invoke-Wslc remove $c.Name | Out-Null
    }
}

if ($Purge) {
    foreach ($c in $Containers.Values) {
        foreach ($volume in @($c.Volumes.Keys)) {
            if (Test-WslcObject volume $volume) {
                Write-Host "Deleting volume $volume"
                Invoke-Wslc volume remove $volume | Out-Null
            }
        }
    }
    if (Test-WslcObject network $Network) {
        Write-Host "Deleting network $Network"
        Invoke-Wslc network remove $Network | Out-Null
    }
}

Write-Host "Done."
