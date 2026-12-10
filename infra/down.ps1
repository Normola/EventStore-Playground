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
        wslc stop $c.Name *> $null
        Invoke-Wslc remove $c.Name | Out-Null
    }
}

if ($Purge) {
    foreach ($c in $Containers.Values) {
        if ($c.Volume -and (Test-WslcObject volume $c.Volume)) {
            Write-Host "Deleting volume $($c.Volume)"
            Invoke-Wslc volume remove $c.Volume | Out-Null
        }
    }
    if (Test-WslcObject network $Network) {
        Write-Host "Deleting network $Network"
        Invoke-Wslc network remove $Network | Out-Null
    }
}

Write-Host "Done."
