<#
.SYNOPSIS
    Starts the playground's containers with wslc: KurrentDB, PostgreSQL and (optionally) Adminer.
.DESCRIPTION
    Safe to run repeatedly: existing containers are started rather than recreated,
    and data is kept in named volumes until you run down.ps1 -Purge.

    KurrentDB   http://localhost:2113   (web UI; insecure dev mode, no login)
    PostgreSQL  localhost:5432          user/password cart/cart, database cart_read
    Adminer     http://localhost:8080   (with -WithAdminer; server "postgres")
.EXAMPLE
    ./infra/up.ps1
    ./infra/up.ps1 -WithAdminer
#>
param(
    [switch]$WithAdminer,
    [int]$TimeoutSeconds = 90
)

. "$PSScriptRoot/_common.ps1"

if (-not (Test-WslcObject network $Network)) {
    Write-Host "Creating network $Network"
    Invoke-Wslc network create $Network | Out-Null
}

function Start-PlaygroundContainer([string]$Key, [string[]]$RunArgs) {
    $c = $Containers[$Key]
    $status = Get-ContainerStatus $c.Name
    if ($status -eq 'running') {
        Write-Host "$($c.Name) is already running"
        return
    }
    if ($status) {
        Write-Host "Starting existing $($c.Name)"
        Invoke-Wslc start $c.Name | Out-Null
        return
    }
    if ($c.Volume -and -not (Test-WslcObject volume $c.Volume)) {
        Invoke-Wslc volume create $c.Volume | Out-Null
    }
    Write-Host "Creating $($c.Name)"
    Invoke-Wslc run -d --name $c.Name --network $Network --network-alias $Key @RunArgs | Out-Null
}

Start-PlaygroundContainer kurrentdb @(
    '-p', '2113:2113',
    '-v', "$($Containers.kurrentdb.Volume):/var/lib/kurrentdb",
    $KurrentImage,
    '--insecure',                       # dev only: no TLS, no auth
    '--run-projections=All',            # enable the projection engine...
    '--start-standard-projections=true',# ...and start $by_category, $by_event_type, etc.
    '--enable-atom-pub-over-http'       # lets the web UI browse streams
)

Start-PlaygroundContainer postgres @(
    '-p', '5432:5432',
    '-e', 'POSTGRES_USER=cart',
    '-e', 'POSTGRES_PASSWORD=cart',
    '-e', 'POSTGRES_DB=cart_read',
    '-v', "$($Containers.postgres.Volume):/var/lib/postgresql/data",
    'postgres:17-alpine'
)

if ($WithAdminer) {
    Start-PlaygroundContainer adminer @('-p', '8080:8080', '-e', 'ADMINER_DEFAULT_SERVER=postgres', 'adminer:latest')
}

# Wait until both stores accept connections.
Write-Host -NoNewline "Waiting for KurrentDB and PostgreSQL"
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$kurrentReady = $false; $postgresReady = $false
while ((Get-Date) -lt $deadline -and -not ($kurrentReady -and $postgresReady)) {
    if (-not $kurrentReady) {
        try {
            $r = Invoke-WebRequest 'http://localhost:2113/health/live' -UseBasicParsing -TimeoutSec 3
            $kurrentReady = $r.StatusCode -in 200, 204
        } catch { }
    }
    if (-not $postgresReady) {
        wslc exec $Containers.postgres.Name pg_isready -U cart -d cart_read *> $null
        $postgresReady = $LASTEXITCODE -eq 0
    }
    if (-not ($kurrentReady -and $postgresReady)) { Write-Host -NoNewline '.'; Start-Sleep -Seconds 2 }
}
Write-Host

if (-not ($kurrentReady -and $postgresReady)) {
    Write-Warning "Not ready after $TimeoutSeconds s (KurrentDB: $kurrentReady, PostgreSQL: $postgresReady). Check: wslc logs <container>"
    exit 1
}

Write-Host ""
Write-Host "Ready."
Write-Host "  KurrentDB UI  http://localhost:2113"
Write-Host "  PostgreSQL    localhost:5432  (cart / cart, database cart_read)"
if ($WithAdminer) { Write-Host "  Adminer       http://localhost:8080  (server: postgres)" }
