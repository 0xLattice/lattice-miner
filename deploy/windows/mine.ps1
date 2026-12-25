# Mine Lattice on Windows: a node in WSL 2, and the miner on Windows itself,
# where the graphics driver's OpenCL is (NVIDIA, AMD or Intel).
#
#   irm https://github.com/0xLattice/lattice-miner/releases/latest/download/mine.ps1 | iex
#
# The first run sets everything up; run it again to mine again. Ctrl-C stops.
# As a file it takes the parameters below; piped to iex, the variables:
#
#   LATTICE_ADDRESS     the address rewards go to (default: a key made here)
#   LATTICE_WSL_DISTRO  the WSL distribution the node runs in (default: WSL's)
#
# Written for the PowerShell 5.1 that Windows comes with.
param(
    [string]$Address = $env:LATTICE_ADDRESS,
    [string]$Distro = $env:LATTICE_WSL_DISTRO,
    # Search on the processor: to try the setup out, not to find Nexus blocks.
    [switch]$Cpu,
    # A folder holding lattice-miner.exe and lattice-miner-gpu.exe to use in
    # place of the latest release's.
    [string]$Bin
)

# The WSL side: one file, run there with the step to take.
$NodeScript = @'
set -eu
root="$HOME/lattice"
lattice="$HOME/.lattice/bin/lattice"
case "$1" in
  installed) test -x "$lattice" ;;
  packages)
    command -v apt-get >/dev/null || { echo "Not Debian or Ubuntu: install libatomic, libcurl, libsqlite3, libxml2 and curl yourself."; exit 0; }
    apt-get update -q
    DEBIAN_FRONTEND=noninteractive apt-get install -y -q ca-certificates curl libatomic1 libcurl4 libsqlite3-0 libxml2
    ;;
  install)
    installer="$(curl -fsSL https://lattice.build/install.sh)"
    sh -c "$installer"
    ;;
  prepare)
    mkdir -p "$root/log"
    [ -f "$root/lattice.json" ] || "$lattice" init --root "$root"
    ;;
  key) [ -f "$root/reward-key.json" ] || "$lattice" key generate --out "$root/reward-key.json" ;;
  root) wslpath -w "$root" ;;
  up) exec "$lattice" up --root "$root" >"$root/log/node.log" 2>&1 ;;
  down) "$lattice" down --root "$root" ;;
esac
'@

function Start-LatticeMining {
    $ErrorActionPreference = 'Stop'
    # Windows PowerShell draws a progress bar for every buffer it downloads,
    # which takes longer than the download.
    $ProgressPreference = 'SilentlyContinue'
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

    $folder = Join-Path $env:LOCALAPPDATA 'lattice-miner'
    New-Item -ItemType Directory -Force $folder | Out-Null

    # -- WSL ------------------------------------------------------------------
    $env:WSL_UTF8 = '1'
    $howToWsl = "In a PowerShell opened as administrator, run:`n`n    wsl --install -d Ubuntu-24.04`n`nRestart Windows if it asks, open Ubuntu once to choose a user name, then run this again."
    if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) { throw "The Lattice node runs in WSL 2, which this PC does not have. $howToWsl" }
    if (-not $Distro) {
        # The default distribution is listed first. Docker's own are not for use.
        $listed = @(wsl.exe --list --quiet)
        if ($LASTEXITCODE -eq 0) {
            $Distro = $listed | ForEach-Object { ($_ -replace "`0", '').Trim() } |
                Where-Object { $_ -and $_ -notmatch '^docker-desktop' } | Select-Object -First 1
        }
        if (-not $Distro) { throw "The Lattice node runs in WSL 2, which has no Linux distribution yet. $howToWsl" }
    }
    $kernel = wsl.exe -d $Distro --exec uname -r
    if ($LASTEXITCODE -ne 0) { throw "WSL could not start $Distro." }
    if ($kernel -cmatch '-Microsoft$') { throw "$Distro runs on WSL 1. Convert it with: wsl --set-version $Distro 2" }

    $scriptFile = Join-Path $folder 'node.sh'
    [IO.File]::WriteAllText($scriptFile, ($NodeScript -replace "`r", ''))
    $nodeScriptPath = wsl.exe -d $Distro --exec wslpath -u $scriptFile
    if ($LASTEXITCODE -ne 0) { throw "WSL could not find $scriptFile." }
    function Invoke-Node([string]$Step, [string[]]$As = @()) {
        wsl.exe -d $Distro @As --exec bash $nodeScriptPath $Step
        if ($LASTEXITCODE -ne 0) { throw "Setting up the node in $Distro failed ($Step)." }
    }

    # -- The node -------------------------------------------------------------
    wsl.exe -d $Distro --exec bash $nodeScriptPath installed
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Installing the Lattice node in $Distro"
        Invoke-Node packages @('-u', 'root') | Out-Host
        Invoke-Node install | Out-Host
    }
    Invoke-Node prepare | Out-Host
    $root = (Invoke-Node root | Select-Object -Last 1).Trim()

    # -- The miner ------------------------------------------------------------
    if (-not $Bin) {
        $Bin = Join-Path $folder 'bin'
        $marker = Join-Path $Bin 'version.txt'
        $have = if (Test-Path $marker) { (Get-Content $marker -Raw).Trim() }
        $version = $null
        try { $version = (Invoke-RestMethod 'https://api.github.com/repos/0xLattice/lattice-miner/releases/latest').tag_name }
        catch { if (-not $have) { throw } }
        if ($version -and $version -ne $have) {
            Write-Host "Downloading the miner $version"
            $name = "lattice-miner-gpu-$version-windows-amd64"
            $url = "https://github.com/0xLattice/lattice-miner/releases/download/$version/$name.tar.gz"
            $archive = Join-Path $folder "$name.tar.gz"
            Invoke-WebRequest $url -OutFile $archive -UseBasicParsing
            Invoke-WebRequest "$url.sha256" -OutFile "$archive.sha256" -UseBasicParsing
            $expected = ((Get-Content "$archive.sha256" -Raw).Trim() -split '\s+')[0]
            if ((Get-FileHash $archive -Algorithm SHA256).Hash -ne $expected) { throw "The download does not match its checksum: $archive" }
            New-Item -ItemType Directory -Force $Bin | Out-Null
            & "$env:SystemRoot\System32\tar.exe" -xzf $archive -C $Bin --strip-components 2 "$name/bin"
            if ($LASTEXITCODE -ne 0) { throw "Could not unpack $archive" }
            [IO.File]::WriteAllText($marker, $version)
            Remove-Item $archive, "$archive.sha256"
        }
    }
    $Bin = (Resolve-Path $Bin).Path
    $miner = Join-Path $Bin 'lattice-miner.exe'
    $worker = Join-Path $Bin 'lattice-miner-gpu.exe'
    foreach ($program in $miner, $worker) {
        if (-not (Test-Path $program)) { throw "$program is missing. If antivirus software removed it, restore it there, then run this again." }
    }

    # -- Its settings: written once, then the user's to edit ------------------
    $settings = Join-Path $folder 'miner.json'
    if (Test-Path $settings) {
        $paid = (Get-Content $settings -Raw | ConvertFrom-Json).recipients.Nexus
        if ($Address -and $Address -ne $paid) { throw "$settings already pays Nexus rewards to $paid. Change it there." }
    } else {
        if (-not $Address) {
            Invoke-Node key | Out-Null
            $key = Join-Path $root 'reward-key.json'
            $Address = (Get-Content $key -Raw | ConvertFrom-Json).address
            Write-Host "`nMade a key for your rewards. BACK UP THIS FILE: it is the only way to spend them,`nand removing $Distro from WSL deletes it.`n`n    $key`n"
        }
        $json = @{ worker = $worker; workers = 1; recipients = @{ Nexus = $Address } } | ConvertTo-Json
        [IO.File]::WriteAllText($settings, $json)
    }
    & $miner check --config $settings
    if ($LASTEXITCODE -ne 0) { throw "The miner refused $settings." }

    # -- Can this PC search, and how fast? A target no hash meets. ------------
    $backendBefore = $env:LATTICE_MINER_BACKEND
    $node = $null
    try {
        if ($Cpu) { $env:LATTICE_MINER_BACKEND = 'cpu' }
        $count = if ($Cpu) { 2e7 } else { 2e9 }
        $seconds = foreach ($nonces in 1, $count) {
            $clock = [Diagnostics.Stopwatch]::StartNew()
            & $worker --work-id speed --prefix-hex ('00' * 632) --target 0 --count ([long]$nonces) | Out-Null
            if ($LASTEXITCODE -ne 0) { throw 'The graphics card cannot be searched on (the reason is above). Install its current driver from NVIDIA, AMD or Intel, then run this again.' }
            $clock.Elapsed.TotalSeconds
        }
        Write-Host ('This PC searches about {0:N0} million hashes a second.' -f ($count / 1e6 / [Math]::Max($seconds[1] - $seconds[0], 0.001)))

        # -- Start the node, unless it runs already ---------------------------
        $port = (Get-Content (Join-Path $root 'lattice.json') -Raw | ConvertFrom-Json).rpc
        if (-not $port) { $port = 8080 }
        $url = "http://127.0.0.1:$port"
        $cookie = Join-Path $root 'chains\Nexus\.cookie'
        # The height the node has reached; nothing if it does not answer.
        function Get-NodeHeight {
            try {
                $login = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes((Get-Content $cookie -Raw).Trim()))
                [long](Invoke-RestMethod "$url/api/chain/info" -Headers @{ Authorization = "Basic $login" } -TimeoutSec 8).height
            } catch { }
        }
        if ($null -eq (Get-NodeHeight)) {
            Write-Host "Starting the node in $Distro (its log: $(Join-Path $root 'log\node.log'))"
            # A console of its own, so that Ctrl-C here stops the miner first.
            # WSL keeps the distribution up for as long as this runs.
            # wsl.exe does not take quotes off a distribution's name.
            $quoted = if ($nodeScriptPath -match '\s') { "`"$nodeScriptPath`"" } else { $nodeScriptPath }
            $node = Start-Process wsl.exe -ArgumentList "-d $Distro --exec bash $quoted up" -WindowStyle Hidden -PassThru
            $null = $node.Handle  # or its exit code is lost
        }

        # -- Mine only once caught up: before that, blocks extend a fork. -----
        $said = $null
        while ($true) {
            if ($node -and $node.HasExited) {
                Get-Content (Join-Path $root 'log\node.log') -Tail 20 -ErrorAction SilentlyContinue | Out-Host
                throw "The node stopped with status $($node.ExitCode) (the end of its log, if it wrote one, is above)."
            }
            $network = $null
            foreach ($reference in 'iad', 'ams', 'sjc') {
                try { $network = [long](Invoke-RestMethod "https://lattice-mainnet-$reference.fly.dev/api/chain/info" -TimeoutSec 8).height; break } catch { }
            }
            $height = Get-NodeHeight
            if ($null -ne $network -and $null -ne $height -and $height -ge $network) { break }
            $now = if ($null -eq $network) { 'Waiting for a public node to answer' }
                elseif ($null -eq $height) { "Waiting for the node to answer at $url" }
                else { "Catching up with the network: block $height of $network" }
            if ($now -ne $said) { Write-Host $now; $said = $now }
            Start-Sleep -Seconds 5
        }

        # -- Mine -------------------------------------------------------------
        Write-Host "Caught up at block $height. Mining; Ctrl-C stops. Settings: $settings"
        $mining = Start-Process $miner -ArgumentList "run --node $url --cookie-file `"$cookie`" --config `"$settings`"" -NoNewWindow -PassThru
        $null = $mining.Handle  # or its exit code is lost
        # On Ctrl-C the miner submits what it found and exits; this waits for it.
        $mining.WaitForExit()
        if ($mining.ExitCode -ne 0) { throw "The miner exited with status $($mining.ExitCode)." }
    } finally {
        $env:LATTICE_MINER_BACKEND = $backendBefore
        if ($node -and -not $node.HasExited) {
            Write-Host 'Stopping the node'
            wsl.exe -d $Distro --exec bash $nodeScriptPath down | Out-Host
        }
    }
}

Start-LatticeMining
