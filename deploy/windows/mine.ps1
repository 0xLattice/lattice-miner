# Mine Lattice on Windows: a node, and the miner on the graphics driver's OpenCL
# (NVIDIA, AMD or Intel).
#
#   irm https://github.com/0xLattice/lattice-miner/releases/latest/download/mine.ps1 | iex
#
# The first run sets everything up; run it again to mine again. Ctrl-C stops.
# As a file it takes the parameters below; piped to iex, the variables:
#
#   LATTICE_ADDRESS     the address rewards go to (default: a key made here)
#
# Written for the PowerShell 5.1 that Windows comes with.
param(
    [string]$Address = $env:LATTICE_ADDRESS,
    # Search on the processor: to try the setup out, not to find Nexus blocks.
    [switch]$Cpu,
    # A folder holding lattice-miner.exe and lattice-miner-gpu.exe to use in
    # place of the latest release's.
    [string]$Bin,
    # The same for the node's: lattice-node.exe and lattice.exe.
    [string]$NodeBin
)

function Start-LatticeMining {
    $ErrorActionPreference = 'Stop'
    # Windows PowerShell draws a progress bar for every buffer it downloads,
    # which takes longer than the download.
    $ProgressPreference = 'SilentlyContinue'
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

    $folder = Join-Path $env:LOCALAPPDATA 'lattice-miner'
    New-Item -ItemType Directory -Force $folder | Out-Null

    # -- The programs ---------------------------------------------------------
    function Get-Latest([string]$Repository) {
        (Invoke-RestMethod "https://api.github.com/repos/0xLattice/$Repository/releases/latest").tag_name
    }
    # The latest release's programs in $To, downloaded when they are not there.
    function Install-Programs([string]$What, [string]$Repository, [string]$Asset, [string]$To) {
        $marker = Join-Path $To 'version.txt'
        $have = if (Test-Path $marker) { (Get-Content $marker -Raw).Trim() }
        $version = $null
        try { $version = Get-Latest $Repository }
        catch { if (-not $have) { throw } }
        if (-not $version -or $version -eq $have) { return }
        Write-Host "Downloading the $What $version"
        $name = "$Asset-$version-windows-amd64"
        $download = "https://github.com/0xLattice/$Repository/releases/download/$version/$name.tar.gz"
        $archive = Join-Path $folder "$name.tar.gz"
        try {
            Invoke-WebRequest $download -OutFile $archive -UseBasicParsing
            Invoke-WebRequest "$download.sha256" -OutFile "$archive.sha256" -UseBasicParsing
        } catch {
            if (-not $have) { throw }
            Write-Host "Could not download it ($($_.Exception.Message)); using $have, which is here already."
            return
        }
        $expected = ((Get-Content "$archive.sha256" -Raw).Trim() -split '\s+')[0]
        # Not Get-FileHash: Windows PowerShell started from PowerShell 7 does
        # not find it.
        $sha256 = [Security.Cryptography.SHA256]::Create().ComputeHash([IO.File]::ReadAllBytes($archive))
        if ([BitConverter]::ToString($sha256).Replace('-', '') -ne $expected) { throw "The download does not match its checksum: $archive" }
        New-Item -ItemType Directory -Force $To | Out-Null
        # Until all of it is unpacked, no version is here.
        Remove-Item $marker -ErrorAction SilentlyContinue
        & "$env:SystemRoot\System32\tar.exe" -xzf $archive -C $To --strip-components 2 "$name/bin"
        if ($LASTEXITCODE -ne 0) { throw "Could not unpack $archive. If this script or the miner is running in another window, close it, then run this again." }
        [IO.File]::WriteAllText($marker, $version)
        Remove-Item $archive, "$archive.sha256"
    }
    function Get-Program([string]$In, [string]$Name) {
        $program = Join-Path $In $Name
        if (-not (Test-Path $program)) { throw "$program is missing. If antivirus software removed it, restore it there, then run this again." }
        (Resolve-Path $program).Path
    }

    # -- The node -------------------------------------------------------------
    $root = Join-Path $folder 'node'
    New-Item -ItemType Directory -Force $root | Out-Null
    $nodeSettings = Join-Path $root 'node.json'
    if (-not (Test-Path $nodeSettings)) {
        # It reaches out to its peers; nothing here needs to be reached. Each
        # download reserves 64 MiB, the most it could hold: 16 at a time catch
        # up three times as fast as the default 4, and use far less than this.
        $made = [ordered]@{
            directory = 'data'; identityKey = 'identity.key'; rpc = '127.0.0.1:8080'
            listen = '127.0.0.1:0'; webSocketPort = 0; maxAcquisitionBytes = 1GB
        }
        [IO.File]::WriteAllText($nodeSettings, ($made | ConvertTo-Json))
    }
    $rpc = (Get-Content $nodeSettings -Raw | ConvertFrom-Json).rpc
    $url = "http://$rpc"
    $cookie = Join-Path $root 'data\.cookie'
    $nodeLog = Join-Path $root 'node.log'
    # The height an answer names; nothing if none (`[long]$null` would be 0).
    function Get-Height([string]$Of, $Headers = @{}) {
        try {
            $answer = Invoke-RestMethod "$Of/api/chain/info" -Headers $Headers -TimeoutSec 8
            if ($null -ne $answer.height) { [long]$answer.height }
        } catch { }
    }
    function Get-Login {
        @{ Authorization = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes((Get-Content $cookie -Raw).Trim())) }
    }
    function Get-NodeHeight {
        try { $login = Get-Login } catch { return }
        Get-Height $url $login
    }
    $running = $null -ne (Get-NodeHeight)
    if (-not $running) {
        # The node would only stop with the system's error for this.
        $at = $rpc.LastIndexOf(':')
        $probe = New-Object Net.Sockets.TcpListener ([Net.IPAddress]::Parse($rpc.Substring(0, $at))), ([int]$rpc.Substring($at + 1))
        try { $probe.Start() }
        catch { throw "$rpc is in use by another program, and the node needs it. An earlier version of this script ran its node in WSL: if you used it, stop that with: wsl --shutdown (it stops everything in WSL). Otherwise close the other program, or set another `"rpc`" port in $nodeSettings. Then run this again." }
        finally { $probe.Stop() }
    }
    if (-not $NodeBin) {
        $NodeBin = Join-Path $root 'bin'
        # An old node stops following the network when its rules change. One
        # that runs is left as it is.
        if (-not $running) { Install-Programs 'Lattice node' 'lattice-node-rs' 'lattice-node' $NodeBin }
    }
    $nodeProgram = Get-Program $NodeBin 'lattice-node.exe'
    $lattice = Get-Program $NodeBin 'lattice.exe'

    # -- The miner ------------------------------------------------------------
    if (-not $Bin) {
        $Bin = Join-Path $folder 'bin'
        Install-Programs 'miner' 'lattice-miner' 'lattice-miner-gpu' $Bin
    }
    $miner = Get-Program $Bin 'lattice-miner.exe'
    $worker = Get-Program $Bin 'lattice-miner-gpu.exe'

    # -- Its settings: made once, then the user's to edit ---------------------
    $settings = Join-Path $folder 'miner.json'
    $keyFile = Join-Path $root 'reward-key.json'
    $config = if (Test-Path $settings) { Get-Content $settings -Raw -Encoding UTF8 | ConvertFrom-Json }
        else { [pscustomobject]@{ worker = $worker; workers = 1; recipients = [pscustomobject]@{} } }
    if (-not $Address -and -not (Test-Path $settings)) {
        if (-not (Test-Path $keyFile)) {
            & $lattice key generate --out $keyFile | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Could not make a key at $keyFile." }
        }
        $Address = (Get-Content $keyFile -Raw | ConvertFrom-Json).address
        Write-Host "`nMade a key for your rewards."
    }
    if ($Address -and $Address -ne $config.recipients.Nexus) {
        if (-not $config.recipients) { $config | Add-Member -Force recipients ([pscustomobject]@{}) }
        $config.recipients | Add-Member -Force Nexus $Address
        [IO.File]::WriteAllText($settings, ($config | ConvertTo-Json -Depth 8))
    }
    # Said on every run: the key may have gone since.
    $paid = $config.recipients.Nexus
    $held = if (Test-Path $keyFile) { (Get-Content $keyFile -Raw | ConvertFrom-Json).address }
    $rewards = if ($held -and $held -eq $paid) { "Rewards go to $paid.`nBACK UP ITS KEY: it is the only way to spend them.`n    $keyFile" }
        else { "Rewards go to $paid.`nITS KEY IS NOT IN $root. Without that key they cannot be spent: be sure you have it,`nor change the address in $settings. If an earlier version of this script made it, it is in WSL,`nat ~/lattice/reward-key.json: copy it out before you remove WSL." }
    & $miner check --config $settings
    if ($LASTEXITCODE -ne 0) { throw "The miner refused $settings." }

    # -- Can this PC search, and how fast? A target no hash meets. ------------
    $backendBefore = $env:LATTICE_MINER_BACKEND
    $node = $null
    try {
        if ($Cpu) { $env:LATTICE_MINER_BACKEND = 'cpu' }
        $count = if ($Cpu) { 2e7 } else { 1e9 }
        Write-Host 'Measuring how fast this PC searches (up to a minute)'
        $seconds = foreach ($nonces in 1, $count) {
            $clock = [Diagnostics.Stopwatch]::StartNew()
            & $worker --work-id speed --prefix-hex ('00' * 632) --target 0 --count ([long]$nonces) | Out-Null
            if ($LASTEXITCODE -ne 0) { throw 'The graphics card cannot be searched on (the reason is above). Install its current driver from NVIDIA, AMD or Intel, then run this again.' }
            $clock.Elapsed.TotalSeconds
        }
        Write-Host ('This PC searches about {0:N0} million hashes a second.' -f ($count / 1e6 / [Math]::Max($seconds[1] - $seconds[0], 0.001)))

        # -- Start the node, unless it runs already ---------------------------
        if ($running) {
            Write-Host 'The node is running already, and is left running at the end. To stop or update it, close its window, then run this again.'
        } else {
            Write-Host "Starting the node (its log: $nodeLog)"
            # A console of its own, so that Ctrl-C here stops the miner first,
            # and one that can be seen and closed if this one is closed instead.
            $node = Start-Process $nodeProgram -ArgumentList "--config `"$nodeSettings`"" -WindowStyle Minimized -PassThru `
                -RedirectStandardOutput $nodeLog -RedirectStandardError "$nodeLog.errors"
            $null = $node.Handle  # or its exit code is lost
        }

        # -- Mine only once caught up: before that, blocks extend a fork. -----
        $said = $null
        $clock = [Diagnostics.Stopwatch]::StartNew()
        while ($true) {
            if ($node -and $node.HasExited) {
                Get-Content $nodeLog, "$nodeLog.errors" -Tail 20 -ErrorAction SilentlyContinue | Out-Host
                throw "The node stopped with status $($node.ExitCode) (the end of its log, if it wrote one, is above)."
            }
            # The highest of them: one may be catching up itself.
            $network = 'iad', 'ams', 'sjc' | ForEach-Object { Get-Height "https://lattice-mainnet-$_.fly.dev" } |
                Sort-Object -Descending | Select-Object -First 1
            $height = Get-NodeHeight
            if ($null -ne $height) { $clock.Restart() }
            if ($null -ne $network -and $null -ne $height -and $height -ge $network) { break }
            $now = if ($null -eq $network) { 'Waiting for a public node to answer' }
                elseif ($null -eq $height -and $clock.Elapsed.TotalSeconds -gt 60) { "Still no answer at $url. Another program may be using ${rpc}: if so, press Ctrl-C, set another `"rpc`" port in $nodeSettings and run this again. Waiting" }
                elseif ($null -eq $height) { "Waiting for the node to answer at $url" }
                else { "Catching up with the network: block $height of $network" }
            if ($now -ne $said) { Write-Host $now; $said = $now }
            Start-Sleep -Seconds 5
        }

        # -- Mine -------------------------------------------------------------
        Write-Host "Caught up at block $height. Mining; Ctrl-C stops. Settings: $settings"
        Write-Host $rewards
        $mining = Start-Process $miner -ArgumentList "run --node $url --cookie-file `"$cookie`" --config `"$settings`"" -NoNewWindow -PassThru
        $null = $mining.Handle  # or its exit code is lost
        # On Ctrl-C the miner submits what it found and exits; this waits for it.
        $mining.WaitForExit()
        if ($mining.ExitCode -ne 0) { throw "The miner exited with status $($mining.ExitCode)." }
    } finally {
        $env:LATTICE_MINER_BACKEND = $backendBefore
        if ($node -and -not $node.HasExited) {
            Write-Host 'Stopping the node'
            try { $null = Invoke-RestMethod "$url/stop" -Method Post -Headers (Get-Login) -TimeoutSec 8 } catch { }
            # Ended the hard way, it resumes from what it last wrote.
            if (-not $node.WaitForExit(30000)) { $node.Kill() }
        }
    }
}

# The programs print UTF-8, which Windows PowerShell reads as the console's
# code page: a user name with an accent would not survive it.
$encodingBefore = [Console]::OutputEncoding
try {
    [Console]::OutputEncoding = New-Object Text.UTF8Encoding $false
    Start-LatticeMining
} finally { [Console]::OutputEncoding = $encodingBefore }
