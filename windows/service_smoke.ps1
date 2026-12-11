param(
    [string]$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path,
    [int]$DurationSeconds = 45
)
$ErrorActionPreference = 'Stop'
$runtime = Join-Path $Root 'lunet\v0.21.6\lunet-run.exe'
$server = Join-Path $Root 'build\server.lua'
if (-not (Test-Path -LiteralPath $runtime)) { throw "Missing packaged Lunet runtime: $runtime" }
if (-not (Test-Path -LiteralPath $server)) { throw "Missing packaged service: $server" }

$run = Join-Path $Root ('.tmp\windows-service-smoke-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $run | Out-Null
$procs = @()
$passed = $false
$previousLuaPath = $env:LUA_PATH
$env:LUA_PATH = (Join-Path $Root 'build\?.lua') + ';' + (Join-Path $Root '?.lua') + ';;'
try {
    $cluster = Join-Path $run 'cluster.jsonl'
    @(
        '{"id":6619137,"name":"n1","host":"127.0.0.1","port":29101,"genesis":true}',
        '{"id":13238273,"name":"n2","host":"127.0.0.1","port":29102,"genesis":true}',
        '{"id":19857409,"name":"n3","host":"127.0.0.1","port":29103,"genesis":true}'
    ) | Set-Content -LiteralPath $cluster -Encoding utf8
    $ports = @(29201, 29202, 29203)
    foreach ($i in 0..2) {
        $state = Join-Path $run ("n{0}.state" -f ($i + 1))
        $log = Join-Path $run ("n{0}.log" -f ($i + 1))
        $args = @($server, '--node', ("n{0}" -f ($i + 1)), '--client', ("127.0.0.1:{0}" -f $ports[$i]), '--state', $state, '--cluster', $cluster)
        $procs += Start-Process -FilePath $runtime -ArgumentList $args -WorkingDirectory $Root -WindowStyle Hidden -RedirectStandardOutput $log -RedirectStandardError ($log + '.err') -PassThru
    }

    function Wait-Port([int]$Port, [System.Diagnostics.Process]$Child, [string]$Name) {
        $deadline = [DateTime]::UtcNow.AddSeconds(20)
        while ([DateTime]::UtcNow -lt $deadline) {
            $Child.Refresh()
            if ($Child.HasExited) {
                $log = Join-Path $run ($Name + '.log')
                $errorLog = $log + '.err'
                $details = if (Test-Path -LiteralPath $errorLog) { Get-Content -Raw $errorLog } else { 'no stderr log' }
                throw "service process exited before port $Port became ready: $details"
            }
            try { $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port); $c.Dispose(); return } catch { Start-Sleep -Milliseconds 200 }
        }
        $Child.Refresh()
        $log = Join-Path $run ($Name + '.log')
        $errorLog = $log + '.err'
        $details = if (Test-Path -LiteralPath $errorLog) { Get-Content -Raw $errorLog } else { 'no stderr log' }
        throw "service did not listen on $Port within 20 seconds: $details"
    }
    foreach ($i in 0..2) { Wait-Port $ports[$i] $procs[$i] ("n{0}" -f ($i + 1)) }

    function Request([int]$Port, [string]$Json, [int]$TimeoutMs = 20000, [string]$Stage = 'request') {
        $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
        try {
            $c.ReceiveTimeout = $TimeoutMs
            $s = $c.GetStream()
            $s.ReadTimeout = $TimeoutMs
            $bytes = [Text.Encoding]::UTF8.GetBytes($Json + "`n")
            $s.Write($bytes, 0, $bytes.Length)
            $reader = [IO.StreamReader]::new($s, [Text.Encoding]::UTF8)
            try { return $reader.ReadLine() } catch { throw "$Stage timed out on port ${Port}: $($_.Exception.Message)" }
        } finally { $c.Dispose() }
    }
    function Wait-ServiceReady([int]$Port, [System.Diagnostics.Process]$Child, [string]$Name) {
        $deadline = [DateTime]::UtcNow.AddSeconds(60)
        $attempt = 0
        while ([DateTime]::UtcNow -lt $deadline) {
            $attempt++
            $suffix = '{0:x12}' -f $attempt
            $messageId = '00000000-0000-0000-0000-' + $suffix
            $probe = '{"op":"get","message_id":"' + $messageId + '","client_id":99,"request_num":' + $attempt + ',"lock_id":9999}'
            try {
                $reply = Request $Port $probe 1500 'readiness probe'
                if ($reply -match '"op":"get"' -and $reply -match '"lease":null') { return }
            } catch {
                # The first requests can land before election or peer routing
                # settles. Retry with a fresh correlation within the bound.
            }
            $Child.Refresh()
            if ($Child.HasExited) {
                $log = Join-Path $run ($Name + '.log')
                $errorLog = $log + '.err'
                $details = if (Test-Path -LiteralPath $errorLog) { Get-Content -Raw $errorLog } else { 'no stderr log' }
                throw "service exited before protocol readiness: $details"
            }
            Start-Sleep -Milliseconds 200
        }
        throw "service did not answer a GET readiness probe on port $Port within 60 seconds"
    }
    Wait-ServiceReady $ports[0] $procs[0] 'n1'
    $leaseMs = 60000
    $holder = '11111111-1111-1111-1111-111111111111'
    $set = Request $ports[0] ('{"op":"set","message_id":"00000000-0000-0000-0000-000000000101","client_id":1,"request_num":1,"lock_id":9001,"lease":{"lease_id":1,"holder":"' + $holder + '","lease_ms":' + $leaseMs + '}}') 20000 'acquire'
    if ($set -notmatch '"granted":true') { throw "acquire failed: $set" }
    $get = Request $ports[1] '{"op":"get","message_id":"00000000-0000-0000-0000-000000000102","client_id":1,"request_num":2,"lock_id":9001}' 20000 'follower read'
    if ($get -notmatch $holder) { throw "contention/read failed: $get" }
    $renew = Request $ports[0] ('{"op":"set","message_id":"00000000-0000-0000-0000-000000000103","client_id":1,"request_num":3,"lock_id":9001,"lease":{"lease_id":1,"holder":"' + $holder + '","lease_ms":' + $leaseMs + '}}') 20000 'renew'
    if ($renew -notmatch '"granted":true') { throw "renew failed: $renew" }
    Start-Sleep -Seconds 2
    $procs[0].Kill(); $procs[0].WaitForExit()
    $procs[0] = Start-Process -FilePath $runtime -ArgumentList @($server, '--node', 'n1', '--client', "127.0.0.1:$($ports[0])", '--state', (Join-Path $run 'n1.state'), '--cluster', $cluster) -WorkingDirectory $Root -WindowStyle Hidden -RedirectStandardOutput (Join-Path $run 'n1-restart.log') -RedirectStandardError (Join-Path $run 'n1-restart.err') -PassThru
    Wait-Port $ports[0] $procs[0] 'n1-restart'
    Wait-ServiceReady $ports[0] $procs[0] 'n1-restart'
    $recovered = Request $ports[0] '{"op":"get","message_id":"00000000-0000-0000-0000-000000000104","client_id":1,"request_num":4,"lock_id":9001}' 20000 'recovery read'
    if ($recovered -notmatch $holder) { throw "restart did not recover durable state: $recovered" }
    $release = Request $ports[0] ('{"op":"release","message_id":"00000000-0000-0000-0000-000000000105","client_id":1,"request_num":5,"lock_id":9001,"holder":"' + $holder + '","lease_id":1}') 20000 'release'
    if ($release -notmatch '"released":true') { throw "release failed: $release" }
    Write-Host 'Windows packaged service smoke passed: startup, acquire, read, renew, restart recovery, and release.'
    $passed = $true
} finally {
    $cleanupFailed = $false
    foreach ($p in $procs) {
        if (-not $p) { continue }
        $p.Refresh()
        if (-not $p.HasExited) {
            Stop-Process -Id $p.Id -Force
            if (-not $p.WaitForExit(10000)) { $cleanupFailed = $true }
        }
        $p.Refresh()
        if (-not $p.HasExited) { $cleanupFailed = $true }
        $p.Dispose()
    }
    $env:LUA_PATH = $previousLuaPath
    if ($passed -and -not $cleanupFailed) {
        if (Test-Path -LiteralPath $run) { Remove-Item -LiteralPath $run -Recurse -Force }
    } elseif ($cleanupFailed) {
        Write-Host "Windows packaged service smoke could not stop every child within 10 seconds; logs retained in $run"
        throw 'Windows packaged service smoke process cleanup timed out'
    } else {
        Write-Host "Windows packaged service smoke failed; logs retained in $run"
    }
}
