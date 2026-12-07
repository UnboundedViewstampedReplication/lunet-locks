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
try {
    $cluster = Join-Path $run 'cluster.jsonl'
    @(
        '{"id":101,"name":"n1","host":"127.0.0.1","port":29101,"genesis":true}',
        '{"id":102,"name":"n2","host":"127.0.0.1","port":29102,"genesis":true}',
        '{"id":103,"name":"n3","host":"127.0.0.1","port":29103,"genesis":true}'
    ) | Set-Content -LiteralPath $cluster -Encoding utf8
    $ports = @(29201, 29202, 29203)
    foreach ($i in 0..2) {
        $state = Join-Path $run ("n{0}.state" -f ($i + 1))
        $log = Join-Path $run ("n{0}.log" -f ($i + 1))
        $args = @($server, '--node', ("n{0}" -f ($i + 1)), '--client', ("127.0.0.1:{0}" -f $ports[$i]), '--state', $state, '--cluster', $cluster)
        $procs += Start-Process -FilePath $runtime -ArgumentList $args -WorkingDirectory $Root -WindowStyle Hidden -RedirectStandardOutput $log -RedirectStandardError ($log + '.err') -PassThru
    }

    function Wait-Port([int]$Port) {
        $deadline = [DateTime]::UtcNow.AddSeconds(20)
        while ([DateTime]::UtcNow -lt $deadline) {
            try { $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port); $c.Dispose(); return } catch { Start-Sleep -Milliseconds 200 }
        }
        throw "service did not listen on $Port"
    }
    foreach ($port in $ports) { Wait-Port $port }

    function Request([int]$Port, [string]$Json) {
        $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $Port)
        try {
            $c.ReceiveTimeout = 20000
            $s = $c.GetStream()
            $bytes = [Text.Encoding]::UTF8.GetBytes($Json + "`n")
            $s.Write($bytes, 0, $bytes.Length)
            $reader = [IO.StreamReader]::new($s, [Text.Encoding]::UTF8)
            return $reader.ReadLine()
        } finally { $c.Dispose() }
    }
    $future = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() + 60000
    $set = Request $ports[0] ('{"op":"set","message_id":"00000000-0000-0000-0000-000000000101","client_id":1,"request_num":1,"lock_id":9001,"lease":{"lease_id":1,"holder":"windows-smoke","expiry":' + $future + '}}')
    if ($set -notmatch '"granted":true') { throw "acquire failed: $set" }
    $get = Request $ports[1] '{"op":"get","message_id":"00000000-0000-0000-0000-000000000102","client_id":1,"request_num":2,"lock_id":9001}'
    if ($get -notmatch 'windows-smoke') { throw "contention/read failed: $get" }
    $renew = Request $ports[0] ('{"op":"set","message_id":"00000000-0000-0000-0000-000000000103","client_id":1,"request_num":3,"lock_id":9001,"lease":{"lease_id":2,"holder":"windows-smoke","expiry":' + ($future + 60000) + '}}')
    if ($renew -notmatch '"granted":true') { throw "renew failed: $renew" }
    Start-Sleep -Seconds 2
    $procs[0].Kill(); $procs[0].WaitForExit()
    $procs[0] = Start-Process -FilePath $runtime -ArgumentList @($server, '--node', 'n1', '--client', "127.0.0.1:$($ports[0])", '--state', (Join-Path $run 'n1.state'), '--cluster', $cluster) -WorkingDirectory $Root -WindowStyle Hidden -RedirectStandardOutput (Join-Path $run 'n1-restart.log') -RedirectStandardError (Join-Path $run 'n1-restart.err') -PassThru
    Wait-Port $ports[0]
    $recovered = Request $ports[0] '{"op":"get","message_id":"00000000-0000-0000-0000-000000000104","client_id":1,"request_num":4,"lock_id":9001}'
    if ($recovered -notmatch 'windows-smoke') { throw "restart did not recover durable state: $recovered" }
    $release = Request $ports[0] '{"op":"release","message_id":"00000000-0000-0000-0000-000000000105","client_id":1,"request_num":5,"lock_id":9001,"holder":"windows-smoke","lease_id":2}'
    if ($release -notmatch '"released":true') { throw "release failed: $release" }
    Write-Host 'Windows packaged service smoke passed: startup, acquire, read, renew, restart recovery, and release.'
} finally {
    foreach ($p in $procs) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force } }
    if (Test-Path -LiteralPath $run) { Remove-Item -LiteralPath $run -Recurse -Force }
}
