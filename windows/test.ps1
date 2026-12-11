param([switch]$SkipBuild)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $root
$procs = @()
try {
    $sourceTree = Test-Path (Join-Path $root 'ext/paxe-core/Cargo.toml')
    if ($sourceTree -and -not $SkipBuild) { & "$PSScriptRoot/build.ps1" }
    $danglingTest = Join-Path $root 'tests/dangling_windows_test.ps1'
    if (Test-Path -LiteralPath $danglingTest -PathType Leaf) {
        & $danglingTest
    } elseif ($sourceTree) {
        throw "Source checkout is missing its Windows dangling-process test: $danglingTest"
    }
    if ($sourceTree) {
        & cargo test --manifest-path ext/paxe-core/Cargo.toml --all-targets
        if ($LASTEXITCODE -ne 0) { throw 'PAXE Windows test suite failed' }
        $bin = Join-Path $root 'ext/paxe-core/target/release/six-seven-server.exe'
    } else {
        $bin = Join-Path $root 'six-seven-server.exe'
    }
    if (-not (Test-Path $bin)) { throw "Missing $bin" }
    if (-not $sourceTree -and -not (Test-Path (Join-Path $root 'paxe.dll'))) { throw 'Missing packaged paxe.dll' }
    $log = Join-Path $root '.tmp/logs/windows-paxe'
    New-Item -ItemType Directory -Force -Path $log | Out-Null
    function Start-Node([string]$name, [string[]]$arguments) {
        $p = Start-Process $bin -PassThru -WindowStyle Hidden -RedirectStandardOutput (Join-Path $log ($name + '.out')) -RedirectStandardError (Join-Path $log ($name + '.err')) -ArgumentList $arguments
        return $p
    }
    function Wait-Port([int]$port, [System.Diagnostics.Process]$process) {
        $deadline = [DateTime]::UtcNow.AddSeconds(15)
        while ([DateTime]::UtcNow -lt $deadline) {
            if ($process.HasExited) { throw "PAXE node exited before port $port became ready" }
            try { $c = [Net.Sockets.TcpClient]::new('127.0.0.1', $port); $c.Dispose(); return } catch { Start-Sleep -Milliseconds 100 }
        }
        throw "PAXE node did not become ready on port $port"
    }
    $a = Start-Node 'a' @('--id','100','--stomp','127.0.0.1:26167','--paxe','127.0.0.1:26100','--peer-id','200','--peer','127.0.0.1:26200','--key',('6767' * 16))
    $procs += $a
    Wait-Port 26167 $a
    $b = Start-Node 'b' @('--id','200','--stomp','127.0.0.1:26267','--paxe','127.0.0.1:26200','--peer-id','100','--peer','127.0.0.1:26100','--key',('6767' * 16))
    $procs += $b
    Wait-Port 26267 $b
    function Send-Frame([int]$port, [string]$body) {
        $c = [Net.Sockets.TcpClient]::new('127.0.0.1',$port)
        try { $c.ReceiveTimeout = 10000; $s=$c.GetStream(); $s.ReadTimeout = 10000; $bytes=[Text.Encoding]::UTF8.GetBytes($body + [char]0); $s.Write($bytes,0,$bytes.Length); $buf=New-Object byte[] 8192; $n=$s.Read($buf,0,$buf.Length); if ($n -le 0) { throw 'peer closed before a complete frame' }; return [Text.Encoding]::UTF8.GetString($buf,0,$n) } finally { $c.Dispose() }
    }
    $null = Send-Frame 26167 "CONNECT`naccept-version:1.2`n`n"
    $put = Send-Frame 26167 "SEND`ndestination:/queue/kv`n`nPUT 68 six eight"
    if ($put -notmatch 'OK') { throw "PUT did not succeed: $put" }
    $get = Send-Frame 26167 "SEND`ndestination:/queue/kv`n`nGET 68"
    if ($get -notmatch 'six eight') { throw "forwarded GET did not return the value: $get" }
    Write-Host 'Windows PAXE two-node smoke passed.'
    $serviceTree = Test-Path (Join-Path $root 'build/server.lua')
    $serviceRuntime = Test-Path (Join-Path $root 'lunet/v0.21.6/lunet-run.exe')
    if ($serviceTree -and $serviceRuntime) {
        & (Join-Path $PSScriptRoot 'service_smoke.ps1') -Root $root
    } elseif (-not $sourceTree) {
        throw 'Packaged layout is missing build/server.lua or lunet/v0.21.6/lunet-run.exe; hosted-service smoke cannot be skipped'
    } else {
        Write-Host 'Windows Lunet service smoke skipped: generated service/runtime not present.'
    }
} finally {
    foreach ($p in $procs) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force } }
    Pop-Location
}
