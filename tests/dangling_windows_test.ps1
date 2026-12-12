$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$luajit = (Get-Command luajit).Source
# On the Windows CI lane the interpreter comes from gh-actions-lua, whose
# MSYS `make install` lands `luajit` on PATH without the .exe extension,
# beside a lua.exe copy of the same interpreter. Start-Process launches
# through ShellExecute, which refuses an extension-less binary ("the
# system cannot find all the information required"), so resolve to the
# .exe twin. Extension-less Unix installs have no twin and launch fine,
# so they pass through; a Windows layout without any twin cannot be
# spawned at all and is a hard error.
if (-not [IO.Path]::GetExtension($luajit)) {
    $binDir = Split-Path -Parent $luajit
    $exeTwin = $null
    foreach ($name in @('luajit.exe', 'lua.exe')) {
        $candidate = Join-Path $binDir $name
        if (Test-Path -LiteralPath $candidate) { $exeTwin = $candidate; break }
    }
    if ($exeTwin) {
        $luajit = $exeTwin
    } elseif ($env:OS -eq 'Windows_NT') {
        throw "LuaJIT resolved to extension-less $luajit with no launchable .exe twin beside it"
    }
}
$work = Join-Path $root '.tmp\dangling path with spaces'
New-Item -ItemType Directory -Force -Path $work | Out-Null
$childScript = Join-Path $work 'dangling-child.lua'
Copy-Item (Join-Path $PSScriptRoot 'dangling_child.lua') $childScript -Force
$target = $null
$unrelated = $null
try {
    $target = Start-Process -FilePath $luajit -ArgumentList ('"' + $childScript.ToUpperInvariant() + '"') -PassThru -WindowStyle Hidden
    $unrelated = Start-Process -FilePath 'ping.exe' -ArgumentList @('-t', '127.0.0.1') -PassThru -WindowStyle Hidden
    Start-Sleep -Milliseconds 500

    $listed = & $luajit (Join-Path $root 'tools\dangling.lua') 2>&1
    if ($LASTEXITCODE -ne 0) { throw "list mode failed: $listed" }
    if (($listed -join "`n") -notmatch "(?m)^$($target.Id)\s") { throw "repo-owned child was not listed (pid $($target.Id)); output: $($listed -join ' | ')" }
    if (($listed -join "`n") -match "(?m)^$($unrelated.Id)\s") { throw 'unrelated process was listed' }
    if (-not (Get-Process -Id $target.Id -ErrorAction SilentlyContinue)) { throw 'list mode changed the repo-owned child' }
    if (-not (Get-Process -Id $unrelated.Id -ErrorAction SilentlyContinue)) { throw 'list mode changed the unrelated process' }

    Push-Location $root
    try {
        $relative = & $luajit 'tools/dangling.lua' 2>&1
        if ($LASTEXITCODE -ne 0) { throw "relative list mode failed: $relative" }
        $relativeText = $relative -join "`n"
        if ($relativeText -notmatch "(?m)^$($target.Id)\s") { throw 'relative list mode omitted the repo-owned child' }
        if ($relativeText -match "(?m)^$($unrelated.Id)\s") { throw 'relative list mode listed an unrelated process' }
    }
    finally { Pop-Location }

    $killed = & $luajit (Join-Path $root 'tools\dangling.lua') --kill 2>&1
    if ($LASTEXITCODE -ne 0) { throw "kill mode failed: $killed" }
    Wait-Process -Id $target.Id -Timeout 5 -ErrorAction SilentlyContinue
    if (Get-Process -Id $target.Id -ErrorAction SilentlyContinue) { throw 'repo-owned child survived kill mode' }
    if (-not (Get-Process -Id $unrelated.Id -ErrorAction SilentlyContinue)) { throw 'unrelated process was killed' }
    'PASS: Windows list and kill modes selected only the repo-owned child.'
}
finally {
    foreach ($process in @($target, $unrelated)) {
        if ($process -and (Get-Process -Id $process.Id -ErrorAction SilentlyContinue)) {
            Stop-Process -Id $process.Id -Force
        }
    }
    $repoPrefix = $root.TrimEnd([IO.Path]::DirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
    if (-not $work.StartsWith($repoPrefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw 'Windows dangling test scratch path escaped the repository'
    }
    if (Test-Path -LiteralPath $work) { Remove-Item -LiteralPath $work -Recurse -Force }
}
