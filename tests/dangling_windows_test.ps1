$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$luajit = (Get-Command luajit).Source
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
