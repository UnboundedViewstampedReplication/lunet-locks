function Read-RuntimeConfig {
    param([Parameter(Mandatory)][string]$Path)
    $values = @{}
    foreach ($line in Get-Content -LiteralPath $Path) {
        if ($line -match '^\s*([A-Z0-9_]+)\s*:=\s*(\S+)\s*$') { $values[$Matches[1]] = $Matches[2] }
    }
    foreach ($name in @('LUNET_VERSION', 'LUNET_WINDOWS_AMD64_ARCHIVE', 'LUNET_WINDOWS_AMD64_SHA256', 'PAXE_CORE_V040_COMMIT')) {
        if (-not $values.ContainsKey($name)) { throw "Runtime config is missing $name" }
    }
    return $values
}

function Assert-Sha256 {
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)][string]$Expected)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { throw "Required artifact is missing: $Path" }
    $actual = (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actual -ne $Expected.ToLowerInvariant()) { throw "SHA-256 mismatch for $Path (expected $Expected, got $actual)" }
}

function Assert-RequiredArtifacts {
    param([Parameter(Mandatory)][string[]]$Paths)
    foreach ($path in $Paths) { if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Required package artifact is missing: $path" } }
}

function Assert-PaxeGitlink {
    param([Parameter(Mandatory)][string]$Root, [Parameter(Mandatory)][string]$Expected)
    $line = & git -C $Root ls-tree HEAD ext/paxe-core
    if ($LASTEXITCODE -ne 0 -or $line -notmatch '\scommit\s([0-9a-f]{40})\s+ext/paxe-core$') { throw 'Unable to read the ext/paxe-core gitlink from HEAD' }
    if ($Matches[1] -ne $Expected) { throw "ext/paxe-core gitlink is $($Matches[1]); expected $Expected" }
}
