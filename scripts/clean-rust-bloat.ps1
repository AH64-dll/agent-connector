<#
.SYNOPSIS
    Removes Rust build bloat from a Cargo workspace and, optionally, from the
    Cargo crate-archive cache.

.DESCRIPTION
    Measures the workspace "target" folder and the Cargo registry "cache"
    folder, warns about running agent-connector processes that may hold file
    locks, then cleans with `cargo clean` when available. If cargo is missing
    or `cargo clean` fails, a careful per-file removal is used instead: it does
    not traverse junctions/symlinks and skips locked files rather than crashing.

    SAFETY: This script NEVER deletes "$env:USERPROFILE\.cargo\registry\src".
    Only *.crate archives directly inside registry\cache are removed, and only
    when -IncludeCargoCache is supplied.

.PARAMETER DryRun
    Report what would be removed and the estimated space, without deleting.

.PARAMETER IncludeCargoCache
    Also delete *.crate archives under $env:USERPROFILE\.cargo\registry\cache.
    registry\src is never touched.

.PARAMETER RootDir
    Workspace root. Defaults to the parent of the folder containing this script.

.PARAMETER ScanDrives
    Also find and clean nested "target" folders beneath RootDir (build output
    directories are not descended into while scanning).

.EXAMPLE
    .\clean-rust-bloat.ps1 -DryRun

.EXAMPLE
    .\clean-rust-bloat.ps1 -IncludeCargoCache -ScanDrives

.NOTES
    Uses only PowerShell built-ins and .NET framework types; no dependencies.
#>
[CmdletBinding()]
param(
    [switch]$DryRun,
    [switch]$IncludeCargoCache,
    [string]$RootDir = '',
    [switch]$ScanDrives
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# ---------------------------------------------------------------------------
# Format a byte count as a human-readable B / KB / MB / GB / TB string.
# ---------------------------------------------------------------------------
function Format-Size {
    param([long]$Bytes)

    if ($Bytes -lt 0) { $Bytes = 0 }
    $units = @('B', 'KB', 'MB', 'GB', 'TB')
    $index = 0
    [double]$value = [double]$Bytes
    while ($value -ge 1024 -and $index -lt ($units.Count - 1)) {
        $value /= 1024
        $index++
    }
    if ($index -eq 0) { return ('{0} B' -f $Bytes) }
    return ('{0:N2} {1}' -f $value, $units[$index])
}

# ---------------------------------------------------------------------------
# Sum the length of every regular file under a directory. Reparse points are
# excluded so junctions/symlinks cannot cause loops or escape the workspace.
# Permission and race-condition errors are ignored intentionally: this is only
# a size estimate used for reporting.
# ---------------------------------------------------------------------------
function Get-TreeSize {
    param([Parameter(Mandatory)][string]$Path)

    if (-not (Test-Path -LiteralPath $Path -PathType Container)) { return [long]0 }

    $sum = [long]0
    try {
        Get-ChildItem -LiteralPath $Path -File -Recurse -Force `
            -ErrorAction SilentlyContinue -Attributes !ReparsePoint |
            ForEach-Object { $sum += $_.Length }
    } catch {
        # Best-effort only; return whatever was measured.
    }
    return $sum
}

# ---------------------------------------------------------------------------
# Find nested "target" directories with an explicit stack. We stop at each
# target directory (no descending into build output) and skip .git + reparse
# points for safety and speed.
# ---------------------------------------------------------------------------
function Find-NestedTargets {
    param([Parameter(Mandatory)][string]$StartPath)

    $found = @()
    $stack = [System.Collections.Generic.Stack[string]]::new()
    $stack.Push($StartPath)

    while ($stack.Count -gt 0) {
        $current = $stack.Pop()
        $children = @(Get-ChildItem -LiteralPath $current -Directory -Force -ErrorAction SilentlyContinue)
        foreach ($child in $children) {
            if (($child.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -ne 0) { continue }
            if ($child.Name -eq '.git') { continue }
            if ($child.Name -eq 'target') {
                $found += $child.FullName
                continue
            }
            $stack.Push($child.FullName)
        }
    }
    return $found
}

# ---------------------------------------------------------------------------
# Warn (do not crash) when the built executables are still running. On Windows
# a running .exe cannot be deleted; the removal code below skips such files.
# ---------------------------------------------------------------------------
function Warn-IfProcessesRunning {
    $names = @('agent-connector', 'agent-connector-hub')
    $processes = @(Get-Process -Name $names -ErrorAction SilentlyContinue)
    if ($processes.Count -eq 0) { return }

    $list = ($processes | ForEach-Object { '{0} (PID {1})' -f $_.ProcessName, $_.Id }) -join ', '
    Write-Warning ('Build outputs may be locked by running process(es): {0}. ' +
                   'Stop them if you want a fully clean build; locked files will be skipped.' -f $list)
}

# ---------------------------------------------------------------------------
# Remove a build directory one file at a time so a single locked .exe does not
# abort the whole operation. Returns the exact number of bytes actually freed
# (sum of the lengths of successfully deleted files) and a failure count.
# ---------------------------------------------------------------------------
function Remove-TreeSafely {
    param([Parameter(Mandatory)][string]$Path)

    $freed = [long]0
    $failed = 0
    if (-not (Test-Path -LiteralPath $Path -PathType Container)) {
        return [pscustomobject]@{ FreedBytes = $freed; Failed = $failed }
    }

    # Files (and links) first; never follow reparse points.
    $files = @(Get-ChildItem -LiteralPath $Path -File -Recurse -Force `
        -ErrorAction SilentlyContinue -Attributes !ReparsePoint)
    foreach ($file in $files) {
        try {
            Remove-Item -LiteralPath $file.FullName -Force -ErrorAction Stop
            $freed += $file.Length
        } catch {
            $failed++
            Write-Warning ('Skipped locked/inaccessible file: {0}' -f $file.FullName)
        }
    }

    # Then remove now-empty directories, deepest first.
    $dirs = @(Get-ChildItem -LiteralPath $Path -Directory -Recurse -Force `
        -ErrorAction SilentlyContinue -Attributes !ReparsePoint |
        Sort-Object { $_.FullName.Length } -Descending)
    foreach ($dir in $dirs) {
        try { Remove-Item -LiteralPath $dir.FullName -Force -ErrorAction Stop } catch { $failed++ }
    }

    try {
        Remove-Item -LiteralPath $Path -Force -Recurse -ErrorAction Stop
    } catch {
        $failed++
        Write-Warning ('Could not remove build directory {0}: {1}' -f $Path, $_.Exception.Message)
    }

    return [pscustomobject]@{ FreedBytes = $freed; Failed = $failed }
}

# ---------------------------------------------------------------------------
# Delete ONLY *.crate archives directly inside <cargo home>\registry\cache.
# A path guard makes an accidental deletion of registry\src impossible.
# ---------------------------------------------------------------------------
function Remove-CrateArchives {
    param(
        [Parameter(Mandatory)][string]$CacheDir,
        [switch]$WhatIf
    )

    $result = [pscustomobject]@{ Deleted = 0; FreedBytes = [long]0; Failed = 0 }

    $full = [System.IO.Path]::GetFullPath($CacheDir).TrimEnd('\', '/')
    if ($full -notmatch '[\\/]registry[\\/]cache$') {
        throw ('Refusing to clean unexpected cache location: {0}' -f $CacheDir)
    }
    if (-not (Test-Path -LiteralPath $CacheDir -PathType Container)) { return $result }

    $archives = @(Get-ChildItem -LiteralPath $CacheDir -Recurse -File -Filter '*.crate' -Force -ErrorAction SilentlyContinue)
    foreach ($archive in $archives) {
        if ($WhatIf) {
            Write-Host ('  would remove: {0} ({1})' -f $archive.FullName, (Format-Size $archive.Length))
            $result.Deleted++
            $result.FreedBytes += $archive.Length
            continue
        }
        try {
            Remove-Item -LiteralPath $archive.FullName -Force -ErrorAction Stop
            $result.Deleted++
            $result.FreedBytes += $archive.Length
        } catch {
            $result.Failed++
            Write-Warning ('Could not remove cache archive {0}: {1}' -f $archive.FullName, $_.Exception.Message)
        }
    }
    return $result
}

# ---------------------------------------------------------------------------
# Run `cargo clean` for the given workspace directory and report how many bytes
# disappeared from the target folder. Native stderr must not be turned into a
# terminating error, so the preference is relaxed for the external call.
# ---------------------------------------------------------------------------
function Invoke-CargoClean {
    param(
        [Parameter(Mandatory)][string]$TargetDir,
        [Parameter(Mandatory)][string]$WorkDir
    )

    $before = Get-TreeSize -Path $TargetDir
    $success = $false
    $previousLocation = Get-Location
    $previousPreference = $ErrorActionPreference

    try {
        $ErrorActionPreference = 'Continue'
        Set-Location -LiteralPath $WorkDir
        $manifest = Join-Path $WorkDir 'Cargo.toml'
        if (Test-Path -LiteralPath $manifest -PathType Leaf) {
            & cargo clean --manifest-path $manifest
        } else {
            & cargo clean
        }
        $success = ($LASTEXITCODE -eq 0)
    } catch {
        Write-Warning ('cargo clean failed: {0}' -f $_.Exception.Message)
        $success = $false
    } finally {
        Set-Location -LiteralPath $previousLocation.Path
        $ErrorActionPreference = $previousPreference
    }

    $after = Get-TreeSize -Path $TargetDir
    $freed = [Math]::Max([long]0, [long]($before - $after))
    return [pscustomobject]@{ Success = $success; FreedBytes = $freed }
}

# ===========================================================================
# Main
# ===========================================================================
if ([string]::IsNullOrWhiteSpace($RootDir)) {
    $RootDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
}
if (-not (Test-Path -LiteralPath $RootDir -PathType Container)) {
    throw "RootDir does not exist or is not a directory: $RootDir"
}

$targetPath = Join-Path $RootDir 'target'
if ($env:USERPROFILE) {
    $userProfile = $env:USERPROFILE
} else {
    $userProfile = [Environment]::GetFolderPath([Environment+SpecialFolder]::UserProfile)
}
$cargoHome = Join-Path $userProfile '.cargo'
$cachePath = Join-Path $cargoHome 'registry\cache'

Write-Host '=== Rust build-bloat cleanup ==='
Write-Host ('Workspace : {0}' -f $RootDir)
Write-Host ('Cargo cache: {0}' -f $cachePath)
Write-Host 'Size before cleanup:'

$beforeTarget = Get-TreeSize -Path $targetPath
$beforeCache = Get-TreeSize -Path $cachePath
Write-Host ('  target/                 : {0}' -f (Format-Size $beforeTarget))
Write-Host ('  registry\cache (*.crate): {0}' -f (Format-Size $beforeCache))
Write-Host '  registry\src            : never deleted'
Write-Host ''

Warn-IfProcessesRunning

# Collect the root target plus, optionally, nested ones.
$targets = @()
if (Test-Path -LiteralPath $targetPath -PathType Container) { $targets += $targetPath }
if ($ScanDrives) {
    foreach ($nested in (Find-NestedTargets -StartPath $RootDir)) {
        if ($targets -notcontains $nested) { $targets += $nested }
    }
}

# --- Dry run: report only ---------------------------------------------------
if ($DryRun) {
    Write-Host 'DRY RUN - no files will be deleted.'
    $estimate = [long]0
    foreach ($t in $targets) {
        $size = Get-TreeSize -Path $t
        $estimate += $size
        Write-Host ('  would clean target: {0} ({1})' -f $t, (Format-Size $size))
    }
    if ($IncludeCargoCache) {
        $planned = Remove-CrateArchives -CacheDir $cachePath -WhatIf
        $estimate += $planned.FreedBytes
    }
    Write-Host ('Estimated space recoverable: {0} ({1} bytes)' -f (Format-Size $estimate), $estimate)
    return
}

# --- Real cleanup -----------------------------------------------------------
$cargoAvailable = $null -ne (Get-Command cargo -ErrorAction SilentlyContinue)
$totalFreed = [long]0

foreach ($t in $targets) {
    $before = Get-TreeSize -Path $t
    $freed = [long]0
    $workDir = Split-Path -Path $t -Parent

    # Use cargo only for the workspace root or a nested crate that has its own
    # Cargo.toml. Otherwise a plain `cargo clean` could clean the wrong folder.
    $canUseCargo = $cargoAvailable
    if ($t -ne $targetPath) {
        $canUseCargo = $cargoAvailable -and (Test-Path -LiteralPath (Join-Path $workDir 'Cargo.toml') -PathType Leaf)
    }

    if ($canUseCargo) {
        Write-Host ('Running cargo clean for {0}' -f $workDir)
        $cc = Invoke-CargoClean -TargetDir $t -WorkDir $workDir
        $freed = $cc.FreedBytes
        if (-not $cc.Success -or ($before -gt 0 -and $freed -le 0)) {
            Write-Warning ('cargo clean did not fully clean {0}; using safe removal.' -f $t)
            $fallback = Remove-TreeSafely -Path $t
            $freed = [Math]::Max($freed, $fallback.FreedBytes)
        }
    } else {
        if (-not $cargoAvailable) { Write-Host 'cargo was not found in PATH; using safe removal.' }
        Write-Host ('Safely removing {0}' -f $t)
        $fallback = Remove-TreeSafely -Path $t
        $freed = $fallback.FreedBytes
    }

    $totalFreed += $freed
    Write-Host ('  freed from {0}: {1} ({2} bytes)' -f $t, (Format-Size $freed), $freed)
}

if ($IncludeCargoCache) {
    $cr = Remove-CrateArchives -CacheDir $cachePath
    $totalFreed += $cr.FreedBytes
    Write-Host ('  cargo cache archives removed: {0}; freed {1} ({2} bytes)' -f `
        $cr.Deleted, (Format-Size $cr.FreedBytes), $cr.FreedBytes)
    if ($cr.Failed -gt 0) {
        Write-Warning ('{0} cache archive(s) could not be removed.' -f $cr.Failed)
    }
}

$afterTarget = Get-TreeSize -Path $targetPath
$afterCache = Get-TreeSize -Path $cachePath

Write-Host ''
Write-Host '=== Summary ==='
Write-Host ('  target/ after   : {0}' -f (Format-Size $afterTarget))
Write-Host ('  registry/cache after: {0}' -f (Format-Size $afterCache))
Write-Host '  registry/src    : untouched'
Write-Host ('  TOTAL SPACE FREED: {0} ({1} bytes)' -f (Format-Size $totalFreed), $totalFreed)
