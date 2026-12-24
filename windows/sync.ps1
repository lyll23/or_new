[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$DataRoot,
    [Parameter(Mandatory = $true)][string]$PythonPath,
    [string]$Repository = 'lyll23/or_new',
    [switch]$Worker
)
$ErrorActionPreference = 'Stop'
$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$resolvedDataRoot = [IO.Path]::GetFullPath($DataRoot)
$resolvedPython = [IO.Path]::GetFullPath($PythonPath)
if (-not (Test-Path -LiteralPath $resolvedPython -PathType Leaf)) { throw 'Python executable not found.' }
if ($Repository -notmatch '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$') { throw 'Invalid repository name.' }
if (-not $Worker) {
    # With Windows Terminal as the default host, -WindowStyle Hidden still shows
    # a window, and closing it killed a running ingest (0xC000013A). Hand the
    # work to a process with its own windowless console and return immediately.
    # sync.lock prevents overlap; results are in the log and state files.
    foreach ($value in @($resolvedDataRoot, $resolvedPython, $PSCommandPath)) {
        if ($value.Contains('"')) { throw 'Paths may not contain quotes.' }
    }
    $start = New-Object Diagnostics.ProcessStartInfo
    $start.FileName = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
    $start.Arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -File "{0}" -DataRoot "{1}" -PythonPath "{2}" -Repository "{3}" -Worker' -f $PSCommandPath, $resolvedDataRoot.TrimEnd('\'), $resolvedPython, $Repository
    $start.WorkingDirectory = $repoRoot
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    [void][Diagnostics.Process]::Start($start)
    exit 0
}
$env:PYTHONPATH = Join-Path $repoRoot 'src'
$env:PYTHONUTF8 = '1'
# No token is requested, read, or persisted by this task.
$logDir = Join-Path $resolvedDataRoot '同步记录\计划任务日志'
New-Item -ItemType Directory -Path $logDir -Force | Out-Null
$logFile = Join-Path $logDir ((Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N') + '.log')
try {
    # Windows PowerShell 5.1 turns native stderr into error records. With 'Stop'
    # it ended at the first traceback line and hid the actual cause.
    try { [Console]::OutputEncoding = [Text.Encoding]::UTF8 } catch { }
    $ErrorActionPreference = 'Continue'
    & $resolvedPython -X utf8 -m or_pipeline.sync --repository $Repository --root $resolvedDataRoot 2>&1 |
        ForEach-Object { "$_" } | Out-File -LiteralPath $logFile -Encoding utf8
    $syncExitCode = $LASTEXITCODE
    $ErrorActionPreference = 'Stop'
    "sync exit code: $syncExitCode" | Out-File -LiteralPath $logFile -Append -Encoding utf8
    exit $syncExitCode
} catch {
    $_ | Out-File -LiteralPath $logFile -Append -Encoding utf8
    exit 1
}
