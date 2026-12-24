[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$DataRoot,
    [Parameter(Mandatory = $true)][string]$PythonPath,
    [string]$Repository = 'lyll23/or_new'
)
$ErrorActionPreference = 'Stop'
$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$resolvedDataRoot = [IO.Path]::GetFullPath($DataRoot)
$resolvedPython = [IO.Path]::GetFullPath($PythonPath)
if (-not (Test-Path -LiteralPath $resolvedPython -PathType Leaf)) { throw 'Python executable not found.' }
if ($Repository -notmatch '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$') { throw 'Invalid repository name.' }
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
    exit $syncExitCode
} catch {
    $_ | Out-File -LiteralPath $logFile -Append -Encoding utf8
    exit 1
}
