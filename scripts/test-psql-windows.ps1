# The runner can provide working clients outside PATH. Reusing one must
# succeed even when the package repository is unavailable.
$ErrorActionPreference = 'Stop'
function choco { throw 'Tried to install PostgreSQL despite a working client' }

$env:PGBIN = (Get-Command psql.exe -CommandType Application).Source | Split-Path
$env:PATH = ($env:PATH.Split([IO.Path]::PathSeparator) |
    Where-Object { $_ -ne $env:PGBIN }) -join [IO.Path]::PathSeparator
$env:GITHUB_PATH = New-TemporaryFile
try {
    & "$PSScriptRoot/install-psql-windows.ps1"
    if ((Get-Content $env:GITHUB_PATH -Raw).Trim() -ne $env:PGBIN) {
        throw 'Expected the provisioned client directory on GITHUB_PATH'
    }
} finally {
    Remove-Item -LiteralPath $env:GITHUB_PATH
}
