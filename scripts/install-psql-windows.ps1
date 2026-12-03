$ErrorActionPreference = 'Stop'

choco install postgresql --no-progress
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$psql = Get-ChildItem "$env:ProgramFiles\PostgreSQL\*\bin\psql.exe" |
    Sort-Object { [version]::Parse("$($_.Directory.Parent.Name).0") } -Descending |
    Select-Object -First 1
if (-not $psql) { throw 'PostgreSQL installation did not provide psql.exe' }

& $psql.FullName --version
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ($env:GITHUB_PATH) {
    $psql.DirectoryName | Out-File -FilePath $env:GITHUB_PATH -Encoding utf8 -Append
} else {
    Write-Output "Add to PATH: $($psql.DirectoryName)"
}
