$ErrorActionPreference = 'Stop'

function Find-Psql {
    # GitHub's image exposes PGBIN without adding it to PATH. Chocolatey
    # installs under Program Files and may leave the current PATH unchanged.
    $candidates = @(
        if ($env:PGBIN) { Join-Path $env:PGBIN 'psql.exe' }
        (Get-Command psql.exe -CommandType Application -ErrorAction SilentlyContinue).Source
        Get-ChildItem "$env:ProgramFiles/PostgreSQL/*/bin/psql.exe" -ErrorAction SilentlyContinue |
            Sort-Object FullName -Descending | Select-Object -ExpandProperty FullName
    )
    foreach ($path in $candidates) {
        if (-not $path -or -not (Test-Path -LiteralPath $path -PathType Leaf)) { continue }
        try {
            $version = & $path --version
            if ($LASTEXITCODE -eq 0 -and $version -match '^psql \(PostgreSQL\) \d+') {
                Write-Host "$version at $path"
                return Split-Path -Parent $path
            }
        } catch {
            Write-Warning "Cannot run $path. $_"
        }
    }
}

$bin = Find-Psql
if (-not $bin) {
    choco install postgresql --no-progress -y
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $bin = Find-Psql
    if (-not $bin) { throw 'PostgreSQL installation did not provide a working psql.exe' }
}
if ($env:GITHUB_PATH) {
    $bin | Out-File -FilePath $env:GITHUB_PATH -Encoding utf8 -Append
} else {
    Write-Output "Add to PATH: $bin"
}
