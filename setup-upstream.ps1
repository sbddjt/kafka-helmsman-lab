$ErrorActionPreference = 'Stop'
$target = Join-Path $PSScriptRoot 'upstream/kafka-helmsman'
if (Test-Path $target) {
  Write-Host "Upstream folder exists; leaving it untouched: $target"
  exit 0
}
if (-not (Get-Command git -ErrorAction SilentlyContinue)) { throw 'Git is required.' }
git clone https://github.com/teslamotors/kafka-helmsman.git $target
if ($LASTEXITCODE -ne 0) { throw 'Clone failed.' }
git -C $target checkout --detach 3bd903f2d3e5fb5ea24959e3fd4afcab8a31bf6a
if ($LASTEXITCODE -ne 0) { throw 'Checkout failed.' }
git -C $target rev-parse HEAD
Write-Host 'Original upstream checked out. Do not edit upstream files.'
