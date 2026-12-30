$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (!(Test-Path $python)) { throw "Create the environment using README.md first." }
if (!$env:WAREHOUSE) {
    & $python pipeline.py fixtures/demo.csv data/control.db
    if ($LASTEXITCODE) { throw "Demo ingestion failed" }
}
& $python -m uvicorn app:app --host 127.0.0.1 --port 8000
