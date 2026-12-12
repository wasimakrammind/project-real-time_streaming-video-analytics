$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
docker info --format '{{.ServerVersion}}'
if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop and wait for its Linux engine before continuing.' }
docker compose up --build -d
if ($LASTEXITCODE -ne 0) { throw 'Docker build/start failed. Review the output above.' }
python scripts/verify_distributed.py --timeout 900
$verificationExit = $LASTEXITCODE
docker compose logs --no-color | Set-Content -Encoding utf8 docs/compose-runtime.log
if ($verificationExit -ne 0) { throw 'Distributed validation failed. See docs/compose-runtime.log.' }
Write-Host 'Verified Kafka / Spark / Delta. Evidence: docs/distributed-evidence.json'
Write-Host 'Dashboard: http://localhost:8501'
