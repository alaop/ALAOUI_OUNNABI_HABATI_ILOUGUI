# Test de bout en bout de la Phase 1 (consumer + simulateur + verification PostgreSQL)
# Usage : powershell -ExecutionPolicy Bypass -File scripts\test_phase1.ps1
param([int]$Duration = 130)

Set-Location (Split-Path $PSScriptRoot -Parent)
$py = ".\.venv\Scripts\python.exe"
New-Item -ItemType Directory -Force logs | Out-Null

Write-Host "1) Demarrage de Docker (Kafka + PostgreSQL)..." -ForegroundColor Cyan
docker compose up -d | Out-Null

Write-Host "2) Demarrage du consumer en arriere-plan (logs\consumer.log)" -ForegroundColor Cyan
$consumer = Start-Process -FilePath $py -ArgumentList "streaming\consumer.py" `
    -RedirectStandardError "logs\consumer.log" -RedirectStandardOutput "logs\consumer.out" `
    -WindowStyle Hidden -PassThru
Start-Sleep -Seconds 5

Write-Host "3) Simulateur pendant $Duration secondes..." -ForegroundColor Cyan
Start-Process -FilePath $py -ArgumentList "simulator\producer.py --interval 2 --rate 0.05 --duration $Duration" `
    -RedirectStandardError "logs\simulator.log" -RedirectStandardOutput "logs\simulator.out" `
    -WindowStyle Hidden -Wait

Write-Host "4) Simulateur arrete. Attente de 20 s pour tester le heartbeat..." -ForegroundColor Cyan
Start-Sleep -Seconds 20
Stop-Process -Id $consumer.Id -Force

Write-Host "`n===== Derniers logs du consumer =====" -ForegroundColor Yellow
Get-Content logs\consumer.log -Tail 8

Write-Host "`n===== stream_progress =====" -ForegroundColor Yellow
docker exec postgres psql -U aq_user -d air_quality -P pager=off -c "SELECT consumer_name, last_event_ts, last_heartbeat, messages_processed FROM stream_progress;"

Write-Host "===== pipeline_metrics (5 dernieres) =====" -ForegroundColor Yellow
docker exec postgres psql -U aq_user -d air_quality -P pager=off -c "SELECT window_start, nb_messages, nb_invalid, avg_latency_ms, p95_latency_ms FROM pipeline_metrics ORDER BY id DESC LIMIT 5;"

Write-Host "===== processed_measurements =====" -ForegroundColor Yellow
docker exec postgres psql -U aq_user -d air_quality -P pager=off -c "SELECT is_valid, COUNT(*) FROM processed_measurements GROUP BY is_valid;"

Write-Host "Test termine." -ForegroundColor Green
