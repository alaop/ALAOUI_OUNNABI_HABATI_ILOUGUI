# Execution complete de la Phase 1 : historique 30 jours + temps reel + batch + evaluation
# Usage : powershell -ExecutionPolicy Bypass -File scripts\run_phase1_complet.ps1 -Reset
#   -Reset       vide les tables de donnees avant de commencer (donnees de test uniquement)
#   -Days 30     nombre de jours d'historique
#   -LiveSeconds 90  duree du test temps reel apres l'historique
param([switch]$Reset, [int]$Days = 30, [int]$LiveSeconds = 90)

Set-Location (Split-Path $PSScriptRoot -Parent)
$py = ".\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"
New-Item -ItemType Directory -Force logs | Out-Null
function Sql([string]$q) { (docker exec postgres psql -U aq_user -d air_quality -t -A -c $q) }

Write-Host "1) Docker (Kafka + PostgreSQL)..." -ForegroundColor Cyan
docker compose up -d | Out-Null
Start-Sleep -Seconds 5

if ($Reset) {
    Write-Host "   Reset des tables de donnees (capteurs conserves)" -ForegroundColor Yellow
    Sql "TRUNCATE raw_measurements, processed_measurements, anomalies, ground_truth_anomalies, daily_aggregates, pipeline_metrics, stream_progress;" | Out-Null
}

Write-Host "2) Consumer en arriere-plan (logs\consumer.log)" -ForegroundColor Cyan
$consumer = Start-Process -FilePath $py -ArgumentList "streaming\consumer.py" `
    -RedirectStandardError "logs\consumer.log" -RedirectStandardOutput "logs\consumer.out" -WindowStyle Hidden -PassThru
Start-Sleep -Seconds 5

Write-Host "3) Historique : $Days jours (logs\backfill.log)..." -ForegroundColor Cyan
Start-Process -FilePath $py -ArgumentList "simulator\producer.py --backfill-days $Days --step-minutes 5 --rate 0.03" `
    -RedirectStandardError "logs\backfill.log" -RedirectStandardOutput "logs\backfill.out" -WindowStyle Hidden -Wait
Get-Content logs\backfill.log -Tail 2

Write-Host "4) Attente : le consumer rattrape l'historique..." -ForegroundColor Cyan
$prev = -1; $stable = 0
while ($stable -lt 3) {
    Start-Sleep -Seconds 5
    $n = [int](Sql "SELECT COALESCE(MAX(messages_processed),0) FROM stream_progress;")
    Write-Host "   messages traites : $n"
    if ($n -eq $prev -and $n -gt 0) { $stable++ } else { $stable = 0 }
    $prev = $n
}

Write-Host "5) Temps reel pendant $LiveSeconds s (logs\simulator.log)..." -ForegroundColor Cyan
Start-Process -FilePath $py -ArgumentList "simulator\producer.py --interval 2 --rate 0.05 --duration $LiveSeconds" `
    -RedirectStandardError "logs\simulator.log" -RedirectStandardOutput "logs\simulator.out" -WindowStyle Hidden -Wait
Start-Sleep -Seconds 70   # laisse passer une fenetre pipeline_metrics complete
Stop-Process -Id $consumer.Id -Force -ErrorAction SilentlyContinue
Get-Content logs\consumer.log -Tail 3

$start = (Get-Date).ToUniversalTime().AddDays(-$Days).ToString("yyyy-MM-dd")
$end = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd")
Write-Host "6) Batch quotidien du $start au $end..." -ForegroundColor Cyan
& $py streaming\daily_batch.py --start $start --end $end 2>&1 | Select-Object -Last 3

Write-Host "7) Evaluation (docs\resultats-phase1.md)" -ForegroundColor Cyan
& $py streaming\evaluate_phase1.py
Write-Host "Termine." -ForegroundColor Green
