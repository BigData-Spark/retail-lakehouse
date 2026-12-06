# run_partie1.ps1 - Lance toute la partie 1 dans l'ordre (ingestion -> Bronze -> Silver -> qualite)
# Usage, depuis la racine du projet :  powershell -ExecutionPolicy Bypass -File scripts\run_partie1.ps1
# Prerequis : Docker Desktop ouvert, venv cree (uv venv .venv --python 3.11 ; uv pip install -r requirements.lock)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$racine = (Get-Location).Path

# --- Chargement de config/pipeline.env ---
$cfg = @{}
Get-Content config\pipeline.env | Where-Object { $_ -match '^\s*[^#\s].*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2; $cfg[$k.Trim()] = $v.Trim()
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), "Process")   # lu par producer.py
}
function Stop-Si-Erreur($etape) { if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC a l'etape : $etape" -ForegroundColor Red; exit 1 } }
function Lancer-Spark($script, $packages, [switch]$reseauKafka) {
    $a = @("run", "--rm", "-u", "root", "-v", "${racine}:/app", "-v", "${racine}/.ivy:/tmp/ivy")
    if ($reseauKafka) { $a += @("--network", $cfg.DOCKER_NETWORK) }
    $a += @($cfg.SPARK_IMAGE, "/opt/spark/bin/spark-submit", "--driver-memory", $cfg.DRIVER_MEMORY,
            "--conf", "spark.jars.ivy=/tmp/ivy", "--packages", $packages, "/app/$script")
    & docker @a; Stop-Si-Erreur $script
}
$python = ".venv\Scripts\python.exe"

Write-Host "== 1/8 Dataset ==" -ForegroundColor Cyan
if (-not (Test-Path data\raw\online_retail.csv)) {
    New-Item -ItemType Directory -Force data\raw | Out-Null
    Invoke-WebRequest https://archive.ics.uci.edu/static/public/352/online+retail.zip -OutFile data\raw\online_retail.zip
    Expand-Archive data\raw\online_retail.zip -DestinationPath data\raw -Force
    & $python -c "import pandas as pd; pd.read_excel('data/raw/Online Retail.xlsx', dtype={'InvoiceNo':str,'StockCode':str}).to_csv('data/raw/online_retail.csv', index=False)"
    Stop-Si-Erreur "dataset"
} else { Write-Host "deja present" }

Write-Host "== 2/8 Image Spark ==" -ForegroundColor Cyan
docker image inspect $cfg.SPARK_IMAGE *> $null
if ($LASTEXITCODE -ne 0) { docker build -t $cfg.SPARK_IMAGE docker\spark; Stop-Si-Erreur "image Spark" } else { Write-Host "deja construite" }

Write-Host "== 3/8 Kafka + topic ==" -ForegroundColor Cyan
docker compose up -d kafka; Stop-Si-Erreur "Kafka"
Start-Sleep -Seconds 20
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic $cfg.KAFKA_TOPIC --partitions $cfg.KAFKA_PARTITIONS --replication-factor 1 --bootstrap-server localhost:9092
Stop-Si-Erreur "topic"

Write-Host "== 4/8 Batch -> Bronze ==" -ForegroundColor Cyan
Lancer-Spark "src/bronze/batch_to_bronze.py" $cfg.DELTA_PACKAGE

Write-Host "== 5/8 Producteur Kafka ==" -ForegroundColor Cyan
& $python src\ingestion\producer.py --limit $cfg.PRODUCER_LIMIT --rate $cfg.PRODUCER_RATE; Stop-Si-Erreur "producteur"

Write-Host "== 6/8 Kafka -> Bronze (streaming) ==" -ForegroundColor Cyan
Lancer-Spark "src/bronze/stream_to_bronze.py" "$($cfg.DELTA_PACKAGE),$($cfg.KAFKA_PACKAGE)" -reseauKafka

Write-Host "== 7/8 Bronze -> Silver ==" -ForegroundColor Cyan
Lancer-Spark "src/silver/bronze_to_silver.py" $cfg.DELTA_PACKAGE

Write-Host "== 8/8 Qualite (Great Expectations + test negatif) ==" -ForegroundColor Cyan
Lancer-Spark "src/quality/validate_silver.py" $cfg.DELTA_PACKAGE
Lancer-Spark "tests/test_quality_negative.py" $cfg.DELTA_PACKAGE

Write-Host "PARTIE 1 OK : Silver pret dans data/lakehouse/silver/online_retail" -ForegroundColor Green