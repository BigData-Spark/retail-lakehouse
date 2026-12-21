# run_partie3.ps1 - Demarre la plateforme de la partie 3 (Airflow, MLflow, Superset, Grafana, Postgres)
# Usage, depuis la racine du projet :
#   powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1                 # demarre la plateforme
#   powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -RunPipeline    # + lance le DAG et attend le resultat
#   powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -BootstrapSuperset   # cree le dashboard Superset
# Prerequis : Docker Desktop ouvert, dataset dans data\raw\online_retail.csv (cree par run_partie1.ps1).
param([switch]$RunPipeline, [switch]$BootstrapSuperset)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$racine = (Get-Location).Path
function Stop-Si-Erreur($etape) { if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC a l'etape : $etape" -ForegroundColor Red; exit 1 } }

# --- 1. Fichier .env (secrets) : genere une seule fois, jamais commite ---
Write-Host "== 1/5 Configuration (.env) ==" -ForegroundColor Cyan
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
function New-Secret {
    $c = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    $b = New-Object byte[] 24; $rng.GetBytes($b)
    -join ($b | ForEach-Object { $c[$_ % $c.Length] })
}
if (-not (Test-Path .env)) {
    $texte = (Get-Content .env.example -Raw).TrimStart([char]0xFEFF)
    $b = New-Object byte[] 32; $rng.GetBytes($b)
    $fernet = [Convert]::ToBase64String($b).Replace("+", "-").Replace("/", "_")
    $texte = $texte.Replace("CHANGE_ME_FERNET", $fernet)
    while ($texte -match "CHANGE_ME") { $texte = ([regex]"CHANGE_ME").Replace($texte, (New-Secret), 1) }
    [IO.File]::WriteAllText("$racine\.env", $texte, (New-Object Text.UTF8Encoding($false)))
    Write-Host ".env cree avec des secrets aleatoires (mots de passe : voir .env)"
} else { Write-Host ".env deja present" }
# Chemin du projet vu par Docker (utilise par les taches du DAG) : toujours remis a jour
$hote = $racine.Replace("\", "/")
$env_ = (Get-Content .env -Raw)
if ($env_ -match "(?m)^HOST_PROJECT_DIR=.*$") { $env_ = $env_ -replace "(?m)^HOST_PROJECT_DIR=.*$", "HOST_PROJECT_DIR=$hote" }
else { $env_ += "`nHOST_PROJECT_DIR=$hote`n" }
[IO.File]::WriteAllText("$racine\.env", $env_, (New-Object Text.UTF8Encoding($false)))
$cfg = @{}
Get-Content .env | Where-Object { $_ -match '^\s*[^#\s].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $cfg[$k.Trim()] = $v.Trim() }

# --- 2. Image Spark (partie 1) ---
Write-Host "== 2/5 Image Spark ==" -ForegroundColor Cyan
docker image inspect retail-spark:3.5.3 *> $null
if ($LASTEXITCODE -ne 0) { docker build -t retail-spark:3.5.3 docker\spark; Stop-Si-Erreur "image Spark" } else { Write-Host "deja construite" }

# --- 3. Construction et demarrage ---
Write-Host "== 3/5 Construction des images et demarrage ==" -ForegroundColor Cyan
New-Item -ItemType Directory -Force data, .ivy | Out-Null
docker compose build; Stop-Si-Erreur "docker compose build"
docker compose up -d; Stop-Si-Erreur "docker compose up"
Start-Sleep -Seconds 15
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic $cfg.KAFKA_TOPIC --partitions $cfg.KAFKA_PARTITIONS --replication-factor 1 --bootstrap-server localhost:9092
Stop-Si-Erreur "topic Kafka"

# --- 4. Attente des interfaces ---
Write-Host "== 4/5 Attente des services ==" -ForegroundColor Cyan
$services = [ordered]@{ "Airflow" = "http://127.0.0.1:8080/health"; "MLflow" = "http://127.0.0.1:5000/health";
                        "Superset" = "http://127.0.0.1:8088/health"; "Grafana" = "http://127.0.0.1:3000/api/health" }
foreach ($nom in $services.Keys) {
    $ok = $false
    for ($i = 0; $i -lt 90 -and -not $ok; $i++) {
        try { $ok = (Invoke-WebRequest $services[$nom] -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200 } catch { Start-Sleep -Seconds 5 }
    }
    if ($ok) { Write-Host "$nom : OK" -ForegroundColor Green } else { Write-Host "$nom : ne repond pas (docker compose logs $($nom.ToLower()))" -ForegroundColor Red; exit 1 }
}

# --- 5. Options ---
if ($RunPipeline) {
    Write-Host "== Lancement du DAG retail_lakehouse_pipeline ==" -ForegroundColor Cyan
    for ($i = 0; $i -lt 30; $i++) { if ((docker exec airflow-scheduler airflow dags list 2>$null) -match "retail_lakehouse_pipeline") { break }; Start-Sleep -Seconds 5 }
    docker exec airflow-scheduler airflow dags unpause retail_lakehouse_pipeline | Out-Null
    docker exec airflow-scheduler airflow dags trigger retail_lakehouse_pipeline; Stop-Si-Erreur "declenchement du DAG"
    do {
        Start-Sleep -Seconds 20
        $runs = docker exec airflow-scheduler airflow dags list-runs -d retail_lakehouse_pipeline -o json | ConvertFrom-Json
        $etat = ($runs | Sort-Object start_date -Descending | Select-Object -First 1).state
        Write-Host "etat du run : $etat"
    } while ($etat -in @("queued", "running"))
    if ($etat -ne "success") { Write-Host "Le DAG a echoue : voir http://127.0.0.1:8080" -ForegroundColor Red; exit 1 }
    Write-Host "DAG termine avec succes" -ForegroundColor Green
}
if ($BootstrapSuperset) {
    Write-Host "== Creation du dashboard Superset ==" -ForegroundColor Cyan
    docker run --rm --network retail-lakehouse_default -v "${hote}/superset:/app/superset:ro" `
        -e SUPERSET_ADMIN_PASSWORD=$($cfg.SUPERSET_ADMIN_PASSWORD) -e SUPERSET_RO_PASSWORD=$($cfg.SUPERSET_RO_PASSWORD) `
        retail-tools:1.0 python /app/superset/bootstrap_dashboard.py
    Stop-Si-Erreur "bootstrap Superset"
}

Write-Host "`nPARTIE 3 PRETE" -ForegroundColor Green
Write-Host "Airflow  http://127.0.0.1:8080  (admin / AIRFLOW_ADMIN_PASSWORD dans .env)"
Write-Host "MLflow   http://127.0.0.1:5000"
Write-Host "Superset http://127.0.0.1:8088  (admin / SUPERSET_ADMIN_PASSWORD, ou analyste)"
Write-Host "Grafana  http://127.0.0.1:3000  (admin / GRAFANA_ADMIN_PASSWORD)"
