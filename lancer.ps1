param(
    [ValidateSet('Auto', 'Demo', 'Complet')][string]$Mode = 'Auto',
    [switch]$Rebuild,
    [switch]$Historique,
    [switch]$Forcer,
    [int]$Jours = 30,
    [int]$SessionsParJour = 1000
)
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Installe Docker Desktop.' }
$memoryText = docker info --format '{{.MemTotal}}' 2>$null
if ($LASTEXITCODE -ne 0) { throw 'Ouvre Docker Desktop et attends que le moteur soit pret.' }
$dockerMemoryGb = [double]$memoryText / 1GB
if ($Mode -eq 'Auto') { $Mode = if ($dockerMemoryGb -lt 12) { 'Demo' } else { 'Complet' } }
if (-not (Test-Path -LiteralPath '.env')) { Copy-Item -LiteralPath '.env.example' -Destination '.env' }
$composeArgs = @('compose', '-f', 'docker-compose.yml')
if ($Mode -eq 'Demo') {
    $composeArgs += @('-f', 'compose.demo.yml')
    & docker compose stop stream-bronze stream-silver stream-gold spark-thrift spark-worker-1 spark-worker-2 spark-master
    & docker compose rm -f stream-bronze stream-silver stream-gold spark-thrift spark-worker-1 spark-worker-2 spark-master
} else {
    & docker compose -f docker-compose.yml -f compose.demo.yml stop stream-local
    & docker compose -f docker-compose.yml -f compose.demo.yml rm -f stream-local
}
Write-Host ('ELAN Big Data - mode {0} - Docker {1:N1} Go' -f $Mode, $dockerMemoryGb)
$missingImage = $false
foreach ($imageName in @('elan/generator:1.0','elan/spark:3.5.3','elan/airflow:2.10.3','elan/superset:4.1.1','elan/boutique:1.0','elan/espace-pro:1.0')) {
    & docker image inspect $imageName --format '{{.Id}}' *> $null
    if ($LASTEXITCODE -ne 0) { $missingImage = $true }
}
if ($Rebuild -or $missingImage) {
    & docker @composeArgs build
    if ($LASTEXITCODE -ne 0) { throw 'Construction Docker echouee. Consulte les erreurs ci-dessus.' }
}
& docker @composeArgs up -d --no-build
if ($LASTEXITCODE -ne 0) { throw 'Demarrage incomplet. Consulte docker compose logs.' }
if ($Mode -eq 'Demo') {
    & docker @composeArgs exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d ecommerce -c "UPDATE control.generator_settings SET events_per_sec=2 WHERE id=1;"'
}
if ($Historique) {
    $historyArgs = @('--days', $Jours, '--sessions-per-day', $SessionsParJour)
    if ($Forcer) { $historyArgs += '--force' }
    & docker @composeArgs run --rm --entrypoint python generator -m generator.commerce_history @historyArgs
    if ($LASTEXITCODE -ne 0) { throw 'Chargement historique echoue.' }
}
# Les initialisations restent définies pour les prochains démarrages ; seuls
# leurs conteneurs terminés avec succès sont retirés de la liste Docker.
foreach ($initService in @('lake-init','kafka-init','commerce-init','airflow-init','connect-init','commerce-connect-init')) {
    $initContainers = & docker @composeArgs ps -a -q $initService
    foreach ($initContainer in $initContainers) {
        if (-not $initContainer) { continue }
        $initInfo = (& docker inspect $initContainer | ConvertFrom-Json)[0]
        if ($initInfo.State.Status -eq 'exited' -and $initInfo.State.ExitCode -eq 0) {
            & docker rm $initContainer > $null
        }
    }
}
& docker @composeArgs ps
Write-Host 'Boutique : http://localhost:8000'
Write-Host 'Espace pro + Big Data : http://localhost:8501'
Write-Host 'Airflow : http://localhost:8080 - MLflow : http://localhost:5000'
Write-Host 'Superset : http://localhost:8088 - Grafana : http://localhost:3000'
Write-Host 'Les premiers lots Delta et les migrations peuvent prendre quelques minutes.'
Write-Host 'Pour ajouter un historique : .\lancer.ps1 -Historique'
