@echo off
cd /d "%~dp0"
echo Pic de paiements refuses pendant 6 minutes : declenche l'alerte AL-01.
docker compose -f docker-compose.yml run --rm --no-deps --entrypoint python generator -m generator.commerce_live --minutes 6 --scenario AL-01 --sessions-par-minute 90
pause
