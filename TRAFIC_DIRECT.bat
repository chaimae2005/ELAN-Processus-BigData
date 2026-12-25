@echo off
cd /d "%~dp0"
echo Trafic en direct sur la boutique ELAN pendant 30 minutes. Fermer avec Ctrl+C.
docker compose -f docker-compose.yml run --rm --no-deps --entrypoint python generator -m generator.commerce_live --minutes 30 %*
pause
