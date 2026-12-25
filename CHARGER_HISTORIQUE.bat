@echo off
cd /d "%~dp0"
echo Chargement de 30 jours de donnees synthetiques dans la plateforme ELAN...
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0lancer.ps1" -Historique
pause
