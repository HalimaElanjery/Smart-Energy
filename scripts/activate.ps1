# Active l'environnement Smart Energy (session PowerShell courante uniquement)
$ProjectRoot = Split-Path -Parent $PSScriptRoot

& "$ProjectRoot\.venv\Scripts\Activate.ps1"

$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
$env:PYSPARK_PYTHON = "$ProjectRoot\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$ProjectRoot\.venv\Scripts\python.exe"
$env:PYTHONPATH = $ProjectRoot

Write-Host "Smart Energy actif :" -ForegroundColor Green
java -version 2>&1 | Select-Object -First 1
python --version
