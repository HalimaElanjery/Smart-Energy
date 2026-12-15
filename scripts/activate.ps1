# Active l'environnement Smart Energy (session PowerShell courante uniquement)
$ProjectRoot = Split-Path -Parent $PSScriptRoot

& "$ProjectRoot\.venv-delta\Scripts\Activate.ps1"

$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
$env:PYSPARK_PYTHON = "$ProjectRoot\.venv-delta\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$ProjectRoot\.venv-delta\Scripts\python.exe"
$env:PYTHONPATH = $ProjectRoot
$env:HADOOP_HOME = "D:\hadoop"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"

Write-Host "Smart Energy actif :" -ForegroundColor Green
& "$env:JAVA_HOME\bin\java.exe" -version 2>&1 | ForEach-Object { Write-Host "  $_" } | Select-Object -First 1
python --version


