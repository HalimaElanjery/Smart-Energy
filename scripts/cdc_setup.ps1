# Volet ingestion : charge households dans PostgreSQL, enregistre le connecteur Debezium (CDC), teste le flux.
# S'arrete au premier probleme. Relancable sans danger. Le test modifie un tarif puis le restaure.
Set-Location D:\smart-energy
function Say($m) { Write-Host "## $m" }
function Fail($m) { Write-Host "## ECHEC : $m"; exit 1 }
$pg = @("exec", "se-postgres", "psql", "-U", "smart_energy", "-d", "smart_energy")

$ready = $false
for ($i = 0; $i -lt 30; $i++) {
  $code = curl.exe -s -o NUL -w "%{http_code}" http://localhost:8083/ 2>$null
  if ($code -eq "200") { $ready = $true; break }
  Start-Sleep 3
}
if (-not $ready) { Fail "Kafka Connect ne repond pas sur le port 8083 (docker logs se-connect --tail 40)" }
Say "Kafka Connect repond"

curl.exe -s http://localhost:8083/connector-plugins -o logs\plugins.json
$plugins = (Get-Content logs\plugins.json -Raw | ConvertFrom-Json) | ForEach-Object { $_.class }
if ($plugins -notcontains "io.debezium.connector.postgresql.PostgresConnector") {
  Say ("plugins disponibles : " + ($plugins -join ", "))
  Fail "plugin PostgresConnector absent"
}
Say "plugin PostgresConnector present"

if (-not (Test-Path data\interim\households.csv)) { Fail "data\interim\households.csv absent" }
$exists = (docker @pg -t -A -c "SELECT to_regclass('public.households') IS NOT NULL;").Trim()
$n = 0
if ($exists -eq "t") { $n = [int](docker @pg -t -A -c "SELECT count(*) FROM households;").Trim() }
if ($n -ne 5561) {
  docker cp data\interim\households.csv se-postgres:/tmp/households.csv | Out-Null
  Get-Content scripts\load_households.sql | docker exec -i se-postgres psql -U smart_energy -d smart_energy -q | Out-Null
  $n = [int](docker @pg -t -A -c "SELECT count(*) FROM households;").Trim()
}
Say "households dans PostgreSQL : $n lignes (attendu 5561)"
if ($n -ne 5561) { Fail "nombre de foyers inattendu" }

$list = curl.exe -s http://localhost:8083/connectors
if ($list -notmatch "households-cdc") {
  $e = @{}; Get-Content .env | ForEach-Object { $k, $v = $_ -split '=', 2; $e[$k] = $v }
  $body = @{
    name = "households-cdc"
    config = @{
      "connector.class" = "io.debezium.connector.postgresql.PostgresConnector"
      "plugin.name" = "pgoutput"
      "database.hostname" = "postgres"
      "database.port" = "5432"
      "database.user" = $e["POSTGRES_USER"]
      "database.password" = $e["POSTGRES_PASSWORD"]
      "database.dbname" = $e["POSTGRES_DB"]
      "topic.prefix" = "se"
      "table.include.list" = "public.households"
      "slot.name" = "se_households"
      "publication.autocreate.mode" = "filtered"
      "snapshot.mode" = "initial"
    }
  } | ConvertTo-Json -Depth 5
  $tmp = Join-Path $env:TEMP "households-cdc.json"
  Set-Content $tmp $body -Encoding ASCII
  $resp = curl.exe -s -X POST -H "Content-Type: application/json" --data-binary "@$tmp" http://localhost:8083/connectors
  Remove-Item $tmp
  if ($resp -match '"error_code"') { Say $resp.Substring(0, [math]::Min(400, $resp.Length)); Fail "enregistrement du connecteur refuse" }
  Say "connecteur enregistre"
} else { Say "connecteur deja enregistre" }

$state = ""
for ($i = 0; $i -lt 20; $i++) {
  Start-Sleep 3
  $st = curl.exe -s http://localhost:8083/connectors/households-cdc/status | ConvertFrom-Json
  $state = "$($st.connector.state)/$($st.tasks[0].state)"
  if ($state -eq "RUNNING/RUNNING") { break }
}
Say "etat du connecteur : $state (attendu RUNNING/RUNNING)"
if ($state -ne "RUNNING/RUNNING") { Fail "connecteur non demarre : curl.exe -s http://localhost:8083/connectors/households-cdc/status" }

function Count-Msgs($pattern) {
  $lines = docker exec se-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic se.public.households --from-beginning --timeout-ms 20000 2>$null
  if ($pattern) { return @($lines | Select-String -SimpleMatch $pattern).Count }
  return @($lines).Count
}
Start-Sleep 10
$total = Count-Msgs $null
Say "messages dans se.public.households : $total (attendu au moins 5561)"
$before = Count-Msgs '"lcl_id":"MAC000002"'
docker @pg -q -c "UPDATE households SET tariff='ToU' WHERE lcl_id='MAC000002';" | Out-Null
Start-Sleep 8
$after = Count-Msgs '"lcl_id":"MAC000002"'
docker @pg -q -c "UPDATE households SET tariff='Std' WHERE lcl_id='MAC000002';" | Out-Null
$final = (docker @pg -t -A -c "SELECT tariff FROM households WHERE lcl_id='MAC000002';").Trim()
Say "messages pour MAC000002 : avant=$before apres=$after (attendu : apres = avant + 1)"
Say "tarif restaure : $final (attendu Std)"
if (($total -ge 5561) -and ($after -eq $before + 1) -and ($final -eq "Std")) { Say "RESULTAT : CDC OPERATIONNEL" } else { Say "RESULTAT : A VERIFIER (voir les lignes ci-dessus)" }
