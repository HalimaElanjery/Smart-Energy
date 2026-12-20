# Smart Energy — Plateforme décisionnelle Big Data

Smart Energy explore la consommation électrique résidentielle à partir du jeu historique Low Carbon London. Le projet associe ingestion, traitement distribué, analyse, prévision et restitution décisionnelle.

## Architecture

- **Batch** ingère les CSV dans Bronze, normalise les relevés dans Silver et agrège les tables Gold avec Spark et Delta Lake.
- **Stream** rejoue une fenêtre historique via Kafka et Spark Structured Streaming. Il s’agit de REPLAY_SIMULATION, sans compteurs physiques connectés en direct.
- **CDC** capture les changements du référentiel PostgreSQL avec Debezium et Kafka Connect.
- Great Expectations contrôle la qualité. La réconciliation Batch/Stream porte sur la fenêtre fermée du 26 février 2014 à 00:00 au 28 février 2014 à 00:00 UTC, borne finale incluse.
- Airflow contient trois DAGs à déclenchement manuel (schedule=None). Un runner Windows local exécute les tâches autorisées. Le service Airflow et le runner doivent partager un jeton local.
- Spark MLlib compare régression linéaire, Random Forest et GBT. Les pipelines v1 et v2 sont conservés dans models/ ; le GBT v2 a été retenu sur la RMSE de validation. L’échantillon ML contient 250 foyers. MLflow suit les expériences et le registre local.
- FastAPI lit les snapshots Gold avec Delta-rs. React présente six vues. Prometheus collecte les métriques de l’API et ses métriques internes ; Grafana les visualise.

Consulter l’[architecture](docs/architecture.md), le [catalogue](docs/catalog/README.md), les [contrats Gold](docs/gold_contract.md), la [modélisation](docs/machine_learning.md) et le [suivi MLflow](docs/mlflow.md).

## Livrables officiels

- [Rapport technique](docs/final_delivery/01_Rapport_Technique/Rapport_Technique_Smart_Energy.pdf)
- [Présentation](docs/final_delivery/02_Presentation/Presentation_Smart_Energy_Final.pptx)
- [Fiche des contributions](docs/final_delivery/03_Contributions/Fiche_Contributions_Smart_Energy.pdf)
- [Guide de démonstration](docs/final_delivery/Guide_Demonstration.docx)

## Prérequis

Windows et PowerShell, Python 3.11, Java 17, Docker Desktop avec Compose et Node.js compatible avec Vite. Le verrou frontend indique Node ^20.19.0 ou >=22.12.0. Prévoir de l’espace pour les CSV et les tables Delta ainsi que suffisamment de RAM pour Spark. Les traitements sont à exécuter un par un.

Les réglages Windows de ce dépôt utilisent des chemins locaux pour Java, Hadoop, le cache Ivy et les fichiers temporaires Spark. Adapter les variables à la machine. Vérifier les chemins dans src/data_engineering/spark_utils.py et src/orchestration/runner_config.py avant toute exécution. Le cache JAR peut être absent sur une nouvelle machine. Spark tentera alors la résolution des dépendances avec Ivy, ce qui exige un accès aux dépôts Maven. Le script scripts/activate.ps1 contient des chemins propres à la machine d’origine.

## Installation locale

Depuis la racine du dépôt, dans PowerShell

~~~powershell
py -3.11 -m venv .venv-delta
.\.venv-delta\Scripts\python.exe -m pip install -r requirements.txt
py -3.11 -m venv .venv-dashboard
.\.venv-dashboard\Scripts\python.exe -m pip install -r backend/requirements.txt
Set-Location .\frontend
npm.cmd ci
Set-Location ..
~~~

Configurer ensuite la session Spark selon les installations locales, par exemple

~~~powershell
$env:JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot'
$env:HADOOP_HOME = 'D:\hadoop'
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv-delta\Scripts\python.exe).Path
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:PYTHONPATH = (Get-Location).Path
~~~

Vérifier ces chemins et la disponibilité de winutils sur Windows. Les valeurs ci-dessus sont des exemples locaux à adapter.

## Données sources

La [fiche London Datastore de UK Power Networks](https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d) propose « low-carbon-london-data-168-files » et « Tariffs » sous licence Creative Commons Attribution. La source annonce 5 567 foyers. Le comptage historique des fichiers du projet a relevé 5 566 identifiants distincts ; ces deux valeurs décrivent des observations différentes. La cause de l’écart n’est pas établie ici. Silver conserve 5 561 foyers après les règles de nettoyage.

Pour une nouvelle installation, télécharger l’archive des 168 CSV et le tableur de tarifs depuis cette fiche. Conserver localement l’archive sous data/raw/lcl_partitioned.zip et le tableur sous data/raw/Tariffs.xlsx. Ces fichiers et les tables générées sont exclus de Git.

L’extraction ci-dessous correspond à la structure « Small LCL Data » de l’archive utilisée dans le projet. Vérifier le contenu de l’archive téléchargée avant de copier. Ces commandes sont destinées à une installation neuve.

~~~powershell
$extract = Join-Path $env:TEMP ([guid]::NewGuid().ToString())
Expand-Archive -LiteralPath .\data\raw\lcl_partitioned.zip -DestinationPath $extract
New-Item -ItemType Directory -Path .\data\raw\lcl\partitioned -Force | Out-Null
Copy-Item -Path (Join-Path $extract 'Small LCL Data\*.csv') -Destination .\data\raw\lcl\partitioned
(Get-ChildItem .\data\raw\lcl\partitioned -Filter *.csv).Count
~~~

Le dossier attendu contient 168 CSV. Si la structure du téléchargement diffère, placer les CSV numérotés dans ce dossier avant l’ingestion.

## Configuration locale des services

Les exemples contiennent des valeurs à remplacer. Créer uniquement les fichiers locaux absents, puis les ouvrir dans un éditeur pour renseigner des valeurs aléatoires et des identifiants locaux. Ne pas publier les fichiers remplis.

~~~powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
if (-not (Test-Path .env.airflow)) { Copy-Item .env.airflow.example .env.airflow }
if (-not (Test-Path .env.airflow.postgres)) { Copy-Item .env.airflow.postgres.example .env.airflow.postgres }
if (-not (Test-Path .env.airflow.runtime)) { Copy-Item .env.airflow.runtime.example .env.airflow.runtime }
notepad .env
notepad .env.airflow
notepad .env.airflow.postgres
notepad .env.airflow.runtime
~~~

Renseigner POSTGRES_USER, POSTGRES_PASSWORD et POSTGRES_DB pour l’ingestion dans .env. Ajouter dans ce même .env la variable GRAFANA_ADMIN_PASSWORD décrite dans .env.grafana.example. Définir AIRFLOW_RUNNER_TOKEN dans .env avec un jeton aléatoire local. Il est lu par Compose et par le runner Windows. Une variable de session de même nom peut prendre priorité sur .env.

Synchroniser les identifiants de base Airflow entre les trois fichiers Airflow et l’URL SQLAlchemy. Encoder les caractères réservés du mot de passe dans l’URL. Générer une clé Fernet valide et un secret webserver aléatoire, puis utiliser les mêmes valeurs dans .env.airflow et .env.airflow.runtime. Renseigner aussi le compte administrateur Airflow dans .env.airflow. Les valeurs REPLACE ne sont pas utilisables telles quelles.

Les ports locaux sont 29092 pour Kafka, 5433 pour PostgreSQL, 8083 pour Connect, 8085 pour Airflow, 8000 pour FastAPI, 5173 pour React, 9090 pour Prometheus et 3000 pour Grafana. Les ports d’ingestion ne sont pas tous liés explicitement à la boucle locale. Vérifier le pare-feu avant de démarrer les services.

## Reconstruction des couches

Les commandes suivantes écrivent des données. Les utiliser dans un environnement neuf ou après avoir vérifié les chemins et l’état des checkpoints. Ne pas les relancer aveuglément sur une installation existante.

~~~powershell
.\.venv-delta\Scripts\python.exe -m src.data_engineering.bronze_ingest --n-files 168
.\.venv-delta\Scripts\python.exe -m src.data_engineering.silver_build
.\.venv-delta\Scripts\python.exe -m src.data_engineering.gold_build --mode batch
.\.venv-delta\Scripts\python.exe -m src.data_engineering.build_households
~~~

Le dernier script produit le référentiel local des foyers. Pour préparer le CDC, démarrer l’ingestion puis examiner scripts/cdc_setup.ps1 avant son exécution. Ce script charge le référentiel et effectue un test de modification puis restauration d’un tarif. Il utilise le conteneur se-postgres et le rôle et la base smart_energy. Vérifier leur concordance avec .env avant de le lancer.

~~~powershell
docker compose -f docker-compose.ingestion.yml up -d
~~~

Après vérification de sa configuration, lancer le script CDC si le test de modification de tarif est acceptable dans cet environnement.

~~~powershell
.\scripts\cdc_setup.ps1
~~~

### Rejeu historique

Le générateur lit les fichiers actifs de Bronze et écrit un fichier NDJSON marqué REPLAY_SIMULATION. Sa borne de fin est incluse.

~~~powershell
.\.venv-delta\Scripts\python.exe -m src.ingestion.make_replay_file
~~~

Le fichier produit est data/interim/replay_stream.ndjson. Pour un topic neuf dédié au rejeu, créer se.readings avec une partition, puis envoyer chaque ligne avec le producteur console Kafka. Le transfert est volumineux. Une nouvelle émission dans un topic existant ajoute des messages et peut fausser la comparaison. Vérifier le topic et les checkpoints avant toute émission.

~~~powershell
docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic se.readings --partitions 1 --replication-factor 1
$previousEncoding = $OutputEncoding
try {
    $OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    Get-Content .\data\interim\replay_stream.ndjson -Encoding UTF8 -ReadCount 1 |
        docker compose -f docker-compose.ingestion.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic se.readings
} finally {
    $OutputEncoding = $previousEncoding
}
~~~

Après émission, les traitements disponibles maintenant lisent les messages présents et s’arrêtent.

~~~powershell
.\.venv-delta\Scripts\python.exe -m src.ingestion.stream_to_bronze
.\.venv-delta\Scripts\python.exe -m src.ingestion.stream_to_silver
.\.venv-delta\Scripts\python.exe -m src.data_engineering.gold_build --mode stream
.\.venv-delta\Scripts\python.exe -m src.data_quality.gx_validate_silver --month ALL
.\.venv-delta\Scripts\python.exe -m src.data_quality.gx_validate_gold
.\.venv-delta\Scripts\python.exe -m src.data_engineering.reconcile_gold
~~~

## Interfaces et orchestration

Lancer chaque commande dans son propre terminal lorsque le processus reste actif. Démarrer l’ingestion avant les Compose qui utilisent le réseau smart-energy_default.

~~~powershell
# Terminal du runner, avec le .env local renseigné
.\.venv-delta\Scripts\python.exe -m src.orchestration.windows_runner
~~~

~~~powershell
docker compose -f docker-compose.airflow.yml config --quiet
docker compose -f docker-compose.airflow.yml up -d
docker compose -f docker-compose.monitoring.yml config --quiet
docker compose -f docker-compose.monitoring.yml up -d
~~~

Airflow est accessible sur http://127.0.0.1:8085. Vérifier que le conteneur atteint le runner via host.docker.internal:8090 et que les jetons concordent. Prometheus est sur http://127.0.0.1:9090 et Grafana sur http://127.0.0.1:3000. Le mot de passe Grafana fourni initialise le compte sur un volume neuf.

Lorsque Gold est disponible, lancer FastAPI et React dans deux autres terminaux depuis la racine.

~~~powershell
.\.venv-dashboard\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
~~~

~~~powershell
Set-Location .\frontend
npm.cmd run dev
~~~

Ouvrir http://127.0.0.1:5173. Comparer Batch et Stream dans les six vues en rappelant la nature simulée du rejeu. Consulter les rapports existants et le [guide de démonstration](docs/final_delivery/Guide_Demonstration.docx) pour préparer la soutenance.

## Résultats historiques et limites

Les résultats sont documentés dans les rapports de [qualité Gold](reports/quality/gold_gx_validation.md), de [réconciliation](reports/quality/batch_stream_reconciliation.md), de [comparaison ML v1](reports/ml/model_comparison.md) et de [comparaison ML v2](reports/ml_v2/model_comparison.md). Les rapports décrivent des exécutions historiques. Le contrôle de réconciliation concerne la fenêtre commune et ne garantit pas une égalité sur toute la période.

Les données brutes, les environnements virtuels, les tables Delta et le suivi MLflow local ne sont pas versionnés. Après un clone, reconstruire les couches ou récupérer une copie autorisée des données. Les six pipelines Spark MLlib sont conservés dans leurs arborescences v1 et v2, avec leurs métadonnées et fichiers Parquet. Les fichiers mlflow_run_spec.json décrivent les expériences. Un registre MLflow local doit être configuré séparément pour retrouver les versions enregistrées.
