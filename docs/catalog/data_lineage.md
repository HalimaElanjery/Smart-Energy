# Provenance des données

```mermaid
flowchart LR
  CSV[CSV historiques] --> BB[Bronze readings]
  BB --> SB[Silver readings]
  RE[Rejeu historique NDJSON] --> K[Kafka se.readings]
  K --> BS[Bronze readings_stream]
  BS --> SS[Silver readings_stream]
  PG[PostgreSQL households] --> DC[Debezium / Kafka Connect]
  DC --> KT[Topic référentiel CDC]
  SB --> GB[Gold batch : cinq familles]
  SS --> GS[Gold stream : cinq familles]
  SB --> ML[Variables et modèles MLlib]
  ML --> MF[MLflow]
  GB --> API[FastAPI Delta-rs]
  GS --> API
  API --> UI[React]
```

## Transformations

Les fichiers CSV alimentent la voie Batch. Le rejeu des mesures historiques passe par Kafka avant la voie Stream. Debezium suit les changements du référentiel PostgreSQL via Kafka Connect. Cette branche CDC documente les changements du référentiel. Son utilisation directe dans les agrégations Gold n’est pas établie par cette revue.

Les deux voies utilisent les transformations Silver et Gold du dépôt. Silver normalise les mesures et élimine les doublons selon les règles du traitement. Gold agrège les mesures par jour, mois, foyer et tarif, tarif, ou heure locale et jour de semaine par tarif. La réconciliation compare les résultats sur la fenêtre commune du 26 février 2014 à 00 h au 28 février à 00 h UTC inclus. Elle ne couvre pas toute l’histoire Batch.

Le ML utilise un échantillon de Silver Batch. Les résultats de modèles sont suivis dans MLflow. Le backend lit les snapshots Gold pour les vues React. Le monitoring suit les métriques HTTP de l’API et la cible Prometheus.

## Relations logiques

`lcl_id` relie les mesures au foyer. `lcl_id, ts` identifie une mesure normalisée. Les agrégations Gold sont calculées depuis Silver, sans clé étrangère physique déclarée. Une jointure temporelle doit respecter le fuseau et le périmètre de source. Les deux voies ne possèdent pas le même historique.
