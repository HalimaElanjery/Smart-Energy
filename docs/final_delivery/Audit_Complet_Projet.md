# Audit complet du projet Smart Energy

## Périmètre et méthode

Ce bilan rassemble des observations documentaires et des résultats d’exécutions antérieures, dont la consultation historique des métadonnées Delta, de Git et des conteneurs. Aucun traitement Spark, entraînement, déclenchement Airflow ou redémarrage n’a été effectué pour la livraison décrite. La disponibilité actuelle des services et la reproductibilité complète nécessitent des vérifications distinctes.

Le dépôt comportait des modifications et des fichiers non suivis lors de l’observation initiale. Les commits alors consultés portaient sur l’ingestion et la qualité. Ils ne suffisaient pas à attribuer l’ensemble des travaux aux trois membres.

## Résultats par exigence

| Exigence | État | Preuve et test disponible | Composant | Anomalie ou action | Priorité |
| --- | --- | --- | --- | --- | --- |
| Kafka et Connect / Debezium | Conforme | Rejeu historique et CDC documentés, Connect répondait lors des vérifications précédentes | Compose ingestion, README, architecture et conteneurs observés | La branche CDC du référentiel reste distincte des mesures | Faible |
| Batch et flux | Conforme | Snapshots Bronze et Silver présents | src/data_engineering/bronze_ingest.py ; src/ingestion/ | Stream est REPLAY_SIMULATION | Faible |
| Delta et médaillon | Conforme | 14 métadonnées Delta ouvertes avec Delta-rs | data/lakehouse ; docs/silver_contract.md ; docs/gold_contract.md | Versions observées dans le catalogue | Faible |
| Great Expectations | Conforme | Rapport Gold PASS sur 10 tables, 204 contrôles réussis, test négatif détecté | src/data_quality/ ; reports/quality/ | Résultats historiques, non rejoués | Faible |
| Réconciliation | Partiellement conforme | PASS sur 483 614 mesures communes | reports/quality/batch_stream_reconciliation.md | Fenêtre fermée du 26 février 2014 à 00:00:00 au 28 février 2014 à 00:00:00 UTC. Les créneaux ultérieurs ne sont pas inclus. | Moyenne |
| Spark SQL et analytics | Conforme | Cinq familles Gold présentes dans chaque voie | src/data_engineering/gold_transforms.py ; Gold | Traitements Spark non relancés | Faible |
| MLlib et variables | Conforme | Rapports v2 avec trois régressions, séparation chronologique et audit des retards | src/machine_learning/ ; docs/machine_learning.md | Régression linéaire, aucune preuve de régression logistique | Faible |
| Évaluation ML | Conforme | GBT test RMSE 0,1695, MAE 0,0810, R² 0,6789, WAPE 35,59 % | reports/ml_v2/model_comparison.md | Échantillon de 250 foyers, généralisation à évaluer | Moyenne |
| MLflow | Conforme | Vérification historique positive et registre SmartEnergy_GBT_v2 version 1 | docs/mlflow.md ; reports/ml_v2/mlflow_verification.json | Aucun réentraînement | Faible |
| Airflow | Conforme | Dernières exécutions des trois DAGs en succès lors de la vérification précédente | dags/ ; reports/orchestration/ | no_table_rebuild ignorée volontairement par Airflow | Faible |
| FastAPI | Conforme | 37 tests réussis lors de la validation précédente | backend/ ; backend/tests/ | Aucun nouveau test exécuté pendant la livraison | Faible |
| Dashboard métier | Conforme | Six vues testées avec Batch et Stream lors de la validation précédente | frontend/src/ ; frontend/README.md | React tient lieu de solution de restitution équivalente | Faible |
| Monitoring | Partiellement conforme | Deux cibles UP et six panneaux constatés lors des vérifications précédentes | monitoring/prometheus/prometheus.yml ; monitoring/grafana/ | Couverture HTTP et Prometheus seulement | Moyenne |
| Catalogue | Conforme | Schémas, types et versions des 14 tables lus directement | docs/catalog/ | Propriétaires à désigner | Moyenne |
| Protection des données | Partiellement conforme | Documentation des données et décisions de gouvernance | docs/final_delivery/Gouvernance_Securite_RGPD.md | Applicabilité juridique et contrôles à faire valider | Haute |
| Sécurité technique | Non vérifié | Aucune évaluation technique de sécurité réalisée | Gouvernance documentaire | Faire réaliser une évaluation par un responsable habilité | Haute |
| Architecture Lambda | Conforme | Deux voies et transformations communes documentées | docs/architecture.md ; docs/catalog/data_lineage.md | Stream historique simulé | Faible |

## Volumes et périmètre

Les 168 CSV historiques représentent 167 932 474 lignes et 5 566 foyers sources selon l’architecture documentée. Silver Batch compte 167 811 461 lignes et 5 561 foyers. Le rejeu contient 488 601 messages Bronze et 483 614 mesures Silver. La comparaison commune porte sur 483 614 mesures de 4 994 foyers. Les cinq tables Gold ont respectivement 829, 28, 5 561, 2 et 336 lignes en Batch, contre 3, 1, 4 994, 2 et 98 en Stream.

## État des services et tests

Les validations précédentes ont rapporté la disponibilité des services et des interfaces, ainsi que des DAG Runs en succès. Ces observations ne garantissent pas leur disponibilité actuelle. La tâche `no_table_rebuild` était indiquée comme ignorée volontairement dans l’exécution concernée.

## Git et reproductibilité

Les instructions de lancement figurent dans [README.md](../../README.md), [backend/README.md](../../backend/README.md) et [frontend/README.md](../../frontend/README.md). Les données brutes, les environnements locaux et les bases de suivi MLflow doivent être préparés séparément. Les modèles MLlib nécessitent leurs métadonnées et leurs fichiers Parquet. L’état de l’index Git doit être vérifié avant publication. Les procédures de reconstruction peuvent écrire des données et consommer des ressources importantes.

## Priorités

Faire valider la gouvernance et les responsabilités, confirmer les éléments de sécurité par une personne habilitée, puis refaire une vérification courte de disponibilité avant la démonstration. Une extension du monitoring et une validation sur un périmètre plus large constituent des perspectives.
