# Matrice de conformité du cahier des charges

Les statuts reposent sur les preuves disponibles et les validations précédentes. Une présence dans le code seule ne démontre pas une exécution. Les preuves historiques ne garantissent pas la disponibilité actuelle des services.

| Exigence | État | Preuve | Fichier ou composant | Action restante |
| --- | --- | --- | --- | --- |
| Kafka et Connect / Debezium | Conforme | Rejeu historique et CDC documentés, Connect répondait lors des vérifications précédentes | Compose ingestion, README, architecture et conteneurs observés | La branche CDC du référentiel reste distincte des mesures |
| Batch et flux | Conforme | Snapshots Bronze et Silver présents | src/data_engineering/bronze_ingest.py ; src/ingestion/ | Stream est REPLAY_SIMULATION |
| Delta et médaillon | Conforme | 14 métadonnées Delta ouvertes avec Delta-rs | data/lakehouse ; docs/silver_contract.md ; docs/gold_contract.md | Versions observées dans le catalogue |
| Great Expectations | Conforme | Rapport historique Gold PASS sur 10 tables, avec 204 contrôles réussis. Le test négatif sur une copie temporaire a détecté les anomalies injectées. | src/data_quality/ ; reports/quality/ | Résultats historiques, non rejoués |
| Réconciliation | Partiellement conforme | PASS sur 483 614 mesures communes | reports/quality/batch_stream_reconciliation.md | Fenêtre fermée du 26 février 2014 à 00:00:00 au 28 février 2014 à 00:00:00 UTC. Les créneaux ultérieurs ne sont pas inclus. |
| Spark SQL et analytics | Conforme | Cinq familles Gold présentes dans chaque voie | src/data_engineering/gold_transforms.py ; Gold | Traitements Spark non relancés |
| MLlib et variables | Conforme | Rapports v2 avec trois régressions, séparation chronologique et audit des retards | src/machine_learning/ ; docs/machine_learning.md | Régression linéaire, aucune preuve de régression logistique |
| Évaluation ML | Conforme | GBT test RMSE 0,1695, MAE 0,0810, R² 0,6789, WAPE 35,59 % | reports/ml_v2/model_comparison.md | Échantillon de 250 foyers, généralisation à évaluer |
| MLflow | Conforme | Le rapport historique indique la présence de SmartEnergy_GBT_v2 version 1 et une concordance des prédictions après rechargement sur 1 000 lignes de test. | docs/mlflow.md ; reports/ml_v2/mlflow_verification.json | Aucun réentraînement |
| Airflow | Conforme | Les trois DAGs sont définis avec `schedule=None`. Les exécutions historiques citées étaient en succès. | dags/ ; reports/orchestration/ | no_table_rebuild ignorée volontairement par Airflow |
| FastAPI | Conforme | 37 tests réussis lors de la validation précédente | backend/ ; backend/tests/ | Aucun nouveau test exécuté pendant la livraison |
| Dashboard métier | Conforme | Six vues testées avec Batch et Stream lors de la validation précédente | frontend/src/ ; frontend/README.md | React tient lieu de solution de restitution équivalente |
| Monitoring | Partiellement conforme | Deux cibles UP et six panneaux constatés lors des vérifications précédentes | monitoring/prometheus/prometheus.yml ; monitoring/grafana/ | Couverture HTTP et Prometheus seulement |
| Catalogue | Conforme | Schémas, types et versions des 14 tables lus directement | docs/catalog/ | Propriétaires à désigner |
| Protection des données | Partiellement conforme | Documentation des données et décisions de gouvernance | docs/final_delivery/Gouvernance_Securite_RGPD.md | Applicabilité juridique et contrôles à faire valider |
| Sécurité technique | Non vérifié | Aucune évaluation technique de sécurité réalisée | Gouvernance documentaire | Faire réaliser une évaluation par un responsable habilité |
| Architecture Lambda | Conforme | Deux voies et transformations communes documentées | docs/architecture.md ; docs/catalog/data_lineage.md | Stream historique simulé |

Le cahier des charges fourni demande au moins un modèle MLlib. La documentation et les rapports montrent une régression linéaire, une forêt aléatoire et un GBT. La mention de régression logistique dans le contexte initial reste non étayée.
