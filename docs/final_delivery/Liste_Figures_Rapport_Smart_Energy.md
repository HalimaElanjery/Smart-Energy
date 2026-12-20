# Figures du rapport technique Smart Energy

Cette liste décrit les figures du [rapport technique officiel](01_Rapport_Technique/Rapport_Technique_Smart_Energy.pdf) de 20 pages. Les pages et légendes ont été rapprochées du PDF livré. Les fichiers PNG sources n’ont pas été retrouvés aux emplacements examinés. Les figures restent consultables dans le rapport.

| Figure | Page | Contenu |
| --- | ---: | --- |
| 1 | 4 | Architecture des flux Batch, Stream et CDC, adaptée du [schéma documenté](../architecture.md). |
| 2 | 9 | Liste des trois DAGs Airflow. |
| 3 | 10 | Version 1 du modèle SmartEnergy_GBT_v2 dans MLflow. |
| 4 | 10 | Métriques du run gbt_v2 dans MLflow, avec les arrondis de l’interface. |
| 5 | 11 | Overview en mode Batch. |
| 6 | 12 | Daily Consumption en mode Batch. |
| 7 | 12 | Monthly Consumption en mode Batch. |
| 8 | 13 | Tariff Analysis en mode Batch, comparaison descriptive. |
| 9 | 13 | Peak Analysis en mode Batch, heures locales de Londres. |
| 10 | 14 | Household Analysis en mode Batch. |
| 11 | 16 | Dashboard Grafana de supervision de l’API. |

## Autres preuves consultées

- La comparaison des modèles est présentée dans le rapport technique et dans [le rapport ML v2](../../reports/ml_v2/model_comparison.md). Les captures ne constituent pas une preuve de cette comparaison.
- Les résultats Great Expectations et de réconciliation sont documentés dans [les rapports qualité](../../reports/quality/).
- Les captures illustrent des états observés à un instant donné. Elles ne démontrent pas à elles seules le fonctionnement complet de la plateforme. Stream correspond à REPLAY_SIMULATION.
