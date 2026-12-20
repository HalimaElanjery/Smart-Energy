# Rapport de finalisation de la présentation Smart Energy

## Livrables

Ce bilan décrit la préparation historique d’une présentation. La [présentation officielle](02_Presentation/Presentation_Smart_Energy_Final.pptx) contient 15 diapositives et 15 parties de notes.

- [Présentation officielle](02_Presentation/Presentation_Smart_Energy_Final.pptx)
- [Rapport technique](01_Rapport_Technique/Rapport_Technique_Smart_Energy.pdf)
- [Fiche des contributions](03_Contributions/Fiche_Contributions_Smart_Energy.pdf)
- [Checklist de soutenance](Checklist_Preparation_Soutenance.md)

## Opérations réalisées

| Élément | Résultat |
| --- | --- |
| Couverture | Les noms figurent dans la présentation officielle. Leur orthographe et les champs de couverture restent à confirmer par le trinôme. |
| Architecture | Schéma existant conservé. Les voies et couches concordent avec le schéma documenté dans [architecture.md](../architecture.md). Aucun schéma externe ajouté. |
| Diapositive 10 | Liste Airflow des trois DAGs et métriques du run MLflow gbt_v2 intégrées. La fiche de version 1 et le détail d’un run Airflow sont conservés dans les captures. |
| Diapositive 12 | Six captures Batch intégrées, avec leurs titres et la mention REPLAY_SIMULATION pour Stream. |
| Diapositive 13 | Capture du dashboard Grafana renommé, avec rappel du périmètre de supervision de l’API. |
| Notes | Notes orales révisées sur les 15 diapositives. Les chiffres du contenu source ont été conservés. |

## Captures et preuves

Le bilan historique mentionne les captures suivantes. Les noms sont conservés comme repères de préparation. Les fichiers PNG individuels n’ont pas été retrouvés dans le dossier relatif précédemment indiqué et leur autorisation de diffusion reste à confirmer.

| Noms cités dans le bilan initial | Observation rapportée |
| --- | --- |
| overview.png, daily.png, monthly.png, tariffs.png, peaks.png, households.png | Pages React en Batch avec indicateurs et graphiques. Les tableaux paginés sont accessibles dans les pages concernées. |
| airflow-dags.png, airflow-dags-focus.png, airflow-detail.png | Liste des trois DAGs et détail d’une exécution du DAG de supervision du rejeu. |
| mlflow-version.png, mlflow-version-focus.png | Fiche de version 1 de SmartEnergy_GBT_v2. |
| mlflow-metrics.png, mlflow-metrics-focus.png | Métriques du run gbt_v2, avec les arrondis de l’interface. |
| grafana-complet.png | Dashboard Smart Energy - API Monitoring, UID `ad8n82v`, six panneaux. La disponibilité affichait UP lors de la capture. |
| mlflow-registry.png | Capture intermédiaire comportant une fenêtre contextuelle MLflow. |

La présentation officielle contient des illustrations intégrées. Le bilan initial indique que MLflow avait été consulté avec un serveur local temporaire sur une copie SQLite. Ce serveur avait été arrêté après les captures. Aucun entraînement n’était rapporté pendant cette préparation.

Les vues React illustrées sont en Batch. Stream correspond à REPLAY_SIMULATION. Une capture décrit un instant donné et ne démontre pas à elle seule le fonctionnement complet de la plateforme.

## Renommage Grafana autorisé

La configuration [smart-energy-api.json](../../monitoring/grafana/provisioning/dashboards/json/smart-energy-api.json) définit le dashboard Smart Energy - API Monitoring avec l’UID `ad8n82v` et six panneaux. Le bilan précédent rapporte un renommage autorisé du dashboard existant. Le présent contrôle documentaire confirme le titre et l’UID du JSON. L’état actuel de Grafana n’a pas été interrogé.

## Validations exécutées

Le bilan initial rapporte les opérations suivantes sur la copie alors examinée.

- Import, export et réimport du PowerPoint.
- Contrôle du nombre de diapositives et de notes, de l’intégrité ZIP et de la syntaxe XML.
- Contrôle des relations internes du fichier PPTX.
- Contrôle des images intégrées aux diapositives 10, 12 et 13.
- Rendu et inspection de la planche d’ensemble et des diapositives modifiées.
- Comparaison des textes avec la source, dont le sous-titre relatif à REPLAY_SIMULATION sur la diapositive 12.

Le présent contrôle documentaire confirme la présence de 15 diapositives et de 15 parties de notes dans le fichier officiel. Le mode diaporama et la lisibilité sur le vidéoprojecteur restent à vérifier avant la soutenance.

## Limites et vérifications restantes

- Le mode diaporama dans PowerPoint n’a pas été testé. Vérifier le rendu sur l’ordinateur de soutenance, en particulier les captures de la diapositive 12.
- Les captures montrent des instants précis. Les compteurs Grafana peuvent varier avec le trafic.
- Le contrôle visuel des pages React confirme les données affichées dans les vues consultées. Il ne remplace pas un test exhaustif de tous les filtres.
- Confirmer les informations de couverture avec le trinôme.
- Stream correspond à un rejeu historique simulé. La réconciliation couvre la fenêtre du 26 février 2014 à 00 h au 28 février 2014 à 00 h UTC inclus.
