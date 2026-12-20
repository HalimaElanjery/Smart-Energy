# Audit final des livrables Smart Energy

## Verdict

**Préparation partielle.** Les chiffres ML et les schémas du catalogue concordent avec les preuves consultées. Le dossier peut servir de support à la soutenance après revue des réserves ci-dessous. La validation finale reste ouverte, notamment pour le contrôle des secrets demandé et la gouvernance. Aucun livrable existant n’a été corrigé pendant cet audit.

## Périmètre et méthode

La revue initiale a porté sur les documents Markdown, le contenu des fichiers Word et PowerPoint, les notes de présentation et les rapports techniques cités. Les métadonnées Delta avaient été ouvertes avec Delta-rs. Le PDF officiel dans [le dossier du rapport](01_Rapport_Technique/Rapport_Technique_Smart_Energy.pdf) comporte 20 pages. La présentation officielle comporte 15 diapositives. Les constats des versions précédentes restent historiques.

Les résultats d’exécution cités proviennent de rapports antérieurs. Cette révision documentaire n’a relancé aucun traitement Spark, entraînement, DAG ou service. Elle n’atteste pas la disponibilité actuelle des interfaces.

## Contrôles réussis

| Contrôle | Résultat et preuve |
| --- | --- |
| Métriques GBT v2 | RMSE 0,1695, MAE 0,0810, R² 0,6789 et WAPE 35,59 % concordent dans le rapport, la diapositive 8 et la matrice avec reports/ml_v2/model_comparison.md, ligne GBT du test. Le catalogue décrit des tables et ne contient pas de métriques de modèle. |
| Noms des modèles | Le rapport emploie LinearRegression et « Linéaire ». La matrice précise « régression linéaire ». Les estimateurs déclarés dans src/machine_learning/train_model.py sont LinearRegression, RandomForestRegressor et GBTRegressor. Aucune preuve de régression logistique n’a été relevée dans ces éléments. |
| Rejeu et réconciliation | Le rapport et la matrice mentionnent REPLAY_SIMULATION. Le rapport et la provenance donnent la fenêtre du 26 février 2014 à 00 h au 28 février 2014 à 00 h UTC inclus, avec 483 614 mesures communes. reports/quality/batch_stream_reconciliation.md conclut PASS sur cette fenêtre. Il ne démontre pas une égalité sur toute l’histoire Batch. |
| Échantillon ML | Le rapport et la diapositive 8 indiquent 250 foyers. docs/machine_learning.md précise 250 parmi 5 561, dont 199 Std et 51 ToU. |
| Catalogue | Les 14 chemins uniques ont été ouverts. Les noms, types et nullabilités des colonnes correspondent à 14 snapshots sur 14. Les versions et colonnes de partition concordent également sur 14 sur 14. Les clés sont des conventions métier, pas des contraintes physiques attestées. |
| Volumes | Le rapport et les diapositives reprennent 167 932 474 lignes brutes, 5 566 identifiants sources et 167 811 461 mesures Silver Batch pour 5 561 foyers. Le rapport et la matrice reprennent 483 614 mesures pour la fenêtre de rejeu. Ces chiffres sont documentaires, sans recomptage des données métier. |
| Présentation | 15 diapositives et 15 parties de notes présentes. Les notes comportent une référence et un commentaire lié au thème de chaque diapositive. Le rapport et la présentation suivent le même parcours général, avec un niveau de détail différent. |
| Gouvernance | Gouvernance_Securite_RGPD.md et la matrice signalent les décisions ouvertes. Le rapport mentionne l’absence d’attestation juridique ou technique de sécurité. Le monitoring est présenté comme centré sur l’API et Prometheus. |
| Trinôme | La [fiche officielle](03_Contributions/Fiche_Contributions_Smart_Energy.pdf) présente les contributions déclarées. Leur validation relève des membres concernés. Un historique Git ne suffit pas à attribuer automatiquement l’ensemble des travaux. |

## Écarts et informations manquantes

| Priorité | Constat | Correction recommandée |
| --- | --- | --- |
| Haute | Des contrôles documentaires de motifs sensibles ont été réalisés. Ils ne garantissent pas l’absence de secrets ou de données personnelles dans les captures. | Faire vérifier visuellement les images et les conditions de diffusion avant publication. |
| Haute | La conformité juridique, les responsabilités, la conservation et les contrôles techniques de sécurité ne sont pas attestés. La gouvernance les signale comme ouverts. | Faire valider les décisions et le périmètre applicable par les responsables compétents. |
| Moyenne | La diapositive 5 mentionne REPLAY_SIMULATION. La diapositive 7 distingue le rejeu des mesures du CDC du référentiel. | Vérifier la lisibilité des termes en mode diaporama. |
| Moyenne | La réconciliation concerne la fenêtre fermée du 26 février 2014 à 00:00:00 au 28 février 2014 à 00:00:00 UTC. | Préciser oralement que les créneaux suivants sont hors périmètre. |
| Moyenne | La diapositive 9 nomme Linear Regression, Random Forest et GBT. Elle indique la sélection du GBT v2 sur la RMSE de validation. | Conserver cette distinction entre validation et test. |
| Moyenne | La diapositive 14 présente les limites de gouvernance et les validations de sécurité à compléter. | Rappeler que la conformité juridique reste à confirmer. |
| Faible | Le dictionnaire décrit day_of_week_london comme un jour « selon Spark ». Le calcul transforme la convention native pour obtenir lundi = 1 et dimanche = 7. | Préciser cette convention dans le dictionnaire, conformément à gold_transforms.py et au contrat Gold. |
| Faible | Le contrat Silver qualifie UTC/GMT de probable, tandis que le contrat Gold décrit une convention UTC vérifiée empiriquement. | Présenter UTC comme convention de traitement et conserver la réserve sur l’origine des horodatages. |
| À compléter | Les contributions figurent dans la fiche officielle. Les propriétaires du catalogue ne sont pas désignés. | Faire confirmer les responsabilités et les décisions de gouvernance. |

## Limites de la conclusion

Les preuves de monitoring et de tests mentionnées dans les livrables sont historiques. Elles ne garantissent pas la disponibilité des interfaces le jour de la soutenance. Le contrôle des schémas ne démontre pas à lui seul la qualité des données. La présence des documents de gouvernance ne constitue pas une attestation de conformité.

Les observations sur les anciennes versions restent des éléments historiques. La disponibilité des services et la confidentialité visuelle des livrables nécessitent une vérification distincte.
