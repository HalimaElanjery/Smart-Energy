# Fiche de proposition : Smart Energy

**Titre** : Smart Energy, plateforme décisionnelle de prédiction et d'analyse de la consommation électrique
(compteurs intelligents de foyers londoniens)

**Équipe** : rôle 1 (ingestion, lakehouse, qualité) : [nom] ; rôle 2 (analytics, ML) : [nom] ;
rôle 3 (orchestration, visualisation, gouvernance) : [nom]

## 1. Problème métier
L'électricité se stocke mal : un gestionnaire de réseau doit anticiper les pics de demande (le soir, en hiver).
Un foyer, lui, ne sait pas ce qui est « normal » pour lui. Smart Energy anticipe la consommation, repère les
consommations inhabituelles et identifie les heures de forte demande pour orienter des actions d'optimisation.

## 2. Sources de données
| Source | Nature | Volume | Accès |
|---|---|---|---|
| Low Carbon London (UK Power Networks, London Datastore, licence CC-BY) | relevés toutes les 30 min, nov. 2011 à fév. 2014 | 167,9 M de lignes, 5 566 foyers, 168 fichiers CSV | fichiers (batch) |
| Rejeu de relevés 2013-2014 dans Kafka | flux **simulé** à partir de vraies données historiques | quelques mois de relevés | flux Kafka |
| Table des foyers (identifiant, tarif) dans PostgreSQL | référentiel modifiable | 5 561 lignes | CDC avec Debezium |

Le flux n'est pas un compteur en direct : c'est un rejeu, présenté comme tel dans le rapport.

## 3. Architecture : Lambda, en médaillon (Bronze, Silver, Gold sur Delta Lake)
Lambda convient : gros historique en batch (167,9 M de lignes) et besoin de faible latence pour les nouveaux
relevés. Les deux voies se rejoignent dans Gold. Le risque, dupliquer la logique métier, est traité avec un module
unique de nettoyage et de variables appelé par les deux voies. Limites : le rejeu n'est pas un vrai temps réel ;
le coût du double chemin est assumé pour la démonstration.

## 4. Question prédictive et indicateurs
Prédire la consommation d'un foyer à t+30 min (puis t+24 h si le temps le permet) avec Spark MLlib, comparée à
deux références simples (valeur précédente, même heure la veille). Évaluation chronologique, sans fuite
temporelle : MAE, RMSE, WAPE (le MAPE explose avec des valeurs proches de 0). Indicateurs de décision :
heures de pic, part de la consommation en période de pointe, écarts réel/prédit signalant des anomalies.

## 5. Données personnelles et RGPD
La consommation d'un foyer révèle ses habitudes : c'est une donnée personnelle, même pseudonymisée (identifiants
du type MAC000002, sans adresse). Mesures : minimisation, pas de ré-identification, accès par rôle, durée de
conservation, droit à l'effacement (`DELETE` Delta testé), registre des traitements dans le catalogue.

## 6. Répartition et stack
- Rôle 1 : Kafka, Debezium, PostgreSQL, Delta Lake, Great Expectations, Spark
- Rôle 2 : Spark SQL (cube Gold), variables, Spark MLlib
- Rôle 3 : Docker Compose, Airflow, MLflow, Superset, Grafana, catalogue, sécurité
- Contrainte : exécution locale sur PC à 16 Go de RAM, via Docker Compose
