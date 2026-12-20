# Architecture technique — Smart Energy

## 1. Contexte métier et problématique
L'électricité ne se stocke pas massivement à bas coût : un gestionnaire de réseau ou agrégateur doit anticiper les pointes de demande (notamment en soirée, `17h00–20h59` heure de Londres, et en hiver), tandis qu'un foyer ne dispose pas de repère sur son profil « normal » ni sur l'impact d'une tarification dynamique.

**Problématique** : comment concevoir une plateforme décisionnelle Big Data capable d'absorber un large historique de compteurs intelligents (~168 millions de relevés) tout en intégrant des événements récents et des mises à jour de référentiel sans dupliquer la logique métier ?

## 2. Objectifs et périmètre
- Centraliser et fiabiliser les relevés demi-horaires dans un Lakehouse Delta Lake (Bronze, Silver, Gold).
- Comparer et réconcilier les voies Batch et Streaming dans une architecture Lambda.
- Garantir la qualité des données à l'entrée de Silver et sur Gold via Great Expectations.
- Préparer des indicateurs décisionnels fiables (tendances quotidiennes/mensuelles, profils par foyer et tarif, heures de pointe) et préparer les étapes aval (MLlib, MLOps, restitution, gouvernance).

## 3. Source de données : Low Carbon London
- **Jeu de données** : *Smart meters in London* (UK Power Networks, London Datastore, licence CC-BY).
- **Volumétrie brute** : `168` fichiers CSV, **`167 932 474` lignes**, **`5 566` foyers** (identifiants pseudonymisés `MACxxxxxx`), pas de `30 minutes`, de novembre 2011 à février 2014 (`2011-11-23 09:00:00` → `2014-02-28 00:00:00`).
- **Tarifs** : `Std` (tarif standard fixe) et `ToU` (tarif dynamique *Time-of-Use* ayant reçu des signaux de prix en 2013).
- **Anomalies brutes auditées** : `5 560` valeurs texte `'Null'` (toutes hors grille 30 min), `115 453` clés dupliquées toutes identiques (`0` contradictoire), `5` foyers sans aucune mesure valide, et `0,271 %` de demi-heures manquantes (sans imputation).

## 4. Architecture Lambda et Medallion (Delta Lake)

```mermaid
flowchart LR
    subgraph Sources
        CSV["168 CSV Low Carbon London<br/>(167 932 474 lignes)"]
        PG["PostgreSQL 16 (port 5433)<br/>table public.households (5 561 foyers)"]
        REPLAY["Rejeu historique NDJSON<br/>(26-28 fev. 2014, 488 601 msg)"]
    end

    subgraph Ingestion
        K["Kafka 4.4.0 KRaft (port 29092)<br/>topic se.readings (1 partition)"]
        DEB["Kafka Connect + Debezium 3.7.1<br/>households-cdc -> se.public.households"]
    end

    subgraph Bronze["Bronze (Delta Lake, brut sans perte)"]
        BB["bronze/readings<br/>167 932 474 lignes"]
        BS["bronze/readings_stream<br/>488 601 lignes (REPLAY_SIMULATION)"]
    end

    subgraph Silver["Silver (Delta Lake, nettoye & deduplique)"]
        MOD["Module commun<br/>silver_transforms.py"]
        SB["silver/readings<br/>167 811 461 lignes (28 mois)"]
        SS["silver/readings_stream<br/>483 614 lignes (MERGE Delta)"]
        GXS["Great Expectations<br/>(11 regles Silver)"]
    end

    subgraph Gold["Gold (Delta Lake, analytique)"]
        GMOD["Module commun<br/>gold_transforms.py"]
        GB["gold/batch/* (5 tables)"]
        GS["gold/stream/* (5 tables)"]
        REC["Reconciliation Batch / Stream<br/>(VERDICT: PASS)"]
        GXG["Great Expectations<br/>(10 tables Gold)"]
    end

    CSV --> BB --> MOD --> SB
    REPLAY --> K --> BS --> MOD --> SS
    PG --> DEB
    SB --> GXS
    SS --> GXS
    SB --> GMOD --> GB
    SS --> GMOD --> GS
    GB --> REC
    GS --> REC
    GB --> GXG
    GS --> GXG
```

### Voie Batch
- Ingestion sans perte des 168 CSV vers `data/lakehouse/bronze/readings` (`src/data_engineering/bronze_ingest.py`), vérifiée par empreinte CRC32 identique `(167932474, 360630380048825538)`.
- Nettoyage et dédoublonnage par tranches de 500 foyers vers `data/lakehouse/silver/readings` (`src/data_engineering/silver_build.py` via `silver_transforms.py`), partitionné par `month` (`167 811 461` lignes).

### Voie Streaming (Rejeu simulé)
> **Distinction importante** : la voie rapide ne provient **pas** de compteurs électriques connectés en direct. Il s'agit d'un **rejeu historique simulé** (`source_system = "REPLAY_SIMULATION"`) des relevés bruts du `2014-02-26 00:00:00` au `2014-02-28 00:00:00` (`488 601` messages dans `data/interim/replay_stream.ndjson`), publié dans le topic Kafka `se.readings`.

- `src/ingestion/stream_to_bronze.py` : lecture Spark Structured Streaming (`spark-sql-kafka-0-10_2.13:4.2.0`, `trigger(availableNow=True)`, `maxOffsetsPerTrigger=100000`) vers `data/lakehouse/bronze/readings_stream` avec checkpoint dédié et conservation intégrale des `488 601` messages bruts et métadonnées Kafka.
- `src/ingestion/stream_to_silver.py` : lecture incrémentale Delta (`maxFilesPerTrigger=1`) appelant le **même module** `silver_transforms.py` suivi d'un `Delta MERGE` idempotent sur `(lcl_id, ts, month)` vers `data/lakehouse/silver/readings_stream` (`483 614` lignes après suppression des `4 987` doublons).

### Kafka, Debezium et PostgreSQL CDC
- Infrastructure conteneurisée dans `docker-compose.ingestion.yml` :
  - `se-kafka` (`apache/kafka:4.4.0` en mode KRaft, port `29092`).
  - `se-postgres` (`postgres:16`, port hôte `5433`, `wal_level=logical`) hébergeant le référentiel `public.households` (`5 561` foyers).
  - `se-connect` (`quay.io/debezium/connect:3.7.1.Final`, port `8083`) avec le connecteur `households-cdc` (`pgoutput`, slot `se_households`), publiant l'instantané initial (`5 561` messages `op='r'`) et les modifications (`op='u'`) dans `se.public.households` (`5 563` événements vérifiés).

## 5. Couches Bronze, Silver, Gold et réconciliation
- **Bronze** : données brutes exactes (texte), métadonnées d'ingestion (`ingested_at`, `source_system`).
- **Silver** : typage strict (`kwh` double, `ts` timestamp), filtrage grille 30 min (`minute IN {0,30}`, `second = 0`), dédoublonnage `(lcl_id, ts)`, zéro imputation.
- **Gold** : 5 tables décisionnelles par voie (`daily_consumption`, `monthly_consumption`, `household_consumption`, `tariff_analysis`, `hourly_peak_indicators`) calculées via `src/data_engineering/gold_transforms.py` avec `Delta MERGE` idempotent.
- **Réconciliation Batch / Streaming** (`src/data_engineering/reconcile_gold.py`) : comparaison ligne par ligne sur la fenêtre `2014-02-26 00:00:00` → `2014-02-28 00:00:00` entre la référence Silver Batch filtrée et `gold/stream`. Résultat : **`VERDICT GLOBAL : PASS`** sur les 5 tables (`0` clé manquante, `0` écart entier/booléen, écarts flottants $\le 9{,}6\times 10^{-10}$ kWh dus à l'addition distribuée IEEE-754).

## 6. Qualité des données (Great Expectations)
- **Silver** (`src/data_quality/gx_validate_silver.py`) : `11` règles validées sur `silver/readings` (`2013-06`) et `silver/readings_stream` (`--month ALL`), plus tests négatifs simulés (`--inject-bad`).
- **Gold** (`src/data_quality/gx_validate_gold.py`) : validation complète des `10` tables Gold (`5` Batch + `5` Streaming), incluant unicité, non-nullité, types Spark, bornes métier, cohérence des moyennes et des sommes avec Silver, plus un test négatif contrôlé sur copie temporaire.

## 7. Gouvernance, sécurité et limites connues
- **Secrets** : identifiants PostgreSQL isolés dans `.env` (exclu de Git via `.gitignore` ; modèle dans `.env.example`), jamais journalisés ni commis.
- **Données personnelles (RGPD)** : identifiants pseudonymisés (`MACxxxxxx`), aucune adresse postale ni coordonnée nominative ; minimisation et capacité de suppression ciblée démontrée via Delta Lake (`DELETE`).
- **Limites techniques documentées** :
  1. Le flux Kafka est un **rejeu simulé** (`REPLAY_SIMULATION`), non un compteur temps réel en direct.
  2. **Aucune imputation** des `0,271 %` de demi-heures manquantes ; `5` foyers source sans mesure valide absents.
  3. **Fuseau horaire** : les horodatages `ts` ne présentent aucun saut DST (UTC continu vérifié) ; conversion explicite `from_utc_timestamp(ts, 'Europe/London')` pour les indicateurs horaires.
  4. **Périodes partielles** : `2011-11-23` (`30` créneaux) et `2014-02-28` (`1` créneau `00:00:00`) signalés par `is_partial_period`.
  5. **Sujet Kafka à 1 partition** et contrainte matérielle locale (`15,8 Go` de RAM, exécution Spark séquentielle requise).
