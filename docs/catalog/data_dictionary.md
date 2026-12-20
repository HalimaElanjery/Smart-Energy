# Dictionnaire des données

Les types sont ceux des snapshots Delta observés. La nullabilité technique figure dans le [catalogue](data_catalog.yml). Les unités décrivent les champs agrégés selon les contrats Silver et Gold.

## bronze/readings

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `lcl_id` | `string` | Identifiant pseudonymisé du foyer |
| `tariff_type` | `string` | Tarif brut |
| `datetime_raw` | `string` | Horodatage brut |
| `kwh_raw` | `string` | Consommation brute |
| `source_file` | `string` | Fichier d’origine |
| `source_system` | `string` | Origine technique |
| `batch_id` | `integer` | Identifiant de lot |
| `ingested_at` | `timestamp` | Horodatage d’ingestion |

## bronze/readings_stream

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `lcl_id` | `string` | Identifiant pseudonymisé du foyer |
| `tariff_type` | `string` | Tarif brut |
| `datetime_raw` | `string` | Horodatage brut |
| `kwh_raw` | `string` | Consommation brute |
| `raw_value` | `string` | Message brut |
| `kafka_topic` | `string` | Sujet Kafka |
| `kafka_partition` | `integer` | Partition Kafka |
| `kafka_offset` | `long` | Position dans la partition |
| `kafka_timestamp` | `timestamp` | Horodatage du message |
| `source_system` | `string` | Origine technique |
| `ingested_at` | `timestamp` | Horodatage d’ingestion |

## silver/readings

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `lcl_id` | `string` | Identifiant pseudonymisé du foyer |
| `tariff` | `string` | Tarif Std ou ToU |
| `ts` | `timestamp` | Horodatage de mesure |
| `kwh` | `double` | Énergie mesurée en kWh |
| `month` | `string` | Mois civil au format AAAA-MM |
| `silver_processed_at` | `timestamp` | Horodatage de traitement Silver |

## silver/readings_stream

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `lcl_id` | `string` | Identifiant pseudonymisé du foyer |
| `tariff` | `string` | Tarif Std ou ToU |
| `ts` | `timestamp` | Horodatage de mesure |
| `kwh` | `double` | Énergie mesurée en kWh |
| `source_system` | `string` | Origine technique |
| `kafka_partition` | `integer` | Partition Kafka |
| `kafka_offset` | `long` | Position dans la partition |
| `ingested_at` | `timestamp` | Horodatage d’ingestion |
| `month` | `string` | Mois civil au format AAAA-MM |
| `silver_processed_at` | `timestamp` | Horodatage de traitement Silver |

## gold/daily_consumption

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `reading_date` | `date` | Date de mesure |
| `n_households` | `long` | Nombre de foyers distincts |
| `n_measures` | `long` | Nombre de mesures |
| `total_kwh` | `double` | Énergie cumulée en kWh |
| `n_distinct_slots` | `integer` | Nombre de créneaux distincts |
| `avg_kwh_per_measure` | `double` | Énergie moyenne par mesure en kWh |
| `avg_kwh_per_household` | `double` | Énergie moyenne par foyer en kWh |
| `is_partial_period` | `boolean` | Indicateur de période incomplète |
| `data_source` | `string` | Voie de calcul |
| `gold_processed_at` | `timestamp` | Horodatage de calcul Gold |

## gold/monthly_consumption

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `month` | `string` | Mois civil au format AAAA-MM |
| `n_households` | `long` | Nombre de foyers distincts |
| `n_measures` | `long` | Nombre de mesures |
| `total_kwh` | `double` | Énergie cumulée en kWh |
| `n_days_present` | `integer` | Nombre de jours présents |
| `n_distinct_slots` | `integer` | Nombre de créneaux distincts |
| `expected_days_in_month` | `integer` | Nombre de jours attendus |
| `expected_slots_in_month` | `integer` | Nombre de créneaux attendus |
| `is_partial_period` | `boolean` | Indicateur de période incomplète |
| `avg_kwh_per_measure` | `double` | Énergie moyenne par mesure en kWh |
| `avg_kwh_per_household` | `double` | Énergie moyenne par foyer en kWh |
| `prev_month_total_kwh` | `double` | Total du mois précédent en kWh |
| `mom_pct_change` | `double` | Variation mensuelle en pourcentage |
| `data_source` | `string` | Voie de calcul |
| `gold_processed_at` | `timestamp` | Horodatage de calcul Gold |

## gold/household_consumption

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `lcl_id` | `string` | Identifiant pseudonymisé du foyer |
| `tariff` | `string` | Tarif Std ou ToU |
| `n_measures` | `long` | Nombre de mesures |
| `total_kwh` | `double` | Énergie cumulée en kWh |
| `max_kwh` | `double` | Maximum observé en kWh |
| `first_ts` | `timestamp` | Premier horodatage observé |
| `last_ts` | `timestamp` | Dernier horodatage observé |
| `avg_kwh_per_measure` | `double` | Énergie moyenne par mesure en kWh |
| `expected_slots` | `long` | Créneaux attendus |
| `completeness_pct` | `double` | Complétude en pourcentage |
| `is_partial_period` | `boolean` | Indicateur de période incomplète |
| `data_source` | `string` | Voie de calcul |
| `gold_processed_at` | `timestamp` | Horodatage de calcul Gold |

## gold/tariff_analysis

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `tariff` | `string` | Tarif Std ou ToU |
| `n_households` | `long` | Nombre de foyers distincts |
| `n_measures` | `long` | Nombre de mesures |
| `total_kwh` | `double` | Énergie cumulée en kWh |
| `max_kwh` | `double` | Maximum observé en kWh |
| `avg_kwh_per_measure` | `double` | Énergie moyenne par mesure en kWh |
| `avg_kwh_per_household` | `double` | Énergie moyenne par foyer en kWh |
| `data_source` | `string` | Voie de calcul |
| `gold_processed_at` | `timestamp` | Horodatage de calcul Gold |

## gold/hourly_peak_indicators

| Colonne | Type Delta | Sens |
| --- | --- | --- |
| `hour_london` | `integer` | Heure locale de Londres |
| `day_of_week_london` | `integer` | Jour de semaine local selon Spark |
| `tariff` | `string` | Tarif Std ou ToU |
| `n_households` | `long` | Nombre de foyers distincts |
| `n_measures` | `long` | Nombre de mesures |
| `total_kwh` | `double` | Énergie cumulée en kWh |
| `max_kwh` | `double` | Maximum observé en kWh |
| `avg_kwh_per_measure` | `double` | Énergie moyenne par mesure en kWh |
| `is_weekend` | `boolean` | Indicateur de week-end |
| `is_peak_window` | `boolean` | Indicateur de plage de pointe |
| `share_of_tariff_kwh_pct` | `double` | Part de consommation du tarif en pourcentage |
| `peak_kwh_share_in_tariff_pct` | `double` | Part de pointe dans le tarif en pourcentage |
| `data_source` | `string` | Voie de calcul |
| `gold_processed_at` | `timestamp` | Horodatage de calcul Gold |

Les tables Gold existent dans les deux voies avec les mêmes colonnes observées. Les identifiants de foyer et les séries fines demandent une attention particulière lors de la diffusion.
