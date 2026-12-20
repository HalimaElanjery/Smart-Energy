# Comprendre le dashboard Smart Energy pour la soutenance

Ce guide explique le code du dashboard avec des mots simples. Les exemples indiquent comment lire les résultats que vous verrez à l’écran. Les valeurs affichées pendant la séance dépendent des snapshots Gold et de la source choisie. La disponibilité des services et l’affichage dans le navigateur n’ont pas été testés pour ce guide.

## 1. Les repères avant de commencer

Ouvrez http://127.0.0.1:5173/ si le serveur Vite et FastAPI sont déjà disponibles. Le proxy de Vite transmet les chemins /api et /health à http://127.0.0.1:8000. Le code prévoit une indication « API connected » lorsque /health renvoie le statut attendu. Ce contrôle indique que l’API répond. Une lecture de données peut encore échouer si une table Gold est indisponible.

La navigation propose six pages. Le sélecteur **Batch / Stream** est commun aux pages. Le choix est conservé pendant la navigation dans l’application. Lorsqu’il change, les vues sont recréées et les filtres locaux sont réinitialisés. En Stream, le code affiche le bandeau « Historical replay · Stream is REPLAY_SIMULATION, not live meter data. »

- **Batch** désigne les résultats des traitements par lots.
- **Stream** désigne ici un rejeu de données historiques, traité par la voie streaming. Il ne reçoit pas de mesures de compteurs physiques en direct.
- Les deux sources peuvent couvrir des périodes différentes. Comparez leurs dates et leur couverture avant leurs volumes.

Les filtres sont appliqués avec **Apply filters**. **Reset** efface les critères et relance la consultation sans ces critères. Les flèches de pagination changent la page du tableau lorsque d’autres lignes sont disponibles. Survolez les graphiques pour consulter les infobulles.

## 2. Le trajet d’une donnée

1. Un composant **React** affiche une page et choisit une route selon la source et les filtres.
2. **Axios**, utilisé par le hook `useApi` dans `frontend/src/api.ts`, envoie une requête HTTP GET. En développement, le proxy Vite la transmet au backend.
3. **FastAPI** reçoit la requête dans `backend/app/routers/dashboard.py`. Il vérifie notamment la source, les limites et les types des paramètres.
4. **DashboardService** choisit la table Gold. **DeltaService** ouvre son snapshot avec `DeltaTable` depuis la racine Gold. Par défaut, elle se trouve dans `data/lakehouse/gold`, avec un dossier par source et par table.
5. **Delta-rs** donne accès aux données Delta. Le backend utilise son `QueryBuilder` et les requêtes SQL exécutées par DataFusion pour filtrer, agréger ou paginer les lignes.
6. **FastAPI** renvoie du JSON décrit par des modèles Pydantic. React reçoit les données, prépare les séries et affiche les indicateurs et les tableaux. Recharts dessine les graphiques.

### Pourquoi ces outils ?

**FastAPI** fournit des routes lisibles et documentées, avec validation des paramètres. **Delta Lake** organise les fichiers de données et leur journal de transactions pour permettre la lecture d’un snapshot cohérent. **DataFusion** est le moteur de requêtes SQL utilisé ici par Delta-rs. Il permet notamment de sélectionner les lignes et de calculer des agrégats.

**Spark** intervient en amont pour préparer les tables. Le backend consulte les snapshots Gold déjà produits. Il ne démarre pas une session Spark à chaque consultation. Chaque requête ouvre un snapshot pour sa table. Le numéro de version Delta apparaît dans les réponses de données.

Les routes paginées renvoient notamment `source`, `delta_version`, `total`, `limit`, `offset` et `items`. `total` compte les lignes correspondant aux filtres. `items` contient la page demandée. Le backend accepte une limite de 1 à 1 000 et un décalage positif ou nul.

## 3. Overview — la vue d’ensemble

**Objectif.** Comprendre la consommation globale et la couverture de la source sélectionnée.

### Indicateurs et visuels

| Élément | Signification |
| --- | --- |
| Total consumption | Somme de l’énergie des lignes quotidiennes retenues. L’affichage adapte l’unité entre kWh, MWh et GWh. |
| Recorded measures | Nombre total d’observations comptées dans les lignes retenues. |
| Days covered | Nombre de lignes quotidiennes retenues. |
| Average per day | Total divisé par le nombre de jours présents, si ce calcul est possible. |
| Consumption trend | Courbe en aire des totaux mensuels. Le survol permet de lire une période. |
| Tariff mix | Anneau des parts d’énergie par tarif. Les pourcentages sont calculés à partir des lignes tarifaires affichées. |
| Recent monthly periods | Tableau des cinq dernières périodes mensuelles renvoyées, avec consommation, foyers, jours présents et couverture. |

Le bouton **View monthly** ouvre Monthly Consumption. Dans **Filter summary dates**, renseignez Start date et End date puis appliquez les filtres. Ces dates agissent sur les indicateurs de synthèse. Les graphiques et le tableau mensuel restent sur toute la source.

**Exemple de lecture.** Si une période porte le badge Partial, expliquez que sa couverture est incomplète. Un total plus faible peut alors refléter moins de données disponibles. Vérifiez la couverture avant de parler d’une baisse de consommation.

**Technique.** Le composant `Overview` appelle :

| GET | Table Gold | Paramètres utiles |
| --- | --- | --- |
| /api/dashboard/summary | daily_consumption | source, start_date, end_date |
| /api/dashboard/monthly | monthly_consumption | source, limit=1000 |
| /api/dashboard/tariffs | tariff_analysis | source, limit=100 |

Summary renvoie les dates, le nombre de jours, le total, le nombre de mesures et un indicateur de période partielle. Les deux autres routes renvoient des pages de lignes.

**À dire.** « Cette page résume l’énergie consommée et la couverture. Je peux filtrer les indicateurs par date. Les graphiques restent calculés sur toute la source choisie. »

**Question possible.** Pourquoi la courbe ne change-t-elle pas avec les dates de synthèse ? Le code applique ces dates à summary seulement. Pour filtrer une courbe dans le temps, utilisez les pages Daily ou Monthly.

## 4. Daily Consumption — jour par jour

**Objectif.** Repérer les variations quotidiennes de consommation et examiner la couverture des jours.

### Indicateurs et visuels

- **Periods found** compte les lignes quotidiennes correspondant aux filtres.
- **Consumption** additionne les valeurs reçues pour le graphique, dans la limite des 1 000 premiers éléments.
- **Partial periods** compte les périodes marquées partielles parmi les éléments reçus.
- **Consumption trend** montre l’énergie par date. Le tableau **Daily records** donne la date, l’énergie, les foyers, les mesures, la moyenne par mesure et la couverture.

Choisissez une date de début et de fin, puis **Apply filters**. Les bornes sont inclusives. Le tableau affiche 12 lignes par page. Utilisez **Reset** pour revenir à l’ensemble.

**Exemple de lecture.** Si une journée a une consommation supérieure à la précédente, comparez aussi le nombre de mesures et le badge de couverture. Une différence de couverture peut influencer le total.

**Technique.** `Consumption` en mode daily appelle `GET /api/dashboard/daily` sur `daily_consumption`, avec `source`, `start_date`, `end_date`, `limit` et `offset` selon la requête. Chaque élément contient notamment `reading_date`, `total_kwh`, `n_households`, `n_measures`, `avg_kwh_per_measure` et `is_partial_period`. La courbe utilise les dates et les totaux. Le tableau utilise les autres champs.

**À dire.** « Ici, je regarde la consommation de chaque jour. Je filtre une période et je vérifie si les journées sont complètes avant de les comparer. »

**Question possible.** Pourquoi deux demandes pour la même route ? Une demande fournit les points du graphique, l’autre la page de 12 lignes du tableau.

## 5. Monthly Consumption — évolution mensuelle

**Objectif.** Observer les totaux par mois et la variation par rapport au mois précédent.

### Indicateurs et visuels

**Periods found** compte les mois correspondants. **Consumption** additionne les totaux reçus pour le graphique. **Partial periods** compte les mois marqués partiels parmi ces éléments. La courbe représente le total de chaque mois.

**Monthly records** affiche le mois, la consommation, les foyers, les mesures, la moyenne par mesure, la couverture et **MoM change**. Ce dernier champ exprime la variation en pourcentage par rapport au mois précédent lorsqu’elle est disponible.

Utilisez **Start month** et **End month**, puis **Apply filters**. Les flèches changent la page du tableau. Une source avec peu de mois peut n’avoir qu’un point sur la courbe.

**Exemple de lecture.** Si MoM change est positif et que les périodes sont comparables, le total du mois dépasse celui du mois précédent. Un tiret indique une valeur absente. Le calcul en amont exige notamment un total précédent positif.

**Technique.** Le composant partagé `Consumption` en mode monthly appelle `GET /api/dashboard/monthly` sur `monthly_consumption`. Les paramètres sont `source`, `start_month`, `end_month`, `limit` et `offset`. Les lignes comprennent notamment `month`, `total_kwh`, `n_days_present`, `is_partial_period` et `mom_pct_change`.

**À dire.** « Cette vue regroupe les consommations par mois. Je regarde la variation et la couverture pour éviter de comparer un mois partiel à un mois complet sans précaution. »

**Question possible.** Pourquoi MoM change peut-il être vide ? Le mois précédent peut être absent ou son total ne pas permettre le calcul. Le frontend affiche alors un tiret.

## 6. Tariff Analysis — répartition par tarif

**Objectif.** Comparer l’énergie associée aux catégories tarifaires Std et ToU.

### Indicateurs et visuels

- **Tariffs** compte les groupes tarifaires retenus.
- **Consumption** additionne leur énergie.
- **Measures** additionne leurs observations.
- **Consumption by tariff** présente une barre par tarif. **Tariff mix** montre la part de chaque tarif dans l’énergie affichée.
- **Tariff records** présente le tarif, l’énergie, les foyers, les mesures et la moyenne par foyer.

Choisissez **Standard (Std)** ou **Time of use (ToU)** dans le filtre Tariff, puis **Apply filters**. **Reset** rétablit tous les tarifs. Le tableau est paginé par 10 lignes.

**Exemple de lecture.** Si vous sélectionnez un seul tarif et qu’il a une énergie positive, il peut représenter 100 % de l’anneau filtré. Cela décrit la sélection actuelle. L’anneau ne donne pas le prix payé.

**Technique.** `Tariffs` appelle `GET /api/dashboard/tariffs` sur `tariff_analysis` avec `source`, `tariff`, `limit` et `offset`. Le graphique utilise une demande pouvant retourner jusqu’à 1 000 lignes. Les champs comprennent `tariff`, `total_kwh`, `n_households`, `n_measures` et `avg_kwh_per_household`.

**À dire.** « Je compare la répartition de l’énergie entre les catégories tarifaires. Le filtre me permet d’examiner une catégorie seule. »

**Question possible.** ToU permet-il de calculer une facture ici ? Cette page montre des agrégats d’énergie par catégorie. Elle n’affiche pas un calcul de facturation.

## 7. Peak Analysis — profils horaires

**Objectif.** Explorer la répartition de l’énergie selon l’heure de Londres, le jour de la semaine et le tarif.

### Indicateurs et visuels

**Profile records** compte les lignes de profils correspondantes. Une ligne associe une heure, un jour de semaine et un tarif. **Consumption** additionne l’énergie des profils reçus. **Peak profiles** compte les lignes marquées comme appartenant à la fenêtre de pointe.

**Energy by hour** additionne les profils retenus pour chaque heure. **Hourly profiles** détaille le jour, l’heure, le tarif, l’énergie, le statut Peak ou Off-peak et la part d’énergie du tarif. Le code de transformation définit la fenêtre de pointe de 17 h à 20 h incluses, en heure de Londres.

Les filtres disponibles dans l’interface sont **Tariff**, **Hour**, **Weekday** et **Peak window**. Appliquez-les puis comparez les barres et le tableau. Le tableau affiche 12 lignes par page. Le graphique et les indicateurs utilisent au maximum 1 000 profils reçus.

**Exemple de lecture.** Une barre haute indique davantage d’énergie agrégée pour cette heure parmi les profils retenus. Filtrer un jour ou un tarif permet de voir comment la répartition change.

**Technique.** `Peaks` appelle `GET /api/dashboard/peaks` sur `hourly_peak_indicators` avec `source`, `tariff`, `hour`, `day_of_week`, `is_peak_window`, `limit` et `offset). Le backend accepte aussi `is_weekend`, sans filtre correspondant dans cette page. Les lignes contiennent notamment `hour_london`, `day_of_week_london`, `total_kwh`, `is_peak_window` et `share_of_tariff_kwh_pct`.

**À dire.** « Cette page présente des profils horaires agrégés. Je peux isoler un jour ou la fenêtre de pointe pour comprendre la répartition de l’énergie. »

**Question possible.** Comment la pointe est-elle définie ? Le traitement Gold marque les heures de 17 à 20 en heure de Londres. Le dashboard utilise ce champ déjà calculé.

## 8. Household Analysis — exploration des foyers

**Objectif.** Examiner les consommations et la couverture des mesures par identifiant de compteur.

### Indicateurs et visuels

- **Matching households** donne le nombre de lignes correspondant aux filtres.
- **Page consumption** additionne l’énergie des lignes de la page courante.
- **Avg. completeness** calcule la moyenne des pourcentages de complétude disponibles sur la page courante.
- **Consumption by household** représente les consommations des lignes de la page courante.
- **Household records** affiche l’identifiant, le tarif, l’énergie, les mesures, la complétude, la première lecture et la couverture.

Copiez un identifiant visible dans **Meter identifier**, puis cliquez sur **Apply filters**. Le filtre recherche cet identifiant exact. Vous pouvez aussi sélectionner un tarif. Utilisez **Reset** et les flèches de pagination pour explorer d’autres lignes.

**Exemple de lecture.** Si un foyer présente une complétude faible, il possède moins de mesures que les créneaux attendus selon le calcul Gold. La consommation totale doit être interprétée avec cette couverture.

**Technique.** `Households` appelle `GET /api/dashboard/households` sur `household_consumption` avec `source`, `lcl_id`, `tariff`, `limit` et `offset`. La page demande 12 lignes. Les éléments incluent `lcl_id`, `total_kwh`, `n_measures`, `first_ts`, `completeness_pct` et `is_partial_period`.

**À dire.** « Je peux rechercher un foyer et consulter son énergie et sa couverture. Les barres et certains indicateurs changent avec la page affichée. »

**Question possible.** La moyenne de complétude représente-t-elle tous les foyers ? Non. Ce composant la calcule sur les lignes de la page courante ayant une valeur disponible.

## 9. Démonstration en sept minutes

| Temps | Action et observation | Phrase à prononcer |
| --- | --- | --- |
| 0:00–0:50 | Overview en Batch. Montrer les indicateurs et la courbe. | « Voici la synthèse de l’énergie et de la couverture. » |
| 0:50–1:45 | Daily. Choisir une période connue et appliquer. Montrer une ligne du tableau. | « Je peux observer les variations jour par jour. » |
| 1:45–2:35 | Monthly. Survoler un mois et montrer Coverage. | « La vue mensuelle aide à comparer les périodes en tenant compte de leur couverture. » |
| 2:35–3:25 | Tariff Analysis. Choisir Std ou ToU, appliquer puis réinitialiser. | « Les barres et l’anneau montrent la répartition par tarif. » |
| 3:25–4:20 | Peak Analysis. Choisir une heure ou un jour, appliquer. | « Les profils sont regroupés selon l’heure de Londres. » |
| 4:20–5:20 | Household Analysis. Copier un identifiant visible, filtrer puis réinitialiser. | « Je peux examiner la consommation et la complétude d’un foyer. » |
| 5:20–6:10 | Sélectionner Stream. Montrer le bandeau et les périodes disponibles. | « Stream est un rejeu de données historiques, appelé REPLAY_SIMULATION. » |
| 6:10–7:00 | Expliquer le trajet React, FastAPI et Delta-rs. Revenir à la synthèse si utile. | « L’API lit les tables Gold préparées en amont et renvoie les résultats en JSON. » |

## 10. Questions techniques fréquentes

| Question | Réponse simple |
| --- | --- |
| Où sont les données ? | Dans les tables Delta Gold de la source sélectionnée. |
| Pourquoi des filtres différents selon les pages ? | Chaque table possède ses propres colonnes et son propre niveau d’agrégation. |
| Comment le sélecteur change-t-il les données ? | React transmet batch ou stream dans le paramètre source et recharge les résultats. |
| Pourquoi utiliser la pagination ? | Elle limite le nombre de lignes affichées et transmises pour un tableau. |
| Est-ce que chaque page lit toute la table ? | Le backend exécute des requêtes de comptage et de sélection. Le moteur peut parcourir ou trier les données nécessaires. |
| Que signifie une erreur 422 ? | Un paramètre ne respecte pas les règles de validation, par exemple une plage inversée. |
| Que signifie une erreur 503 ? | Le backend signale qu’une lecture Gold a échoué ou qu’un snapshot est indisponible. |
| Que faire si l’API ne répond pas ? | Vérifier l’indication de connexion et /health. Le bouton Try again permet de réessayer après vérification. |
| Une réponse /health garantit-elle les données ? | Elle confirme que le processus API répond. Une route de données doit aussi réussir sa lecture Gold. |
| Pourquoi Spark ne démarre-t-il pas ? | Les traitements Spark ont préparé Gold en amont. L’API utilise Delta-rs pour consulter les snapshots. |
| Quelle différence entre dashboard métier et Grafana ? | React présente les analyses de consommation. Grafana sert à visualiser des métriques techniques collectées par Prometheus. |
| Stream est-il en direct ? | Non. Il s’agit d’un rejeu historique simulé. |

## 11. Avant la soutenance

- Vérifier manuellement que l’interface s’ouvre et que l’API répond.
- Vérifier les six pages en Batch et Stream et repérer une période et un identifiant disponibles.
- Contrôler les filtres, les infobulles, les badges Partial et la pagination lorsqu’elle est disponible.
- Préparer une explication des différences de période et de couverture. La réconciliation documentée porte sur une fenêtre limitée du 26 au 28 février 2014 UTC.
- Garder les limites à l’esprit. L’étude ML repose sur 250 foyers. Les résultats ne doivent pas être généralisés sans tenir compte de cet échantillon.

### Points à éviter

Ne présentez pas le Stream comme une collecte de compteurs en direct. Une différence de total entre deux sources peut provenir de périodes et de couvertures différentes. Une valeur manquante ou un tableau vide ne prouve pas à lui seul une panne. Vérifiez les filtres et les messages affichés.

### Périmètre de cette explication

Le code de navigation, les pages, les composants de graphiques et de filtres, le client Axios, la configuration Vite et les routes, services et schémas FastAPI ont été consultés. Le calcul de la fenêtre de pointe et de la complétude a aussi été consulté dans les transformations Gold. Aucune session navigateur ni requête de données n’a été exécutée pour ce guide.
