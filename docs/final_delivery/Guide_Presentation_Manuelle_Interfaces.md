# Guide de présentation manuelle des interfaces Smart Energy

Ce guide vous accompagne pendant la démonstration. Les correspondances ci-dessous viennent du code React et FastAPI. Les résultats à l’écran sont des observations à faire pendant votre séance. Aucun serveur, navigateur ou traitement n’a été lancé pour rédiger ce guide.

## 1. Préparer la séance

### Ce qu’il faut vérifier

Le frontend dépend de FastAPI pour afficher les données. FastAPI lit les snapshots Delta Gold avec Delta-rs et exécute les requêtes via DataFusion. Les tables doivent déjà être présentes. Spark, Kafka, Airflow et MLflow ne sont pas nécessaires pour consulter ces snapshots dans l’interface.

| Élément | Adresse locale | Rôle |
| --- | --- | --- |
| FastAPI | http://127.0.0.1:8000 | API et lecture Gold |
| Swagger | http://127.0.0.1:8000/docs | Documentation interactive de l’API |
| Vite développement | http://127.0.0.1:5173 | Interface de développement |
| Vite preview | http://127.0.0.1:4173 | Prévisualisation du build existant |

Le code configure le port 5173 en développement. Pour le preview, préciser 4173 dans la commande rend le port explicite. Les deux modes transmettent /api et /health à FastAPI sur le port 8000.

### Commandes à exécuter vous-même

Dans un premier terminal PowerShell, depuis la racine, si l’environnement Dashboard existe et que les tables Gold sont disponibles

```powershell
Set-Location D:\smart-energy
.\.venv-dashboard\Scripts\python.exe -B -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

Dans un deuxième terminal, choisir un seul mode.

Développement

```powershell
Set-Location D:\smart-energy\frontend
npm.cmd run dev -- --host 127.0.0.1 --port 5173 --strictPort
```

Ou prévisualisation d’un build déjà présent dans `frontend/dist`

```powershell
Set-Location D:\smart-energy\frontend
npm.cmd run preview -- --host 127.0.0.1 --port 4173 --strictPort --configLoader native
```

Ouvrir l’adresse du mode choisi dans Chrome. Les commandes supposent que les dépendances locales sont déjà installées. Le preview affiche le build existant, qui peut différer du code source si celui-ci a changé depuis la compilation.

Dans un troisième terminal, vous pouvez vérifier que l’API répond

```powershell
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod "http://127.0.0.1:8000/api/dashboard/summary?source=batch"
```

L’état attendu de la première réponse est `status = ok`. La deuxième vérifie aussi la lecture de la table quotidienne. Une réponse /health seule ne garantit pas la disponibilité de Gold.

La variable facultative `SMART_ENERGY_GOLD_ROOT` permet de désigner une autre racine Gold. Sans elle, le backend utilise `data/lakehouse/gold`. Si un port est déjà pris, identifiez d’abord le terminal qui l’utilise. Évitez de lancer une deuxième instance sur le même port. Aucune installation ou reconstruction n’est incluse dans ce parcours.

## 2. Repères communs dans l’interface

La navigation latérale propose six pages. En haut, les boutons `Batch` et `Stream` changent la source de toute l’interface. Le code relance les requêtes de la page avec le nouveau paramètre `source`. La barre latérale indique `API connected` lorsque /health répond avec le statut attendu.

En Stream, chercher le bandeau `Historical replay · Stream is REPLAY_SIMULATION, not live meter data.` Il s’agit d’un rejeu historique. Les volumes et périodes peuvent différer de Batch.

Les filtres des formulaires prennent effet avec `Apply filters`. `Reset` efface les champs et retire les filtres. Les tableaux paginés proposent des flèches précédente et suivante. Les infobulles des graphiques s’affichent en survolant les données.

## 3. Overview — synthèse

### Question métier

Quelle consommation et quelle couverture observe-t-on sur la source choisie ?

### Manipulation

1. Cliquer sur `Overview` puis sélectionner `Batch`.
2. Observer `Total consumption`, `Recorded measures`, `Days covered` et `Average per day`.
3. Survoler `Consumption trend` pour lire une période. Le graphique en anneau `Tariff mix` représente la part d’énergie de chaque tarif.
4. Lire `Recent monthly periods` et les badges `Partial` ou `Complete`. Le lien `View monthly` ouvre la page mensuelle.
5. Ouvrir `Filter summary dates`, saisir deux dates et cliquer sur `Apply filters`. Les indicateurs de synthèse changent. Les graphiques et le tableau restent calculés sur toute la source.
6. Cliquer sur `Reset`, puis `Stream`. Observer le bandeau et comparer les périodes affichées.

### Comprendre les indicateurs

Le total est une énergie, affichée en kWh, MWh ou GWh selon sa taille. Les mesures comptent les observations. Les jours correspondent aux lignes quotidiennes retenues. La moyenne journalière divise le total par le nombre de jours présents. Une période partielle peut contenir moins de données qu’une période complète.

### Correspondance technique

Le composant `Overview` appelle les routes GET suivantes.

| Route | Paramètres | Table Gold | Réponse |
| --- | --- | --- | --- |
| /api/dashboard/summary | source, start_date, end_date | daily_consumption | source, delta_version, dates, days, total_kwh, n_measures, is_partial_period |
| /api/dashboard/monthly | source, limit=1000 | monthly_consumption | page contenant items et total |
| /api/dashboard/tariffs | source, limit=100 | tariff_analysis | page contenant items et total |

React transforme les éléments mensuels en points pour le graphique et les agrégats tarifaires en parts du graphique en anneau.

### À dire au professeur

« Cette page donne une vue d’ensemble de la consommation. Je peux limiter les indicateurs à une période. Les graphiques restent sur l’ensemble de la source sélectionnée. »

### Si quelque chose semble anormal

Un total vide après un filtre peut indiquer une période sans données. Vérifier les dates et utiliser Reset. Une erreur HTTP ou `API unavailable` invite à vérifier /health et l’accès aux tables Gold.

## 4. Daily Consumption — évolution journalière

### Question métier

Comment la consommation évolue-t-elle d’un jour à l’autre ?

### Manipulation

1. Cliquer sur `Daily Consumption` et choisir `Batch`.
2. Observer `Periods found`, `Consumption` et `Partial periods`.
3. Survoler `Consumption trend` pour lire l’énergie associée à un jour.
4. Dans `Filters`, choisir `Start date` et `End date`, puis `Apply filters`.
5. Lire `Daily records`. Utiliser la flèche suivante si elle est active, puis revenir avec la flèche précédente.
6. Utiliser `Reset` et passer en `Stream`. Le graphique et le tableau se rechargent pour cette source.

### Comprendre les données

Chaque ligne représente un jour. Le tableau indique consommation, foyers, mesures, moyenne par mesure et couverture. Le graphique utilise au maximum les 1 000 premiers jours correspondants. La table affiche 12 lignes par page. Les filtres de dates sont inclusifs.

### Correspondance technique

`Consumption` en mode daily appelle `GET /api/dashboard/daily` avec `source`, `start_date`, `end_date`, `limit` et `offset` selon les besoins. La table est `daily_consumption`. La réponse paginée contient `source`, `delta_version`, `total`, `limit`, `offset` et `items`. Chaque élément contient notamment `reading_date` et `total_kwh`. Le composant alimente le graphique en points date/énergie et le tableau en lignes.

### À dire au professeur

« Je regarde ici les variations quotidiennes. En choisissant une période, je peux examiner les jours qui m’intéressent et voir si leur couverture est partielle. »

### Si quelque chose semble anormal

Vérifier que la date de début précède la date de fin et que la période existe pour la source. Des bornes inversées peuvent produire une erreur 422.

## 5. Monthly Consumption — évolution mensuelle

### Question métier

Comment évoluent les totaux mensuels et leur couverture ?

### Manipulation

1. Cliquer sur `Monthly Consumption`.
2. Survoler `Consumption trend`, puis regarder `Monthly records`.
3. Choisir `Start month` et `End month` et cliquer sur `Apply filters`.
4. Lire `MoM change` et `Coverage`. Utiliser les flèches si plusieurs pages existent.
5. Réinitialiser les filtres et passer en `Stream`. Si un seul mois est présent, le graphique peut contenir un seul point.

### Comprendre les données

Les totaux mensuels dépendent des jours présents. `MoM change` représente la variation par rapport au mois précédent lorsqu’elle est disponible. Une valeur manquante apparaît sous forme de tiret. Une période partielle ne doit pas être comparée sans tenir compte de sa couverture.

### Correspondance technique

`Consumption` en mode monthly appelle `GET /api/dashboard/monthly` avec `source`, `start_month`, `end_month`, `limit` et `offset`. La table est `monthly_consumption`. La réponse paginée contient des éléments avec `month`, `total_kwh`, `n_days_present`, `is_partial_period` et `mom_pct_change` notamment. Le graphique demande jusqu’à 1 000 éléments et le tableau 12 par page.

### À dire au professeur

« La vue mensuelle résume les consommations par mois. Je vérifie la couverture avant d’interpréter une variation. »

### Si quelque chose semble anormal

Un tiret pour la variation peut signifier qu’aucun mois précédent comparable n’est disponible. Vérifier aussi les bornes des mois et la source.

## 6. Tariff Analysis — comparaison tarifaire

### Question métier

Comment se répartit la consommation entre les catégories tarifaires ?

### Manipulation

1. Cliquer sur `Tariff Analysis`.
2. Observer `Tariffs`, `Consumption` et `Measures`.
3. Comparer les barres `Consumption by tariff` et l’anneau `Tariff mix`.
4. Dans le filtre `Tariff`, choisir `Standard (Std)` ou `Time of use (ToU)` puis `Apply filters`.
5. Observer le graphique et `Tariff records`. Avec un seul tarif sélectionné, sa part dans le graphique filtré peut représenter 100 %.
6. Cliquer sur `Reset` puis essayer l’autre source.

### Comprendre les données

Std désigne le tarif standard et ToU le tarif selon la période. Les barres affichent l’énergie totale. L’anneau calcule les parts à partir de l’énergie des lignes affichées. Le graphique ne calcule pas une facture ni un prix payé.

### Correspondance technique

`Tariffs` appelle `GET /api/dashboard/tariffs` avec `source`, `tariff`, `limit` et `offset`. La table est `tariff_analysis`. Les éléments contiennent `tariff`, `total_kwh`, `n_households` et `n_measures`. React utilise les lignes pour les barres, l’anneau et le tableau. Le tableau est paginé par 10.

### À dire au professeur

« Cette vue compare les volumes d’énergie des deux catégories tarifaires. Le filtre permet d’isoler une catégorie et de lire ses agrégats. »

### Si quelque chose semble anormal

Vérifier que la source contient le tarif choisi. Une part de 100 % après filtrage se rapporte uniquement aux lignes retenues.

## 7. Peak Analysis — profils horaires

### Question métier

À quelles heures les profils agrégés présentent-ils les consommations les plus élevées ?

### Manipulation

1. Cliquer sur `Peak Analysis`.
2. Observer `Profile records`, `Consumption` et `Peak profiles`.
3. Survoler `Energy by hour` et lire `Hourly profiles`.
4. Dans `Filters`, sélectionner un `Tariff`, une `Hour` ou un `Weekday`. Le filtre `Peak window` permet de retenir les profils marqués comme pointe ou hors pointe.
5. Cliquer sur `Apply filters`. Vérifier les heures et les lignes restantes. Utiliser `Reset` pour revenir à l’ensemble.
6. Passer en `Stream` et consulter les profils disponibles.

### Comprendre les données

Les heures sont exprimées en heure de Londres. Le graphique additionne les consommations des profils retenus pour chaque heure. `Peak profiles` compte les lignes marquées comme pointe. Ce nombre ne correspond pas au nombre de foyers.

### Correspondance technique

`Peaks` appelle `GET /api/dashboard/peaks` avec `source`, `tariff`, `hour`, `day_of_week` et `is_peak_window`. L’API accepte aussi `is_weekend`, sans champ correspondant dans ce formulaire. La table est `hourly_peak_indicators`. Les éléments incluent `hour_london`, `day_of_week_london`, `total_kwh` et `is_peak_window`. Le graphique demande jusqu’à 1 000 profils et le tableau 12 lignes par page.

### À dire au professeur

« Cette page regroupe les profils par heure de Londres. Je peux isoler un jour ou une fenêtre de pointe et voir comment la consommation agrégée se répartit. »

### Si quelque chose semble anormal

Une combinaison de filtres peut ne donner aucun résultat. Réinitialiser les filtres et vérifier la source.

## 8. Household Analysis — exploration des foyers

### Question métier

Comment explorer les consommations et la couverture par identifiant de compteur ?

### Manipulation

1. Cliquer sur `Household Analysis`.
2. Observer `Matching households`, `Page consumption` et `Avg. completeness`.
3. Lire les barres de `Consumption by household` et le tableau `Household records`.
4. Copier un identifiant visible dans la colonne `Meter ID`, le saisir dans `Meter identifier` puis cliquer sur `Apply filters`. Le champ effectue un filtrage par identifiant exact.
5. Lire la consommation, les mesures, la complétude et la première lecture. Cliquer sur `Reset`.
6. Utiliser `Next page` ou la flèche suivante. Le graphique et les deux indicateurs de page sont recalculés sur les lignes de la page courante. Essayer `Stream`.

### Comprendre les données

`Matching households` donne le total des lignes correspondant aux filtres. `Page consumption` et `Avg. completeness` concernent la page courante. La complétude décrit la couverture des créneaux attendus lorsque cette information est disponible.

### Correspondance technique

`Households` appelle `GET /api/dashboard/households` avec `source`, `lcl_id`, `tariff`, `limit` et `offset`. La table est `household_consumption`. La réponse paginée contient notamment `lcl_id`, `total_kwh`, `n_measures`, `first_ts`, `completeness_pct` et `is_partial_period`. Le graphique utilise les 12 lignes de la page demandée.

### À dire au professeur

« Je peux rechercher un identifiant de compteur et examiner sa consommation et sa couverture. Les barres suivent les lignes de la page affichée. »

### Si quelque chose semble anormal

Utiliser un identifiant réellement présent dans la source. Un identifiant absent ou un tarif incompatible peut produire `No matching records`.

## 9. Comparer Batch et Stream

1. Choisir une page, par exemple Daily Consumption, et retirer les filtres.
2. Observer les dates et les volumes en Batch.
3. Cliquer sur Stream. Vérifier le bandeau REPLAY_SIMULATION et observer les dates et les volumes réellement affichés.
4. Revenir en Batch pour montrer que la source sélectionnée pilote les données.

La réconciliation existante porte sur une fenêtre limitée du 26 au 28 février 2014 UTC. Une différence de volume entre les sources sur leur période complète ne suffit pas à conclure à une erreur. Consulter les rapports de réconciliation pour les limites précises.

## 10. Expliquer le trajet des données

React utilise Axios pour envoyer des requêtes GET. Vite transmet localement les chemins /api et /health vers FastAPI. FastAPI valide les paramètres puis ouvre le snapshot Delta de la source et de la table demandées. Delta-rs et DataFusion exécutent les lectures et agrégations. FastAPI renvoie du JSON et React l’affiche avec les composants de tableaux et Recharts.

Les tables Gold sont des agrégats préparés en amont. Pour la démonstration, l’API les lit sans démarrer Spark. La réponse paginée indique aussi la version du snapshot Delta. Le tableau de bord métier montre la consommation. Grafana sert à observer le fonctionnement technique de l’API.

### Swagger facultatif

Ouvrir http://127.0.0.1:8000/docs. Déplier une route GET, choisir `Try it out`, saisir `source=batch` ou `stream` et cliquer sur `Execute`. Lire le code de réponse et le JSON. Par exemple, `/api/dashboard/daily` accepte une limite et un décalage. Un résultat HTTP 200 signifie que cette requête a abouti. Une erreur 422 indique des paramètres invalides et une erreur 503 peut signaler un snapshot indisponible.

## 11. Questions possibles du professeur

| Question | Réponse simple |
| --- | --- |
| Pourquoi React ? | Pour organiser l’interface en composants réutilisables et mettre à jour les vues après les interactions. |
| Pourquoi FastAPI ? | Pour exposer des routes Python avec des paramètres et des réponses documentés. |
| Comment React communique-t-il avec l’API ? | Axios envoie des requêtes GET. Le proxy Vite les transmet à FastAPI. |
| Où sont les données ? | Dans les tables Delta Gold locales, séparées par source Batch et Stream. |
| À quoi sert Bronze ? | À conserver les données ingérées. |
| À quoi sert Silver ? | À normaliser et préparer les données. |
| À quoi sert Gold ? | À fournir les agrégats utilisés par les analyses. |
| Quelle différence entre Batch et Stream ? | Batch traite des données par lots. Stream correspond ici au rejeu historique simulé. |
| Les compteurs sont-ils connectés en direct ? | Non. Le flux est un REPLAY_SIMULATION. |
| Comment fonctionnent les filtres ? | React transmet les valeurs choisies à l’API qui filtre les lignes de la table concernée. |
| Comment les graphiques sont-ils alimentés ? | React transforme les éléments JSON reçus en séries ou en catégories pour Recharts. |
| Pourquoi DataFusion ? | Il permet au backend d’interroger les snapshots Delta avec SQL via Delta-rs, sans session Spark. |
| Que se passe-t-il si l’API ne répond pas ? | L’interface affiche une erreur de connexion ou HTTP et propose Try again. |
| Comment sont affichées les données manquantes ? | Plusieurs valeurs nulles sont présentées par un tiret. Un tableau vide indique qu’aucune ligne ne correspond. |
| Pourquoi paginer ? | Pour afficher une partie des foyers ou des périodes sans transmettre toutes les lignes du tableau. |
| Quelle différence avec Grafana ? | React présente les analyses métier. Grafana visualise les métriques techniques collectées par Prometheus. |
| Pourquoi une période partielle ? | Les données disponibles peuvent ne couvrir qu’une partie de la période attendue. |
| Quelle limite pour la réconciliation ? | Elle porte sur une fenêtre définie. Elle ne valide pas automatiquement toute la période historique. |
| Quelle limite pour le modèle ML ? | L’étude repose sur un échantillon de 250 foyers. Les résultats doivent être interprétés dans ce contexte. |
| Pourquoi Spark si l’API ne l’utilise pas ? | Spark prépare les données en amont. L’API consulte ensuite les snapshots Gold avec Delta-rs. |

## 12. Checklist avant la soutenance

- [ ] Vérifier la présence de l’environnement Dashboard, des dépendances frontend et des tables Gold.
- [ ] Démarrer FastAPI dans son terminal et vérifier /health ainsi qu’une réponse summary.
- [ ] Démarrer le mode Vite choisi et ouvrir la bonne adresse.
- [ ] Vérifier la mention API connected et les six pages.
- [ ] Tester un filtre, Reset, la pagination disponible et les deux sources.
- [ ] Vérifier le bandeau REPLAY_SIMULATION en Stream.
- [ ] Préparer une période et un identifiant de foyer réellement visibles.
- [ ] Vérifier le build utilisé si la démonstration se fait en preview.
- [ ] Garder Swagger ouvert dans un onglet facultatif.

## 13. Scénario de 6 à 8 minutes

| Durée | Action | Phrase possible |
| --- | --- | --- |
| 0:00–0:45 | Ouvrir Overview en Batch | « Voici la synthèse de la consommation et sa couverture. » |
| 0:45–1:40 | Daily, filtrer une période | « Je peux examiner les variations jour par jour. » |
| 1:40–2:30 | Monthly, survoler le graphique | « Je vérifie la couverture des mois avant de comparer. » |
| 2:30–3:20 | Tariff Analysis, choisir Std puis Reset | « Les volumes sont répartis par catégorie tarifaire. » |
| 3:20–4:15 | Peak Analysis, filtrer une heure | « Les profils sont regroupés par heure de Londres. » |
| 4:15–5:15 | Household Analysis, filtrer un identifiant | « Je peux explorer les données d’un foyer et sa complétude. » |
| 5:15–6:15 | Passer en Stream et montrer le bandeau | « Ce flux est un rejeu de données historiques. » |
| 6:15–7:15 | Expliquer React, FastAPI et Delta-rs, ouvrir Swagger si utile | « Les pages consultent les snapshots Gold via des routes GET. » |

## 14. Phrases essentielles à retenir

- « Le flux Stream est un REPLAY_SIMULATION de données historiques. »
- « Les graphiques dépendent de la source et des filtres appliqués. »
- « FastAPI lit les snapshots Gold avec Delta-rs. »
- « Les périodes partielles demandent de vérifier la couverture. »
- « Les indicateurs de la page Household peuvent dépendre de la pagination. »

## 15. Erreurs à éviter et points à vérifier

Ne présentez pas les données Stream comme des mesures de compteurs en direct. Ne comparez pas les volumes complets des deux sources comme si leurs périodes étaient identiques. N’attribuez pas une variation à un tarif sans vérifier la couverture. Un graphique vide ne prouve pas à lui seul une panne.

Pendant la répétition, vérifier visuellement les réponses, les infobulles, les filtres et les pages réellement disponibles. Contrôler que le preview correspond à la version souhaitée. En cas d’erreur, relever le message affiché, vérifier /health puis essayer une requête summary dans Swagger. Le code a été examiné pour ce guide et aucune validation visuelle en session n’a été effectuée.
