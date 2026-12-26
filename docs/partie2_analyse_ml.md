# Partie 2 - Tables Gold, analyses SQL et Machine Learning

Responsable : Nisrine Regragui. Amélioration du Machine Learning et table pays × mois : Bouthaina Bouargane.

Cette partie transforme les ventes propres de Silver en tables métier, puis prévoit le chiffre d'affaires du lendemain.

## 1. Lancer la partie 2

Une fois Silver disponible, lancer les quatre scripts dans l'ordre, depuis la racine du projet, sous PowerShell :

```powershell
$scripts = "gold/silver_to_gold.py", "sql/analyse_ventes.py", "ml/prepare_features.py", "ml/train_models.py"
foreach ($s in $scripts) {
  docker run --rm -u root -v "${PWD}:/app" -v "${PWD}/.ivy:/tmp/ivy" retail-spark:3.5.3 /opt/spark/bin/spark-submit --driver-memory 4g --conf spark.jars.ivy=/tmp/ivy --packages io.delta:delta-spark_2.12:3.2.1 "/app/src/$s"
}
```

Airflow lance les mêmes scripts automatiquement.

## 2. Tables Gold

`silver_to_gold.py` crée trois tables Delta sous `data/lakehouse/gold/` :

| Table | Une ligne par | Mesures |
|---|---|---|
| `daily_sales` | Jour (`InvoiceDay`) | CA net et nombre de factures distinctes |
| `product_revenue` | Produit (`StockCode`) | CA net et quantité nette |
| `country_sales` | Pays (`Country`) | CA net, quantité nette et nombre de factures distinctes |

Le CA net additionne les montants signés de Silver, retours inclus. Le nombre de factures inclut les avoirs. À chaque exécution, le script vérifie que le CA total de chaque table est égal à celui de Silver.

## 3. Analyses avec Spark SQL

`analyse_ventes.py` affiche les indicateurs et crée six tables :

| Table | Contenu |
|---|---|
| `sales_summary` | Indicateurs globaux |
| `monthly_sales` | CA par mois |
| `return_summary` | Volumes et taux de retour |
| `monthly_cancellations` | Factures annulées par mois |
| `country_monthly_sales` | Ventes par pays et par mois, pour les filtres de Streamlit |
| `sales_cube` | Cube pays × mois : détail, totaux par mois, par pays et total général |

**Définitions :**

- **Commande** : facture distincte avec au moins une vente positive, hors annulation.
- **Panier moyen** : montant moyen d'une commande, avant retours.
- **Taux de retour** : unités retournées divisées par unités vendues.
- **Annulations** : nombre de factures d'annulation distinctes.

**Résultats sur toute la période :**

| Indicateur | Valeur |
|---|---|
| CA net | 9 747 579,22 £ |
| Commandes | 19 960 |
| Panier moyen | 533,14 £ |
| Taux de retour | 4,95 % |
| Factures annulées | 3 836 |
| Meilleur mois | novembre 2011, 1,46 M £ |
| Premier pays | Royaume-Uni, 84,0 % du CA |

La somme de `country_monthly_sales` donne exactement le même CA et le même nombre de commandes que `sales_summary`.

**Le cube `sales_cube`** est calculé avec `GROUP BY CUBE (mois, Country)`. Il contient 366 lignes :

| `niveau` | Lignes | Contenu |
|---|---:|---|
| `pays et mois` | 314 | Le détail |
| `total du mois` | 13 | Tous les pays réunis |
| `total du pays` | 38 | Tous les mois réunis |
| `total general` | 1 | 9 747 579,22 £, 19 960 commandes, panier moyen de 533,14 £ |

Il faut toujours filtrer sur un seul `niveau` avant d'additionner, sinon les ventes sont comptées plusieurs fois.

## 4. Variables du modèle

`prepare_features.py` crée `gold/daily_ml_features`, avec une ligne par jour et la cible `NetRevenue`. Un jour absent des ventes compte comme un jour à zéro. Les sept premiers jours servent seulement d'historique, ce qui laisse 367 jours.

| Variable | Sens |
|---|---|
| `DayOfWeek`, `Month`, `DayOfMonth` | Jour de la semaine (lundi = 1), mois, jour du mois |
| `IsWeekend` | 1 le samedi et le dimanche |
| `PreviousDaySales` | CA de la veille |
| `PreviousWeekSales` | CA du même jour, une semaine avant |
| `MovingAverage7Days` | CA moyen des 7 jours précédents |
| `PreviousInvoices` | Nombre de factures de la veille, avoirs inclus |

`train_models.py` ajoute deux informations, calculées seulement avec le passé :

- le **niveau récent** : CA moyen des 28 jours précédents ;
- le **même jour** : CA moyen de ce jour de la semaine sur les 4 dernières semaines.

## 5. Entraînement

Chaque modèle est un `Pipeline` Spark ML :

| Modèle | Étapes | Réglages retenus |
|---|---|---|
| Régression linéaire | `OneHotEncoder` → `VectorAssembler` → `StandardScaler` → `LinearRegression` | `regParam` = 0,1 |
| Forêt initiale | `VectorAssembler` → `RandomForestRegressor` | 100 arbres, profondeur 5, sans réglage |
| Forêt réglée | `OneHotEncoder` → `VectorAssembler` → `RandomForestRegressor` | 100 arbres, profondeur 8, 1 ligne minimum par feuille |

La forêt initiale utilise les huit variables de `daily_ml_features`. La régression et la forêt réglée prévoient les ventes **par rapport au niveau récent**, puis le résultat est remis en livres sterling. Elles s'adaptent ainsi mieux quand les ventes augmentent.

**Règles suivies :**

1. Les 293 premiers jours, jusqu'au 26/09/2011, servent à l'entraînement. Les 74 derniers servent au test.
2. Les réglages sont choisis avec `ParamGridBuilder`, sur la MAE du dernier quart de l'entraînement, jamais sur le test.
3. Les dates restent dans l'ordre. `randomSplit` et `CrossValidator` mélangeraient le passé et le futur.
4. Pendant le test, chaque modèle est réentraîné toutes les semaines avec les seuls jours déjà connus.

## 6. Résultats

La référence **J-7** prévoit le même CA que le même jour de la semaine précédente.

| Modèle | MAE (£) | RMSE (£) | R² | Erreur en moins que J-7 |
|---|---:|---:|---:|---:|
| **Forêt initiale (champion)** | **10 166,84** | **14 513,28** | **0,618** | **20,2 %** |
| Forêt réglée | 10 258,74 | 14 645,17 | 0,611 | 19,4 % |
| Régression linéaire | 10 744,14 | 14 529,37 | 0,617 | 15,6 % |
| Référence J-7 | 12 732,95 | 18 892,67 | 0,352 | |

### Progression depuis la première version

| Modèle | R² avant | R² après | MAE avant (£) | MAE après (£) |
|---|---:|---:|---:|---:|
| Forêt initiale | 0,530 | 0,618 | 11 794 | 10 167 |
| Forêt réglée | 0,473 | 0,611 | 12 437 | 10 259 |
| Régression linéaire | 0,503 | 0,617 | 12 670 | 10 744 |

Pour la forêt initiale, le gain vient seulement du réentraînement chaque semaine : ses variables et ses réglages n'ont pas changé.

### Ce que le modèle ne sait pas faire

- **Journées exceptionnelles** : le 14/11/2011, une seule facture de 50 653,91 £ représente 45 % du CA du jour.
- **Jours ouverts** : la boutique ne vend rien le samedi, et ces zéros sont faciles à prévoir. Sans les 10 jours sans vente du test, le R² de la forêt initiale est de 0,23.
- **Saisons** : l'historique dure à peine plus d'un an, donc le modèle n'a jamais vu une fin d'année complète.

## 7. Vérifier l'absence de fuite de données

`tests/verifier_fuite_ml.py` multiplie par 5 les ventes à partir du 01/11/2011, en mémoire. Les prévisions faites jusqu'à cette date doivent rester identiques.

```powershell
docker run --rm -u root -v "${PWD}:/app" -v "${PWD}/.ivy:/tmp/ivy" retail-spark:3.5.3 /opt/spark/bin/spark-submit --driver-memory 4g --conf spark.jars.ivy=/tmp/ivy --packages io.delta:delta-spark_2.12:3.2.1 /app/tests/verifier_fuite_ml.py
```

Résultat du 26/12/2026 : écart de 0,00 pour les trois modèles, `RESULTAT : aucune fuite de données`.

## 8. Fichiers produits

| Emplacement | Contenu |
|---|---|
| `gold/daily_predictions` | CA réel et prévisions des modèles, pour chaque jour de test |
| `gold/model_metrics` | MAE, RMSE et R² |
| `data/models/LinearPrediction`, `ForestPrediction`, `TunedForestPrediction` | Dernier `PipelineModel` de chaque modèle |
| `docs/ml/model_evaluation.json` | Comparaison avec J-7 |

Les tables et les modèles sont créés dans `data/`, qui n'est pas envoyé sur Git.
