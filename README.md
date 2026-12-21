
## Partie 1 - Ingestion, Lakehouse et qualite
Voir [docs/partie1_ingestion.md](docs/partie1_ingestion.md).

## Partie 2 - Tables Gold

Une fois Silver disponible, lancer depuis la racine sous PowerShell :

```powershell
docker run --rm -u root -v "${PWD}:/app" -v "${PWD}/.ivy:/tmp/ivy" retail-spark:3.5.3 /opt/spark/bin/spark-submit --driver-memory 4g --conf spark.jars.ivy=/tmp/ivy --packages io.delta:delta-spark_2.12:3.2.1 /app/src/gold/silver_to_gold.py
```

Le script reconstruit trois tables Delta sous `data/lakehouse/gold/`.

| Table | Une ligne par | Mesures |
|---|---|---|
| `daily_sales` | Date présente dans Silver (`InvoiceDay`) | CA net et nombre de factures distinctes |
| `product_revenue` | Produit (`StockCode`) | CA net et quantité nette |
| `country_sales` | Pays (`Country`) | CA net, quantité nette et nombre de factures distinctes |

Le CA net additionne les montants signés de Silver, retours inclus. Le nombre de factures inclut les avoirs. Chaque exécution vérifie que le CA total de chacune des trois tables correspond à celui de Silver.

### Analyse des ventes avec Spark SQL

Après Gold, relancer la commande Spark ci-dessus avec `/app/src/sql/analyse_ventes.py` comme chemin de script. Elle affiche les indicateurs globaux, les classements produits et pays, les séries de CA quotidien et mensuel, les retours et les annulations mensuelles.

Une commande est une facture distincte avec au moins une ligne de vente positive hors annulation. Le panier moyen est la moyenne du montant de ces ventes par commande, avant retours. Le taux de retour rapporte les unités retournées aux unités vendues sur la période. Les annulations mensuelles comptent les numéros de facture d’annulation distincts.

### Variables ML pour le CA quotidien

Après Gold, utiliser la même commande Spark avec `/app/src/ml/prepare_features.py`. La table Delta `gold/daily_ml_features` contient une ligne par date et la cible `NetRevenue`. Les dates absentes entre le début et la fin de l’historique sont traitées comme des jours sans transaction (CA et factures à zéro). Les sept premières dates servent d’historique.

Les variables calendaires sont `DayOfWeek` (lundi = 1), `Month`, `DayOfMonth` et `IsWeekend` (samedi ou dimanche = 1). Les variables historiques sont `PreviousDaySales` (J−1), `PreviousWeekSales` (J−7), `MovingAverage7Days` (CA moyen de J−7 à J−1 inclus) et `PreviousInvoices` (factures distinctes à J−1, avoirs inclus).

### Entraînement et évaluation MLlib

Après la préparation des variables, utiliser la commande Spark de la partie 2 avec `/app/src/ml/train_models.py`. Les 80 % de dates les plus anciennes servent à l’entraînement (arrondi inférieur). Les dates restantes servent à évaluer les prévisions à un jour, avec les ventes réellement observées jusqu’à la veille de chaque prévision.

La table Delta `gold/daily_predictions` réunit le CA observé et quatre prévisions par date de test : référence J−7, régression linéaire, forêt initiale (100 arbres, profondeur 5, graine 42) et forêt sélectionnée sur validation. La table `gold/model_metrics` contient la MAE et la RMSE en livres sterling et le R².

La régression est sélectionnée sur la MAE des derniers 20 % de la période d’entraînement. Pour la forêt, les trois derniers cinquièmes servent successivement de validation, chaque fois avec entraînement sur les dates précédentes. Le script compare cinq variantes, dont des profondeurs de 3 et 5 et une cible exprimée en proportion du CA quotidien moyen des 28 jours précédents. Chaque modèle retenu est réentraîné sur toute la période d’entraînement.

Les modèles MLlib sont enregistrés sous `data/models/LinearPrediction`, `data/models/ForestPrediction` et `data/models/TunedForestPrediction`. Le script les recharge avant de calculer les prédictions et les scores. Pour reproduire les entrées, appliquer `prepare_candidates` à l’historique complet de `daily_ml_features`, puis `predict` au modèle rechargé. Les données Delta et les modèles sous `data/` sont générés localement.

Pour reproduire toute la partie 2, exécuter successivement avec la commande Spark ci-dessus :

1. `src/gold/silver_to_gold.py`
2. `src/sql/analyse_ventes.py`
3. `src/ml/prepare_features.py`
4. `src/ml/train_models.py`

Les agrégats SQL complémentaires sont disponibles dans Gold : `sales_summary` (indicateurs globaux), `monthly_sales` (CA par mois), `return_summary` (volumes et taux de retour) et `monthly_cancellations` (factures annulées par mois). Les classements se lisent dans `product_revenue` et `country_sales`.


## Partie 3 - Orchestration, MLOps, visualisation et gouvernance
Voir [docs/partie3_orchestration.md](docs/partie3_orchestration.md). Démarrage :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -RunPipeline
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -BootstrapSuperset
```

| Interface | URL |
|---|---|
| Airflow (DAG `retail_lakehouse_pipeline`) | http://127.0.0.1:8080 |
| MLflow | http://127.0.0.1:5000 |
| Superset | http://127.0.0.1:8088 |
| Grafana | http://127.0.0.1:3000 |

Gouvernance : [catalogue](governance/catalog/catalog.yml) · [sécurité](governance/securite.md) · [RGPD](governance/rgpd.md).
