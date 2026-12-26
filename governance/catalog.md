# Catalogue de métadonnées du Lakehouse

_Généré le 2026-12-26 19:35 UTC à partir de `governance/catalog/catalog.yml` et des schémas Delta réels. Ne pas éditer à la main : modifier le YAML puis relancer `src/governance/build_catalog.py` (tâche `build_catalog` du DAG)._

## Lignage des données

```mermaid
flowchart LR
  bronze_online_retail["bronze.online_retail"]
  bronze_online_retail_stream["bronze.online_retail_stream"]
  silver_online_retail["silver.online_retail"]
  silver_rejects["silver.rejects"]
  gold_daily_sales["gold.daily_sales"]
  gold_product_revenue["gold.product_revenue"]
  gold_country_sales["gold.country_sales"]
  gold_sales_summary["gold.sales_summary"]
  gold_monthly_sales["gold.monthly_sales"]
  gold_return_summary["gold.return_summary"]
  gold_monthly_cancellations["gold.monthly_cancellations"]
  gold_country_monthly_sales["gold.country_monthly_sales"]
  gold_sales_cube["gold.sales_cube"]
  gold_daily_ml_features["gold.daily_ml_features"]
  gold_daily_predictions["gold.daily_predictions"]
  gold_model_metrics["gold.model_metrics"]
  serving_gold_copies["serving.gold_copies"]
  monitoring_pipeline_metrics["monitoring.pipeline_metrics"]
  bronze_online_retail --> silver_online_retail
  bronze_online_retail_stream --> silver_online_retail
  bronze_online_retail --> silver_rejects
  bronze_online_retail_stream --> silver_rejects
  silver_online_retail --> gold_daily_sales
  silver_online_retail --> gold_product_revenue
  silver_online_retail --> gold_country_sales
  silver_online_retail --> gold_sales_summary
  gold_daily_sales --> gold_monthly_sales
  silver_online_retail --> gold_return_summary
  silver_online_retail --> gold_monthly_cancellations
  silver_online_retail --> gold_country_monthly_sales
  silver_online_retail --> gold_sales_cube
  gold_daily_sales --> gold_daily_ml_features
  gold_daily_ml_features --> gold_daily_predictions
  gold_daily_predictions --> gold_model_metrics
  gold_daily_sales --> serving_gold_copies
  gold_product_revenue --> serving_gold_copies
  gold_country_sales --> serving_gold_copies
  gold_sales_summary --> serving_gold_copies
  gold_monthly_sales --> serving_gold_copies
  gold_return_summary --> serving_gold_copies
  gold_monthly_cancellations --> serving_gold_copies
  gold_daily_predictions --> serving_gold_copies
  gold_model_metrics --> serving_gold_copies
  bronze_online_retail_stream --> monitoring_pipeline_metrics
  silver_online_retail --> monitoring_pipeline_metrics
  silver_rejects --> monitoring_pipeline_metrics
```

## Synthèse

| Table | Couche | Responsable | Données personnelles | Conservation |
|---|---|---|---|---|
| `bronze.online_retail` | bronze | Membre 1 | oui (CustomerID) | 12 mois maximum, puis purge ou pseudonymisation (proposition a valider) |
| `bronze.online_retail_stream` | bronze | Membre 1 | oui (CustomerID) | 12 mois maximum ; le topic Kafka a sa propre retention broker |
| `silver.online_retail` | silver | Membre 1 | oui (CustomerHash) | 36 mois (proposition a valider) |
| `silver.rejects` | silver | Membre 1 | oui (CustomerID) | 6 mois (donnees d'analyse qualite uniquement) |
| `gold.daily_sales` | gold | Membre 2 | non | Illimitee (agregats sans donnee personnelle) |
| `gold.product_revenue` | gold | Membre 2 | non | Illimitee |
| `gold.country_sales` | gold | Membre 2 | non | Illimitee |
| `gold.sales_summary` | gold | Membre 2 | non | Illimitee |
| `gold.monthly_sales` | gold | Membre 2 | non | Illimitee |
| `gold.return_summary` | gold | Membre 2 | non | Illimitee |
| `gold.monthly_cancellations` | gold | Membre 2 | non | Illimitee |
| `gold.country_monthly_sales` | gold | Membre 2 | non | Illimitee |
| `gold.sales_cube` | gold | Membre 2 | non | Illimitee |
| `gold.daily_ml_features` | gold | Membre 2 | non | Illimitee |
| `gold.daily_predictions` | gold | Membre 2 | non | Illimitee |
| `gold.model_metrics` | gold | Membre 2 | non | Illimitee (l'historique complet est dans MLflow) |
| `serving.gold_copies` | serving | Membre 3 | non | Reconstruite a chaque execution du DAG |
| `monitoring.pipeline_metrics` | monitoring | Membre 3 | non | 30 jours |

## `bronze.online_retail`  ·  couche bronze

Transactions historiques UCI Online Retail, telles que recues du CSV (tout en texte, aucune transformation).

- **Responsable** : Membre 1 - Ingestion, Lakehouse, qualite
- **Source / provenance** : UCI Machine Learning Repository - Online Retail (data/raw/online_retail.csv), couche Batch
- **Produit par** : `src/bronze/batch_to_bronze.py` · **chemin** : `data/lakehouse/bronze/online_retail`
- **Dépend de** : aucune (source externe)
- **Données personnelles** : OUI - Identifiant client EN CLAIR : acces restreint, duree de conservation limitee (voir governance/rgpd.md).
- **Durée de conservation** : 12 mois maximum, puis purge ou pseudonymisation (proposition a valider)
- **État au build** : 541 909 lignes  version Delta 5  dernier commit 2026-12-26 17:27 UTC
- **Règles de qualité** :
  - Rechargement complet rejouable (mode overwrite)
  - Volume de reference : 541 909 lignes

| Colonne | Type | Description |
|---|---|---|
| `InvoiceNo` | string | Numero de facture ; prefixe C = annulation |
| `StockCode` | string | Code produit |
| `Description` | string | Libelle du produit |
| `Quantity` | string | Quantite achetee (negative pour un retour), brute en texte |
| `InvoiceDate` | string | Date et heure de la transaction, brutes en texte |
| `UnitPrice` | string | Prix unitaire en livres sterling, brut en texte |
| `CustomerID` | string | Identifiant client (donnee personnelle potentielle) |
| `Country` | string | Pays du client |
| `ingestion_ts` | timestamp | Date d'ingestion dans le Lakehouse |
| `source` | string | Origine de la ligne (batch_csv) |

## `bronze.online_retail_stream`  ·  couche bronze

Evenements recus depuis Kafka (topic retail_transactions) par Spark Structured Streaming.

- **Responsable** : Membre 1 - Ingestion, Lakehouse, qualite
- **Source / provenance** : Kafka retail_transactions (producteur src/ingestion/producer.py, rejeu du dataset), couche Speed
- **Produit par** : `src/bronze/stream_to_bronze.py` · **chemin** : `data/lakehouse/bronze/online_retail_stream`
- **Dépend de** : aucune (source externe)
- **Données personnelles** : OUI - Identifiant client EN CLAIR dans le message Kafka.
- **Durée de conservation** : 12 mois maximum ; le topic Kafka a sa propre retention broker
- **État au build** : 10 000 lignes  version Delta 1  dernier commit 2026-12-26 17:28 UTC
- **Règles de qualité** :
  - Checkpoint Spark : traitement exactly-once, reprise au bon offset
  - Doublons de rejeu elimines en Silver (cle metier)

| Colonne | Type | Description |
|---|---|---|
| `InvoiceNo` | string | Numero de facture |
| `StockCode` | string | Code produit |
| `Description` | string | Libelle du produit |
| `Quantity` | string | Quantite, brute |
| `InvoiceDate` | string | Date/heure de la transaction, brute |
| `UnitPrice` | string | Prix unitaire, brut |
| `CustomerID` | string | Identifiant client (donnee personnelle potentielle) |
| `Country` | string | Pays du client |
| `event_ts` | string | Heure d'emission de l'evenement par le producteur |
| `kafka_partition` | int | Partition Kafka d'origine (tracabilite, calcul du retard) |
| `kafka_offset` | long | Offset Kafka (tracabilite, calcul du retard) |
| `ingestion_ts` | timestamp | Date d'ingestion dans le Lakehouse |
| `source` | string | Origine de la ligne (kafka_stream) |

## `silver.online_retail`  ·  couche silver

Transactions nettoyees, typees, dedoublonnees ; annulations et retours identifies ; client pseudonymise.

- **Responsable** : Membre 1 - Ingestion, Lakehouse, qualite
- **Source / provenance** : Union de bronze.online_retail et bronze.online_retail_stream
- **Produit par** : `src/silver/bronze_to_silver.py` · **chemin** : `data/lakehouse/silver/online_retail`
- **Dépend de** : `bronze.online_retail`, `bronze.online_retail_stream`
- **Données personnelles** : OUI - Pseudonyme SHA-256 de CustomerID (voir limites dans governance/rgpd.md). Ne jamais afficher.
- **Durée de conservation** : 36 mois (proposition a valider)
- **État au build** : 534 127 lignes  version Delta 6  dernier commit 2026-12-26 17:28 UTC
- **Règles de qualité** :
  - InvoiceNo non nul
  - InvoiceDate non nul et de type timestamp
  - Quantity de type entier ; UnitPrice de type double et strictement positif
  - Country renseigne (UNKNOWN sinon) ; CustomerHash jamais vide
  - Unicite de la cle metier (InvoiceNo, StockCode, InvoiceDate, Quantity, UnitPrice, CustomerHash)
  - Controle automatise : src/quality/validate_silver.py (Great Expectations, 9 controles)

| Colonne | Type | Description |
|---|---|---|
| `InvoiceNo` | string | Numero de facture ; prefixe C = annulation |
| `StockCode` | string | Code produit |
| `Description` | string | Libelle du produit (UNKNOWN si vide) |
| `Quantity` | int | Quantite ; negative pour un retour |
| `InvoiceDate` | timestamp | Date et heure de la transaction |
| `InvoiceDay` | date | Jour de la transaction (cle du CA journalier) |
| `UnitPrice` | double | Prix unitaire en GBP, strictement positif |
| `TotalAmount` | double | Quantity x UnitPrice arrondi a 2 decimales ; negatif pour annulations et retours |
| `CustomerHash` | string | Client pseudonymise SHA-256 (UNKNOWN si inconnu) |
| `Country` | string | Pays (UNKNOWN si vide) |
| `is_cancelled` | boolean | Vrai si la facture est une annulation (InvoiceNo commence par C) |
| `is_return` | boolean | Vrai si Quantity < 0 |
| `source` | string | Origine : batch_csv ou kafka_stream |
| `ingestion_ts` | timestamp | Date d'ingestion Bronze (sert a la fraicheur) |

## `silver.rejects`  ·  couche silver

Transactions invalides conservees pour analyse, avec la raison du rejet (CDC 5.1).

- **Responsable** : Membre 1 - Ingestion, Lakehouse, qualite
- **Source / provenance** : Lignes ecartees de silver.online_retail
- **Produit par** : `src/silver/bronze_to_silver.py` · **chemin** : `data/lakehouse/silver/rejects`
- **Dépend de** : `bronze.online_retail`, `bronze.online_retail_stream`
- **Données personnelles** : OUI - CustomerID EN CLAIR dans les rejets (point d'attention RGPD).
- **Durée de conservation** : 6 mois (donnees d'analyse qualite uniquement)
- **État au build** : 2 512 lignes  version Delta 6  dernier commit 2026-12-26 17:28 UTC
- **Règles de qualité** :
  - Chaque ligne a un reject_reason non nul
  - Volume de reference : 2 512 lignes

| Colonne | Type | Description |
|---|---|---|
| `InvoiceNo` | string | Numero de facture |
| `StockCode` | string | Code produit |
| `Description` | string | Libelle du produit |
| `Quantity` | int | Quantite (NULL si non numerique) |
| `InvoiceDate` | timestamp | Date de la transaction (NULL si invalide) |
| `UnitPrice` | double | Prix unitaire (NULL ou <= 0 pour un rejet de prix) |
| `CustomerID` | string | Identifiant client en clair |
| `Country` | string | Pays |
| `source` | string | Origine de la ligne |
| `ingestion_ts` | timestamp | Date d'ingestion Bronze |
| `reject_reason` | string | invoice_vide, date_invalide, quantity_non_numerique, prix_non_numerique ou prix_non_positif |

## `gold.daily_sales`  ·  couche gold

CA net et nombre de factures par jour.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail
- **Produit par** : `src/gold/silver_to_gold.py` · **chemin** : `data/lakehouse/gold/daily_sales`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee (agregats sans donnee personnelle)
- **État au build** : 305 lignes  version Delta 6  dernier commit 2026-12-26 17:29 UTC
- **Règles de qualité** :
  - Somme du CA = CA Silver (verifie a chaque execution)

| Colonne | Type | Description |
|---|---|---|
| `InvoiceDay` | date | Jour |
| `NetRevenue` | decimal | CA net signe, retours inclus (GBP) |
| `InvoiceCount` | long | Factures distinctes, avoirs inclus |

## `gold.product_revenue`  ·  couche gold

CA net et quantite nette par produit.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail
- **Produit par** : `src/gold/silver_to_gold.py` · **chemin** : `data/lakehouse/gold/product_revenue`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 3 938 lignes  version Delta 6  dernier commit 2026-12-26 17:29 UTC
- **Règles de qualité** :
  - Somme du CA = CA Silver

| Colonne | Type | Description |
|---|---|---|
| `StockCode` | string | Code produit (inclut des codes de frais : POST, DOT, M...) |
| `NetRevenue` | decimal | CA net (GBP) |
| `NetQuantity` | long | Quantite nette vendue |

## `gold.country_sales`  ·  couche gold

CA net, quantite et factures par pays.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail
- **Produit par** : `src/gold/silver_to_gold.py` · **chemin** : `data/lakehouse/gold/country_sales`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 38 lignes  version Delta 6  dernier commit 2026-12-26 17:30 UTC
- **Règles de qualité** :
  - Somme du CA = CA Silver

| Colonne | Type | Description |
|---|---|---|
| `Country` | string | Pays |
| `NetRevenue` | decimal | CA net (GBP) |
| `NetQuantity` | long | Quantite nette |
| `InvoiceCount` | long | Factures distinctes |

## `gold.sales_summary`  ·  couche gold

Indicateurs globaux : CA net, commandes, quantite nette, panier moyen.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/sales_summary`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 1 lignes  version Delta 7  dernier commit 2026-12-26 19:34 UTC

| Colonne | Type | Description |
|---|---|---|
| `ca_net` | decimal | CA net total (GBP) |
| `commandes` | long | Commandes = factures de vente hors annulation |
| `quantite_nette` | long | Quantite nette vendue |
| `panier_moyen` | decimal | Montant moyen d'une commande avant retours |

## `gold.monthly_sales`  ·  couche gold

CA net par mois.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : gold.daily_sales (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/monthly_sales`
- **Dépend de** : `gold.daily_sales`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 13 lignes  version Delta 7  dernier commit 2026-12-26 19:34 UTC

| Colonne | Type | Description |
|---|---|---|
| `mois` | date | Premier jour du mois |
| `ca_net` | decimal | CA net du mois (GBP) |

## `gold.return_summary`  ·  couche gold

Volumes et taux de retour.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/return_summary`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 1 lignes  version Delta 7  dernier commit 2026-12-26 19:34 UTC

| Colonne | Type | Description |
|---|---|---|
| `factures_retour` | long | Factures contenant au moins un retour |
| `unites_retournees` | long | Unites retournees |
| `taux_retour_pct` | decimal | Unites retournees / unites vendues, en % |

## `gold.monthly_cancellations`  ·  couche gold

Factures d'annulation distinctes par mois.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/monthly_cancellations`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 13 lignes  version Delta 7  dernier commit 2026-12-26 19:34 UTC

| Colonne | Type | Description |
|---|---|---|
| `mois` | date | Premier jour du mois |
| `factures_annulees` | long | Factures d'annulation distinctes |

## `gold.country_monthly_sales`  ·  couche gold

Ventes par pays et par mois, pour les filtres de l'application Streamlit.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/country_monthly_sales`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 314 lignes  version Delta 1  dernier commit 2026-12-26 19:34 UTC
- **Règles de qualité** :
  - Somme du CA et des commandes = gold.sales_summary

| Colonne | Type | Description |
|---|---|---|
| `mois` | date | Premier jour du mois |
| `Country` | string | Pays |
| `ca_net` | decimal | CA net (GBP) |
| `ventes_avant_retours` | decimal | Montant des commandes avant retours (GBP) |
| `commandes` | long | Factures avec au moins une vente |
| `unites_vendues` | long | Unites vendues |
| `unites_retournees` | long | Unites retournees |

## `gold.sales_cube`  ·  couche gold

Cube analytique pays x mois (GROUP BY CUBE) : detail, totaux par mois, par pays et total general.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : silver.online_retail (Spark SQL)
- **Produit par** : `src/sql/analyse_ventes.py` · **chemin** : `data/lakehouse/gold/sales_cube`
- **Dépend de** : `silver.online_retail`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 366 lignes  version Delta 0  dernier commit 2026-12-26 19:34 UTC
- **Règles de qualité** :
  - Total general = gold.sales_summary
  - Filtrer sur un seul niveau avant d'additionner

| Colonne | Type | Description |
|---|---|---|
| `niveau` | string | pays et mois, total du mois, total du pays ou total general |
| `mois` | date | Premier jour du mois, vide pour un total sur tous les mois |
| `Country` | string | Pays, vide pour un total sur tous les pays |
| `ca_net` | decimal | CA net (GBP) |
| `commandes` | long | Factures avec au moins une vente |
| `panier_moyen` | decimal | Montant moyen d'une commande avant retours (GBP) |

## `gold.daily_ml_features`  ·  couche gold

Variables du modele de prevision du CA journalier (une ligne par date, jours sans vente a zero).

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : gold.daily_sales
- **Produit par** : `src/ml/prepare_features.py` · **chemin** : `data/lakehouse/gold/daily_ml_features`
- **Dépend de** : `gold.daily_sales`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 367 lignes  version Delta 5  dernier commit 2026-12-26 17:31 UTC
- **Règles de qualité** :
  - Aucune variable historique ne regarde le jour a predire (pas de fuite de donnees)

| Colonne | Type | Description |
|---|---|---|
| `InvoiceDay` | date | Jour |
| `NetRevenue` | decimal | Cible : CA net du jour |
| `DayOfWeek` | int | Jour de la semaine (lundi = 1) |
| `Month` | int | Mois |
| `DayOfMonth` | int | Jour du mois |
| `IsWeekend` | int | 1 si samedi ou dimanche |
| `PreviousDaySales` | decimal | CA de J-1 |
| `PreviousWeekSales` | decimal | CA de J-7 |
| `MovingAverage7Days` | decimal | CA moyen de J-7 a J-1 |
| `PreviousInvoices` | long | Factures distinctes a J-1 |

## `gold.daily_predictions`  ·  couche gold

CA observe et previsions des modeles sur la periode de test (derniers 20 % de l'historique).

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : gold.daily_ml_features + modeles MLlib
- **Produit par** : `src/ml/train_models.py` · **chemin** : `data/lakehouse/gold/daily_predictions`
- **Dépend de** : `gold.daily_ml_features`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee
- **État au build** : 74 lignes  version Delta 7  dernier commit 2026-12-26 17:33 UTC
- **Règles de qualité** :
  - Separation chronologique entrainement/test

| Colonne | Type | Description |
|---|---|---|
| `InvoiceDay` | date | Jour de test |
| `NetRevenue` | decimal | CA observe |
| `BaselinePrediction` | double | Reference : CA du meme jour la semaine precedente |
| `LinearPrediction` | double | Prevision de la regression lineaire |
| `ForestPrediction` | double | Prevision de la foret aleatoire initiale |
| `TunedForestPrediction` | double | Prevision de la foret selectionnee sur validation |

## `gold.model_metrics`  ·  couche gold

MAE, RMSE et R2 de chaque modele et de la reference sur la periode de test.

- **Responsable** : Membre 2 - Analytics et Machine Learning
- **Source / provenance** : gold.daily_predictions
- **Produit par** : `src/ml/train_models.py` · **chemin** : `data/lakehouse/gold/model_metrics`
- **Dépend de** : `gold.daily_predictions`
- **Données personnelles** : non. 
- **Durée de conservation** : Illimitee (l'historique complet est dans MLflow)
- **État au build** : 4 lignes  version Delta 7  dernier commit 2026-12-26 17:34 UTC

| Colonne | Type | Description |
|---|---|---|
| `Model` | string | J-7, LinearRegression, RandomForest ou TunedRandomForest |
| `MAE` | double | Erreur absolue moyenne (GBP) |
| `RMSE` | double | Racine de l'erreur quadratique moyenne (GBP) |
| `R2` | double | Coefficient de determination |

## `serving.gold_copies`  ·  couche serving

Copie des tables Gold agregees (daily_sales, country_sales, monthly_sales, monthly_cancellations, return_summary, sales_summary, daily_predictions, model_metrics) + product_revenue enrichie du libelle produit + top_products (20) et top_countries (10). Colonnes en snake_case.

- **Responsable** : Membre 3 - Orchestration, visualisation, gouvernance
- **Source / provenance** : Tables Gold correspondantes
- **Produit par** : `src/serving/export_gold_to_postgres.py` · **stockage** : PostgreSQL retail_dwh, schema serving
- **Dépend de** : `gold.daily_sales`, `gold.product_revenue`, `gold.country_sales`, `gold.sales_summary`, `gold.monthly_sales`, `gold.return_summary`, `gold.monthly_cancellations`, `gold.daily_predictions`, `gold.model_metrics`
- **Données personnelles** : non. Le script refuse toute colonne contenant 'customer'.
- **Durée de conservation** : Reconstruite a chaque execution du DAG
- **Règles de qualité** :
  - Lecture seule pour Superset (role superset_ro)
  - Export tout-ou-rien dans une transaction

## `monitoring.pipeline_metrics`  ·  couche monitoring

Metriques techniques (Kafka, volumes, rejets, fraicheur, qualite) mesurees toutes les 30 s pour Grafana.

- **Responsable** : Membre 3 - Orchestration, visualisation, gouvernance
- **Source / provenance** : Kafka, tables Delta, rapport Great Expectations
- **Produit par** : `src/monitoring/collect_metrics.py` · **stockage** : PostgreSQL retail_dwh, schema monitoring
- **Dépend de** : `bronze.online_retail_stream`, `silver.online_retail`, `silver.rejects`
- **Données personnelles** : non. 
- **Durée de conservation** : 30 jours

| Colonne | Type | Description |
|---|---|---|
| `ts` | timestamp | Horodatage de la mesure (UTC) |
| `metric` | string | Nom de la metrique |
| `label` | string | Etiquette (ex. numero de partition) |
| `value` | double | Valeur |
