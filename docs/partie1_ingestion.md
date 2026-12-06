
## Pour la suite du projet (passation)

### Membre 2 - Gold, Spark SQL, MLlib : ce que tu recois
Table d'entree : `silver/online_retail` (Delta). Lecture :
`spark.read.format("delta").load("/app/data/lakehouse/silver/online_retail")`

| Colonne | Type | Sens |
|---|---|---|
| InvoiceNo | string | numero de facture (commence par C = annulation) |
| StockCode / Description | string | produit (Description vide -> UNKNOWN) |
| Quantity | int | negative pour un retour |
| InvoiceDate / InvoiceDay | timestamp / date | date-heure / jour de la vente (InvoiceDay = cle pour le CA journalier) |
| UnitPrice | double | toujours > 0 (les prix <= 0 sont dans silver/rejects) |
| TotalAmount | double | Quantity x UnitPrice, deja negatif pour annulations/retours |
| CustomerHash | string | client pseudonymise SHA-256, UNKNOWN si inconnu (ne jamais afficher) |
| Country | string | pays (UNKNOWN si vide) |
| is_cancelled / is_return | boolean | indicateurs annulation / retour |
| source / ingestion_ts | string / timestamp | origine (batch_csv ou kafka_stream) et date d'ingestion |

- CA journalier (cible ML) : `sum(TotalAmount)` groupe par `InvoiceDay`. Les annulations sont incluses volontairement : elles reduisent le CA reel.
- 25 % des lignes ont CustomerHash = UNKNOWN : ne pas les filtrer pour le CA, sinon le CA est sous-estime.
- Le schema est fige : toute modification se decide a trois (voir docs/regles_silver.md).

### Membre 3 - Airflow, MLflow, Grafana : taches du DAG fournies
| Tache DAG (CDC 8) | Script | Reseau Kafka requis |
|---|---|---|
| 2. Ingestion des transactions | `src/ingestion/producer.py` | oui (127.0.0.1:9092 ou kafka:29092 via KAFKA_BOOTSTRAP) |
| 3. Chargement Bronze | `src/bronze/batch_to_bronze.py` puis `src/bronze/stream_to_bronze.py` | oui pour le stream |
| 4. Nettoyage Silver | `src/silver/bronze_to_silver.py` | non |
| 5. Validation GE | `src/quality/validate_silver.py` (exit 1 si echec -> stopper le DAG) | non |

Commandes exactes : section "Lancement" ci-dessus. Le stream s'arrete seul (availableNow), donc il est planifiable.
Metriques Grafana disponibles : nombre de messages Kafka (table bronze/online_retail_stream ou kafka_offset), lignes rejetees (silver/rejects), date de fraicheur (max ingestion_ts de Silver), resultat qualite (docs/quality/ge_silver_results.json).

### Hors perimetre de la partie 1 (a faire par les autres roles)
- Couche Gold, Spark SQL, MLlib (membre 2).
- DAG Airflow, MLflow, Superset, Grafana, catalogue de metadonnees (membre 3).
- Le service Spark n'est pas dans docker-compose : les scripts tournent via `docker run retail-spark:3.5.3` ; l'ajouter au compose si Airflow en a besoin.