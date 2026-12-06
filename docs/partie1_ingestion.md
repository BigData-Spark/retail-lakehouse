# Partie 1 - Ingestion, Lakehouse et qualite

Responsable : Bouthaina. Couvre les sections 3.3, 4.2, 5.1, 5.2, 10.2, 10.3 et 13 du cahier des charges.

## Demarrage rapide (a faire une fois par membre)
1. `git clone https://github.com/BigData-Spark/retail-lakehouse.git` puis `cd retail-lakehouse` (garder ce nom de dossier : le reseau Docker s'appelle `retail-lakehouse_default`)
2. Ouvrir Docker Desktop
3. `uv venv .venv --python 3.11` puis `.venv\Scripts\activate` puis `uv pip install -r requirements.lock`
4. `powershell -ExecutionPolicy Bypass -File scripts\run_partie1.ps1`

Le script fait tout dans l'ordre et s'arrete a la premiere erreur : dataset, image Spark, Kafka + topic, batch -> Bronze, producteur Kafka, streaming -> Bronze, Silver, Great Expectations, test negatif.
Fin attendue : `PARTIE 1 OK : Silver pret dans data/lakehouse/silver/online_retail`.
Premier lancement long (image Spark ~10 min, jars Kafka/Delta ~5 min) ; ensuite quelques minutes. Relancer est sans risque.

## Fichiers de la partie 1
| Fichier | Role |
|---|---|
| `config/pipeline.env` | configuration (image, memoire, packages, Kafka, volume du producteur) |
| `scripts/run_partie1.ps1` | lance toute la partie 1 |
| `docker-compose.yml` | Kafka 3.7.0 (KRaft), port limite a 127.0.0.1 |
| `docker/spark/Dockerfile` | image Spark 3.5.3 + Great Expectations |
| `src/ingestion/producer.py` | generation / rejeu du flux Kafka (`--limit`, `--skip`, `--rate`) |
| `src/bronze/batch_to_bronze.py` | CSV -> `bronze/online_retail` |
| `src/bronze/stream_to_bronze.py` | Kafka -> `bronze/online_retail_stream` (Structured Streaming, checkpoint exactly-once) |
| `src/silver/bronze_to_silver.py` | union des 2 Bronze -> `silver/online_retail` + `silver/rejects` |
| `src/quality/validate_silver.py` | 9 controles GE -> `docs/quality/ge_silver_results.json` |
| `tests/test_quality_negative.py` | prouve que les controles detectent les anomalies |
| `docs/regles_silver.md` | regles de nettoyage et schema Silver fige |

## Architecture (Lambda + medaillon)
- Batch layer : CSV -> Bronze batch
- Speed layer : producteur -> Kafka `retail_transactions` -> Bronze stream
- Silver : union batch + stream, typage, valeurs manquantes, invalides -> rejets, doublons par cle metier, annulations/retours, CustomerID -> SHA-256
- Qualite : Great Expectations sur Silver (code retour 1 si echec)

## Resultats de reference (06/12/2026)
| Etape | Resultat |
|---|---|
| Bronze batch | 541 909 lignes |
| Bronze stream | messages Kafka recus, relance sans doublon (checkpoint) |
| Silver | 534 127 lignes, 9 251 annulations/retours, 132 565 clients UNKNOWN |
| Rejets conserves | 2 512 |
| Great Expectations | 9/9 |
| Test negatif | 6/6 anomalies detectees |

## Points d'attention
- Les messages Kafka rejouent le dataset (deja charge en batch) : la cle metier les dedoublonne, Silver reste a 534 127 lignes.
- Si le conteneur Kafka est recree (`docker compose down`, modification du compose) : supprimer `data/lakehouse/_checkpoints/bronze_stream` et `data/lakehouse/bronze/online_retail_stream`, puis relancer le script.
- Securite : port Kafka publie sur 127.0.0.1 uniquement ; aucun secret dans `config/pipeline.env` ; CustomerID jamais en clair dans Silver.

## Passation

### Membre 2 - Gold, Spark SQL, MLlib : ce que tu recois
Lecture : `spark.read.format("delta").load("/app/data/lakehouse/silver/online_retail")`

| Colonne | Type | Sens |
|---|---|---|
| InvoiceNo | string | numero de facture (commence par C = annulation) |
| StockCode / Description | string | produit (Description vide -> UNKNOWN) |
| Quantity | int | negative pour un retour |
| InvoiceDate / InvoiceDay | timestamp / date | date-heure / jour (cle du CA journalier) |
| UnitPrice | double | toujours > 0 (prix <= 0 dans silver/rejects) |
| TotalAmount | double | Quantity x UnitPrice, negatif pour annulations/retours |
| CustomerHash | string | client SHA-256, UNKNOWN si inconnu (ne jamais afficher) |
| Country | string | pays (UNKNOWN si vide) |
| is_cancelled / is_return | boolean | annulation / retour |
| source / ingestion_ts | string / timestamp | origine (batch_csv, kafka_stream) et date d'ingestion |

- CA journalier (cible ML) : `sum(TotalAmount)` par `InvoiceDay`, annulations incluses (elles reduisent le CA reel).
- Ne pas filtrer CustomerHash = UNKNOWN (25 % des lignes) pour le CA.
- Schema fige : toute modification se decide a trois.

### Membre 3 - Airflow, MLflow, Grafana
| Tache DAG (CDC 8) | Script |
|---|---|
| 2. Ingestion des transactions | `src/ingestion/producer.py` (KAFKA_BOOTSTRAP : 127.0.0.1:9092 depuis Windows, kafka:29092 depuis un conteneur) |
| 3. Chargement Bronze | `src/bronze/batch_to_bronze.py` puis `src/bronze/stream_to_bronze.py` (reseau `retail-lakehouse_default`) |
| 4. Nettoyage Silver | `src/silver/bronze_to_silver.py` |
| 5. Validation GE | `src/quality/validate_silver.py` (exit 1 -> stopper le DAG) |

Les commandes Docker exactes sont dans `scripts/run_partie1.ps1` (fonction `Lancer-Spark`). Le stream s'arrete seul (availableNow), donc il est planifiable ; `STREAM_CONTINU=1` pour un flux permanent.
Metriques Grafana : messages Kafka (`bronze/online_retail_stream`, colonne kafka_offset), lignes rejetees (`silver/rejects`), fraicheur (max `ingestion_ts` de Silver), qualite (`docs/quality/ge_silver_results.json`).

### Hors perimetre de la partie 1
- Gold, Spark SQL, MLlib (membre 2) ; DAG Airflow, MLflow, Superset, Grafana, catalogue (membre 3).
- Spark n'est pas un service du compose : les scripts tournent via `docker run retail-spark:3.5.3`. L'ajouter au compose si Airflow en a besoin.