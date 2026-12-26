# Partie 1 - Ingestion, lakehouse et qualité

Responsable : Bouthaina Bouargane. Couvre les sections 3.3, 4.2, 5.1, 5.2, 10.2, 10.3 et 13 du cahier des charges.

Cette partie prend le fichier de ventes, le charge de deux façons (en une fois et par Kafka), le nettoie, puis vérifie sa qualité.

## 1. Démarrage rapide

1. `git clone https://github.com/BigData-Spark/retail-lakehouse.git`, puis `cd retail-lakehouse`
2. Ouvrir Docker Desktop
3. `uv venv .venv --python 3.11`, puis `.venv\Scripts\activate`, puis `uv pip install -r requirements.lock`
4. `powershell -ExecutionPolicy Bypass -File scripts\run_partie1.ps1`

Le script lance tout dans l'ordre et s'arrête à la première erreur : données, image Spark, Kafka, chargement batch, producteur Kafka, streaming, Silver, Great Expectations et test négatif.

Fin attendue : `PARTIE 1 OK : Silver pret dans data/lakehouse/silver/online_retail`.

Le premier lancement est long, car il construit l'image Spark et télécharge les bibliothèques. On peut relancer le script sans risque.

## 2. Architecture

| Étape | Ce qui se passe |
|---|---|
| **Chemin batch** | Le CSV complet est chargé dans Bronze |
| **Chemin streaming** | Un producteur Python envoie des lignes dans le topic Kafka `retail_transactions`, puis Spark les écrit dans Bronze |
| **Silver** | Les deux Bronze sont réunis, puis nettoyés |
| **Qualité** | Great Expectations vérifie Silver ; en cas d'échec, le script renvoie le code 1 |

Le streaming garde sa position dans Kafka avec un checkpoint : une relance ne relit pas les messages déjà traités.

## 3. Fichiers

| Fichier | Rôle |
|---|---|
| `config/pipeline.env` | Configuration : image, mémoire, bibliothèques, Kafka, nombre de messages |
| `scripts/run_partie1.ps1` | Lance toute la partie 1 |
| `docker-compose.yml` | Kafka 3.7.0 (KRaft), port limité à 127.0.0.1 |
| `docker/spark/Dockerfile` | Image Spark 3.5.3 avec Great Expectations |
| `src/ingestion/producer.py` | Envoie les lignes du CSV dans Kafka (`--limit`, `--skip`, `--rate`) |
| `src/bronze/batch_to_bronze.py` | CSV vers `bronze/online_retail` |
| `src/bronze/stream_to_bronze.py` | Kafka vers `bronze/online_retail_stream` |
| `src/silver/bronze_to_silver.py` | Bronze vers `silver/online_retail` et `silver/rejects` |
| `src/quality/validate_silver.py` | 9 contrôles, résultat dans `docs/quality/ge_silver_results.json` |
| `tests/test_quality_negative.py` | Prouve que les contrôles détectent les erreurs |
| `docs/regles_silver.md` | Règles de nettoyage et colonnes de Silver |

## 4. Résultats

Obtenus le 06/12/2026 et retrouvés à l'identique le 26/12/2026.

| Étape | Résultat |
|---|---|
| Bronze batch | 541 909 lignes |
| Bronze streaming | 5 000 messages par exécution, soit 10 000 le 26/12 après deux exécutions |
| Silver | 534 127 lignes |
| Annulations et retours | 9 251 lignes |
| Lignes sans client connu | 132 565 |
| Rejets conservés | 2 512, tous avec un prix nul ou négatif |
| Great Expectations | 9 contrôles réussis sur 9 |
| Test négatif | 6 erreurs détectées sur 6 |

## 5. À savoir

- **Le flux Kafka est simulé.** Ses messages rejouent le CSV déjà chargé en batch. Silver les reconnaît comme doublons et reste donc à 534 127 lignes.
- **Si le conteneur Kafka est recréé**, ses anciens messages sont perdus. Il faut déplacer `data/lakehouse/_checkpoints/bronze_stream` et `data/lakehouse/bronze/online_retail_stream` hors du lakehouse, puis relancer.
- **Sécurité** : Kafka est accessible seulement depuis l'ordinateur local, `config/pipeline.env` ne contient aucun mot de passe et l'identifiant client n'est jamais en clair dans Silver.

## 6. Ce que les autres parties utilisent

### Table Silver

Lecture : `spark.read.format("delta").load("/app/data/lakehouse/silver/online_retail")`

| Colonne | Type | Sens |
|---|---|---|
| `InvoiceNo` | string | Numéro de facture ; il commence par C pour une annulation |
| `StockCode`, `Description` | string | Produit ; une description vide devient `UNKNOWN` |
| `Quantity` | int | Quantité, négative pour un retour |
| `InvoiceDate`, `InvoiceDay` | timestamp, date | Date avec heure, et jour seul |
| `UnitPrice` | double | Prix unitaire, toujours supérieur à 0 |
| `TotalAmount` | double | Quantité × prix, négatif pour un retour ou une annulation |
| `CustomerHash` | string | Client pseudonymisé, `UNKNOWN` s'il est inconnu ; à ne jamais afficher |
| `Country` | string | Pays, `UNKNOWN` s'il est vide |
| `is_cancelled`, `is_return` | boolean | Annulation, retour |
| `source`, `ingestion_ts` | string, timestamp | Origine et date d'arrivée |

- Le chiffre d'affaires d'un jour est la somme de `TotalAmount`, annulations comprises.
- Il ne faut pas retirer les clients `UNKNOWN` (25 % des lignes) : leurs ventes sont réelles.
- Toute modification des colonnes se décide à trois.

### Tâches Airflow

| Étape | Script |
|---|---|
| Ingestion | `src/ingestion/producer.py` ; Kafka est à `127.0.0.1:9092` depuis Windows et à `kafka:29092` depuis un conteneur |
| Bronze | `src/bronze/batch_to_bronze.py` et `src/bronze/stream_to_bronze.py` |
| Silver | `src/silver/bronze_to_silver.py` |
| Qualité | `src/quality/validate_silver.py`, qui arrête le DAG en cas d'échec |

Le streaming s'arrête seul quand il a tout lu, donc Airflow peut le planifier. La variable `STREAM_CONTINU=1` le laisse tourner en permanence.
