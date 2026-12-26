# Partie 3 - Orchestration, MLOps, visualisation, gouvernance

Responsable : Assia Marzak (membre 3). Couvre les sections 8, 9, 10 et 13 du cahier des charges
(Airflow, MLflow, Superset, Grafana, catalogue, sécurité, RGPD).

## 1. Démarrage rapide
Prérequis : Docker Desktop ouvert, parties 1 et 2 présentes (au minimum `data/raw/online_retail.csv`), **16 Go de RAM conseillés**
(Spark 4 Go + Kafka + Postgres + Airflow + Superset + Grafana).

```powershell
# 1) Démarrer la plateforme (première fois : 10 à 20 min de construction des images)
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1

# 2) Lancer tout le pipeline par Airflow et attendre le résultat (30 à 60 min la première fois)
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -RunPipeline

# 3) Créer le dashboard Superset (nécessite que le DAG ait tourné : il remplit le schéma serving)
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -BootstrapSuperset
```
Le script crée `.env` avec des secrets aléatoires (les mots de passe de connexion s'y trouvent).

| Interface | URL | Compte |
|---|---|---|
| Airflow | http://127.0.0.1:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://127.0.0.1:5000 | - |
| Superset | http://127.0.0.1:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` ; lecteur : `analyste` / `SUPERSET_ANALYST_PASSWORD` |
| Grafana | http://127.0.0.1:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |

## 2. Architecture ajoutée
```
                       Airflow (DAG retail_lakehouse_pipeline, 16 tâches)
                          │  docker run (socket Docker)
        ┌─────────────────┼──────────────────────┐
   retail-spark:3.5.3          retail-tools:1.0 (Python 3.11 + deltalake, sans Spark)
   Bronze/Silver/GE/Gold/ML    producteur Kafka · évaluation · MLflow · export serving · catalogue · métriques
        │                                   │
   data/lakehouse (Delta) ──lecture──► PostgreSQL ── schema serving ──► Superset (compte lecture seule)
                                               └──── schema monitoring ─► Grafana (+ 2 tables Airflow)
                                      MLflow (métadonnées PostgreSQL, artefacts dans un volume)
```
Le **serving layer** de la Lambda Architecture (CDC 4.1) est le schéma PostgreSQL `serving` : Superset ne sait pas lire Delta,
l'export copie donc les tables Gold agrégées (sans aucune donnée client).

## 3. Fichiers de la partie 3
| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | ajoute Postgres, Airflow (init/webserver/scheduler), MLflow, Superset, Grafana, collecteur (Kafka inchangé) |
| `airflow/dags/retail_lakehouse_dag.py` | DAG des 10 étapes du CDC 8.1 + export serving, catalogue, métriques |
| `src/mlops/evaluate_models.py` | tâche 9 : compare chaque modèle à la référence J-7, écrit `docs/ml/model_evaluation.json` |
| `src/mlops/log_to_mlflow.py` | tâche 10 : runs MLflow (paramètres, métriques, modèles, prévisions) + Model Registry |
| `src/serving/export_gold_to_postgres.py` | Gold (Delta) → PostgreSQL `serving`, avec garde-fou RGPD |
| `src/monitoring/collect_metrics.py` | métriques Kafka/volumes/rejets/fraîcheur/qualité → PostgreSQL `monitoring` (toutes les 30 s) |
| `grafana/provisioning/`, `grafana/dashboards/pipeline_monitoring.json` | sources de données et tableau de bord (13 panneaux) chargés automatiquement |
| `superset/bootstrap_dashboard.py`, `superset/superset_config.py` | création du dashboard par l'API ; configuration sans secret |
| `src/governance/build_catalog.py`, `governance/catalog/catalog.yml` | catalogue (18 tables) → `governance/catalog.md` et `.json` + détection de dérive de schéma |
| `governance/securite.md`, `governance/rgpd.md` | sécurité (10.2) et RGPD (10.3) |
| `docker/airflow`, `docker/tools`, `docker/superset`, `docker/postgres/init-db.sh` | images et initialisation des bases et des rôles |
| `tests/test_partie3.py` | 6 tests (catalogue, garde-fou RGPD, structure du DAG, propagation des échecs) |

## 4. Le DAG
```
check_data_availability ─┬─ ingest_transactions ─ load_bronze_stream ─┐
                         └─ load_bronze_batch ────────────────────────┴─ bronze_to_silver ─ validate_great_expectations
 ─ build_gold_tables ─ spark_sql_analytics ─ prepare_ml_features ─ train_models ─ evaluate_models ─┬─ log_to_mlflow ──────────┐
                                                                                                    └─ export_serving ─ build_catalog ─ collect_metrics

pipeline_succeeded : dernière tâche, en succès seulement si log_to_mlflow, build_catalog et collect_metrics ont réussi
```
| Étape du CDC 8.1 | Tâche |
|---|---|
| 1. Disponibilité des données | `check_data_availability` (CSV présent, images Docker présentes) |
| 2. Ingestion | `ingest_transactions` (producteur Kafka) |
| 3. Bronze | `load_bronze_batch`, `load_bronze_stream` |
| 4. Silver | `bronze_to_silver` |
| 5. Great Expectations | `validate_great_expectations` (code retour 1 = **le DAG s'arrête**, rien n'est construit sur des données invalides) |
| 6. Gold | `build_gold_tables`, `spark_sql_analytics` |
| 7. Features | `prepare_ml_features` |
| 8. Entraînement | `train_models` |
| 9. Évaluation | `evaluate_models` |
| 10. MLflow | `log_to_mlflow` |

Choix de conception :
- **Dépendances et échecs** : `retries=1` (2 min) sur les tâches techniques, `retries=0` sur la qualité et l'évaluation (un échec de données ne se corrige pas en réessayant) ; `collect_metrics` s'exécute toujours (`all_done`) pour que Grafana voie aussi les échecs.
- **Un seul job Spark à la fois** (pool `spark`, 1 slot) : évite de saturer la mémoire d'un portable.
- **Mêmes commandes que la partie 1** : chaque tâche exécute le `docker run retail-spark:3.5.3 … spark-submit` de `run_partie1.ps1`.
- **Rejeu** : le DAG est planifié `@daily` ; relancer est sans risque (Bronze en `overwrite`, déduplication Silver, checkpoint Kafka).

## 5. MLflow (CDC 8.2)
Expérience `retail_daily_revenue_forecast` : un run parent par exécution du DAG et un run enfant par modèle (J-7, régression linéaire,
forêt, forêt sélectionnée).

| Exigence | Réalisation |
|---|---|
| Paramètres des modèles | étapes du Pipeline et hyperparamètres réels lus dans `data/models/*/stages` (profondeur, nombre d'arbres, graine, régularisation…) + dates de test |
| Métriques | MAE, RMSE, R², gain de MAE par rapport à J-7 |
| Comparer les modèles | vue « Compare » de l'expérience ; tri par `mae` |
| Sauvegarder les modèles | `PipelineModel` complet en artefact `spark_model` + CSV de prévisions |
| Historique | un run par exécution, conservé en base PostgreSQL |
| Registry | le meilleur modèle ML est enregistré `retail_daily_revenue_forecaster`, alias `champion` |

## 6. Superset (CDC 9.1)
`-BootstrapSuperset` crée la connexion `Retail serving (lecture seule)`, 9 jeux de données et le dashboard **« Retail - Pilotage commercial »**
(`/superset/dashboard/retail-pilotage/`) : KPI (CA, commandes, panier moyen, taux de retour), CA quotidien et mensuel, répartition par pays,
top 20 produits, annulations par mois, **CA réel vs prévu**, performance des modèles.
Les codes de frais (`POST`, `DOT`, `M`…) sont exclus du classement des produits (regex `^[0-9]{5}`).

**Si un graphique échoue** (le script l'indique) : Superset > Charts > + Chart > choisir le jeu de données `serving.<table>` et reproduire le type
indiqué dans `CHARTS` de `superset/bootstrap_dashboard.py`, puis l'ajouter au dashboard par glisser-déposer.
**Restreindre le rôle `analyste`** : Settings > List Roles > + > nouveau rôle « Analyste_Retail » avec les permissions `datasource access` sur les 9 tables
`serving.*` et `can read on Dashboard/Chart`, puis l'affecter à l'utilisateur à la place de Gamma.

## 7. Grafana (CDC 9.2)
Tableau de bord **« Retail Lakehouse - Monitoring du pipeline »** (rafraîchi toutes les 30 s) :
| Métrique du CDC | Source |
|---|---|
| Messages Kafka consommés | lignes de `bronze/online_retail_stream` |
| Débit de traitement | différence des messages consommés entre deux mesures (msg/s) |
| Retard de consommation | offsets de fin du topic (Kafka) − offsets déjà écrits en Bronze |
| État des tâches Airflow, durée des traitements | tables `task_instance` et `dag_run` d'Airflow (lecture seule) |
| Lignes rejetées | `silver/rejects` et taux de rejet |
| Fraîcheur des données | minutes depuis la dernière `ingestion_ts` de Silver |
| (en plus) Qualité | résultat Great Expectations (`ge_success`, 9/9 attendu) |

## 8. Gouvernance
Catalogue : `governance/catalog.md` (lignage Mermaid, colonnes, règles de qualité, données personnelles, durées de conservation).
Hive Metastore n'a pas été déployé (le CDC dit « pourra être étudié ») : tables Delta lues par chemin, un métastore ajouterait un service et un
volume de configuration sans bénéfice pour ce périmètre ; le catalogue YAML versionné dans Git + la détection de dérive couvrent le besoin.
Sécurité : `governance/securite.md`. RGPD : `governance/rgpd.md`.

## 9. Ce qui a été vérifié
Vérifié le 26/12/2026 sur les données réelles, sous Windows avec Docker Desktop :
- les images se construisent et tous les services démarrent (`run_partie3.ps1`) ;
- le DAG complet réussit : 16 tâches sur 16, en 6 min 22 s ;
- les totaux Gold sont stables d'une exécution à l'autre : 9 747 579,22 £ et 19 960 commandes ;
- MLflow enregistre les 4 modèles, et la version la plus récente du registre porte l'alias `champion` ;
- le tableau de bord Superset affiche les mêmes chiffres que Gold ;
- Grafana affiche 10 000 messages Kafka consommés, un retard de 0 et la qualité en succès ;
- le catalogue décrit 18 tables sans dérive de schéma ;
- les 6 tests de `tests/test_partie3.py` passent dans l'image Airflow (4 sous Windows, où les 2 tests Airflow sont ignorés).

## 10. Dépannage
| Symptôme | Piste |
|---|---|
| `check_data_availability` échoue « image absente » | `docker compose build` puis `docker build -t retail-spark:3.5.3 docker\spark` |
| Une tâche échoue « permission denied … docker.sock » | Linux natif : `DOCKER_GID=$(getent group docker \| cut -d: -f3)` dans `.env`, puis `docker compose up -d` |
| `docker: invalid volume specification` | `HOST_PROJECT_DIR` doit être de la forme `C:/Users/nom/retail-lakehouse` (le script le remplit) |
| Grafana « password authentication failed » | volume Postgres créé avec d'anciens secrets : `docker compose down -v` (efface les bases) puis relancer le script |
| Retard Kafka toujours à 0 | normal quand tout est consommé ; relancer le producteur sans `load_bronze_stream` pour voir monter le retard |
| Superset vide (« No data ») pour le compte `analyste` | créer le rôle « Analyste_Retail » décrit en section 6 |
| `The container name "/kafka" is already in use` | un autre projet utilise ce nom : `docker rename kafka kafka-ancien`, puis relancer |
| PostgreSQL s'arrête avec le code 127 | `docker/postgres/init-db.sh` est en CRLF : le remettre en LF, puis recréer le conteneur |
| `load_bronze_stream` échoue après la recréation de Kafka | déplacer `data/lakehouse/_checkpoints/bronze_stream` et `data/lakehouse/bronze/online_retail_stream` hors du lakehouse, puis relancer |
| Manque de RAM | baisser `DRIVER_MEMORY=2g` dans `.env`, fermer Superset (`docker compose stop superset superset-init`) pendant l'entraînement |
