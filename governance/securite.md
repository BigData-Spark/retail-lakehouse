# Sécurité de la plateforme (CDC 10.2)

Périmètre : environnement local de développement et de démonstration (Docker Desktop). Les mesures visent
le **moindre privilège** et l'**absence de secret dans le dépôt Git** ; les limites sont listées en fin de document.

## 1. Gestion des secrets
| Mesure | Mise en œuvre |
|---|---|
| Aucun mot de passe dans Git | `.env` est dans `.gitignore` ; `.env.example` ne contient que des `CHANGE_ME` |
| Secrets forts et uniques | `scripts/run_partie3.ps1` génère un secret aléatoire de 24 caractères par compte, plus la clé Fernet d'Airflow et les clés secrètes Airflow/Superset |
| Secrets injectés par variables d'environnement | `docker-compose.yml`, `superset_config.py` et la provision Grafana lisent `${VARIABLE}` ; rien n'est en dur |
| `.env` invisible des traitements | Les tâches du DAG ne montent que `src/`, `data/`, `docs/`, `governance/` : le `.env` n'existe dans aucun conteneur Spark ou outils |
| Mots de passe passés sans apparaître en ligne de commande | `docker run -e ETL_DB_PASSWORD` (sans valeur) : la valeur vient de l'environnement du conteneur Airflow |

## 2. Réseau et ports
Tous les ports publiés sont limités à `127.0.0.1` (inaccessibles depuis le réseau local) :
Kafka 9092, Airflow 8080, MLflow 5000, Superset 8088, Grafana 3000. L'application Streamlit (8501) l'est aussi quand elle est lancée avec
`--server.address 127.0.0.1`, comme indiqué dans le README. **PostgreSQL n'est pas publié du tout** :
seuls les conteneurs du réseau `retail-lakehouse_default` peuvent l'atteindre.

## 3. Séparation des rôles
### PostgreSQL (une instance, quatre bases, comptes dédiés)
| Compte | Droits | Usage |
|---|---|---|
| `postgres` | super-utilisateur | création initiale uniquement (script d'init, grants) |
| `airflow`, `mlflow`, `superset` | propriétaire de sa seule base | métadonnées de chaque outil |
| `retail_etl` | écriture sur `serving` et `monitoring` (base `retail_dwh`) | export Gold, collecteur de métriques |
| `superset_ro` | `SELECT` sur `serving` uniquement | Superset ; ne peut ni écrire ni lire `monitoring` |
| `grafana_ro` | `SELECT` sur `monitoring` + `task_instance`, `dag_run` de la base Airflow | Grafana ; ne voit ni les connexions ni les variables Airflow |

`PUBLIC` n'a aucun droit sur `retail_dwh`. Vérifié sur une instance de test : `superset_ro` reçoit
« permission denied » en écriture et sur `monitoring` ; `grafana_ro` reçoit « permission denied for schema serving ».

### Applications
| Outil | Comptes | Remarques |
|---|---|---|
| Airflow | `admin` | inscription désactivée ; mot de passe dans `.env` |
| Superset | `admin` (rôle Admin), `analyste` (rôle Gamma, lecture) | pas d'inscription libre, CSRF actif, connexion aux données en **lecture seule** et sans DML |
| Grafana | `admin` | inscription et accès anonyme désactivés, tableaux de bord provisionnés non modifiables depuis l'interface |
| Streamlit | aucun (accès local uniquement) | lecture seule ; lit l'état d'Airflow et de Kafka par `docker exec`, sans mot de passe dans le code |
| MLflow | aucun (accès local uniquement) | pas d'authentification native en 2.17 : l'exposition est limitée par le port `127.0.0.1` |

## 4. Protection des données
- Aucune colonne identifiant un client dans `serving` : le script d'export **refuse** (`REFUS RGPD`) toute colonne dont le nom contient `customer`.
- `silver/online_retail` ne contient que `CustomerHash` ; les dashboards n'exposent que des agrégats (voir `governance/rgpd.md`).
- Great Expectations vérifie que `CustomerHash` n'est jamais vide (contrôle de la partie 1).

## 5. Limites connues
1. **Socket Docker monté dans Airflow** : permet au DAG de lancer les conteneurs Spark, mais équivaut à un accès administrateur à Docker sur la machine hôte. Acceptable en local ; en production : `KubernetesPodOperator`, cluster Spark dédié ou `SparkSubmitOperator`.
2. **Kafka en PLAINTEXT sans authentification** (partie 1) : protégé uniquement par le port local. En production : SASL + TLS.
3. **Pas de TLS** entre conteneurs ni vers les interfaces web (HTTP sur localhost).
4. **Conteneurs Spark exécutés en `root`** (choix de la partie 1 pour les droits sur les volumes).
5. MLflow et Streamlit sans authentification ; Superset en rôle Gamma nécessite un rôle personnalisé pour restreindre les jeux de données (voir `docs/partie3_orchestration.md`).
