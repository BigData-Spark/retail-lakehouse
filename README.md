# Retail Lakehouse

**Plateforme décisionnelle Big Data pour analyser les ventes d'une boutique en ligne et prévoir son chiffre d'affaires quotidien.**

Projet « Processus Décisionnel Big Data », 5ᵉ année IADATA, EMSI Casablanca, 2026.

![Technologies : Spark, Delta Lake, Kafka, Great Expectations, Airflow, MLflow, Superset, Grafana, Streamlit, Docker](docs/images/technologies.png)

![Vue d'ensemble de l'application](docs/images/streamlit_vue_ensemble.png)

## Le projet en chiffres

| Donnée | Résultat |
|---|---|
| Lignes brutes traitées | 541 909 |
| Lignes propres en Silver | 534 127 |
| Lignes rejetées et conservées | 2 512 |
| Contrôles qualité Great Expectations | 9 réussis sur 9 |
| Chiffre d'affaires net | 9 747 579 £ |
| Tâches Airflow en succès | 16 sur 16 |
| Meilleur modèle | Random Forest, R² de 0,618 |
| Erreur par rapport à la référence J-7 | environ 20 % de moins |

## Sommaire

1. [Problématique](#1-problématique)
2. [Données](#2-données)
3. [Architecture](#3-architecture)
4. [Le trajet des données](#4-le-trajet-des-données)
5. [Qualité des données](#5-qualité-des-données)
6. [Machine Learning](#6-machine-learning)
7. [Orchestration avec Airflow](#7-orchestration-avec-airflow)
8. [Suivi des modèles avec MLflow](#8-suivi-des-modèles-avec-mlflow)
9. [Restitution](#9-restitution)
10. [Supervision avec Grafana](#10-supervision-avec-grafana)
11. [Gouvernance, sécurité et RGPD](#11-gouvernance-sécurité-et-rgpd)
12. [Installer et lancer le projet](#12-installer-et-lancer-le-projet)
13. [Tests](#13-tests)
14. [Limites et améliorations](#14-limites-et-améliorations)
15. [Organisation du dépôt](#15-organisation-du-dépôt)
16. [Équipe](#16-équipe)

## 1. Problématique

Une boutique en ligne enregistre chaque jour des ventes, des retours et des annulations. Pour décider, ses responsables ont besoin de trois choses : des chiffres fiables, une vue claire de l'activité et une idée des ventes à venir.

> Comment collecter, nettoyer et analyser les transactions d'une boutique en ligne, puis prévoir son chiffre d'affaires du lendemain ?

La plateforme répond à quatre questions :

- Combien vend-on, et dans quels pays ?
- Quels produits rapportent le plus ?
- Quelle part des produits est retournée ?
- Quel sera le chiffre d'affaires du lendemain ?

## 2. Données

Le projet utilise le jeu public [Online Retail](https://archive.ics.uci.edu/dataset/352/online+retail) de l'UCI. Il contient les transactions d'un vendeur britannique de cadeaux.

| Caractéristique | Valeur |
|---|---|
| Période | du 1ᵉʳ décembre 2010 au 9 décembre 2011 |
| Volume | 541 909 lignes |
| Pays | 38 |
| Colonnes | facture, produit, description, quantité, date, prix, client, pays |

Le fichier n'est pas dans le dépôt. Le script `scripts/run_partie1.ps1` le télécharge automatiquement.

## 3. Architecture

![Architecture de la plateforme](docs/images/architecture.png)

### Pourquoi une architecture Lambda ?

L'architecture Lambda a deux chemins, réunis ensuite en une seule version des données.

| Chemin | Rôle dans le projet |
|---|---|
| **Batch** | Charge tout l'historique d'un coup |
| **Speed** | Reçoit les transactions une par une avec Kafka |
| **Serving** | Donne les tables Gold aux tableaux de bord |

Nous avons choisi Lambda parce que l'historique est disponible dans un fichier complet, alors que les nouvelles ventes arrivent au fil de l'eau. Une architecture Kappa ferait tout passer par Kafka, ce qui n'apporte rien pour un fichier historique déjà complet.

Le risque de Lambda est d'écrire deux fois les règles métier. Ici, les deux chemins se rejoignent dès la couche Silver : les règles de nettoyage sont écrites une seule fois.

### Choix techniques

| Outil | Rôle | Pourquoi |
|---|---|---|
| Spark 3.5.3 | Traitement, SQL et ML | Un seul moteur pour toute la chaîne |
| Delta Lake 3.2.1 | Stockage | Écritures sûres et historique des versions |
| Kafka 3.7.0 | Transport des transactions | Conserve les messages et permet de les relire |
| Great Expectations 0.18 | Qualité | Bloque le pipeline si les données sont fausses |
| Airflow 2.10.3 | Orchestration | Ordre des tâches, reprises et historique |
| MLflow 2.17.2 | Suivi des modèles | Compare les essais et garde le meilleur modèle |
| PostgreSQL 16 | Service | Superset et Grafana ne lisent pas Delta |
| Docker Compose | Déploiement | Le même environnement sur chaque ordinateur |

## 4. Le trajet des données

Les données suivent l'architecture médaillon : elles deviennent plus propres à chaque couche.

| Couche | Contenu | Ce qui est fait |
|---|---|---|
| **Bronze** | Données brutes du CSV et de Kafka | Rien n'est modifié ; la source et la date d'arrivée sont ajoutées |
| **Silver** | 534 127 lignes propres | Types, doublons, retours, annulations, client pseudonymisé |
| **Gold** | Tables métier agrégées | Ventes par jour, mois, pays et produit, variables et résultats du ML |

**Principales règles de Silver :**

- une ligne sans numéro de facture, sans date valide ou avec un prix nul ou négatif part dans les rejets avec son motif ;
- un doublon est repéré par la facture, le produit, la date, la quantité, le prix et le client ;
- un retour ou une annulation est gardé, car il réduit le chiffre d'affaires ;
- un client inconnu est noté `UNKNOWN`, sans supprimer la vente.

Les règles complètes sont dans [`docs/regles_silver.md`](docs/regles_silver.md).

**Tables Gold :**

| Table | Contenu |
|---|---|
| `daily_sales`, `monthly_sales` | Chiffre d'affaires par jour et par mois |
| `country_sales`, `product_revenue` | Ventes par pays et par produit |
| `country_monthly_sales` | Ventes croisées par pays et par mois |
| `sales_cube` | Cube pays × mois avec tous les totaux (`GROUP BY CUBE`) |
| `sales_summary` | Chiffre d'affaires, commandes, panier moyen |
| `return_summary`, `monthly_cancellations` | Retours et annulations |
| `daily_ml_features` | Variables du modèle |
| `daily_predictions`, `model_metrics` | Prévisions et scores des modèles |

## 5. Qualité des données

Great Expectations vérifie Silver avec 9 contrôles. Si un seul échoue, Airflow s'arrête et Gold n'est pas reconstruite.

| Contrôle | Règle |
|---|---|
| Présence | `InvoiceNo`, `InvoiceDate`, `Country` et `CustomerHash` ne sont jamais vides |
| Type | `InvoiceDate` est une date, `Quantity` et `UnitPrice` sont des nombres |
| Valeur | `UnitPrice` est supérieur à 0 |
| Unicité | La clé métier n'apparaît qu'une fois |

Un **test négatif** ajoute 6 erreurs volontaires dans les données. Les 6 sont détectées, ce qui prouve que les contrôles fonctionnent.

![Page Qualité et pipeline](docs/images/streamlit_qualite.png)

## 6. Machine Learning

**Objectif :** prévoir le chiffre d'affaires du lendemain avec Spark MLlib.

Spark regroupe les 534 127 lignes de Silver en 367 jours utilisables. Le modèle apprend sur les 293 premiers jours, puis il est évalué sur les 74 derniers, du 27 septembre au 9 décembre 2011.

### Un Pipeline par modèle

```mermaid
flowchart LR
    F["Variables<br/>quotidiennes"] --> E["OneHotEncoder<br/>jour de la semaine"] --> V["VectorAssembler"]
    V --> R["Random Forest<br/>réglée"]
    V --> S["StandardScaler"] --> L["Régression<br/>linéaire"]
    F --> V2["VectorAssembler"] --> RF["Random Forest<br/>initiale"]
    classDef a fill:#B9D4F5,stroke:#2579E0,color:#0F1B2D
    classDef b fill:#C9EFE4,stroke:#0E8F6C,color:#0F1B2D
    class F,E,V,S,V2 a
    class R,L,RF b
```

Les variables décrivent le calendrier et les ventes passées : ventes de la veille, de la semaine précédente, moyenne des 7 derniers jours et moyenne du même jour sur 4 semaines.

### Une évaluation honnête

- **Les dates restent dans l'ordre.** Un découpage au hasard donnerait au modèle des informations du futur.
- **Les réglages sont choisis sur la fin de l'entraînement**, jamais sur le test.
- **Le modèle est réentraîné chaque semaine**, seulement avec les jours déjà connus.
- **Un test vérifie l'absence de fuite** : on change les ventes futures, et les prévisions passées ne bougent pas.

### Résultats

La référence « J-7 » est très simple : elle prévoit la même vente que le même jour de la semaine précédente. Un modèle n'est utile que s'il fait mieux.

| Modèle | MAE (£) | RMSE (£) | R² | Erreur en moins que J-7 |
|---|---:|---:|---:|---:|
| **Random Forest initiale (champion)** | **10 167** | **14 513** | **0,618** | **20,2 %** |
| Random Forest réglée | 10 259 | 14 645 | 0,611 | 19,4 % |
| Régression linéaire | 10 744 | 14 529 | 0,617 | 15,6 % |
| Référence J-7 | 12 733 | 18 893 | 0,352 | |

- **MAE** : erreur moyenne par jour, en livres.
- **RMSE** : comme la MAE, mais les grosses erreurs comptent plus.
- **R²** : part des variations expliquée par le modèle. Plus il est proche de 1, mieux c'est.

![Prévisions du modèle](docs/images/streamlit_previsions.png)

**Comment lire ce résultat.** Le modèle suit bien le rythme de la semaine et bat la référence. Il prévoit mal les journées exceptionnelles : le 14 novembre, une seule facture de 50 654 £ représente presque la moitié des ventes du jour. La boutique ne vend rien le samedi, et ces jours à zéro sont faciles à prévoir. Sans les 10 jours sans vente du test, le R² du champion est de 0,23.

Le détail est dans [`docs/partie2_analyse_ml.md`](docs/partie2_analyse_ml.md).

## 7. Orchestration avec Airflow

Le DAG `retail_lakehouse_pipeline` lance 16 tâches, tous les jours, de l'ingestion jusqu'aux tableaux de bord.

![Graphe des 16 tâches](docs/images/airflow_graphe.png)

- Le chargement batch et le chargement Kafka se rejoignent avant Silver.
- Le contrôle qualité bloque toute la suite en cas d'échec.
- Un seul traitement Spark tourne à la fois, pour ménager la mémoire de l'ordinateur.
- Les mesures pour Grafana sont collectées même si une tâche échoue.

Un passage complet a duré **6 minutes 22 secondes**, dont environ 2 min 30 pour l'entraînement.

![Exécution réussie](docs/images/airflow_run.png)

![Résultat de l'entraînement dans Airflow](docs/images/airflow_log_ml.png)

## 8. Suivi des modèles avec MLflow

À chaque passage du DAG, MLflow enregistre les paramètres, les scores, les prévisions et le modèle complet.

![Les quatre modèles et leurs scores](docs/images/mlflow_modeles.png)

On peut comparer les réglages et les étapes de chaque Pipeline :

![Paramètres des modèles](docs/images/mlflow_parametres.png)

Le modèle avec la plus petite MAE est ajouté au registre avec l'alias `champion` :

![Registre des modèles](docs/images/mlflow_registre.png)

## 9. Restitution

### Superset : le tableau de bord commercial

Superset lit les tables Gold copiées dans PostgreSQL, avec un compte en lecture seule.

![Indicateurs et ventes quotidiennes](docs/images/superset_indicateurs.png)

![Ventes par mois et par pays](docs/images/superset_pays.png)

Le graphique des pays montre les 10 premiers pays, où le Royaume-Uni pèse 86,4 %. Sur l'ensemble des 38 pays, sa part est de 84,0 %.

![Produits et annulations](docs/images/superset_produits.png)

![Prévisions et scores](docs/images/superset_previsions.png)

La courbe « Forêt aléatoire » montre la forêt réglée (`TunedRandomForest`).

### Streamlit : l'application interactive

L'application a 4 pages : vue d'ensemble, ventes et produits, prévisions, qualité. Dans la vue d'ensemble, les filtres **Période** et **Pays** recalculent les indicateurs, le graphique et le classement, par mois entiers.

L'image en haut de cette page montre un exemple : le Portugal, de juillet à décembre 2011.

![Classement des produits](docs/images/streamlit_ventes_produits.png)

La page se relit toutes les 30 secondes. Les nouveaux chiffres apparaissent donc après chaque passage du pipeline.

## 10. Supervision avec Grafana

Grafana surveille la partie technique : messages Kafka, retard de lecture, volumes, rejets, fraîcheur des données et qualité.

![Suivi de Kafka et des volumes](docs/images/grafana_kafka.png)

Il montre aussi l'état et la durée de chaque tâche Airflow :

![Suivi des tâches Airflow](docs/images/grafana_airflow.png)

## 11. Gouvernance, sécurité et RGPD

| Sujet | Ce qui est fait |
|---|---|
| **Catalogue** | 18 tables décrites : colonnes, origine, responsable, données personnelles, durée de conservation |
| **Contrôle du schéma** | Le catalogue est comparé aux vraies tables et signale les différences |
| **Mots de passe** | Créés au hasard dans `.env`, un fichier qui n'est jamais envoyé sur Git |
| **Réseau** | Les interfaces sont accessibles seulement depuis l'ordinateur local |
| **Comptes** | Un compte PostgreSQL par outil, avec le minimum de droits |
| **Données personnelles** | L'identifiant client est pseudonymisé en Silver et absent de Gold |
| **Tableaux de bord** | L'export refuse toute colonne liée au client |

Documents : [catalogue](governance/catalog.md) · [sécurité](governance/securite.md) · [RGPD](governance/rgpd.md)

## 12. Installer et lancer le projet

### Prérequis

- Windows avec PowerShell
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) ouvert
- [uv](https://docs.astral.sh/uv/) et Git
- 16 Go de mémoire conseillés

### Étapes

**1. Récupérer le projet et créer l'environnement Python**

```powershell
git clone https://github.com/BigData-Spark/retail-lakehouse.git
cd retail-lakehouse
uv venv .venv --python 3.11
.venv\Scripts\activate
uv pip install -r requirements.lock
```

**2. Charger les données et vérifier la qualité**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_partie1.ps1
```

Fin attendue : `PARTIE 1 OK`. Le premier lancement est long, car Docker télécharge les images.

**3. Démarrer la plateforme et lancer tout le pipeline**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -RunPipeline
```

Fin attendue : `DAG termine avec succes`.

**4. Créer le tableau de bord Superset** (une seule fois)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_partie3.ps1 -BootstrapSuperset
```

**5. Ouvrir l'application Streamlit**

```powershell
uv pip install -r streamlit_app\requirements-app.txt
python -m streamlit run streamlit_app\app.py --server.address 127.0.0.1
```

### Interfaces

| Interface | Adresse | Utilisateur |
|---|---|---|
| Streamlit | http://127.0.0.1:8501 | aucun |
| Airflow | http://127.0.0.1:8080 | `admin` |
| MLflow | http://127.0.0.1:5000 | aucun |
| Superset | http://127.0.0.1:8088/superset/dashboard/retail-pilotage/ | `admin` ou `analyste` |
| Grafana | http://127.0.0.1:3000/d/retail-pipeline-monitoring | `admin` |

Les mots de passe sont dans le fichier `.env`, créé au premier lancement. Le compte `analyste` voit les graphiques après la création de son rôle, expliquée dans la [partie 3, section 6](docs/partie3_orchestration.md).

### Problèmes fréquents

| Problème | Solution |
|---|---|
| `The container name "/kafka" is already in use` | Un autre projet utilise ce nom : `docker rename kafka kafka-ancien`, puis relancer |
| PostgreSQL s'arrête avec le code 127 | `docker/postgres/init-db.sh` doit avoir des fins de ligne LF, pas CRLF |
| Kafka a été recréé et `load_bronze_stream` échoue | Déplacer `data/lakehouse/_checkpoints/bronze_stream` et `data/lakehouse/bronze/online_retail_stream` hors du lakehouse, puis relancer |
| Streamlit indique qu'une table Gold manque | Lancer le pipeline Airflow |
| Superset affiche d'anciens chiffres | Menu `⋯`, puis `Refresh dashboard` |

## 13. Tests

| Test | Ce qu'il vérifie | Résultat |
|---|---|---|
| `src/quality/validate_silver.py` | 9 contrôles de qualité | 9 sur 9 |
| `tests/test_quality_negative.py` | Les erreurs volontaires sont détectées | 6 sur 6 |
| `tests/test_partie3.py` | Catalogue, RGPD et structure du DAG | 6 sur 6 |
| `tests/verifier_fuite_ml.py` | Le modèle n'utilise pas le futur | aucune fuite |

Sous Windows, 2 des 6 tests de `test_partie3.py` sont ignorés, car Airflow n'y fonctionne pas. Ils passent dans l'image Docker d'Airflow.

## 14. Limites et améliorations

| Limite | Amélioration possible |
|---|---|
| Le flux Kafka est simulé : il rejoue le fichier CSV. Ses lignes sont déjà dans l'historique, donc Silver les retire comme doublons | Brancher une vraie source avec Kafka Connect ou Debezium |
| Le modèle n'a qu'un an d'historique et n'a jamais vu octobre et novembre avant le test | Ajouter plusieurs années de ventes |
| Le champion est choisi sur le même test que les scores affichés | Garder une dernière période séparée pour l'évaluation finale |
| Le pseudonyme du client utilise SHA-256 sans clé secrète et peut être retrouvé | Utiliser un HMAC avec une clé secrète |
| Les rejets et Bronze gardent l'identifiant client en clair | Pseudonymiser les rejets et supprimer les données après leur durée de conservation |
| Tout fonctionne sur un seul ordinateur | Utiliser un cluster Spark et un Kafka avec plusieurs serveurs |

## 15. Organisation du dépôt

```text
retail-lakehouse/
├── airflow/dags/       DAG des 16 tâches
├── config/             Configuration des traitements
├── docker/             Images Spark, Airflow, Superset et outils, script PostgreSQL
├── docs/               Documentation, résultats et captures
├── governance/         Catalogue, sécurité et RGPD
├── grafana/            Tableau de bord technique
├── scripts/            Lancement de la partie 1 et de la plateforme
├── src/
│   ├── ingestion/      Producteur Kafka
│   ├── bronze/         Chargement batch et streaming
│   ├── silver/         Nettoyage
│   ├── quality/        Contrôles Great Expectations
│   ├── gold/, sql/     Tables métier et indicateurs
│   ├── ml/             Variables et entraînement
│   ├── mlops/          Évaluation et MLflow
│   ├── serving/        Export vers PostgreSQL
│   ├── monitoring/     Mesures pour Grafana
│   └── governance/     Construction du catalogue
├── streamlit_app/      Application interactive
├── superset/           Création du tableau de bord commercial
├── tests/              Tests
└── docker-compose.yml  Services de la plateforme
```

Documentation par partie :

- [Partie 1 : ingestion, lakehouse et qualité](docs/partie1_ingestion.md)
- [Partie 2 : tables Gold, SQL et Machine Learning](docs/partie2_analyse_ml.md)
- [Partie 3 : orchestration, visualisation et gouvernance](docs/partie3_orchestration.md)

## 16. Équipe

| Membre | Responsabilité principale |
|---|---|
| **Bouthaina Bouargane** | Ingestion, lakehouse et qualité des données ; amélioration du Machine Learning ; application Streamlit |
| **Nisrine Regragui** | Analyses SQL et Machine Learning |
| **Assia Marzak** | Orchestration, visualisation et gouvernance |

L'intégration, les tests et la documentation sont un travail commun.

**Source des données :** Chen, D. (2015). *Online Retail* [Jeu de données]. UCI Machine Learning Repository. https://doi.org/10.24432/C5BW33
