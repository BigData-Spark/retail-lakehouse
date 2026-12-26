# Conformité RGPD (CDC 10.3)

> Contexte : le dataset UCI Online Retail est public et ancien (2010-2011). Le projet applique néanmoins les
> principes du RGPD comme s'il s'agissait d'une plateforme réelle, car `CustomerID` identifie indirectement un client.

## 1. Registre simplifié du traitement (art. 30)
| Rubrique | Contenu |
|---|---|
| Traitement | Analyse des ventes e-commerce et prévision du chiffre d'affaires journalier |
| Finalités | Suivi de l'activité commerciale, détection des tendances, prévision des ventes. **Aucune** prospection, profilage individuel ni décision automatisée sur une personne |
| Base légale (art. 6) | Intérêt légitime de l'entreprise à piloter son activité (à confirmer par le DPO dans un cas réel) |
| Personnes concernées | Clients de la boutique en ligne |
| Données traitées | Numéro de facture, produit, quantité, prix, date, pays, **identifiant client** (seule donnée à caractère personnel potentielle) |
| Données sensibles | Aucune |
| Destinataires | Équipe projet (accès aux couches détaillées) ; responsables commerciaux (agrégats via Superset) |
| Transferts hors UE | Aucun (exécution locale) |
| Sécurité | Voir `governance/securite.md` |

## 2. Où se trouve l'identifiant client ?
| Emplacement | Forme | Commentaire |
|---|---|---|
| Fichier source `data/raw/online_retail.csv` | **clair** | donnée source |
| Messages Kafka | **clair** | rejeu du dataset |
| `bronze/online_retail`, `bronze/online_retail_stream` | **clair** | conservation de la donnée brute (CDC 4.2) |
| `silver/rejects` | **clair** | les lignes rejetées gardent toutes leurs colonnes brutes |
| `silver/online_retail` | pseudonyme SHA-256 (`CustomerHash`) | jamais affiché |
| Application Streamlit | **absent de l'affichage** | affiche les agrégats Gold ; lit Bronze et Silver seulement pour compter des lignes et retrouver le nom des produits |
| `gold/*`, `serving.*`, Superset, Grafana, MLflow | **absent** | agrégats uniquement ; l'export vers `serving` refuse toute colonne `customer*` |

## 3. Mesures de minimisation et de protection (liste du CDC)
| Mesure du CDC | Réalisation |
|---|---|
| Limiter l'utilisation de CustomerID | Utilisé uniquement en Bronze/rejets (brut) puis pseudonymisé en Silver ; aucun calcul Gold n'en a besoin |
| Ne pas l'afficher dans les dashboards | Les jeux de données Superset sont les tables `serving.*` qui ne contiennent aucune colonne client |
| Privilégier les analyses agrégées | Toutes les tables Gold et tous les graphiques sont agrégés (jour, mois, pays, produit) |
| Pseudonymiser ou supprimer dans les tables analytiques | `CustomerHash` en Silver, absent de Gold |
| Documenter les finalités | Section 1 |
| Durée de conservation | Section 4 |
| Limiter les accès aux données détaillées | Rôles PostgreSQL et Superset (`governance/securite.md`) ; Bronze/Silver accessibles seulement via le dossier `data/` local |

## 4. Durées de conservation (propositions à valider par le trinôme)
| Couche | Durée | Justification |
|---|---|---|
| Bronze (contient l'ID en clair) | 12 mois | rejeu et audit ; au-delà, purge ou pseudonymisation |
| Silver rejets (ID en clair) | 6 mois | analyse de qualité uniquement |
| Silver (pseudonymisé) | 36 mois | analyses historiques et entraînement du modèle |
| Gold / serving (agrégats) | illimitée | aucune donnée personnelle |
| Métriques Grafana | 30 jours | purge automatique par le collecteur |
| Expériences MLflow | durée du projet | aucune donnée personnelle (paramètres, métriques, prévisions agrégées) |

La purge n'est pas automatisée : elle serait une tâche Airflow supplémentaire (suppression Delta par date d'ingestion).

## 4 bis. Droits des personnes (procédure documentée)
- **Accès / portabilité** : retrouver les lignes d'un client = calculer le SHA-256 de son identifiant et filtrer `silver`; en Bronze, filtrer sur `CustomerID`.
- **Effacement** : `DELETE FROM` Delta sur Bronze (clair), rejets (clair) et Silver (hash), puis relancer le DAG pour reconstruire Gold ; les agrégats ne contiennent plus de lien avec la personne.

## 5. Limites connues
1. **Pseudonymisation faible** : `bronze_to_silver.py` calcule `sha2(CustomerID, 256)` **sans sel**. Les identifiants sont des entiers de 5 chiffres : on retrouve n'importe quel identifiant en hachant les ~100 000 valeurs possibles. Ce pseudonyme reste donc, en pratique, ré-identifiable. **Correctif recommandé** : HMAC-SHA256 avec une clé secrète conservée hors du lac (variable d'environnement), par exemple `F.sha2(F.concat(F.lit(SECRET), id), 256)`. La modification touche Silver (schéma figé « à trois ») : à décider en équipe.
2. **Identifiant en clair dans `silver/rejects`** : la table de rejets conserve `CustomerID` brut. Recommandation : le pseudonymiser comme Silver, ou limiter sa durée à 6 mois comme prévu ci-dessus.
3. **Bronze en clair** : choix assumé par le CDC (donnée brute), compensé par la durée de conservation et la limitation d'accès.
