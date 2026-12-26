# Règles de la couche Silver

Ces règles suivent les sections 4.2 et 5.1 du cahier des charges.

**Source :** 541 909 lignes, du 1ᵉʳ décembre 2010 au 9 décembre 2011, 38 pays.
**Résultat :** 534 127 lignes propres et 2 512 lignes rejetées.

| N° | Règle | Ce qui est fait |
|---|---|---|
| 1 | **Doublons** | Une seule ligne est gardée quand la facture, le produit, la date, la quantité, le prix et le client sont identiques |
| 2 | **Lignes invalides** | Prix nul ou négatif, facture vide ou date invalide : la ligne va dans `silver/rejects` avec son motif (`reject_reason`) |
| 3 | **Annulations** | Une facture qui commence par C est gardée avec `is_cancelled = true` |
| 4 | **Retours** | Une quantité négative est gardée avec `is_return = true` |
| 5 | **Types** | `InvoiceDate` devient une date, `Quantity` un entier, `UnitPrice` un nombre décimal |
| 6 | **Valeurs manquantes** | Une description, un pays ou un client vide devient `UNKNOWN` |
| 7 | **RGPD** | `CustomerID` est remplacé par `CustomerHash` (SHA-256) et n'est jamais en clair dans Silver |
| 8 | **Colonnes ajoutées** | `TotalAmount` = quantité × prix ; `InvoiceDay` = jour de la facture |

**Pourquoi garder les annulations et les retours ?** Ils réduisent le chiffre d'affaires. Les supprimer donnerait un total trop élevé.

**Colonnes de Silver :** InvoiceNo, StockCode, Description, Quantity, InvoiceDate, InvoiceDay, UnitPrice, TotalAmount, CustomerHash, Country, is_cancelled, is_return, source, ingestion_ts.
