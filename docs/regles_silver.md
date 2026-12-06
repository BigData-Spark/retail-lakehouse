# Regles Silver (conformes CDC 4.2 et 5.1)
Source : 541909 lignes, 2010-12-01 -> 2011-12-09, 38 pays.
1. Doublons : cle metier = InvoiceNo + StockCode + InvoiceDate + Quantity + UnitPrice + CustomerID ; une seule ligne gardee.
2. Transactions invalides (UnitPrice <= 0, InvoiceNo ou InvoiceDate vide, date invalide) : retirees de Silver et CONSERVEES dans la table silver/rejects avec la colonne reject_reason.
3. Annulations : InvoiceNo commencant par C -> is_cancelled = true (gardees).
4. Retours : Quantity < 0 -> is_return = true (gardes).
5. Types : InvoiceDate -> timestamp, Quantity -> int, UnitPrice -> double.
6. Valeurs manquantes : Description et Country vides -> UNKNOWN ; CustomerID vide -> UNKNOWN.
7. RGPD : CustomerID pseudonymise en SHA-256 (CustomerHash), CustomerID en clair absent de Silver.
8. Colonnes ajoutees : TotalAmount = Quantity*UnitPrice, InvoiceDay = date(InvoiceDate).
Schema Silver fige : InvoiceNo, StockCode, Description, Quantity, InvoiceDate, InvoiceDay, UnitPrice, TotalAmount, CustomerHash, Country, is_cancelled, is_return, source, ingestion_ts
