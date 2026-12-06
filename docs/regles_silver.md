# Regles Silver (profilage du 06/12/2026)
Source : 541909 lignes, 2010-12-01 -> 2011-12-09, 38 pays.
1. Doublons exacts supprimes (5268).
2. UnitPrice <= 0 supprimes (2517).
3. Annulations (InvoiceNo commencant par C, 9288) gardees, colonne is_cancelled.
4. CustomerID vide (135080) -> UNKNOWN ; sinon SHA-256 (RGPD).
5. Colonnes ajoutees : TotalAmount = Quantity*UnitPrice, InvoiceDay = date(InvoiceDate).
6. Description vide (1454) -> UNKNOWN.
Schema Silver fige : InvoiceNo, StockCode, Description, Quantity, InvoiceDate, InvoiceDay, UnitPrice, TotalAmount, CustomerHash, Country, is_cancelled, ingestion_ts
