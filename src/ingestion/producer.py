"""
producer.py - Generation / rejeu du flux de transactions vers Kafka (CDC 3.3 et 13).

Relit le dataset et publie chaque ligne comme un evenement JSON dans Kafka,
pour simuler l'arrivee de commandes en temps reel (Speed Layer).
Cle du message = InvoiceNo (meme facture -> meme partition -> ordre garanti).
Valeurs envoyees brutes (texte) : le nettoyage se fait en Silver.
Rejouer un passage deja envoye est sans risque : Silver dedoublonne par cle metier.

Usage :
  python src/ingestion/producer.py --limit 5000 --rate 200        # 5000 premieres lignes
  python src/ingestion/producer.py --skip 500000 --limit 2000     # rejeu a partir de la ligne 500000
  --limit 0 : tout le fichier | --rate 0 : sans pause
Configuration (variables d'environnement, voir .env.example) :
  KAFKA_BOOTSTRAP (defaut 127.0.0.1:9092), KAFKA_TOPIC (defaut retail_transactions)
"""
import argparse, csv, json, os, time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "retail_transactions")
SRC = "data/raw/online_retail.csv"

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--limit", type=int, default=5000, help="lignes a envoyer (0 = tout)")
    p.add_argument("--rate", type=int, default=200, help="messages par seconde (0 = sans pause)")
    p.add_argument("--skip", type=int, default=0, help="lignes a sauter avant d'envoyer")
    args = p.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",            # attendre la confirmation du broker (pas de perte)
        linger_ms=20,          # petits lots pour le debit
    )

    sent = 0
    pause = 1.0 / args.rate if args.rate > 0 else 0
    with open(SRC, newline="", encoding="utf-8") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if i < args.skip:
                continue
            row["event_ts"] = datetime.now(timezone.utc).isoformat()  # heure d'emission
            producer.send(TOPIC, key=row["InvoiceNo"], value=row)
            sent += 1
            if sent % 1000 == 0:
                print("envoyes:", sent)
            if args.limit and sent >= args.limit:
                break
            if pause:
                time.sleep(pause)

    producer.flush()   # s'assurer que tout est parti avant de quitter
    producer.close()
    print("TERMINE, topic:", TOPIC, "| messages envoyes:", sent, "| depuis la ligne:", args.skip)

if __name__ == "__main__":
    main()