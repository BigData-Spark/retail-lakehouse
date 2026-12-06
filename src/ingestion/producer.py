"""
producer.py - Simulation du flux de transactions vers Kafka.

Role (CDC, ingestion streaming) : relire le dataset et publier chaque ligne
comme un evenement JSON dans le topic retail_transactions.
Cle du message = InvoiceNo (meme facture -> meme partition -> ordre garanti).
Valeurs envoyees brutes (texte), sans nettoyage : le nettoyage se fait en Silver.

Usage : python src/ingestion/producer.py --limit 5000 --rate 200
  --limit : nombre de lignes a envoyer (0 = tout le fichier)
  --rate  : messages par seconde (simule un debit reel)
"""
import argparse, csv, json, time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"          # port expose par docker-compose
TOPIC = "retail_transactions"
SRC = "data/raw/online_retail.csv"

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--limit", type=int, default=5000)
    p.add_argument("--rate", type=int, default=200)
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
        for row in csv.DictReader(f):
            row["event_ts"] = datetime.now(timezone.utc).isoformat()  # heure d'emission
            producer.send(TOPIC, key=row["InvoiceNo"], value=row)
            sent += 1
            if sent % 1000 == 0:
                print("envoyes:", sent)
            if args.limit and sent >= args.limit:
                break
            time.sleep(pause)

    producer.flush()   # s'assurer que tout est parti avant de quitter
    producer.close()
    print("TERMINE, messages envoyes:", sent)

if __name__ == "__main__":
    main()