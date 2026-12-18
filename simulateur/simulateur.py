import json, random, sys, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP = "127.0.0.1:29092"   # Kafka vu depuis Windows
TOPIC = "toll.passages"
GARES = ["Tunis", "Hammamet", "Sousse", "Sfax", "Gabes"]
CARTES = [f"TN{n:06d}" for n in range(1, 51)]   # 50 cartes de test
CATEGORIES = [1, 2, 3, 4]  # 1 voiture, 2 minibus, 3 camion, 4 poids lourd

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
)

def passage():
    gare = random.choice(GARES)
    telepeage = random.random() < 0.7          # 70 % télépéage, 30 % cabine
    msg = {
        "id_passage": str(uuid.uuid4()),        # sert à éviter les doublons dans Odoo
        "gare": gare,
        "voie": f"{gare[:3].upper()}-{random.randint(1, 6)}",
        "type": "telepeage" if telepeage else "cabine",
        "carte": random.choice(CARTES) if telepeage else None,
        "categorie": random.choices(CATEGORIES, weights=[70, 10, 15, 5])[0],
        "horodatage": datetime.now(timezone.utc).isoformat(),
    }
    cle = msg["carte"] or f"CABINE-{gare}"      # clé Kafka = numéro de carte
    return cle, msg

n = int(sys.argv[1]) if len(sys.argv) > 1 else 20
delai = float(sys.argv[2]) if len(sys.argv) > 2 else 0.5
started = time.perf_counter()
send_futures = []

for i in range(n):
    cle, msg = passage()
    send_futures.append(producer.send(TOPIC, key=cle, value=msg))
    print(i + 1, cle, msg["gare"], msg["type"], "cat", msg["categorie"])
    time.sleep(delai)

producer.flush()
acknowledged = 0
for future in send_futures:
    try:
        future.get(timeout=30)
    except Exception as exc:
        print("Échec d'envoi Kafka :", exc)
    else:
        acknowledged += 1
elapsed = time.perf_counter() - started
rate = acknowledged / elapsed if elapsed else 0
reliability = "N/A" if not n else "%.1f%%" % (acknowledged * 100 / n)
print("Terminé : %d/%d accusés par Kafka en %.2f s (%.2f passages/s, fiabilité Kafka %s)" %
      (acknowledged, n, elapsed, rate, reliability))