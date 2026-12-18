"""Scénario de fraude contrôlé pour la démonstration Spark."""

import json
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:29092",
    key_serializer=lambda key: key.encode(),
    value_serializer=lambda value: json.dumps(value).encode(),
)


def send(carte, gare, voie, minutes_ago):
    message = {
        "id_passage": str(uuid.uuid4()),
        "gare": gare,
        "voie": voie,
        "type": "telepeage",
        "carte": carte,
        "categorie": 1,
        "horodatage": (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat(),
    }
    producer.send("toll.passages", key=carte, value=message)
    print(carte, gare, message["id_passage"])


# Badge utilisé dans deux gares éloignées en 5 minutes.
send("TN000003", "Tunis", "TUN-1", 10)
send("TN000003", "Sfax", "SFA-2", 5)

# Carte bloquée utilisée.
send("TN000010", "Sousse", "SOU-1", 4)

# Trajet court : ne doit pas déclencher d'alerte.
send("TN000004", "Tunis", "TUN-2", 3)
send("TN000004", "Hammamet", "HAM-1", 2)

producer.flush()
print("Scénario de fraude envoyé")
