import json, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

p = KafkaProducer(bootstrap_servers="127.0.0.1:29092",
                  key_serializer=lambda k: k.encode(),
                  value_serializer=lambda v: json.dumps(v).encode())
for carte in ["TN000010", "TN000005", "TN999999"]:
    msg = {"id_passage": str(uuid.uuid4()), "gare": "Tunis", "voie": "TUN-1",
           "type": "telepeage", "carte": carte, "categorie": 1,
           "horodatage": datetime.now(timezone.utc).isoformat()}
    p.send("toll.passages", key=carte, value=msg)
p.flush()
print("3 passages de test envoyés")