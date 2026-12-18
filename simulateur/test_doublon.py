import json
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

pid = str(uuid.uuid4())
msg = {
    "id_passage": pid,
    "gare": "Tunis",
    "voie": "TUN-1",
    "type": "telepeage",
    "carte": "TN000002",
    "categorie": 1,
    "horodatage": datetime.now(timezone.utc).isoformat(),
}
p = KafkaProducer(bootstrap_servers="127.0.0.1:29092",
                  key_serializer=lambda k: k.encode(),
                  value_serializer=lambda v: json.dumps(v).encode())
for _ in range(2):
    p.send("toll.passages", key=msg["carte"], value=msg)
p.flush()
print(pid)
