import json, os, time, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

ODOO_URL = os.getenv("ODOO_URL", "http://127.0.0.1:8069")
ODOO_DB = os.getenv("ODOO_DB", "toll")
ODOO_USER = os.getenv("ODOO_USER")
ODOO_PASSWORD = os.getenv("ODOO_PASSWORD")
if not ODOO_USER or not ODOO_PASSWORD:
    raise SystemExit("Définissez ODOO_USER et ODOO_PASSWORD dans l'environnement avant de démarrer le consumer.")
BOOTSTRAP = "127.0.0.1:29092"
TOPIC_IN = "toll.passages"
TOPIC_ERR = "toll.errors"


class OdooError(Exception):
    """Erreur renvoyée par Odoo (donnée invalide), à ne pas réessayer."""


def rpc(service, method, *args):
    payload = {"jsonrpc": "2.0", "method": "call", "id": 1,
               "params": {"service": service, "method": method, "args": list(args)}}
    req = urllib.request.Request(ODOO_URL + "/jsonrpc", json.dumps(payload).encode(),
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        res = json.loads(r.read())
    if "error" in res:
        raise OdooError(res["error"].get("data", {}).get("message", str(res["error"])))
    return res["result"]


def retry(fn, *a):
    """Réessaie tant qu'Odoo est injoignable (Kafka conserve les messages)."""
    while True:
        try:
            return fn(*a)
        except OSError as e:
            print("Odoo indisponible (%s), nouvel essai dans 5 s..." % e)
            time.sleep(5)


uid = None


def call(model, method, args, kwargs=None):
    return rpc("object", "execute_kw", ODOO_DB, uid, ODOO_PASSWORD, model, method, args, kwargs or {})


def login():
    global uid
    while True:
        try:
            uid = rpc("common", "login", ODOO_DB, ODOO_USER, ODOO_PASSWORD)
        except OSError as e:
            print("Odoo indisponible au démarrage (%s), nouvel essai dans 5 s..." % e)
            time.sleep(5)
            continue
        except OdooError as e:
            raise SystemExit("Connexion Odoo refusée : %s" % e) from e
        if not uid:
            raise SystemExit("Connexion Odoo refusée : vérifiez ODOO_USER, ODOO_PASSWORD et ODOO_DB.")
        return


def load_refs():
    st = call("toll.station", "search_read", [[]], {"fields": ["name"]})
    tf = call("toll.tariff", "search_read", [[]], {"fields": ["category", "price"]})
    return {s["name"]: s["id"] for s in st}, {t["category"]: t["price"] for t in tf}


producer = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v).encode())


def send_error(msg, reason):
    key = str(msg.get("carte") or "CABINE") if isinstance(msg, dict) else "INVALID"
    producer.send(TOPIC_ERR, key=key, value={"passage": msg, "erreur": reason})
    producer.flush()


def validate_message(msg):
    if not isinstance(msg, dict):
        raise OdooError("Le message doit être un objet JSON")
    required = ("id_passage", "gare", "type", "categorie", "horodatage")
    missing = [field for field in required if field not in msg]
    if missing:
        raise OdooError("Champs obligatoires manquants : %s" % ", ".join(missing))
    if not all(isinstance(msg[field], str) and msg[field] for field in ("id_passage", "gare", "type", "horodatage")):
        raise OdooError("Identifiant, gare, type et horodatage doivent être renseignés")
    if msg["type"] not in ("telepeage", "cabine"):
        raise OdooError("Type de passage invalide")
    if str(msg["categorie"]) not in ("1", "2", "3", "4"):
        raise OdooError("Catégorie de véhicule invalide")
    if msg["type"] == "telepeage" and not (isinstance(msg.get("carte"), str) and msg["carte"]):
        raise OdooError("Numéro de carte manquant pour le télépéage")
    if msg.get("voie") is not None and not isinstance(msg["voie"], str):
        raise OdooError("La voie doit être du texte")
    try:
        timestamp = datetime.fromisoformat(msg["horodatage"])
    except ValueError as exc:
        raise OdooError("Format d'horodatage invalide") from exc
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise OdooError("L'horodatage doit inclure un fuseau horaire")


def handle(msg):
    if call("toll.passage", "search_count", [[("passage_id", "=", msg["id_passage"])]]):
        print("Doublon ignoré", msg["id_passage"][:8])
        return
    station_id = stations.get(msg["gare"])
    cat = str(msg["categorie"])
    price = tariffs.get(cat)
    if not station_id or price is None:
        raise OdooError("Gare ou catégorie inconnue")

    ts = datetime.fromisoformat(msg["horodatage"]).astimezone(timezone.utc)
    vals = {
        "passage_id": msg["id_passage"], "station_id": station_id, "lane": msg.get("voie"),
        "passage_type": msg["type"], "category": cat, "amount": price,
        "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"), "state": "accepted",
    }
    reason = None
    if msg["type"] == "telepeage":
        cards = call("toll.card", "search_read", [[("name", "=", msg["carte"])]],
                     {"fields": ["state", "balance"], "limit": 1})
        if not cards:
            reason = "Carte inconnue"
        else:
            card = cards[0]
            vals["card_id"] = card["id"]
            if card["state"] != "active":
                reason = "Carte bloquée"
            elif card["balance"] < price:
                reason = "Solde insuffisant"
    if reason:
        vals.update(state="rejected", reject_reason=reason, amount=0.0)

    call("toll.passage", "create", [vals])
    if reason:
        print("REJET  %s %s : %s" % (msg.get("carte"), msg["gare"], reason))
        send_error(msg, reason)
    else:
        print("OK     %s %s %.2f DT" % (msg.get("carte") or "CABINE", msg["gare"], price))


login()
stations, tariffs = retry(load_refs)
print("Consumer prêt. Gares :", list(stations), "| Tarifs :", tariffs)

consumer = KafkaConsumer(TOPIC_IN, bootstrap_servers=BOOTSTRAP, group_id="odoo-consumer",
                         auto_offset_reset="earliest", enable_auto_commit=False,
                         max_poll_interval_ms=3600000)
batch_started = time.perf_counter()
batch_latencies = []

for record in consumer:
    raw = record.value.decode(errors="replace")
    msg = None
    try:
        msg = json.loads(raw)
        validate_message(msg)
    except (ValueError, TypeError, OdooError) as e:
        error_msg = msg if isinstance(msg, dict) else {"brut": raw}
        send_error(error_msg, str(e) or "JSON invalide")
        consumer.commit()
        continue
    try:
        retry(handle, msg)
    except OdooError as e:
        print("ERREUR Odoo :", e)
        send_error(msg, str(e))
    consumer.commit()   # validé seulement après l'écriture dans Odoo
    try:
        event_time = datetime.fromisoformat(msg["horodatage"])
        batch_latencies.append((datetime.now(timezone.utc) - event_time).total_seconds())
    except (KeyError, TypeError, ValueError):
        continue
    if len(batch_latencies) == 20:
        elapsed = time.perf_counter() - batch_started
        throughput = len(batch_latencies) / elapsed if elapsed else 0
        average_latency = sum(batch_latencies) / len(batch_latencies)
        print("METRICS : 20 passages, %.2f passages/s, latence moyenne %.3f s" %
              (throughput, average_latency))
        batch_latencies.clear()
        batch_started = time.perf_counter()