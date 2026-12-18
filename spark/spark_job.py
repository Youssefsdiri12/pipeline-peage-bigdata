"""Job Spark Streaming du projet péage.

Lit le topic Kafka `toll.passages`, calcule le trafic par gare et par heure,
détecte les fraudes et crée les alertes dans Odoo. Le job est prévu pour tourner
en continu dans le service Docker `spark-job`.
"""

import json
import os
import time
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T

ODOO_URL = os.getenv("ODOO_URL", "http://odoo:8069")
ODOO_DB = os.getenv("ODOO_DB", "toll")
ODOO_USER = os.getenv("ODOO_USER")
ODOO_PASSWORD = os.getenv("ODOO_PASSWORD")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "toll.passages")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/spark-checkpoints")

KM = {"Tunis": 0, "Hammamet": 65, "Sousse": 140, "Sfax": 270, "Gabes": 405}
MIN_KM = 100
MAX_MINUTES = 30

if not ODOO_USER or not ODOO_PASSWORD:
    raise SystemExit("Définissez ODOO_USER et ODOO_PASSWORD dans .env avant de démarrer Spark.")


class OdooError(Exception):
    """Erreur métier renvoyée par Odoo (donnée invalide)."""


def rpc(service, method, *args):
    payload = {
        "jsonrpc": "2.0",
        "method": "call",
        "id": 1,
        "params": {"service": service, "method": method, "args": list(args)},
    }
    req = urllib.request.Request(
        ODOO_URL + "/jsonrpc",
        json.dumps(payload).encode(),
        {"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        result = json.loads(response.read())
    if "error" in result:
        raise OdooError(result["error"].get("data", {}).get("message", str(result["error"])))
    return result.get("result")


uid = None


def login():
    global uid
    while True:
        try:
            uid = rpc("common", "login", ODOO_DB, ODOO_USER, ODOO_PASSWORD)
        except OSError as exc:
            print("Odoo indisponible au démarrage (%s), nouvel essai dans 5 s..." % exc, flush=True)
            time.sleep(5)
            continue
        except OdooError as exc:
            raise SystemExit("Connexion Odoo refusée : %s" % exc) from exc
        if not uid:
            raise SystemExit("Connexion Odoo refusée : vérifiez ODOO_USER, ODOO_PASSWORD et ODOO_DB.")
        return


def odoo(model, method, args, kwargs=None):
    return rpc("object", "execute_kw", ODOO_DB, uid, ODOO_PASSWORD, model, method, args, kwargs or {})


def odoo_retry(fn, *args):
    while True:
        try:
            return fn(*args)
        except OSError as exc:
            print("Odoo indisponible (%s), nouvel essai dans 5 s..." % exc, flush=True)
            time.sleep(5)


def build_spark():
    spark = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("TollStreamingJob")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_passages(spark):
    schema = T.StructType([
        T.StructField("id_passage", T.StringType()),
        T.StructField("gare", T.StringType()),
        T.StructField("voie", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("carte", T.StringType()),
        T.StructField("categorie", T.IntegerType()),
        T.StructField("horodatage", T.StringType()),
    ])
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), schema).alias("p"))
        .select("p.*")
        .withColumn("ts", F.to_timestamp("horodatage"))
    )


def start_trafic(passages):
    trafic = (
        passages.where(F.col("ts").isNotNull())
        .withWatermark("ts", "2 hours")
        .groupBy(F.window("ts", "1 hour").alias("heure"), "gare", "type")
        .count()
        .select(F.col("heure.start").alias("heure"), "gare", "type", F.col("count").alias("passages"))
    )
    return (
        trafic.writeStream.format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT + "/trafic")
        .trigger(processingTime="10 seconds")
        .start()
    )


def detect(rows, blocked):
    alerts = []
    for row in rows:
        carte = row["carte"]
        if not carte or row["gare"] not in KM:
            continue
        if carte in blocked:
            alerts.append((
                "blocked_card",
                carte,
                row["id_passage"],
                "Carte bloquée utilisée à %s" % row["gare"],
            ))
        previous = last_seen.get(carte)
        if previous and previous[1] <= row["ts"]:
            distance = abs(KM[row["gare"]] - KM[previous[0]])
            minutes = (row["ts"] - previous[1]).total_seconds() / 60
            if distance >= MIN_KM and minutes <= MAX_MINUTES:
                alerts.append((
                    "double_station",
                    carte,
                    row["id_passage"],
                    "%s puis %s (%d km) en %.0f min" % (previous[0], row["gare"], distance, minutes),
                ))
        if not previous or previous[1] <= row["ts"]:
            last_seen[carte] = (row["gare"], row["ts"], row["id_passage"])
    return alerts


last_seen = {}


def push_alerts(alerts):
    created = 0
    for alert_type, carte, passage_id, detail in alerts:
        tag = "[%s]" % passage_id[:8]
        exists = odoo_retry(
            odoo,
            "toll.alert",
            "search_count",
            [[("message", "like", tag), ("alert_type", "=", alert_type)]],
        )
        if exists:
            continue
        odoo_retry(
            odoo,
            "toll.alert",
            "create",
            [{
                "card_number": carte,
                "alert_type": alert_type,
                "message": "%s %s" % (tag, detail),
            }],
        )
        created += 1
    return created


def process_batch(batch_df, batch_id):
    rows = [
        row.asDict()
        for row in batch_df.where("carte IS NOT NULL AND ts IS NOT NULL").orderBy("ts").collect()
    ]
    if not rows:
        return
    blocked = set(
        card["name"]
        for card in odoo_retry(
            odoo,
            "toll.card",
            "search_read",
            [[("state", "=", "blocked")]],
            {"fields": ["name"]},
        )
    )
    alerts = detect(rows, blocked)
    created = push_alerts(alerts)
    print(
        "FRAUDE lot=%s passages=%d alertes=%d creees=%d"
        % (batch_id, len(rows), len(alerts), created),
        flush=True,
    )


def start_fraude(passages):
    return (
        passages.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT + "/fraude")
        .trigger(processingTime="10 seconds")
        .start()
    )


def main():
    spark = build_spark()
    login()
    passages = read_passages(spark)
    q_trafic = start_trafic(passages)
    q_fraude = start_fraude(passages)
    print("Job Spark démarré : trafic=%s fraude=%s" % (q_trafic.id, q_fraude.id), flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
