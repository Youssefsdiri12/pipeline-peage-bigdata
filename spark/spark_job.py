"""Job Spark Streaming du projet péage.

Lit le topic Kafka `toll.passages`, calcule le trafic par gare et par heure,
détecte les fraudes et crée les alertes dans Odoo. Le job est prévu pour tourner
en continu dans le service Docker `spark-job`.

En complément, il historise dans Cassandra (base NoSQL analytique) :
  * `peage.passages_par_gare` : passages bruts validés en format ;
  * `peage.trafic_horaire`    : trafic agrégé par gare, heure et type ;
  * `peage.alertes_par_carte` : alertes de fraude détectées.

Odoo / PostgreSQL reste la source de vérité. Les écritures Cassandra sont
isolées : si Cassandra est indisponible, le traitement Odoo continue.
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

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "").strip()
CASSANDRA_PORT = os.getenv("CASSANDRA_PORT", "9042")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "peage")
CASSANDRA_ENABLED = bool(CASSANDRA_HOST) and os.getenv("CASSANDRA_ENABLED", "1").lower() not in ("0", "false", "no")

KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0"
CASSANDRA_CONNECTOR = "com.datastax.spark:spark-cassandra-connector_2.12:3.3.0"

KM = {"Tunis": 0, "Hammamet": 65, "Sousse": 140, "Sfax": 270, "Gabes": 405}
MIN_KM = 100
MAX_MINUTES = 30

ALERT_SCHEMA = T.StructType([
    T.StructField("carte", T.StringType()),
    T.StructField("jour", T.StringType()),
    T.StructField("date_alerte", T.TimestampType()),
    T.StructField("alerte_id", T.StringType()),
    T.StructField("type_alerte", T.StringType()),
    T.StructField("passage_id", T.StringType()),
    T.StructField("message", T.StringType()),
])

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
    packages = KAFKA_CONNECTOR + ("," + CASSANDRA_CONNECTOR if CASSANDRA_ENABLED else "")
    builder = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("TollStreamingJob")
        .config("spark.jars.packages", packages)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if CASSANDRA_ENABLED:
        builder = (
            builder
            .config("spark.cassandra.connection.host", CASSANDRA_HOST)
            .config("spark.cassandra.connection.port", CASSANDRA_PORT)
            .config("spark.cassandra.output.consistency.level", "LOCAL_ONE")
        )
    spark = builder.getOrCreate()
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


# --------------------------------------------------------------------------- Cassandra


def cassandra_write(df, table):
    """Écrit un DataFrame dans une table Cassandra sans jamais bloquer le reste du job."""
    if not CASSANDRA_ENABLED:
        return False
    try:
        (
            df.write.format("org.apache.spark.sql.cassandra")
            .options(table=table, keyspace=CASSANDRA_KEYSPACE)
            .mode("append")
            .save()
        )
        return True
    except Exception as exc:  # Cassandra est un stockage complémentaire
        print("CASSANDRA erreur table=%s : %s" % (table, exc), flush=True)
        return False


def write_passages_cassandra(valid_df):
    """Historise les passages bruts dans peage.passages_par_gare (upsert par clé)."""
    if not CASSANDRA_ENABLED:
        return False
    df = valid_df.select(
        F.col("gare"),
        F.date_format("ts", "yyyy-MM-dd").alias("jour"),
        F.date_trunc("hour", "ts").alias("heure"),
        F.col("id_passage").alias("passage_id"),
        F.col("voie"),
        F.col("type").alias("type_passage"),
        F.col("carte"),
        F.col("categorie").cast("int").alias("categorie"),
        F.col("horodatage"),
    )
    return cassandra_write(df, "passages_par_gare")


def write_alerts_cassandra(spark, alerts, batch_id):
    """Historise les alertes dans peage.alertes_par_carte (clé stable odoo-<id>)."""
    if not CASSANDRA_ENABLED or not alerts:
        return False
    rows = [
        (
            carte,
            event_ts.strftime("%Y-%m-%d"),
            event_ts,
            "odoo-%s" % odoo_id,
            alert_type,
            passage_id,
            message,
        )
        for alert_type, carte, passage_id, message, event_ts, odoo_id in alerts
    ]
    try:
        df = spark.createDataFrame(rows, ALERT_SCHEMA)
        return cassandra_write(df, "alertes_par_carte")
    except Exception as exc:
        print("CASSANDRA erreur alertes lot=%s : %s" % (batch_id, exc), flush=True)
        return False


# --------------------------------------------------------------------------- Trafic


def process_trafic(batch_df, batch_id):
    batch = batch_df.persist()
    try:
        rows = batch.orderBy("gare", "heure", "type").collect()
        for row in rows:
            print(
                "TRAFIC lot=%s heure=%s gare=%s type=%s passages=%s"
                % (batch_id, row["heure"], row["gare"], row["type"], row["passages"]),
                flush=True,
            )
        if CASSANDRA_ENABLED:
            df = batch.select(
                F.col("gare"),
                F.date_format("heure", "yyyy-MM-dd").alias("jour"),
                F.col("heure"),
                F.col("type").alias("type_passage"),
                F.col("passages").cast("long").alias("passages"),
            )
            write_ok = cassandra_write(df, "trafic_horaire")
            print("CASSANDRA trafic lot=%s ecrit=%s lignes=%d" % (batch_id, write_ok, len(rows)), flush=True)
    finally:
        batch.unpersist()


def start_trafic(passages):
    trafic = (
        passages.where(F.col("ts").isNotNull())
        .withWatermark("ts", "2 hours")
        .groupBy(F.window("ts", "1 hour").alias("heure"), "gare", "type")
        .count()
        .select(F.col("heure.start").alias("heure"), "gare", "type", F.col("count").alias("passages"))
    )
    return (
        trafic.writeStream.foreachBatch(process_trafic)
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT + "/trafic")
        .trigger(processingTime="10 seconds")
        .start()
    )


# --------------------------------------------------------------------------- Fraude


def detect(rows, blocked):
    alerts = []
    for row in rows:
        carte = row["carte"]
        if not carte or row["gare"] not in KM:
            continue
        event_ts = row["ts"]
        if carte in blocked:
            alerts.append((
                "blocked_card",
                carte,
                row["id_passage"],
                "Carte bloquée utilisée à %s" % row["gare"],
                event_ts,
            ))
        previous = last_seen.get(carte)
        if previous and previous[1] <= event_ts:
            distance = abs(KM[row["gare"]] - KM[previous[0]])
            minutes = (event_ts - previous[1]).total_seconds() / 60
            if distance >= MIN_KM and minutes <= MAX_MINUTES:
                alerts.append((
                    "double_station",
                    carte,
                    row["id_passage"],
                    "%s puis %s (%d km) en %.0f min" % (previous[0], row["gare"], distance, minutes),
                    event_ts,
                ))
        if not previous or previous[1] <= event_ts:
            last_seen[carte] = (row["gare"], event_ts, row["id_passage"])
    return alerts


last_seen = {}


def push_alerts(alerts):
    """Crée les alertes manquantes dans Odoo et renvoie (créées, alertes persistées)."""
    created = 0
    persisted = []
    for alert_type, carte, passage_id, detail, event_ts in alerts:
        tag = "[%s]" % passage_id[:8]
        message = "%s %s" % (tag, detail)
        existing = odoo_retry(
            odoo,
            "toll.alert",
            "search_read",
            [[("message", "like", tag), ("alert_type", "=", alert_type)]],
            {"fields": ["id"], "limit": 1},
        )
        if existing:
            alert_id = existing[0]["id"]
        else:
            alert_id = odoo_retry(
                odoo,
                "toll.alert",
                "create",
                [{
                    "card_number": carte,
                    "alert_type": alert_type,
                    "message": message,
                }],
            )
            created += 1
        persisted.append((alert_type, carte, passage_id, message, event_ts, alert_id))
    return created, persisted


def process_batch(batch_df, batch_id):
    valid = batch_df.where("carte IS NOT NULL AND ts IS NOT NULL").persist()
    try:
        rows = [row.asDict() for row in valid.orderBy("ts").collect()]
        if not rows:
            return
        cass_passages = write_passages_cassandra(valid)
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
        created, persisted = push_alerts(alerts)
        cass_alertes = write_alerts_cassandra(batch_df.sparkSession, persisted, batch_id)
        print(
            "FRAUDE lot=%s passages=%d alertes=%d creees=%d cassandra_passages=%s cassandra_alertes=%s"
            % (batch_id, len(rows), len(alerts), created, cass_passages, cass_alertes),
            flush=True,
        )
    finally:
        valid.unpersist()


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
    print(
        "Job Spark démarré : trafic=%s fraude=%s cassandra=%s (%s:%s/%s)"
        % (q_trafic.id, q_fraude.id, CASSANDRA_ENABLED, CASSANDRA_HOST or "-", CASSANDRA_PORT, CASSANDRA_KEYSPACE),
        flush=True,
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
