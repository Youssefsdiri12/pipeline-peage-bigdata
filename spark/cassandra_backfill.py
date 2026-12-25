"""Alimentation initiale de Cassandra à partir des données déjà présentes dans Odoo.

Ce script est facultatif : le job Spark Streaming alimente Cassandra en continu
pour chaque nouveau passage. Le backfill sert à historiser les données Odoo
antérieures à l'ajout de Cassandra (passages, trafic agrégé, alertes).

Exécution (depuis la racine du projet) :

    docker exec bigdata-neuf-2026-spark-job-1 spark-submit \
      --packages com.datastax.spark:spark-cassandra-connector_2.12:3.3.0 \
      /opt/spark-apps/cassandra_backfill.py

Les écritures sont idempotentes (même clé -> upsert), le script peut être relancé.
Odoo / PostgreSQL n'est jamais modifié : le script ne fait que lire via JSON-RPC.
"""

import json
import os
import re
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T

ODOO_URL = os.getenv("ODOO_URL", "http://odoo:8069")
ODOO_DB = os.getenv("ODOO_DB", "toll")
ODOO_USER = os.getenv("ODOO_USER")
ODOO_PASSWORD = os.getenv("ODOO_PASSWORD")

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = os.getenv("CASSANDRA_PORT", "9042")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "peage")
CASSANDRA_CONNECTOR = "com.datastax.spark:spark-cassandra-connector_2.12:3.3.0"

if not ODOO_USER or not ODOO_PASSWORD:
    raise SystemExit("Définissez ODOO_USER et ODOO_PASSWORD dans .env avant le backfill.")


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
    with urllib.request.urlopen(req, timeout=60) as response:
        result = json.loads(response.read())
    if "error" in result:
        raise SystemExit("Erreur Odoo : %s" % result["error"].get("data", {}).get("message", result["error"]))
    return result.get("result")


def parse_odoo_datetime(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.strptime(value[:19], "%Y-%m-%d %H:%M:%S")


def many2one_name(value):
    if isinstance(value, (list, tuple)) and len(value) > 1:
        return value[1]
    return value or None


PASSAGE_SCHEMA = T.StructType([
    T.StructField("gare", T.StringType()),
    T.StructField("jour", T.StringType()),
    T.StructField("heure", T.TimestampType()),
    T.StructField("passage_id", T.StringType()),
    T.StructField("voie", T.StringType()),
    T.StructField("type_passage", T.StringType()),
    T.StructField("carte", T.StringType()),
    T.StructField("categorie", T.IntegerType()),
    T.StructField("horodatage", T.StringType()),
])

TRAFIC_SCHEMA = T.StructType([
    T.StructField("gare", T.StringType()),
    T.StructField("jour", T.StringType()),
    T.StructField("heure", T.TimestampType()),
    T.StructField("type_passage", T.StringType()),
    T.StructField("passages", T.LongType()),
])

ALERT_SCHEMA = T.StructType([
    T.StructField("carte", T.StringType()),
    T.StructField("jour", T.StringType()),
    T.StructField("date_alerte", T.TimestampType()),
    T.StructField("alerte_id", T.StringType()),
    T.StructField("type_alerte", T.StringType()),
    T.StructField("passage_id", T.StringType()),
    T.StructField("message", T.StringType()),
])


def cassandra_write(df, table):
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .options(table=table, keyspace=CASSANDRA_KEYSPACE)
        .mode("append")
        .save()
    )


def main():
    spark = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("TollCassandraBackfill")
        .config("spark.jars.packages", CASSANDRA_CONNECTOR)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", CASSANDRA_PORT)
        .config("spark.cassandra.output.consistency.level", "LOCAL_ONE")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    uid = rpc("common", "login", ODOO_DB, ODOO_USER, ODOO_PASSWORD)
    if not uid:
        raise SystemExit("Connexion Odoo refusée : vérifiez ODOO_USER / ODOO_PASSWORD.")

    def odoo(model, method, args, kwargs=None):
        return rpc("object", "execute_kw", ODOO_DB, uid, ODOO_PASSWORD, model, method, args, kwargs or {})

    # 1. Passages Odoo -> peage.passages_par_gare
    passages = odoo(
        "toll.passage",
        "search_read",
        [[]],
        {"fields": ["passage_id", "station_id", "lane", "passage_type", "card_id",
                    "category", "timestamp"], "order": "timestamp asc"},
    )
    passage_rows = []
    for rec in passages:
        ts = parse_odoo_datetime(rec.get("timestamp"))
        if not ts:
            continue
        gare = many2one_name(rec.get("station_id")) or "Inconnue"
        heure = ts.replace(minute=0, second=0, microsecond=0)
        passage_rows.append((
            gare,
            ts.strftime("%Y-%m-%d"),
            heure,
            rec["passage_id"],
            rec.get("lane") or "",
            rec.get("passage_type") or "",
            many2one_name(rec.get("card_id")),
            int(rec["category"]) if rec.get("category") else 0,
            ts.isoformat(),
        ))
    df_passages = spark.createDataFrame(passage_rows, PASSAGE_SCHEMA)
    cassandra_write(df_passages, "passages_par_gare")
    print("Backfill passages_par_gare : %d lignes" % len(passage_rows), flush=True)

    # 2. Agrégat horaire calculé par Spark -> peage.trafic_horaire
    df_trafic = (
        df_passages.groupBy("gare", "jour", "heure", "type_passage")
        .agg(F.count("*").cast("long").alias("passages"))
    )
    cassandra_write(df_trafic, "trafic_horaire")
    print("Backfill trafic_horaire : %d lignes" % df_trafic.count(), flush=True)

    # 3. Alertes Odoo -> peage.alertes_par_carte
    alerts = odoo(
        "toll.alert",
        "search_read",
        [[]],
        {"fields": ["id", "card_number", "alert_type", "message", "detected_at"],
         "order": "detected_at asc"},
    )
    alert_rows = []
    for rec in alerts:
        dt = parse_odoo_datetime(rec.get("detected_at")) or datetime.now(timezone.utc).replace(tzinfo=None)
        match = re.match(r"^\[([^\]]+)\]", rec.get("message") or "")
        alert_rows.append((
            rec.get("card_number") or "INCONNUE",
            dt.strftime("%Y-%m-%d"),
            dt,
            "odoo-%s" % rec["id"],
            rec.get("alert_type") or "other",
            match.group(1) if match else "",
            rec.get("message") or "",
        ))
    df_alerts = spark.createDataFrame(alert_rows, ALERT_SCHEMA)
    cassandra_write(df_alerts, "alertes_par_carte")
    print("Backfill alertes_par_carte : %d lignes" % len(alert_rows), flush=True)

    print("Backfill Cassandra terminé (keyspace %s)." % CASSANDRA_KEYSPACE, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
