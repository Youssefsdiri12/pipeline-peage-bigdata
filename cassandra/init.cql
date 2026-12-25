-- Keyspace et tables Cassandra du projet peage.
-- Cassandra est une base NoSQL analytique complementaire :
--   * Odoo / PostgreSQL reste la source de verite transactionnelle ;
--   * Cassandra historise les passages, le trafic agrege et les alertes ;
--   * Elasticsearch / Kibana reste la couche de recherche et de dashboards.

CREATE KEYSPACE IF NOT EXISTS peage
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Historique brut des passages, partitionne par gare et par jour.
CREATE TABLE IF NOT EXISTS peage.passages_par_gare (
    gare text,
    jour text,
    heure timestamp,
    passage_id text,
    voie text,
    type_passage text,
    carte text,
    categorie int,
    horodatage text,
    PRIMARY KEY ((gare, jour), heure, passage_id)
) WITH CLUSTERING ORDER BY (heure DESC, passage_id ASC);

-- Trafic agrege par gare, par heure et par type de passage.
CREATE TABLE IF NOT EXISTS peage.trafic_horaire (
    gare text,
    jour text,
    heure timestamp,
    type_passage text,
    passages bigint,
    PRIMARY KEY ((gare, jour), heure, type_passage)
) WITH CLUSTERING ORDER BY (heure DESC, type_passage ASC);

-- Historique des alertes de fraude, partitionne par carte.
CREATE TABLE IF NOT EXISTS peage.alertes_par_carte (
    carte text,
    jour text,
    date_alerte timestamp,
    alerte_id text,
    type_alerte text,
    passage_id text,
    message text,
    PRIMARY KEY ((carte), jour, date_alerte, alerte_id)
) WITH CLUSTERING ORDER BY (jour DESC, date_alerte DESC, alerte_id ASC);
