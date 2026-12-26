# Cassandra — base NoSQL analytique du projet péage

Cassandra est ajouté comme **stockage NoSQL complémentaire** au pipeline. Il ne remplace ni Odoo/PostgreSQL (source de vérité transactionnelle) ni Elasticsearch/Kibana (recherche et dashboards).

```text
Simulateur → Kafka → Consumer → Odoo 17 / PostgreSQL   (source de vérité)
                  ↘ Spark Streaming → Odoo (alertes)
                                    ↘ Cassandra (historique NoSQL)
                                          ├── passages_par_gare
                                          ├── trafic_horaire
                                          └── alertes_par_carte

Odoo / PostgreSQL → Logstash → Elasticsearch → Kibana   (inchangé)
```

| Technologie | Rôle | Nature |
|---|---|---|
| **PostgreSQL** | Base officielle d'Odoo | Relationnelle, transactionnelle (ACID) |
| **Cassandra** | Historique massif des passages, du trafic et des alertes | NoSQL large colonne, orientée écriture et requêtes par partition |
| **Elasticsearch** | Recherche et dashboards Kibana | Moteur d'indexation et d'agrégation |

## 1. Démarrage

Cassandra fait partie de `docker-compose.yaml` : il démarre avec les autres services du pipeline.

```powershell
docker compose -f docker-compose.yaml up -d --wait --wait-timeout 600
```

Le service `cassandra-init` attend que Cassandra soit prêt, puis crée automatiquement le keyspace `peage` et ses 3 tables à partir de `cassandra/init.cql`. Le job Spark ne démarre qu'après la fin de cette initialisation.

| Élément | Valeur |
|---|---|
| Image | `cassandra:4.1` |
| Conteneur | `bigdata-neuf-2026-cassandra-1` |
| Port depuis Windows | `127.0.0.1:9042` |
| Port depuis les conteneurs | `cassandra:9042` |
| Keyspace | `peage` |
| Volume persistant | `bigdata-neuf-2026_cassandra-data` |
| Mémoire | heap 512 Mo (environ 1 Go de RAM au total) |
| Interface web | http://localhost:8091 (service `cassandra-web`, lecture seule) |

## 2. Modèle de données

Le keyspace `peage` contient trois tables, modélisées **à partir des requêtes** attendues.

| Table | Clé de partition | Clé de tri | Requête type |
|---|---|---|---|
| `passages_par_gare` | `(gare, jour)` | `heure DESC, passage_id ASC` | Passages d'une gare pour une journée, du plus récent au plus ancien |
| `trafic_horaire` | `(gare, jour)` | `heure DESC, type_passage ASC` | Trafic agrégé par heure et par type de passage |
| `alertes_par_carte` | `carte` | `jour DESC, date_alerte DESC, alerte_id ASC` | Historique des alertes d'une carte |

Colonnes principales :

- `passages_par_gare` : `gare`, `jour`, `heure`, `passage_id`, `voie`, `type_passage`, `carte`, `categorie`, `horodatage`.
- `trafic_horaire` : `gare`, `jour`, `heure`, `type_passage`, `passages`.
- `alertes_par_carte` : `carte`, `jour`, `date_alerte`, `alerte_id`, `type_alerte`, `passage_id`, `message`.

Exemples de requêtes CQL :

```sql
SELECT * FROM peage.passages_par_gare WHERE gare = 'Tunis' AND jour = '2026-12-25';
SELECT * FROM peage.trafic_horaire WHERE gare = 'Sousse' AND jour = '2026-12-25';
SELECT * FROM peage.alertes_par_carte WHERE carte = 'TN000002';
```

## 3. Alimentation

### En continu (temps réel)

Le job `spark/spark_job.py` lit `toll.passages` et écrit dans Cassandra à chaque micro-lot :

- `peage.passages_par_gare` : tous les passages au format valide ;
- `peage.trafic_horaire` : agrégat par gare, heure et type (fenêtre 1 h, watermark 2 h) ;
- `peage.alertes_par_carte` : alertes `blocked_card` et `double_station` (clé stable `odoo-<id>`).

Les écritures sont des **upsert** : une même clé remplace la ligne au lieu de créer un doublon. Le connecteur utilisé est `com.datastax.spark:spark-cassandra-connector_2.12:3.3.0`.

Les écritures Cassandra sont isolées : si Cassandra est indisponible, le job continue d'écrire dans Odoo et les alertes (un message d'erreur est journalisé).

### Alimentation initiale (backfill des données Odoo existantes)

Pour historiser les données déjà présentes dans Odoo avant l'ajout de Cassandra :

```powershell
docker exec bigdata-neuf-2026-spark-job-1 spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.3.0 /opt/spark-apps/cassandra_backfill.py
```

Le script `spark/cassandra_backfill.py` lit Odoo en JSON-RPC (sans le modifier) et remplit les trois tables. Il est idempotent et peut être relancé. Dans VS Code : tâche **Cassandra: backfill depuis Odoo**.

### Désactiver Cassandra

Retirer `CASSANDRA_HOST` de l'environnement de `spark-job` (ou ajouter `CASSANDRA_ENABLED=0`) et ne pas démarrer le service `cassandra`. Le pipeline Kafka/Spark/Odoo/ELK reste inchangé.

## 4. Vérifier

### Interface web : Cassandra Web (http://localhost:8091)

Cassandra n'a **pas d'interface web native** (contrairement à Kibana, Kafka UI ou Spark UI). Le projet ajoute donc le service **Cassandra Web** (`ipushc/cassandra-web`), accessible sur **http://localhost:8091**.

- Cliquer sur **Cassandra-Web** pour entrer dans l'interface.
- Dans le menu de gauche, ouvrir le keyspace **peage** puis une table (`passages_par_gare`, `trafic_horaire` ou `alertes_par_carte`).
- La vue « rows » affiche les lignes (50 par page) ; les boutons `columns`, `definition`, `find` et `export` permettent d'explorer les colonnes, le schéma CQL, de filtrer ou d'exporter.
- L'interface est en **lecture seule** (`READ_ONLY=true`) : aucun bouton d'édition, de suppression ou de troncature, pour protéger les données pendant la démonstration. Pour les requêtes CQL libres, utiliser `cqlsh` (ci-dessous).

```powershell
# Vérifier que l'interface répond ({"readonly":true})
curl.exe -s http://localhost:8091/readonly
```

> Cassandra Web est un outil tiers (Go + Vue.js), sans interface officielle Apache ; il est testé ici avec Cassandra 4.1 sur les trois tables du keyspace `peage`. En cas de redémarrage de Docker, le service redémarre automatiquement ; s'il ne retrouve pas Cassandra, le relancer avec `docker compose -f docker-compose.yaml up -d cassandra-web`.

### En ligne de commande (cqlsh)

```powershell
# État du nœud (UN = Up Normal)
docker exec bigdata-neuf-2026-cassandra-1 nodetool status

# Tables et compteurs
docker exec bigdata-neuf-2026-cassandra-1 cqlsh -e "DESCRIBE TABLES;"
docker exec bigdata-neuf-2026-cassandra-1 cqlsh -e "SELECT count(*) FROM peage.passages_par_gare; SELECT count(*) FROM peage.trafic_horaire; SELECT count(*) FROM peage.alertes_par_carte;"

# Derniers passages d'une gare
docker exec bigdata-neuf-2026-cassandra-1 cqlsh -e "SELECT heure, gare, type_passage, carte FROM peage.passages_par_gare WHERE gare = 'Tunis' AND jour = '2026-12-25' LIMIT 5;"

# Logs
docker logs --tail 100 -f bigdata-neuf-2026-cassandra-1

# Logs du job Spark (lignes CASSANDRA)
docker logs --tail 100 bigdata-neuf-2026-spark-job-1 | Select-String "CASSANDRA|TRAFIC|FRAUDE"
```

Compteurs après le backfill : voir la section « Contenu actuel » de `BASE_DE_DONNEES.md` et le tableau ci-dessous.

| Table Cassandra | Lignes |
|---|---|
| `passages_par_gare` | 296 |
| `trafic_horaire` | 43 agrégats horaires |
| `alertes_par_carte` | 50 |

Ces compteurs correspondent à ceux d'Odoo (296 passages, 50 alertes) et d'Elasticsearch. Les passages écrits par le flux en temps réel s'ajoutent à ces compteurs ; comme les écritures sont des upserts, relancer le backfill ne crée aucun doublon.

## 5. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `cassandra` reste `starting` | Premier démarrage (initialisation du nœud) | Attendre 1 à 2 minutes ; vérifier `docker logs bigdata-neuf-2026-cassandra-1`. |
| `cassandra-init` en erreur | Schéma non appliqué ou Cassandra pas prêt | `docker compose -f docker-compose.yaml logs cassandra-init`, puis relancer `docker compose -f docker-compose.yaml up -d cassandra-init`. |
| `CASSANDRA erreur table=...` dans Spark | Table absente ou nœud indisponible | Vérifier `nodetool status` et `DESCRIBE TABLES;`. |
| Manque de mémoire | Cassandra consomme environ 1 Go | Arrêter la pile ELK si elle n'est pas nécessaire pendant la démo, ou réduire `MAX_HEAP_SIZE`. |
| Port 9042 déjà utilisé | Un autre Cassandra tourne | `docker ps` puis arrêter le conteneur en conflit. |

Ne jamais exécuter `docker compose -f docker-compose.yaml down -v` : cela supprime le volume `cassandra-data` (ainsi que les données Kafka).

## 6. Pourquoi Cassandra ? (argument pour le jury)

- **Écriture massive et continue** : les passages arrivent en flux ; Cassandra est optimisé pour les écritures en ajout et les volumes qui augmentent horizontalement.
- **Modèle orienté requêtes** : la clé de partition `(gare, jour)` permet de lire rapidement l'historique d'une gare pour une journée sans jointure ni scan complet.
- **Idempotence naturelle** : l'upsert par clé évite les doublons lors des reprises Spark.
- **Diversité polyglotte** : PostgreSQL pour le transactionnel, Cassandra pour l'historique analytique, Elasticsearch pour la recherche et les dashboards, Kafka pour le flux.

Phrase type :

> « Cassandra est une base NoSQL complémentaire alimentée par Spark. Elle historise les passages, le trafic horaire et les alertes avec un modèle orienté requêtes. Odoo/PostgreSQL reste la source de vérité ; si Cassandra est arrêtée, le pipeline continue de fonctionner. »

## 7. Fichiers concernés

| Fichier | Rôle |
|---|---|
| `docker-compose.yaml` | Services `cassandra`, `cassandra-init`, `cassandra-web` et variables Cassandra du job Spark |
| `cassandra/init.cql` | Keyspace `peage` et tables |
| `cassandra/init.sh` | Attente de Cassandra puis application du schéma |
| `spark/spark_job.py` | Écriture temps réel dans Cassandra |
| `spark/cassandra_backfill.py` | Alimentation initiale depuis Odoo |
| `.vscode/tasks.json` | Tâches VS Code Cassandra |
