# Base de données du projet péage

La base existe déjà, elle est créée, installée et remplie. Il n'y a rien à créer.

## 1. Identifiants

| Élément | Valeur |
|---|---|
| Nom de la base | `toll` |
| Moteur | PostgreSQL 15 |
| Utilisateur PostgreSQL | `odoo` |
| Mot de passe PostgreSQL | `odoo` |
| Hôte depuis Windows | `127.0.0.1` |
| Port depuis Windows | `5433` |
| Hôte depuis les conteneurs | `db` |
| Port depuis les conteneurs | `5432` |

Dans l'écran de connexion Odoo, le champ **Base de données** doit contenir :

```text
toll
```

L'utilisateur Odoo est `sdiriyoussef@gmail.com`. Son mot de passe est celui indiqué dans `.env`, à la ligne `ODOO_PASSWORD`.

## 2. Contenu actuel

| Table | Contenu |
|---|---|
| `toll_station` | 5 gares |
| `toll_tariff` | 4 tarifs par catégorie |
| `toll_card` | 50 cartes de télépéage |
| `toll_passage` | 296 passages, dont 274 acceptés et 22 rejetés (925 DT encaissés) |
| `toll_recharge` | 1 recharge de carte |
| `toll_cash` | 5 caisses |
| `toll_alert` | 50 alertes de fraude (8 `blocked_card`, 42 `double_station`) |

Les tables Odoo standard (`res_users`, `ir_*`, `mail_*`, etc.) sont également présentes : c'est une vraie base Odoo 17, pas une base isolée.

## 3. Accéder à la base

### Depuis le terminal

```powershell
docker exec -it odoo-toll-db-1 psql -U odoo -d toll
```

Exemple de requête :

```sql
SELECT gare, count(*) FROM toll_passage GROUP BY gare ORDER BY 2 DESC;
```

### Depuis le navigateur : pgAdmin

Ouvrir **http://localhost:5050**. Aucun compte à créer : pgAdmin démarre en mode local et ouvre directement l'interface.

Le serveur **Odoo toll - PostgreSQL** est déjà enregistré dans le groupe **Projet peage**. Au premier clic sur le serveur, saisir le mot de passe PostgreSQL :

```text
odoo
```

Il est ensuite possible de parcourir les tables (`toll_passage`, `toll_card`, `toll_alert`, etc.) et d'exécuter du SQL via l'outil **Query Tool**.

### Depuis un outil graphique

Installer DBeaver ou SQLTools, puis créer une connexion :

```text
Hôte     : 127.0.0.1
Port     : 5433
Base     : toll
Utilisateur : odoo
Mot de passe : odoo
```

Le port 5433 a été ajouté à `docker-compose.odoo.yaml` pour permettre cette connexion depuis Windows.

## 4. Sauvegardes fournies

Deux fichiers sont dans `backups/` :

| Fichier | Format | Taille | Usage |
|---|---|---|---|
| `backups/toll.dump` | binaire `pg_dump -Fc` | 1,2 Mo | Restauration rapide |
| `backups/toll.sql` | SQL texte | 4,5 Mo | Lecture, versionnement, dépannage |

Les deux contiennent la base complète, module `toll` et données incluses.

Pour refaire une sauvegarde à jour :

```powershell
docker exec odoo-toll-db-1 pg_dump -U odoo -Fc -d toll -f /tmp/toll.dump
docker cp odoo-toll-db-1:/tmp/toll.dump backups/toll.dump
```

Ou dans VS Code : `Ctrl+Shift+P` → `Tasks: Run Task` → `Base: sauvegarder (dump)`.

## 5. Restaurer la sauvegarde

Attention : cette opération remplace le contenu actuel de la base `toll`.

```powershell
docker compose -f docker-compose.odoo.yaml stop odoo
docker exec odoo-toll-db-1 dropdb -U odoo --if-exists toll
docker exec odoo-toll-db-1 createdb -U odoo toll
docker cp backups/toll.dump odoo-toll-db-1:/tmp/toll.dump
docker exec odoo-toll-db-1 pg_restore -U odoo -d toll --no-owner /tmp/toll.dump
docker compose -f docker-compose.odoo.yaml start odoo
```

Vérifier ensuite :

```powershell
docker exec odoo-toll-db-1 psql -U odoo -d toll -c "SELECT count(*) FROM toll_passage;"
```

## 6. Repartir d'une base vide

Si vous voulez une base neuve sans les données de démonstration :

```powershell
docker compose -f docker-compose.odoo.yaml stop odoo
docker exec odoo-toll-db-1 dropdb -U odoo --if-exists toll
docker exec odoo-toll-db-1 createdb -U odoo toll
docker compose -f docker-compose.odoo.yaml start odoo
```

Puis dans Odoo : `Applications` → retirer le filtre `Applications` → chercher `Péage` → `Installer`. Le module recrée ses gares, tarifs, cartes et caisses de démonstration.

## 6 bis. Export Excel

Le fichier `exports/PEAGE_Odoo.xlsx` est un **export de consultation**, pas la base elle-même. Il contient une feuille par table : `Passages`, `Cartes`, `Alertes`, `Recharges`, `Gares`, `Tarifs`, `Caisses`.

Pour le régénérer après de nouveaux passages :

```powershell
python scripts/export_excel.py
```

Ou dans VS Code : `Tasks: Run Task` → `Base: exporter en Excel`.

Excel ne remplace pas la base : il ne gère ni les identifiants uniques, ni les contraintes, ni les droits, et il n'est pas connecté à Odoo. Il sert uniquement à montrer ou archiver les données.

## 6 ter. Copie dans Elasticsearch

La pile ELK relit ces mêmes tables et les indexe dans Elasticsearch, sans jamais écrire dans PostgreSQL. Les compteurs doivent correspondre :

| Table PostgreSQL | Index Elasticsearch | Documents |
|---|---|---|
| `toll_passage` | `toll-passages` | 296 |
| `toll_card` | `toll-cartes` | 50 |
| `toll_alert` | `toll-alertes` | 50 |
| `toll_recharge` | `toll-recharges` | 1 |
| `toll_station` | `toll-gares` | 5 |
| `toll_tariff` | `toll-tarifs` | 4 |
| `toll_cash` | `toll-caisses` | 5 |

Vérifier après un nouveau passage (l'indexation se fait toutes les deux minutes) :

```powershell
curl.exe -s "http://localhost:9200/_cat/indices/toll-*?v&h=index,docs.count,store.size"
```

Kibana : http://localhost:5601. Détails dans `ELK.md`.

## 6 quater. Copie NoSQL Cassandra

Cassandra est une base NoSQL **complémentaire** : elle ne remplace pas PostgreSQL. Odoo/PostgreSQL reste la source de vérité ; Cassandra historise les passages, le trafic horaire et les alertes pour des requêtes rapides par gare, jour et carte.

| Table Cassandra (`peage`) | Contenu | Clé de partition | Lignes (après backfill) |
|---|---|---|---|
| `passages_par_gare` | Passages bruts | `(gare, jour)` | 296 |
| `trafic_horaire` | Trafic agrégé par heure et par type | `(gare, jour)` | 43 |
| `alertes_par_carte` | Alertes de fraude | `carte` | 50 |

Alimentation :

- **en continu** : le job Spark écrit dans Cassandra à chaque micro-lot (upsert idempotent) ;
- **initiale** : le script `spark/cassandra_backfill.py` recopie une fois les données déjà présentes dans Odoo (tâche VS Code `Cassandra: backfill depuis Odoo`).

Vérifier :

- **Interface web** (lecture seule) : http://localhost:8091 — ouvrir le keyspace `peage` puis `passages_par_gare`, `trafic_horaire` ou `alertes_par_carte` ;
- **En ligne de commande** :

```powershell
docker exec bigdata-neuf-2026-cassandra-1 cqlsh -e "SELECT count(*) FROM peage.passages_par_gare; SELECT count(*) FROM peage.trafic_horaire; SELECT count(*) FROM peage.alertes_par_carte;"
```

Le port `9042` est exposé sur `127.0.0.1` depuis Windows. Détails dans `CASSANDRA.md`. Ne jamais lancer `docker compose -f docker-compose.yaml down -v` : cela supprime aussi le volume `cassandra-data`.

## 7. Ne pas supprimer le volume

Les données vivent dans le volume Docker `odoo-toll_odoo-db`. La commande suivante efface la base :

```powershell
docker compose -f docker-compose.odoo.yaml down -v
```

Ne jamais ajouter `-v` si vous voulez conserver les passages, cartes et alertes.
