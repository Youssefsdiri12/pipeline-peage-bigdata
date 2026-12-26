# Projet de péage — démarrage et démonstration

Ce guide concerne les deux cahiers des charges liés : le module Odoo `toll` et le pipeline Kafka + Spark Streaming. La pile ELK fournie en complément indexe les données Odoo et centralise les logs pour Kibana (voir `ELK.md`). Cassandra est une base NoSQL analytique complémentaire, alimentée par Spark (voir `CASSANDRA.md`).

## 1. Préparer

Installer et démarrer Docker Desktop avec le moteur Linux. Depuis le dossier du projet, créer le fichier local de configuration :

```powershell
Copy-Item .env.example .env
```

Renseigner `ODOO_USER` et `ODOO_PASSWORD` dans `.env` avec les identifiants du compte Odoo qui sera utilisé par le consumer et le notebook. Ne pas partager ce fichier. Le nom de la base doit rester `toll`.

Installer les dépendances Python dans PowerShell :

```powershell
py -m pip install -r requirements.txt
```

## 2. Démarrer les services

Double-cliquer sur `INSTALLER_TOUT.cmd`. Le lanceur utilise les fichiers Compose pour mettre les services sur le même réseau : PostgreSQL, Odoo, Kafka, Kafka UI, Cassandra, Cassandra Web, le job Spark et Jupyter/Spark. Au premier lancement, Docker télécharge les images; cela peut prendre plusieurs minutes. Cassandra fait partie de `docker-compose.yaml` : le service `cassandra-init` crée automatiquement le keyspace `peage` et ses tables avant le démarrage du job Spark.

Le lancement manuel équivalent, depuis le dossier du projet, se fait en deux commandes. Il faut démarrer Kafka, le job Spark et Jupyter avant Odoo pour que le réseau externe soit créé :

```powershell
docker compose -f docker-compose.yaml up -d --wait --wait-timeout 600
docker compose -f docker-compose.odoo.yaml up -d --wait --wait-timeout 600
docker compose -f docker-compose.elk.yaml up -d --wait --wait-timeout 600
python scripts/kibana_setup.py
```

La pile ELK est séparée : on peut démarrer Odoo et le pipeline sans elle. Elle se lance après les autres services, sur le même réseau Docker, et consomme environ 2,5 Go de mémoire. Le script `kibana_setup.py` crée les vues de données et les deux tableaux de bord ; il peut être relancé sans risque.

Accès locaux :

| Service | Adresse |
|---|---|
| Odoo | http://localhost:8069 |
| Kafka UI | http://localhost:8090 |
| Kibana | http://localhost:5601 |
| Elasticsearch | http://localhost:9200 |
| JupyterLab | http://localhost:8888 — token `bigdata-lab-2026` |
| Spark UI du job continu | http://localhost:4040 |
| Spark UI du notebook | http://localhost:4041 — quand le notebook tourne |
| Kafka depuis Windows | `localhost:29092` |
| Kafka depuis Odoo/Jupyter | `kafka:9092` |
| Cassandra depuis Windows | `127.0.0.1:9042` |
| Cassandra depuis les conteneurs | `cassandra:9042` |
| Interface web Cassandra (lecture seule) | http://localhost:8091 |

## 3. Préparer Odoo

À la première ouverture d'Odoo, créer une base nommée `toll` et définir le compte administrateur. Dans cette base, mettre à jour la liste des applications, chercher **Péage (toll)** et installer le module.

Créer ou choisir un compte utilisateur pour les connexions JSON-RPC, puis inscrire son identifiant et son mot de passe dans `.env`. Pour cette démonstration, attribuer le profil **Responsable péage** au compte partagé par le consumer et Spark, car les deux créent des enregistrements. Attribuer aux autres utilisateurs le profil **Agent de péage** ou **Analyste péage** selon leurs tâches. Redémarrer le consumer, le job Spark et le conteneur Jupyter après toute modification de `.env` :

```powershell
docker compose -f docker-compose.yaml up -d --force-recreate spark-job ed-pyspark-jupyter
```

Si le consumer affiche `You are not allowed to access ...`, le compte JSON-RPC n'a pas encore le groupe **Responsable péage**. L'ajouter dans Odoo (**Paramètres > Utilisateurs > le compte > Droits d'accès**), puis redémarrer Odoo. En ligne de commande, depuis le dossier du projet :

```powershell
@'
u = env['res.users'].search([('login', '=', 'VOTRE_LOGIN')], limit=1)
u.write({'groups_id': [(4, env.ref('toll.group_toll_manager').id)]})
env.cr.commit()
print('Groupe ajouté à', u.login)
'@ | docker exec -i odoo-toll-odoo-1 odoo shell -d toll --db_host=db --db_user=odoo --db_password=odoo --no-http
```

## 4. Lancer la démonstration

Ouvrir deux fenêtres PowerShell dans le dossier du projet. Dans la première, démarrer le consumer :

```powershell
py consumer/consumer.py
```

Dans la seconde, générer des passages :

```powershell
py simulateur/simulateur.py 20 0.1
```

Le simulateur affiche le débit d'envoi; le consumer affiche le débit et la latence moyenne par lots de 20 passages. Les résultats des passages sont visibles dans Odoo, et les topics dans Kafka UI.

Le job Spark `spark/spark_job.py` démarre automatiquement avec le service `spark-job`. Il lit `toll.passages`, journalise le trafic par gare et par heure, crée les alertes dans Odoo et historise les passages, le trafic agrégé et les alertes dans Cassandra (`peage.passages_par_gare`, `peage.trafic_horaire`, `peage.alertes_par_carte`). Son état est visible sur http://localhost:4040 et dans les logs :

```powershell
docker logs -f bigdata-neuf-2026-spark-job-1
```

Vérifier Cassandra : ouvrir l'interface web http://localhost:8091 (service `cassandra-web`, lecture seule), ou en ligne de commande :

```powershell
docker exec bigdata-neuf-2026-cassandra-1 nodetool status
docker exec bigdata-neuf-2026-cassandra-1 cqlsh -e "SELECT count(*) FROM peage.passages_par_gare; SELECT count(*) FROM peage.trafic_horaire; SELECT count(*) FROM peage.alertes_par_carte;"
```

Pour historiser les données Odoo antérieures à l'ajout de Cassandra, lancer une fois le backfill (idempotent) :

```powershell
docker exec bigdata-neuf-2026-spark-job-1 spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.3.0 /opt/spark-apps/cassandra_backfill.py
```

Détails dans `CASSANDRA.md`.

Le notebook `Spark_Streaming_Peage.ipynb` reste disponible dans JupyterLab pour une démonstration interactive. Dans ce cas, son Spark UI est sur http://localhost:4041.

Le script `simulateur/test_fraude.py` envoie un scénario contrôlé : un badge utilisé à Tunis puis Sfax en 5 minutes et une carte bloquée à Sousse. Le job Spark doit créer deux alertes dans Odoo.

Le script `simulateur/test_rejets.py` envoie des cas de cartes bloquée, inconnue et à solde insuffisant. Il faut vérifier leur résultat dans Odoo et le topic `toll.errors`.

Le script `simulateur/test_doublon.py` envoie deux fois le même `id_passage`. Le consumer doit afficher `Doublon ignoré` et Odoo ne doit contenir qu'une seule ligne pour cet identifiant.

Pour tester la reprise, laisser le consumer actif, arrêter seulement Odoo avec `docker compose -f docker-compose.odoo.yaml stop odoo`, puis envoyer quelques passages. Redémarrer Odoo avec `docker compose -f docker-compose.odoo.yaml up -d --wait odoo`; le consumer doit reprendre les messages en attente. Comparer les passages envoyés aux passages enregistrés et vérifier que chaque `passage_id` n'apparaît qu'une fois.

## 5. Tester depuis VS Code

Le dossier `.vscode` contient les configurations prêtes à l'emploi. Ouvrir le projet avec VS Code :

```powershell
code .
```

Installer l'extension **Python** (Microsoft) si elle n'est pas déjà présente. Le projet utilise Python 3.14 et les dépendances de `requirements.txt`.

### Démarrer les services

`Ctrl+Shift+P` puis **Tasks: Run Task** :

| Tâche | Effet |
|---|---|
| `Docker: démarrer les services` | Démarre Kafka, Spark, Jupyter, Odoo puis ELK |
| `Docker: état des services` | Affiche `docker ps` |
| `Docker: logs Spark` | Suit les logs du job Spark |
| `Kafka: lister les topics` | Vérifie `toll.passages` et `toll.errors` |
| `ELK: démarrer Elasticsearch/Kibana` | Démarre Elasticsearch, Kibana, Logstash et Filebeat |
| `ELK: initialiser Kibana` | Crée les vues de données et les tableaux de bord |
| `ELK: vérifier les index` | Affiche le nombre de documents indexés par table |
| `ELK: logs Logstash` | Suit l'indexation des données Odoo et des logs |
| `Cassandra: état du cluster` | Affiche `nodetool status` (nœud `UN` = prêt) |
| `Cassandra: lister les tables` | Montre les tables du keyspace `peage` |
| `Cassandra: compter les données` | Compte passages, agrégats horaires et alertes dans Cassandra |
| `Cassandra: backfill depuis Odoo` | Historise une fois les données Odoo existantes dans Cassandra |
| `Cassandra: logs` | Suit les logs du conteneur Cassandra |
| `Cassandra: ouvrir l'interface web` | Ouvre Cassandra Web (http://localhost:8091, lecture seule) |
| `Ouvrir Odoo` / `Ouvrir Kibana` / `Ouvrir Kafka UI` / `Ouvrir Spark UI` / `Ouvrir JupyterLab` | Ouvre l'interface dans le navigateur |

### Lancer et déboguer le code Python

Ouvrir le panneau **Run and Debug** (`Ctrl+Shift+D`) et choisir une configuration :

| Configuration | Rôle |
|---|---|
| `Consumer Odoo` | Démarre le consumer avec les variables de `.env` |
| `Simulateur 20 passages` | Envoie 20 passages à 0,1 s d'intervalle |
| `Test rejets` | Cartes bloquée, inconnue, solde insuffisant |
| `Test doublon` | Vérifie l'idempotence |
| `Test fraude` | Scénario de fraude contrôlé |

Appuyer sur `F5` pour démarrer, ou `Ctrl+F5` pour lancer sans déboguer. Les points d'arrêt fonctionnent dans `consumer/consumer.py`, `simulateur/*.py` et `spark/spark_job.py`.

Ordre conseillé pour une démonstration :

1. `Docker: démarrer les services` ;
2. `F5` sur `Consumer Odoo` (le laisser tourner) ;
3. `Ctrl+F5` sur `Simulateur 20 passages` ;
4. `Ctrl+F5` sur `Test rejets`, puis `Test doublon`, puis `Test fraude` ;
5. vérifier Odoo, Kafka UI et Spark UI ;
6. ouvrir Kibana : les dashboards **Péage - Vue d'ensemble** et **Péage - Supervision des logs** reflètent les données indexées (rafraîchies toutes les deux minutes) ;
7. vérifier Cassandra : interface web http://localhost:8091 (keyspace `peage` puis les 3 tables), tâche `Cassandra: compter les données` ou `cqlsh` (les nouveaux passages y sont écrits par Spark en quelques secondes).

Le job Spark tourne dans Docker : pour le modifier, éditer `spark/spark_job.py` puis relancer le service.

```powershell
docker compose -f docker-compose.yaml up -d --force-recreate spark-job
docker logs -f bigdata-neuf-2026-spark-job-1
```

## 6. Arrêter les services

Arrêter en conservant les données :

```powershell
docker compose -f docker-compose.elk.yaml stop
docker compose -f docker-compose.yaml stop
docker compose -f docker-compose.odoo.yaml stop
```

Les volumes nommés conservent les bases et les index Elasticsearch. Ne pas ajouter `-v` à `down`, car cette option supprime aussi les volumes.

## Notes

Les fichiers `Lab1_Elasticsearch.*` et les anciens lanceurs de laboratoire ne font pas partie des deux cahiers des charges de péage ; la pile ELK du projet est décrite dans `ELK.md` et utilise `docker-compose.elk.yaml`. Le moteur Docker doit être actif pour démarrer ou tester les conteneurs.

La base de données est décrite dans `BASE_DE_DONNEES.md` : nom `toll`, identifiants, accès depuis Windows sur `127.0.0.1:5433`, sauvegardes dans `backups/` et procédure de restauration.
