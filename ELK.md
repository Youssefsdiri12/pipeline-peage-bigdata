# ELK - Indexation des données Odoo et supervision

Cette partie ajoute la pile **Elastic Stack** au projet de péage. Elle répond à
deux besoins : reporter les données d'Odoo dans Elasticsearch pour l'analyse, et
centraliser les logs des services du pipeline.

## 1. Rôle des composants

| Composant | Rôle dans le projet |
|---|---|
| **Elasticsearch** | Stocke et indexe les passages, cartes, alertes, gares, tarifs, recharges et caisses, plus les logs |
| **Logstash** | Lit la base PostgreSQL `toll` et les logs, transforme les documents, écrit dans Elasticsearch |
| **Kibana** | Recherche, graphiques et tableaux de bord sur les index |
| **Filebeat** | Collecte les logs des conteneurs Docker et les envoie à Logstash |

## 2. Architecture

```text
PostgreSQL (base toll) ──JDBC──┐
                               ├──> Logstash ──> Elasticsearch ──> Kibana
Conteneurs Docker ──Filebeat───┘
```

Les données Odoo sont relues toutes les deux minutes. Chaque document possède un
identifiant stable (`type-id`), donc une mise à jour remplace le document au lieu
de créer un doublon.

## 3. Index créés

| Index | Contenu | Source |
|---|---|---|
| `toll-passages` | Passages avec gare, voie, carte, catégorie, montant, état, motif de rejet | `toll_passage` |
| `toll-cartes` | Badges, titulaires, état, solde | `toll_card` |
| `toll-alertes` | Alertes de fraude (carte bloquée, double gare) | `toll_alert` |
| `toll-recharges` | Recharges de cartes | `toll_recharge` |
| `toll-gares` | Gares et kilomètres | `toll_station` |
| `toll-tarifs` | Tarifs par catégorie | `toll_tariff` |
| `toll-caisses` | Caisses par gare | `toll_cash` |
| `toll-logs-AAAA.MM.JJ` | Logs des services, classés INFO / WARN / ERROR | Docker |

## 4. Tableaux de bord Kibana

Deux dashboards sont créés par `scripts/kibana_setup.py` :

**Péage - Vue d'ensemble**

- quatre listes de filtrage en haut du dashboard : **Gare / ville**,
  **Titulaire (client)**, **Carte / badge** et **Etat du passage**. Une
  sélection filtre immédiatement tous les graphiques ; le bouton **Clear**
  réinitialise le filtre ; plusieurs valeurs peuvent être choisies ;
- passages par gare ;
- répartition acceptés / rejetés ;
- montant encaissé (recalculé selon les filtres) ;
- alertes par type ;
- tableau **Titulaires - montants payés** : nombre de passages acceptés et
  montant total par client, trié du plus élevé au plus faible.

**Péage - Supervision des logs**

- logs par niveau ;
- logs par service.

Exemple d'utilisation : choisir **Gare / ville = Tunis**, puis
**Titulaire (client) = Client 22** pour voir uniquement les passages de ce
client à Tunis ; le montant encaissé et le tableau se recalculent.

## 5. Démarrage

La pile est séparée des autres services pour ne pas alourdir le lancement
quotidien. Elle utilise le même réseau Docker que Kafka, Spark et Odoo.

```powershell
docker compose -f docker-compose.elk.yaml up -d --wait --wait-timeout 600
```

Puis créer les vues et dashboards :

```powershell
python scripts/kibana_setup.py
```

Depuis VS Code : tâches `ELK: démarrer Elasticsearch/Kibana` puis
`ELK: initialiser Kibana`.

## 6. Accès

| Interface | Adresse |
|---|---|
| Kibana | http://localhost:5601 |
| Dashboards | http://localhost:5601/app/dashboards |
| Elasticsearch | http://localhost:9200 |

## 7. Vérifications utiles

Compter les documents indexés :

```powershell
curl.exe -s "http://localhost:9200/toll-passages/_count"
```

Lister les index :

```powershell
curl.exe -s "http://localhost:9200/_cat/indices/toll-*?v"
```

Suivre Logstash :

```powershell
docker logs -f elk-toll-logstash-1
```

Suivre Filebeat :

```powershell
docker logs -f elk-toll-filebeat-1
```

## 8. Requêtes d'exemple

Nombre de passages par gare :

```json
POST /toll-passages/_search
{
  "size": 0,
  "aggs": {
    "par_gare": { "terms": { "field": "gare.keyword" } }
  }
}
```

Taux de rejet :

```json
POST /toll-passages/_search
{
  "size": 0,
  "aggs": {
    "etats": { "terms": { "field": "etat.keyword" } }
  }
}
```

Alertes par type :

```json
POST /toll-alertes/_search
{
  "size": 0,
  "aggs": {
    "types": { "terms": { "field": "type_alerte.keyword" } }
  }
}
```

## 9. Ressources

| Conteneur | Mémoire |
|---|---|
| Elasticsearch | 512 Mo de tas Java |
| Kibana | environ 500 Mo |
| Logstash | 256 Mo de tas Java |
| Filebeat | environ 100 Mo |

Total : environ 2,5 Go. Sur une machine à 16 Go avec 8 Go alloués à Docker,
la pile tient, mais il vaut mieux ne pas lancer un test de charge Spark en même
temps.

## 10. Arrêt

```powershell
docker compose -f docker-compose.elk.yaml stop
```

Les index sont conservés dans le volume `elk-toll_es-data`. Ne pas utiliser
`down -v`, qui supprimerait les données indexées.

## 11. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| Kibana affiche « Kibana server is not ready yet » | Elasticsearch démarre encore | Attendre 1 à 2 minutes |
| Elasticsearch redémarre en boucle | mémoire insuffisante | Vérifier `docker stats`, réduire les autres services |
| Aucun document dans `toll-*` | Logstash n'atteint pas `db:5432` | `docker logs elk-toll-logstash-1` |
| Index de logs vide | Filebeat ne voit pas les conteneurs | Vérifier le montage de `/var/run/docker.sock` |
| Champ `gare.keyword` absent | index créé avant le mapping | Supprimer l'index et relancer Logstash |

## 12. Ce que cela apporte au projet

- Les données Odoo deviennent interrogeables et visualisables sans requête SQL.
- Le jury peut vérifier le trafic, les rejets et les fraudes sur des dashboards.
- Les logs du consumer, de Spark et d'Odoo sont centralisés et cherchables.
- La base Odoo reste la source de vérité : Elasticsearch n'est qu'une copie
  d'analyse, en lecture seule.
