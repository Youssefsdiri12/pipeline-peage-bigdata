"""Cree les vues de donnees et les tableaux de bord Kibana du projet.

A lancer apres le demarrage de la pile ELK :

    python scripts/kibana_setup.py

Le script attend Kibana, cree quatre vues (`toll-*`, `toll-passages`,
`toll-alertes`, `toll-logs-*`), sept visualisations et deux tableaux de bord.
Le tableau de bord principal contient des controles pour filtrer par gare,
titulaire, carte et etat du passage.
Il est idempotent : relance-le pour mettre a jour les objets existants.
"""

import json
import sys
import time
import urllib.error
import urllib.request

KIBANA = "http://localhost:5601"
VERSION = "8.15.3"

VIEWS = {
    "toll-all": ("toll-*", "Peage - toutes les donnees"),
    "toll-passages": ("toll-passages", "Peage - passages"),
    "toll-alertes": ("toll-alertes", "Peage - alertes"),
    "toll-logs": ("toll-logs-*", "Peage - logs des services"),
}


def call(method, path, body=None, timeout=30):
    data = None
    headers = {"kbn-xsrf": "true"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(KIBANA + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return response.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8")
        return error.code, (json.loads(raw) if raw else {})


def wait_kibana():
    for _ in range(60):
        try:
            status, _ = call("GET", "/api/status", timeout=5)
            if status == 200:
                return
        except OSError:
            pass
        time.sleep(5)
    raise SystemExit("Kibana ne repond pas sur %s" % KIBANA)


def ensure(kind, obj_id, payload):
    status, _ = call("GET", "/api/saved_objects/%s/%s" % (kind, obj_id))
    if status == 200:
        status, body = call("PUT", "/api/saved_objects/%s/%s" % (kind, obj_id), payload)
    else:
        status, body = call("POST", "/api/saved_objects/%s/%s" % (kind, obj_id), payload)
    if status not in (200, 201):
        raise SystemExit("Echec %s/%s : %s %s" % (kind, obj_id, status, body))


def search_source(index_id, query=""):
    return json.dumps({
        "query": {"query": query, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    })


def pie(title, index_id, field, donut=True, size=10):
    vis_state = {
        "title": title,
        "type": "pie",
        "params": {
            "type": "pie",
            "addTooltip": True,
            "addLegend": True,
            "legendPosition": "right",
            "isDonut": donut,
            "labels": {"show": True, "values": True, "last_level": True, "truncate": 100},
        },
        "aggs": [
            {"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}},
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "schema": "segment",
                "params": {
                    "field": field,
                    "orderBy": "1",
                    "order": "desc",
                    "size": size,
                    "otherBucket": False,
                    "otherBucketLabel": "Autres",
                    "missingBucket": False,
                    "missingBucketLabel": "Manquant",
                },
            },
        ],
    }
    return vis_state, index_id


def histogram(title, index_id, field="@timestamp", interval="auto"):
    vis_state = {
        "title": title,
        "type": "histogram",
        "params": {
            "type": "histogram",
            "addTooltip": True,
            "addLegend": False,
            "legendPosition": "right",
            "addTimeMarker": False,
            "categoryAxes": [{
                "id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                "style": {}, "scale": {"type": "linear"},
                "labels": {"show": True, "filter": True, "rotate": 0, "truncate": 100}, "title": {},
            }],
            "valueAxes": [{
                "id": "ValueAxis-1", "name": "Passages", "type": "value", "position": "left",
                "show": True, "style": {}, "scale": {"type": "linear", "mode": "normal"},
                "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                "title": {"text": "Passages"},
            }],
            "seriesParams": [{
                "show": True, "type": "histogram", "mode": "stacked", "dataLabel": "Passages",
                "valueAxis": "ValueAxis-1", "drawLinesBetweenPoints": True, "lineWidth": 2,
                "showCircles": True,
            }],
            "grid": {"categoryLines": False},
            "times": [],
        },
        "aggs": [
            {"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}},
            {
                "id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
                "params": {
                    "field": field,
                    "timeRange": {"from": "now-7d", "to": "now"},
                    "useNormalizedEsInterval": True,
                    "interval": interval,
                    "drop_partials": False,
                    "min_doc_count": 1,
                    "extended_bounds": {},
                },
            },
        ],
    }
    return vis_state, index_id


def metric(title, index_id, agg="count", field=None):
    params = {"customLabel": title}
    if field:
        params["field"] = field
    vis_state = {
        "title": title,
        "type": "metric",
        "params": {
            "addTooltip": True,
            "addLegend": False,
            "type": "metric",
            "metric": {
                "percentageMode": False,
                "useRanges": False,
                "colorSchema": "Green to Red",
                "metricColorMode": "None",
                "colorsRange": [{"from": 0, "to": 1000000}],
                "labels": {"show": True},
                "invertColors": False,
                "style": {
                    "bgFill": "#000",
                    "bgColor": False,
                    "labelColor": False,
                    "subText": "",
                    "fontSize": 60,
                },
            },
        },
        "aggs": [{"id": "1", "enabled": True, "type": agg, "schema": "metric", "params": params}],
    }
    return vis_state, index_id


def table(title, bucket_field, metric_field="montant", size=10):
    """Tableau : une ligne par valeur du champ, avec montant et nombre."""
    vis_state = {
        "title": title,
        "type": "table",
        "params": {
            "perPage": 10,
            "showPartialRows": False,
            "showMetricsAtAllLevels": False,
            "sort": {"columnIndex": 2, "direction": "desc"},
            "showTotal": False,
            "totalFunc": "sum",
            "percentageCol": "",
        },
        "aggs": [
            {
                "id": "1", "enabled": True, "type": "count", "schema": "metric",
                "params": {"customLabel": "Passages"},
            },
            {
                "id": "2", "enabled": True, "type": "sum", "schema": "metric",
                "params": {"field": metric_field, "customLabel": "Montant (DT)"},
            },
            {
                "id": "3", "enabled": True, "type": "terms", "schema": "bucket",
                "params": {
                    "field": bucket_field,
                    "customLabel": "Titulaire (client)",
                    "orderBy": "2",
                    "order": "desc",
                    "size": size,
                    "otherBucket": False,
                    "otherBucketLabel": "Autres",
                    "missingBucket": False,
                    "missingBucketLabel": "Manquant",
                },
            },
        ],
    }
    return vis_state, "toll-passages"


# Controles du tableau de bord : identifiants fixes pour rester idempotent.
CONTROLS = [
    ("11111111-1111-4111-8111-111111111111", "gare.keyword", "Gare / ville"),
    ("22222222-2222-4222-8222-222222222222", "titulaire.keyword", "Titulaire (client)"),
    ("33333333-3333-4333-8333-333333333333", "carte.keyword", "Carte / badge"),
    ("44444444-4444-4444-8444-444444444444", "etat.keyword", "Etat du passage"),
]


def build_controls(data_view_id="toll-passages"):
    """Groupe de listes deroulantes qui filtre tous les panneaux du dashboard."""
    panels = {}
    references = []
    for order, (control_id, field, title) in enumerate(CONTROLS):
        panels[control_id] = {
            "type": "optionsListControl",
            "order": order,
            "grow": True,
            "width": "medium",
            "explicitInput": {
                "id": control_id,
                "fieldName": field,
                "title": title,
                "grow": True,
                "width": "medium",
                "searchTechnique": "prefix",
                "enhancements": {},
            },
        }
        references.append({
            "id": data_view_id,
            "name": "controlGroup_%s:optionsListDataView" % control_id,
            "type": "index-pattern",
        })
    control_input = {
        "controlStyle": "oneLine",
        "chainingSystem": "HIERARCHICAL",
        "showApplySelections": False,
        "panelsJSON": json.dumps(panels, ensure_ascii=False),
        "ignoreParentSettingsJSON": json.dumps({
            "ignoreFilters": False,
            "ignoreQuery": False,
            "ignoreTimerange": False,
            "ignoreValidations": False,
        }),
    }
    return control_input, references


VISUALS = {
    "toll-v-passages-gare": ("Passages par gare", pie("Passages par gare", "toll-passages", "gare.keyword")),
    "toll-v-passages-etat": ("Repartition acceptes / rejetes", pie("Repartition acceptes / rejetes", "toll-passages", "etat.keyword", donut=False)),
    "toll-v-alertes-type": ("Alertes par type", pie("Alertes par type", "toll-alertes", "type_alerte.keyword", donut=False)),
    "toll-v-logs-niveau": ("Logs par niveau", pie("Logs par niveau", "toll-logs", "niveau.keyword", donut=False)),
    "toll-v-logs-service": ("Logs par service", pie("Logs par service", "toll-logs", "service.keyword", donut=False)),
    "toll-v-montant": ("Montant encaisse", metric("Montant encaisse (DT)", "toll-passages", agg="sum", field="montant")),
}


def build_dashboard(title, description, panels, controls=False):
    entries = []
    references = []
    for index, (vis_id, x, y, w, h) in enumerate(panels):
        entries.append({
            "version": VERSION,
            "type": "visualization",
            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(index)},
            "panelIndex": str(index),
            "embeddableConfig": {"enhancements": {}},
            "panelRefName": "panel_%d" % index,
        })
        references.append({"id": vis_id, "name": "panel_%d" % index, "type": "visualization"})
    attributes = {
        "title": title,
        "hits": 0,
        "description": description,
        "panelsJSON": json.dumps(entries),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
        "version": 1,
        "timeRestore": True,
        "timeFrom": "now-30d",
        "timeTo": "now",
        "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({
                "query": {"query": "", "language": "kuery"},
                "filter": [],
            })
        },
    }
    if controls:
        control_input, control_refs = build_controls()
        attributes["controlGroupInput"] = control_input
        references.extend(control_refs)
    return {"attributes": attributes, "references": references}


def main():
    wait_kibana()
    for view_id, (title, name) in VIEWS.items():
        ensure("index-pattern", view_id, {
            "attributes": {"title": title, "name": name, "timeFieldName": "@timestamp"},
            "references": [],
        })
        print("Vue       %-16s %s" % (view_id, title))

    for vis_id, (title, (vis_state, index_id)) in VISUALS.items():
        ensure("visualization", vis_id, {
            "attributes": {
                "title": title,
                "visState": json.dumps(vis_state, ensure_ascii=False),
                "uiStateJSON": "{}",
                "description": "",
                "kibanaSavedObjectMeta": {"searchSourceJSON": search_source(index_id)},
            },
            "references": [{
                "id": index_id,
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
            }],
        })
        print("Graphique %-16s %s" % (vis_id, title))

    # Tableau des titulaires : uniquement les passages acceptes (donc payes).
    table_title = "Titulaires - montants payes"
    table_state, table_index = table(table_title, "titulaire.keyword")
    ensure("visualization", "toll-v-titulaires", {
        "attributes": {
            "title": table_title,
            "visState": json.dumps(table_state, ensure_ascii=False),
            "uiStateJSON": "{}",
            "description": "",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": search_source(table_index, "etat:accepted")
            },
        },
        "references": [{
            "id": table_index,
            "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
            "type": "index-pattern",
        }],
    })
    print("Graphique %-16s %s" % ("toll-v-titulaires", table_title))

    dashboards = {
        "toll-dashboard": build_dashboard(
            "Peage - Vue d'ensemble",
            "Trafic, etats des passages, montants et alertes de fraude. "
            "Filtrer par gare, titulaire, carte ou etat.",
            [
                ("toll-v-passages-gare", 0, 0, 24, 15),
                ("toll-v-passages-etat", 24, 0, 24, 15),
                ("toll-v-montant", 0, 15, 16, 12),
                ("toll-v-alertes-type", 16, 15, 32, 12),
                ("toll-v-titulaires", 0, 27, 48, 15),
            ],
            controls=True,
        ),
        "toll-dashboard-logs": build_dashboard(
            "Peage - Supervision des logs",
            "Logs des services Docker, classes par niveau et par service.",
            [
                ("toll-v-logs-niveau", 0, 0, 24, 15),
                ("toll-v-logs-service", 24, 0, 24, 15),
            ],
        ),
    }
    for dash_id, payload in dashboards.items():
        ensure("dashboard", dash_id, payload)
        print("Dashboard %-16s %s" % (dash_id, payload["attributes"]["title"]))

    print("\nKibana prêt : http://localhost:5601/app/dashboards")


if __name__ == "__main__":
    sys.exit(main())
