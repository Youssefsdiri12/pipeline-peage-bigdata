"""Exporte les tables du module de péage vers un classeur Excel.

Le script interroge la base PostgreSQL du conteneur `odoo-toll-db-1`, écrit
chaque table en CSV puis construit `exports/PEAGE_Odoo.xlsx`, un classeur avec
une feuille par table. À lancer depuis la racine du projet :

    python scripts/export_excel.py
"""

import csv
import re
import subprocess
import sys
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

CONTAINER = "odoo-toll-db-1"
DB = "toll"
ROOT = Path(__file__).resolve().parent.parent
CSV_DIR = ROOT / "exports" / "csv"
XLSX = ROOT / "exports" / "PEAGE_Odoo.xlsx"

SHEETS = {
    "Passages": """
        SELECT p.id, p.passage_id, s.name AS gare, p.lane AS voie,
               p.passage_type AS type, c.name AS carte, p.category AS categorie,
               p.amount AS montant, p.state AS etat,
               p.reject_reason AS motif_rejet, p.timestamp AS horodatage
        FROM toll_passage p
        LEFT JOIN toll_station s ON s.id = p.station_id
        LEFT JOIN toll_card c ON c.id = p.card_id
        ORDER BY p.id
    """,
    "Cartes": """
        SELECT id, name AS badge, holder AS titulaire, state AS etat,
               balance AS solde, create_date AS creation
        FROM toll_card ORDER BY id
    """,
    "Alertes": """
        SELECT id, card_number AS carte, alert_type AS type, message,
               detected_at AS detectee_le
        FROM toll_alert ORDER BY id
    """,
    "Recharges": """
        SELECT r.id, c.name AS carte, r.amount AS montant,
               r.date AS date_recharge
        FROM toll_recharge r
        LEFT JOIN toll_card c ON c.id = r.card_id
        ORDER BY r.id
    """,
    "Gares": "SELECT id, name AS gare, km FROM toll_station ORDER BY id",
    "Tarifs": "SELECT id, category AS categorie, price AS prix FROM toll_tariff ORDER BY category",
    "Caisses": """
        SELECT c.id, s.name AS gare
        FROM toll_cash c
        LEFT JOIN toll_station s ON s.id = c.station_id
        ORDER BY c.id
    """,
}


def run(*args):
    result = subprocess.run(args, capture_output=True, text=True, encoding="utf-8")
    if result.returncode != 0:
        raise SystemExit("Erreur : %s" % (result.stderr or result.stdout).strip())
    return result.stdout


def export_csv(name, query):
    remote = "/tmp/export_%s.csv" % name.lower()
    sql = "\\copy (%s) TO '%s' WITH CSV HEADER" % (" ".join(query.split()), remote)
    run("docker", "exec", CONTAINER, "psql", "-U", "odoo", "-d", DB, "-c", sql)
    local = CSV_DIR / ("%s.csv" % name.lower())
    run("docker", "cp", "%s:%s" % (CONTAINER, remote), str(local))
    run("docker", "exec", CONTAINER, "rm", "-f", remote)
    return local


INTEGER = re.compile(r"^-?\d+$")
DECIMAL = re.compile(r"^-?\d+\.\d+$")


def convert(value):
    """Transforme les nombres en types Excel pour permettre les calculs."""
    if value is None or value == "":
        return None if value == "" else value
    if INTEGER.match(value):
        return int(value)
    if DECIMAL.match(value):
        return float(value)
    return value


def style_sheet(ws):
    header = ws[1]
    fill = PatternFill("solid", fgColor="1F4E78")
    for cell in header:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = fill
        cell.alignment = Alignment(horizontal="center", vertical="center")
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    for column in ws.columns:
        width = max(len(str(cell.value or "")) for cell in column)
        ws.column_dimensions[get_column_letter(column[0].column)].width = min(width + 3, 45)


def main():
    CSV_DIR.mkdir(parents=True, exist_ok=True)
    workbook = Workbook()
    workbook.remove(workbook.active)

    for name, query in SHEETS.items():
        path = export_csv(name, query)
        with path.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.reader(handle))
        sheet = workbook.create_sheet(name)
        for row in rows:
            sheet.append([convert(cell) for cell in row])
        style_sheet(sheet)
        print("%-10s %4d lignes" % (name, max(len(rows) - 1, 0)))

    workbook.save(XLSX)
    print("\nClasseur écrit : %s" % XLSX)


if __name__ == "__main__":
    sys.exit(main())
