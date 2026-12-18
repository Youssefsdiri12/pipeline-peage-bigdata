from odoo import fields, models


class TollStation(models.Model):
    _name = "toll.station"
    _description = "Gare de péage"
    _order = "km"

    name = fields.Char("Gare", required=True)
    km = fields.Integer("Position (km)", help="Position sur l'autoroute, utile pour la détection de fraude")
    passage_ids = fields.One2many("toll.passage", "station_id", string="Passages")

    _sql_constraints = [("name_uniq", "unique(name)", "Cette gare existe déjà.")]
