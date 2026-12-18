from odoo import api, fields, models


class TollCash(models.Model):
    _name = "toll.cash"
    _description = "Caisse espèces d'une gare"

    name = fields.Char(compute="_compute_name")
    station_id = fields.Many2one("toll.station", string="Gare", required=True)
    total = fields.Float("Recettes espèces (DT)", compute="_compute_total")

    _sql_constraints = [("station_uniq", "unique(station_id)", "Une seule caisse par gare.")]

    @api.depends("station_id")
    def _compute_name(self):
        for rec in self:
            rec.name = "Caisse %s" % (rec.station_id.name or "")

    @api.depends(
        "station_id.passage_ids.amount",
        "station_id.passage_ids.passage_type",
        "station_id.passage_ids.state",
    )
    def _compute_total(self):
        for rec in self:
            passages = self.env["toll.passage"].search([
                ("station_id", "=", rec.station_id.id),
                ("passage_type", "=", "cabine"),
                ("state", "=", "accepted"),
            ])
            rec.total = sum(passages.mapped("amount"))
