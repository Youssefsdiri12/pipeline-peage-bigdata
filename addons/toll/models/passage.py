from odoo import api, fields, models


class TollPassage(models.Model):
    _name = "toll.passage"
    _description = "Passage de péage"
    _order = "timestamp desc"

    passage_id = fields.Char("Identifiant du passage", required=True, index=True, copy=False,
                             help="UUID envoyé par la voie : garantit l'absence de doublons")
    station_id = fields.Many2one("toll.station", string="Gare", required=True)
    lane = fields.Char("Voie")
    passage_type = fields.Selection([("telepeage", "Télépéage"), ("cabine", "Cabine (espèces)")], required=True)
    card_id = fields.Many2one("toll.card", string="Carte")
    category = fields.Selection(
        [("1", "1 - Voiture"), ("2", "2 - Minibus"), ("3", "3 - Camion"), ("4", "4 - Poids lourd")],
        required=True,
    )
    amount = fields.Float("Montant (DT)")
    timestamp = fields.Datetime("Date et heure", required=True, default=fields.Datetime.now)
    hour = fields.Integer("Heure", compute="_compute_hour", store=True)
    state = fields.Selection([("accepted", "Accepté"), ("rejected", "Rejeté")], default="accepted", required=True)
    reject_reason = fields.Char("Motif du rejet")

    _sql_constraints = [("passage_id_uniq", "unique(passage_id)", "Ce passage est déjà enregistré.")]

    @api.depends("timestamp")
    def _compute_hour(self):
        for rec in self:
            rec.hour = rec.timestamp.hour if rec.timestamp else 0

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        for rec in records:
            if rec.state == "accepted" and rec.passage_type == "telepeage" and rec.card_id:
                rec.card_id.balance -= rec.amount
        return records
