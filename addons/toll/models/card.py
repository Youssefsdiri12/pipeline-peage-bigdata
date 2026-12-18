from odoo import fields, models


class TollCard(models.Model):
    _name = "toll.card"
    _description = "Carte de télépéage"

    name = fields.Char("Numéro de carte", required=True, index=True)
    holder = fields.Char("Titulaire")
    balance = fields.Float("Solde (DT)", default=0.0)
    state = fields.Selection([("active", "Active"), ("blocked", "Bloquée")], default="active", required=True)
    passage_ids = fields.One2many("toll.passage", "card_id", string="Passages")
    recharge_ids = fields.One2many("toll.recharge", "card_id", string="Recharges")

    _sql_constraints = [("name_uniq", "unique(name)", "Ce numéro de carte existe déjà.")]

    def action_block(self):
        self.write({"state": "blocked"})

    def action_unblock(self):
        self.write({"state": "active"})
