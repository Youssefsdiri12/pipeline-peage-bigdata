from odoo import api, fields, models
from odoo.exceptions import ValidationError


class TollRecharge(models.Model):
    _name = "toll.recharge"
    _description = "Recharge de carte"
    _order = "date desc"

    card_id = fields.Many2one("toll.card", string="Carte", required=True, ondelete="cascade")
    amount = fields.Float("Montant (DT)", required=True)
    date = fields.Datetime(default=fields.Datetime.now)

    @api.constrains("amount")
    def _check_amount(self):
        for rec in self:
            if rec.amount <= 0:
                raise ValidationError("Le montant d'une recharge doit être positif.")

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        for rec in records:
            rec.card_id.balance += rec.amount
        return records
