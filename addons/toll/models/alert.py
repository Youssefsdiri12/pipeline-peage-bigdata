from odoo import fields, models


class TollAlert(models.Model):
    _name = "toll.alert"
    _description = "Alerte de fraude"
    _order = "detected_at desc"

    card_number = fields.Char("Carte", index=True)
    alert_type = fields.Selection(
        [("double_station", "Badge dans deux gares éloignées"),
         ("blocked_card", "Carte bloquée utilisée"),
         ("other", "Autre")],
        required=True, default="other",
    )
    message = fields.Char("Détail")
    detected_at = fields.Datetime("Détectée le", default=fields.Datetime.now)
