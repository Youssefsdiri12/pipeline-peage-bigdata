from odoo import fields, models


class TollTariff(models.Model):
    _name = "toll.tariff"
    _description = "Tarif par catégorie de véhicule"
    _order = "category"

    category = fields.Selection(
        [("1", "1 - Voiture"), ("2", "2 - Minibus"), ("3", "3 - Camion"), ("4", "4 - Poids lourd")],
        required=True,
    )
    price = fields.Float("Tarif (DT)", required=True)

    _sql_constraints = [("category_uniq", "unique(category)", "Un seul tarif par catégorie.")]
