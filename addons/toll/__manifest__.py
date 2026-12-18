{
    "name": "Péage (toll)",
    "version": "17.0.1.0.0",
    "summary": "Passages de télépéage, cartes, caisses, recharges et alertes de fraude",
    "category": "Services",
    "license": "LGPL-3",
    "depends": ["base"],
    "data": [
        "security/toll_security.xml",
        "security/ir.model.access.csv",
        "data/toll_data.xml",
        "views/toll_views.xml",
        "views/toll_menus.xml",
    ],
    "application": True,
    "installable": True,
}
