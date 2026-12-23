"""Regles de qualite des donnees (QR-01 a QR-08).

Module pur (aucune ecriture, aucune dependance au stockage) : il prend un DataFrame
et ajoute deux colonnes, ce qui le rend facile a tester.

    failed_rules : tableau des identifiants de regles en echec, ex. ["QR-03", "QR-06"]
    is_valid     : vrai si aucune regle n'a echoue

Colonnes attendues en entree : les champs de la commande, plus
    event_time_raw : date telle que recue (texte)
    event_time     : date convertie en timestamp (null si la conversion echoue)
    parse_ok       : faux si le JSON n'a pas pu etre lu

Convention Spark importante : une condition dont la valeur est NULL n'est PAS vraie.
Une valeur absente ne declenche donc que QR-01 (completude) et pas les regles de validite,
ce qui evite de compter plusieurs fois la meme anomalie.
"""
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REQUIRED_FIELDS = [
    "event_id", "order_id", "customer_id", "product_id", "quantity", "unit_price",
    "amount", "currency", "payment_method", "city", "event_time",
]
ALLOWED_CURRENCIES = ["XOF"]
ALLOWED_PAYMENT_METHODS = ["wave", "orange_money", "carte", "cash_livraison"]
MAX_QUANTITY = 100
FUTURE_TOLERANCE = "5 minutes"

# Regles evaluees ligne par ligne (QR-05, l'unicite, est geree au moment de l'ecriture : MERGE)
RULES = {
    "QR-01": "Completude : champs obligatoires non nuls",
    "QR-02": "Conformite : JSON lisible et date au bon format",
    "QR-03": "Validite : montant > 0 et quantite entre 1 et 100",
    "QR-04": "Validite : devise autorisee (XOF)",
    "QR-06": "Coherence : montant = quantite x prix unitaire",
    "QR-07": "Fraicheur : date d'evenement non situee dans le futur",
    "QR-08": "Referentiel : moyen de paiement autorise",
}
DUPLICATE_RULE = ("QR-05", "Unicite : event_id deja present (doublon ecarte)")


def failure_conditions() -> dict:
    """Pour chaque regle, une condition Spark qui vaut VRAI quand la ligne ECHOUE."""
    c = F.col
    return {
        "QR-01": reduce(lambda a, b: a | b, [c(f).isNull() for f in REQUIRED_FIELDS]),
        "QR-02": (~c("parse_ok")) | (c("event_time_raw").isNotNull() & c("event_time").isNull()),
        "QR-03": (c("amount") <= 0) | (c("quantity") < 1) | (c("quantity") > MAX_QUANTITY),
        "QR-04": ~c("currency").isin(ALLOWED_CURRENCIES),
        "QR-06": c("amount") != (c("quantity") * c("unit_price")),
        "QR-07": c("event_time") > (F.current_timestamp() + F.expr(f"INTERVAL {FUTURE_TOLERANCE}")),
        "QR-08": ~c("payment_method").isin(ALLOWED_PAYMENT_METHODS),
    }


def add_quality_flags(df: DataFrame) -> DataFrame:
    """Ajoute `failed_rules` (liste des regles en echec) et `is_valid`."""
    # when(cond, id) vaut id si la regle echoue, NULL sinon ; on retire ensuite les NULL
    flags = [F.when(cond, F.lit(rule_id)) for rule_id, cond in failure_conditions().items()]
    failed = F.filter(F.array(*flags), lambda x: x.isNotNull())
    return df.withColumn("failed_rules", failed).withColumn("is_valid", F.size("failed_rules") == 0)
