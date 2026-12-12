"""Regras de qualidade declaradas como expressões SQL.

Cada regra é uma condição que **precisa ser verdadeira** para a linha seguir para a
camada prata. Linhas que quebram qualquer regra vão para a quarentena com a lista
de regras violadas, em vez de sumirem em silêncio. Nulos na expressão contam como
violação, para que um campo ausente nunca passe "sem querer".
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    expression: str
    description: str = ""

    def passes(self) -> Column:
        return F.coalesce(F.expr(self.expression), F.lit(False))


RULES: dict[str, list[Rule]] = {
    "customers": [
        Rule("customer_id_not_null", "customer_id IS NOT NULL", "cliente precisa de chave"),
        Rule("state_valid", "length(customer_state) = 2", "UF com duas letras"),
    ],
    "sellers": [
        Rule("seller_id_not_null", "seller_id IS NOT NULL", "vendedor precisa de chave"),
    ],
    "products": [
        Rule("product_id_not_null", "product_id IS NOT NULL", "produto precisa de chave"),
        Rule("weight_positive", "product_weight_g > 0", "peso maior que zero"),
    ],
    "orders": [
        Rule("order_id_not_null", "order_id IS NOT NULL", "pedido precisa de chave"),
        Rule("customer_id_not_null", "customer_id IS NOT NULL", "pedido sem cliente não fecha"),
        Rule(
            "status_known",
            "order_status IN ('approved','shipped','delivered','canceled')",
            "status dentro do domínio conhecido",
        ),
        Rule(
            "delivery_after_purchase",
            "order_delivered_customer_date IS NULL "
            "OR order_delivered_customer_date >= order_purchase_timestamp",
            "não existe entrega antes da compra",
        ),
    ],
    "order_items": [
        Rule(
            "keys_not_null",
            "order_id IS NOT NULL AND product_id IS NOT NULL",
            "item ligado a pedido e produto",
        ),
        Rule("price_positive", "price > 0", "preço maior que zero"),
        Rule("freight_not_negative", "freight_value >= 0", "frete não negativo"),
    ],
    "payments": [
        Rule("order_id_not_null", "order_id IS NOT NULL", "pagamento ligado a pedido"),
        Rule("value_not_negative", "payment_value >= 0", "valor não negativo"),
    ],
    "reviews": [
        Rule("order_id_not_null", "order_id IS NOT NULL", "avaliação ligada a pedido"),
        Rule("score_in_range", "review_score BETWEEN 1 AND 5", "nota de 1 a 5"),
    ],
}


def split_valid_rejected(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Separa linhas válidas das rejeitadas. As rejeitadas ganham `_failed_rules`."""
    failures = F.filter(
        F.array(*[F.when(~rule.passes(), F.lit(rule.name)) for rule in rules]),
        lambda name: name.isNotNull(),
    )
    flagged = df.withColumn("_failed_rules", failures)
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    rejected = flagged.filter(F.size("_failed_rules") > 0)
    return valid, rejected
