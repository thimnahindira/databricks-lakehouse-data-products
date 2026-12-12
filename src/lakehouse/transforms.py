"""Transformações puras (DataFrame entra, DataFrame sai).

Ficam separadas dos jobs para poderem ser testadas com Spark local, sem Databricks.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TS = "yyyy-MM-dd HH:mm:ss"

# Chave de negócio de cada entidade na camada prata.
KEYS: dict[str, list[str]] = {
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"],
    "reviews": ["review_id"],
}

# Tipos da camada prata. A bronze guarda tudo como texto, do jeito que chegou.
SCHEMAS: dict[str, dict[str, str]] = {
    "customers": {
        "customer_id": "string",
        "customer_unique_id": "string",
        "customer_zip_code_prefix": "string",
        "customer_city": "string",
        "customer_state": "string",
    },
    "sellers": {
        "seller_id": "string",
        "seller_zip_code_prefix": "string",
        "seller_city": "string",
        "seller_state": "string",
    },
    "products": {
        "product_id": "string",
        "product_category_name": "string",
        "product_weight_g": "int",
        "list_price": "decimal(12,2)",
    },
    "orders": {
        "order_id": "string",
        "customer_id": "string",
        "order_status": "string",
        "order_purchase_timestamp": "timestamp",
        "order_approved_at": "timestamp",
        "order_delivered_carrier_date": "timestamp",
        "order_delivered_customer_date": "timestamp",
        "order_estimated_delivery_date": "timestamp",
        "updated_at": "timestamp",
    },
    "order_items": {
        "order_id": "string",
        "order_item_id": "int",
        "product_id": "string",
        "seller_id": "string",
        "price": "decimal(12,2)",
        "freight_value": "decimal(12,2)",
    },
    "payments": {
        "order_id": "string",
        "payment_sequential": "int",
        "payment_type": "string",
        "payment_installments": "int",
        "payment_value": "decimal(12,2)",
    },
    "reviews": {
        "review_id": "string",
        "order_id": "string",
        "review_score": "int",
        "review_creation_date": "timestamp",
    },
}


def cast_to_silver(df: DataFrame, entity: str) -> DataFrame:
    """Aplica os tipos da prata e mantém as colunas técnicas de ingestão."""
    columns = []
    for name, dtype in SCHEMAS[entity].items():
        col = F.col(name)
        if dtype == "timestamp":
            columns.append(F.to_timestamp(col, TS).alias(name))
        else:
            columns.append(col.cast(dtype).alias(name))
    extra = [c for c in ("_ingested_at", "_source_file") if c in df.columns]
    return df.select(*columns, *extra)


def latest_per_key(df: DataFrame, entity: str) -> DataFrame:
    """Fica com a versão mais recente de cada chave (remove duplicatas e versões velhas)."""
    order_cols = [
        F.col(c).desc_nulls_last() for c in ("updated_at", "_ingested_at") if c in df.columns
    ]
    if not order_cols:
        return df.dropDuplicates(KEYS[entity])
    window = Window.partitionBy(*KEYS[entity]).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


# ------------------------------------------------------------------ ouro: vendas
def vendas_receita_diaria(
    orders: DataFrame, items: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    valid_orders = orders.filter(F.col("order_status") != "canceled")
    return (
        items.join(valid_orders, "order_id")
        .join(customers.select("customer_id", "customer_state"), "customer_id")
        .join(products.select("product_id", "product_category_name"), "product_id")
        .groupBy(
            F.to_date("order_purchase_timestamp").alias("data_pedido"),
            F.col("customer_state").alias("uf_cliente"),
            F.col("product_category_name").alias("categoria"),
        )
        .agg(
            F.countDistinct("order_id").alias("pedidos"),
            F.sum("price").cast("decimal(14,2)").alias("receita"),
            F.sum("freight_value").cast("decimal(14,2)").alias("frete"),
        )
        .withColumn("ticket_medio", (F.col("receita") / F.col("pedidos")).cast("decimal(14,2)"))
    )


def vendas_desempenho_vendedores(
    orders: DataFrame, items: DataFrame, reviews: DataFrame
) -> DataFrame:
    valid_orders = orders.filter(F.col("order_status") != "canceled").select("order_id")
    scores = reviews.groupBy("order_id").agg(F.avg("review_score").alias("nota"))
    return (
        items.join(valid_orders, "order_id")
        .join(scores, "order_id", "left")
        .groupBy("seller_id")
        .agg(
            F.countDistinct("order_id").alias("pedidos"),
            F.sum("price").cast("decimal(14,2)").alias("receita"),
            F.round(F.avg("nota"), 2).alias("nota_media"),
        )
    )


# --------------------------------------------------------------- ouro: logística
def logistica_entregas(orders: DataFrame, customers: DataFrame) -> DataFrame:
    delivered = orders.filter(F.col("order_status") == "delivered")
    return delivered.join(customers.select("customer_id", "customer_state"), "customer_id").select(
        "order_id",
        F.col("customer_state").alias("uf_cliente"),
        F.to_date("order_purchase_timestamp").alias("data_pedido"),
        F.round(
            (
                F.unix_timestamp("order_delivered_customer_date")
                - F.unix_timestamp("order_purchase_timestamp")
            )
            / 86400,
            1,
        ).alias("dias_entrega"),
        (F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date")).alias(
            "atrasado"
        ),
    )


def logistica_sla_por_uf(entregas: DataFrame) -> DataFrame:
    return entregas.groupBy("uf_cliente").agg(
        F.count("*").alias("entregas"),
        F.round(F.avg("dias_entrega"), 1).alias("dias_medios"),
        F.round(F.percentile_approx("dias_entrega", 0.9), 1).alias("dias_p90"),
        F.round(F.avg(F.col("atrasado").cast("int")) * 100, 1).alias("pct_atraso"),
    )


# ---------------------------------------------------------------- ouro: clientes
def clientes_rfm(
    orders: DataFrame, payments: DataFrame, customers: DataFrame, reference_date: str | None = None
) -> DataFrame:
    """Recência, frequência e valor por pessoa (customer_unique_id), com segmento simples."""
    ref = F.to_date(F.lit(reference_date)) if reference_date else F.current_date()
    paid = payments.groupBy("order_id").agg(F.sum("payment_value").alias("valor"))
    base = (
        orders.filter(F.col("order_status") != "canceled")
        .join(
            customers.select("customer_id", "customer_unique_id", "customer_state"), "customer_id"
        )
        .join(paid, "order_id", "left")
    )
    rfm = base.groupBy("customer_unique_id", "customer_state").agg(
        F.datediff(ref, F.to_date(F.max("order_purchase_timestamp"))).alias("recencia_dias"),
        F.countDistinct("order_id").alias("frequencia"),
        F.coalesce(F.sum("valor"), F.lit(0)).cast("decimal(14,2)").alias("valor_total"),
    )
    segmento = (
        F.when((F.col("frequencia") >= 2) & (F.col("recencia_dias") <= 30), "fiel")
        .when(F.col("recencia_dias") <= 30, "novo")
        .when(F.col("frequencia") >= 2, "em_risco")
        .otherwise("inativo")
    )
    return rfm.withColumnRenamed("customer_state", "uf_cliente").withColumn("segmento", segmento)


def clientes_satisfacao(orders: DataFrame, reviews: DataFrame, customers: DataFrame) -> DataFrame:
    # Só pedidos com entrega registrada: uma avaliação pode chegar antes da atualização
    # de status do pedido passar pela qualidade, e aí não dá para saber se atrasou.
    delivered = orders.filter(F.col("order_delivered_customer_date").isNotNull())
    return (
        reviews.join(
            delivered.select(
                "order_id",
                "customer_id",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ),
            "order_id",
        )
        .join(customers.select("customer_id", "customer_state"), "customer_id")
        .withColumn(
            "atrasado",
            F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
        )
        .groupBy(F.col("customer_state").alias("uf_cliente"), "atrasado")
        .agg(
            F.count("*").alias("avaliacoes"),
            F.round(F.avg("review_score"), 2).alias("nota_media"),
            F.round(F.avg((F.col("review_score") <= 2).cast("int")) * 100, 1).alias(
                "pct_detratores"
            ),
        )
    )
