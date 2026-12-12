"""Ouro: monta os produtos de dados de cada domínio e documenta com base no contrato.

Os volumes são pequenos, então cada tabela ouro é recalculada inteira a cada execução
(mais simples e sempre consistente com a prata).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import transforms as t
from lakehouse.config import from_args
from lakehouse.contracts import load_contracts
from lakehouse.ops import record_metrics

cfg = from_args()
spark = SparkSession.builder.getOrCreate()


def silver(name: str):
    return spark.table(f"{cfg.silver}.{name}")


orders, items, customers = silver("orders"), silver("order_items"), silver("customers")
products, payments, reviews = silver("products"), silver("payments"), silver("reviews")
entregas = t.logistica_entregas(orders, customers)

# Data de referência do RFM = último pedido da base (os dados são simulados).
ref_date = orders.agg(F.max(F.to_date("order_purchase_timestamp"))).first()[0]

builders = {
    ("vendas", "receita_diaria"): lambda: t.vendas_receita_diaria(
        orders, items, customers, products
    ),
    ("vendas", "desempenho_vendedores"): lambda: t.vendas_desempenho_vendedores(
        orders, items, reviews
    ),
    ("logistica", "entregas"): lambda: entregas,
    ("logistica", "sla_por_uf"): lambda: t.logistica_sla_por_uf(entregas),
    ("clientes", "rfm"): lambda: t.clientes_rfm(orders, payments, customers, str(ref_date)),
    ("clientes", "satisfacao"): lambda: t.clientes_satisfacao(orders, reviews, customers),
}


def sql_text(value: str) -> str:
    return value.replace("'", "\\'")


for product in load_contracts():
    table = f"{cfg.gold(product.dominio)}.{product.nome}"
    df = builders[(product.dominio, product.nome)]().withColumn(
        "_atualizado_em", F.current_timestamp()
    )
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

    # Dado como produto: a descrição do contrato vira documentação no próprio catálogo.
    spark.sql(
        f"COMMENT ON TABLE {table} IS "
        f"'{sql_text(product.descricao)} Dono: {sql_text(product.dono)}.'"
    )
    for column in product.colunas:
        spark.sql(
            f"ALTER TABLE {table} ALTER COLUMN {column.nome} COMMENT '{sql_text(column.descricao)}'"
        )

    rows = spark.table(table).count()
    record_metrics(spark, cfg, "gold", f"{product.dominio}.{product.nome}", rows, rows, 0)
    print(f"{table}: {rows} linhas")
