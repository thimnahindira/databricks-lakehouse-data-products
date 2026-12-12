"""Roda bronze -> prata -> ouro em memória com Spark local, sem Delta nem Databricks,
e confere que cada produto ouro respeita o contrato."""

import pytest
from pyspark.sql import functions as F

from lakehouse import transforms as t
from lakehouse.config import ENTITIES
from lakehouse.contracts import load_contracts, schema_violations
from lakehouse.generator import EcommerceGenerator
from lakehouse.quality import RULES, split_valid_rejected


def _bronze(spark, rows):
    """Simula a bronze: tudo como texto, como o Auto Loader faz sem inferir tipos."""
    columns = sorted({k for r in rows for k in r})
    data = [tuple(None if r.get(c) is None else str(r[c]) for c in columns) for r in rows]
    schema = ", ".join(f"{c} string" for c in columns)
    return spark.createDataFrame(data, schema).withColumn("_ingested_at", F.current_timestamp())


@pytest.fixture(scope="module")
def silver(spark):
    gen = EcommerceGenerator(orders_per_batch=150)
    batches = [gen.generate(n) for n in range(3)]
    tables, rejected = {}, {}
    for entity in ENTITIES:
        rows = [r for b in batches for r in b.records[entity]]
        typed = t.cast_to_silver(_bronze(spark, rows), entity)
        valid, bad = split_valid_rejected(typed, RULES[entity])
        tables[entity] = t.latest_per_key(valid, entity).cache()
        rejected[entity] = bad.count()
    return tables, rejected


def test_quality_catches_injected_defects(silver):
    _, rejected = silver
    assert rejected["orders"] > 0
    assert rejected["order_items"] > 0


def test_silver_keys_are_unique(silver):
    tables, _ = silver
    for entity, df in tables.items():
        keys = t.KEYS[entity]
        assert df.count() == df.select(*keys).distinct().count(), entity


def test_orders_keep_latest_status(silver):
    tables, _ = silver
    statuses = {r.order_status for r in tables["orders"].select("order_status").collect()}
    assert "delivered" in statuses


def test_gold_matches_contracts(silver):
    s, _ = silver
    entregas = t.logistica_entregas(s["orders"], s["customers"])
    gold = {
        "receita_diaria": t.vendas_receita_diaria(
            s["orders"], s["order_items"], s["customers"], s["products"]
        ),
        "desempenho_vendedores": t.vendas_desempenho_vendedores(
            s["orders"], s["order_items"], s["reviews"]
        ),
        "entregas": entregas,
        "sla_por_uf": t.logistica_sla_por_uf(entregas),
        "rfm": t.clientes_rfm(s["orders"], s["payments"], s["customers"], "2026-01-03"),
        "satisfacao": t.clientes_satisfacao(s["orders"], s["reviews"], s["customers"]),
    }
    for product in load_contracts():
        df = gold[product.nome]
        actual = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        assert schema_violations(product, actual) == [], product.nome
        assert df.count() > 0, product.nome
        assert df.count() == df.select(*product.chave).distinct().count(), product.nome
        for column in product.not_null_columns:
            assert df.filter(F.col(column).isNull()).count() == 0, (product.nome, column)
