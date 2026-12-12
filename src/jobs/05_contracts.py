"""Verifica cada produto ouro contra o seu contrato e falha o job se algo quebrar.

Checagens: esquema (colunas e tipos), chave única, colunas obrigatórias sem nulo e
atualização dentro do prazo combinado.
"""

from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import from_args
from lakehouse.contracts import load_contracts, schema_violations
from lakehouse.ops import now, record_contract_results

cfg = from_args()
spark = SparkSession.builder.getOrCreate()
checked_at = now()
results: list[tuple] = []


def check(product, name: str, ok: bool, detail: str = "") -> None:
    results.append((checked_at, product.dominio, product.nome, name, ok, detail))
    print(f"[{'OK' if ok else 'FALHOU'}] {product.dominio}.{product.nome} {name} {detail}")


for product in load_contracts():
    table = f"{cfg.gold(product.dominio)}.{product.nome}"
    if not spark.catalog.tableExists(table):
        check(product, "existe", False, "tabela não encontrada")
        continue
    df = spark.table(table)

    problems = schema_violations(
        product, [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    )
    check(product, "esquema", not problems, "; ".join(problems))

    duplicated = df.groupBy(*product.chave).count().filter("count > 1").count()
    check(product, "chave_unica", duplicated == 0, f"{duplicated} chaves repetidas")

    nulls = (
        df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in product.not_null_columns])
        .first()
        .asDict()
    )
    bad = {c: n for c, n in nulls.items() if n}
    check(product, "sem_nulos", not bad, str(bad) if bad else "")

    updated = df.agg(F.max("_atualizado_em")).first()[0]
    fresh = updated is not None and checked_at - updated <= timedelta(
        hours=product.atualizacao_max_horas
    )
    check(product, "atualizacao", fresh, f"última: {updated}")

record_contract_results(spark, cfg, results)
failures = [r for r in results if not r[4]]
if failures:
    raise RuntimeError(f"{len(failures)} verificações de contrato falharam")
print("todos os contratos ok")
