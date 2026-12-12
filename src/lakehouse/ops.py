"""Tabelas operacionais: métricas de execução, quarentena e resultado dos contratos.

Observabilidade desde o primeiro dia: toda etapa grava quantas linhas entraram,
quantas passaram e quantas foram rejeitadas, para a validação não depender de achismo.
"""

from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from lakehouse.config import Config

METRICS_SCHEMA = T.StructType(
    [
        T.StructField("registrado_em", T.TimestampType()),
        T.StructField("camada", T.StringType()),
        T.StructField("entidade", T.StringType()),
        T.StructField("linhas_entrada", T.LongType()),
        T.StructField("linhas_validas", T.LongType()),
        T.StructField("linhas_rejeitadas", T.LongType()),
    ]
)

CONTRACT_SCHEMA = T.StructType(
    [
        T.StructField("verificado_em", T.TimestampType()),
        T.StructField("dominio", T.StringType()),
        T.StructField("produto", T.StringType()),
        T.StructField("verificacao", T.StringType()),
        T.StructField("ok", T.BooleanType()),
        T.StructField("detalhe", T.StringType()),
    ]
)


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def record_metrics(
    spark: SparkSession,
    cfg: Config,
    layer: str,
    entity: str,
    rows_in: int,
    rows_valid: int,
    rows_rejected: int,
) -> None:
    row = [(now(), layer, entity, rows_in, rows_valid, rows_rejected)]
    spark.createDataFrame(row, METRICS_SCHEMA).write.mode("append").saveAsTable(
        f"{cfg.ops}.metricas_execucao"
    )


def record_contract_results(spark: SparkSession, cfg: Config, results: list[tuple]) -> None:
    if results:
        spark.createDataFrame(results, CONTRACT_SCHEMA).write.mode("append").saveAsTable(
            f"{cfg.ops}.verificacoes_contrato"
        )
