"""Cria os schemas e o volume de pouso. Pode rodar quantas vezes quiser."""

from pyspark.sql import SparkSession

from lakehouse.config import DOMAINS, from_args

cfg = from_args()
spark = SparkSession.builder.getOrCreate()

schemas = [cfg.landing_schema, cfg.bronze, cfg.silver, cfg.ops] + [cfg.gold(d) for d in DOMAINS]
for schema in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    print(f"schema ok: {schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.landing_schema}.raw")
print(f"volume ok: {cfg.landing_path}")
