"""Bronze: ingere os arquivos novos com Auto Loader, sem alterar o conteúdo.

Tudo entra como texto (sem inferir tipos), com o arquivo de origem e a hora de
ingestão. O checkpoint garante que cada arquivo seja lido uma única vez.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import ENTITIES, from_args
from lakehouse.ops import record_metrics

cfg = from_args()
spark = SparkSession.builder.getOrCreate()

for entity in ENTITIES:
    table = f"{cfg.bronze}.{entity}"
    before = spark.table(table).count() if spark.catalog.tableExists(table) else 0

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation", cfg.schema_location(entity))
        .load(cfg.raw_path(entity))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        stream.writeStream.option("checkpointLocation", cfg.checkpoint("bronze", entity))
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(table)
        .awaitTermination()
    )

    new_rows = spark.table(table).count() - before
    record_metrics(spark, cfg, "bronze", entity, new_rows, new_rows, 0)
    print(f"bronze.{entity}: +{new_rows} linhas")
