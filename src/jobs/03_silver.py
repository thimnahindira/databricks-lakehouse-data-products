"""Prata: tipa, aplica regras de qualidade, remove duplicatas e faz MERGE incremental.

Lê só o que chegou de novo na bronze (stream com checkpoint). Linhas reprovadas vão
para `ops.quarentena_<entidade>` com as regras que quebraram.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import ENTITIES, Config, from_args
from lakehouse.ops import record_metrics
from lakehouse.quality import RULES, split_valid_rejected
from lakehouse.transforms import KEYS, SCHEMAS, cast_to_silver, latest_per_key

cfg = from_args()
spark = SparkSession.builder.getOrCreate()


def ensure_table(entity: str) -> str:
    table = f"{cfg.silver}.{entity}"
    columns = ", ".join(f"{name} {dtype}" for name, dtype in SCHEMAS[entity].items())
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} "
        f"({columns}, _ingested_at timestamp, _source_file string)"
    )
    return table


def make_upsert(entity: str, cfg: Config):
    table = ensure_table(entity)
    condition = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[entity])
    # Pedidos chegam de novo quando mudam de status: só aceita a versão mais nova.
    newer = "s.updated_at >= t.updated_at" if "updated_at" in SCHEMAS[entity] else None

    def upsert(batch_df: DataFrame, batch_id: int) -> None:
        session = batch_df.sparkSession
        typed = cast_to_silver(batch_df, entity)
        valid, rejected = split_valid_rejected(typed, RULES[entity])
        deduped = latest_per_key(valid, entity)

        rows_in = typed.count()
        rows_rejected = rejected.count()
        rows_valid = rows_in - rows_rejected

        if rows_rejected:
            (
                rejected.withColumn("_quarantined_at", F.current_timestamp())
                .write.mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(f"{cfg.ops}.quarentena_{entity}")
            )

        merge = DeltaTable.forName(session, table).alias("t").merge(deduped.alias("s"), condition)
        merge.whenMatchedUpdateAll(condition=newer).whenNotMatchedInsertAll().execute()

        record_metrics(session, cfg, "silver", entity, rows_in, rows_valid, rows_rejected)
        print(
            f"silver.{entity} lote {batch_id}: {rows_in} entraram, "
            f"{rows_valid} válidas, {rows_rejected} na quarentena"
        )

    return upsert


for entity in ENTITIES:
    (
        spark.readStream.table(f"{cfg.bronze}.{entity}")
        .writeStream.foreachBatch(make_upsert(entity, cfg))
        .option("checkpointLocation", cfg.checkpoint("silver", entity))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
