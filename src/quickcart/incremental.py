"""Extension A2 (incremental upsert + watermark) and A1 (SCD Type 2)."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .common import overwrite

HIGH_DATE = "9999-12-31"


def row_hash(cols) -> F.Column:
    return F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols])


def upsert(spark: SparkSession, incoming: DataFrame, path, keys: list[str], batch_id: str,
           partition_by: str | None = None) -> dict:
    """Merge a clean batch into a silver table and report new / changed / unchanged rows.

    The version from the highest batch_id wins, so replaying an old batch can never undo a
    later correction. Unchanged rows keep their original batch_id, so reruns are no-ops.
    """
    path = Path(path)
    cols = incoming.columns
    incoming = incoming.withColumn("_hash", row_hash(cols)).withColumn("_batch_id", F.lit(batch_id))
    if path.exists():
        current = spark.read.parquet(str(path)).select(incoming.columns)
    else:
        current = spark.createDataFrame([], incoming.schema)

    previous = current.select(*keys, F.col("_hash").alias("_old_hash"), F.col("_batch_id").alias("_old_batch"))
    compared = incoming.join(previous, keys, "left")
    status = (F.when(F.col("_old_hash").isNull(), "new")
              .when((F.col("_old_hash") == F.col("_hash")) | (F.col("_old_batch") > batch_id), "unchanged")
              .otherwise("changed"))
    compared = compared.withColumn("_status", status).cache()
    stats = {"new": 0, "changed": 0, "unchanged": 0}
    stats.update({r["_status"]: r["count"] for r in compared.groupBy("_status").count().collect()})

    delta = compared.filter("_status != 'unchanged'").select(incoming.columns)
    if stats["new"] or stats["changed"]:
        merged = current.join(delta.select(keys), keys, "left_anti").unionByName(delta)
        overwrite(merged, path, partition_by)
    compared.unpersist()
    return stats


def apply_scd2(spark: SparkSession, customers: DataFrame, path, as_of: str,
               tracked=("city", "customer_segment")) -> dict:
    """Close the current version of a changed customer and open a new one.

    A batch older than the newest version already stored is ignored, so replays cannot
    create false history.
    """
    path = Path(path)
    attrs = ["customer_id", "customer_name", "email", "city", "customer_segment"]
    incoming = customers.select(*attrs).withColumn("_hash", row_hash(tracked))
    start, end = F.to_date(F.lit(as_of)), F.to_date(F.lit(HIGH_DATE))

    def versions(df):
        return df.select(*attrs, "_hash", start.alias("effective_start_date"),
                         end.alias("effective_end_date"), F.lit(True).alias("is_current"))

    if not path.exists():
        first = versions(incoming)
        overwrite(first, path)
        return {"inserted": spark.read.parquet(str(path)).count(), "expired": 0}

    history = spark.read.parquet(str(path))
    newest = history.agg(F.max("effective_start_date")).first()[0]
    if str(newest) > as_of:
        return {"inserted": 0, "expired": 0, "skipped_out_of_order": True}

    current = history.filter("is_current").select("customer_id", F.col("_hash").alias("_old_hash"))
    delta = (incoming.join(current, "customer_id", "left")
             .filter(F.col("_old_hash").isNull() | (F.col("_old_hash") != F.col("_hash")))
             .drop("_old_hash")).cache()
    inserted = delta.count()
    if not inserted:
        return {"inserted": 0, "expired": 0}

    changed = delta.select("customer_id", F.lit(True).alias("_changed"))
    marked = history.join(changed, "customer_id", "left")
    expire = F.col("_changed").isNotNull() & F.col("is_current")
    expired = marked.filter(expire).count()
    closed = (marked
              .withColumn("effective_end_date",
                          F.when(expire, F.date_sub(start, 1)).otherwise(F.col("effective_end_date")))
              .withColumn("is_current", F.when(expire, F.lit(False)).otherwise(F.col("is_current")))
              .select(history.columns))
    overwrite(closed.unionByName(versions(delta)), path)
    delta.unpersist()
    return {"inserted": inserted, "expired": expired}


def latest_order_date(spark: SparkSession, orders_path) -> str | None:
    value = spark.read.parquet(str(orders_path)).agg(F.max("order_date")).first()[0]
    return str(value) if value else None
