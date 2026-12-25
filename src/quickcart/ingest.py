"""Mission 1: read CSV with explicit schemas and keep malformed lines."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

COLUMNS = {
    "orders": ["order_id", "order_date", "customer_id", "product_id", "quantity",
               "unit_price", "discount", "channel", "city"],
    "customers": ["customer_id", "customer_name", "email", "city", "customer_segment",
                  "registration_date"],
    "products": ["product_id", "product_name", "category", "brand", "list_price", "active_flag"],
    "payments": ["payment_id", "order_id", "payment_date", "payment_method", "payment_amount",
                 "payment_status"],
    "deliveries": ["delivery_id", "order_id", "dispatch_date", "delivery_date", "delivery_status",
                   "courier_partner"],
}


def raw_schema(dataset: str) -> StructType:
    """Everything is read as text so that bad values survive to be quarantined with a reason.
    Types are applied afterwards with try_cast / try_to_timestamp."""
    fields = [StructField(c, StringType(), True) for c in COLUMNS[dataset]]
    return StructType(fields + [StructField("_corrupt_record", StringType(), True)])


def read_raw(spark: SparkSession, batch_dir, dataset: str) -> DataFrame:
    path = Path(batch_dir) / f"{dataset}.csv"
    with path.open() as fh:
        header = fh.readline().strip().split(",")
    if header != COLUMNS[dataset]:
        raise ValueError(f"{path}: header {header} does not match the contract {COLUMNS[dataset]}")
    df = (spark.read.schema(raw_schema(dataset))
          .option("header", True)
          .option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", "_corrupt_record")
          .csv(str(path)))
    # Cached: Spark cannot query only the corrupt-record column straight from a CSV file,
    # and every raw frame is reused for profiling and validation.
    return df.cache()


def profile(df: DataFrame, dataset: str) -> list[tuple]:
    """(dataset, column, rows, blank_or_null) for every column, in one pass."""
    aggs = [F.count(F.lit(1)).alias("_rows")]
    for c in df.columns:
        aggs.append(F.count(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1)).alias(c))
    row = df.agg(*aggs).first()
    return [(dataset, c, row["_rows"], row[c]) for c in df.columns if c != "_corrupt_record"]
