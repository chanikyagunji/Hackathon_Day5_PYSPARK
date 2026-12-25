"""Configuration, logging, SparkSession and safe table writes."""
import json
import logging
import os
import shutil
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("quickcart")


def load_config(path: str) -> dict:
    with open(path) as fh:
        return json.load(fh)


def setup_logging(log_dir: str) -> None:
    Path(log_dir).mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    log.setLevel(logging.INFO)
    log.handlers.clear()
    for handler in (logging.StreamHandler(sys.stdout),
                    logging.FileHandler(Path(log_dir) / "pipeline.log")):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def build_spark(cfg: dict, app: str = "quickcart") -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName(app)
             .master(cfg.get("master", "local[*]"))
             .config("spark.driver.memory", cfg.get("driver_memory", "2g"))
             .config("spark.sql.shuffle.partitions", cfg.get("shuffle_partitions", 8))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def overwrite(df: DataFrame, path, partition_by: str | None = None, files: int = 1) -> None:
    """Write to a temporary folder, then swap it in.

    This makes reruns replace (never append to) a table, and lets a job read the old
    version of a table while producing the new one. The swap uses local renames; on
    object storage use a table format such as Delta Lake or Iceberg instead.
    """
    path = Path(path)
    tmp = path.with_name(path.name + "__tmp")
    if partition_by:
        writer = df.repartition(partition_by).write.partitionBy(partition_by)
    else:
        writer = df.coalesce(files).write
    writer.mode("overwrite").parquet(str(tmp))
    if path.exists():
        shutil.rmtree(path)
    tmp.rename(path)


def save_report(df: DataFrame, path) -> None:
    """Small driver-side CSV for people to read. Only for aggregated outputs."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = df.limit(5000).collect()
    import csv
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(df.columns)
        writer.writerows([list(r) for r in rows])
