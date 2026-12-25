"""Mission 7 and the troubleshooting lab. Run after the pipeline: python labs/performance_lab.py

Each experiment records a before and an after. Timings are the median of several runs on
one machine; row counts, file counts and partition sizes are the more portable evidence.
"""
import argparse
import contextlib
import io
import shutil
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import functions as F  # noqa: E402

from quickcart import transform  # noqa: E402
from quickcart.common import build_spark, load_config  # noqa: E402

cfg = load_config("config.json")
OUT = Path(cfg["output_dir"])
REPORTS = OUT / "reports" / "performance"
TMP = OUT / "labs_tmp"
results: list[str] = []


def table(title, header, rows):
    results.append(f"\n## {title}\n\n| " + " | ".join(header) + " |\n|" + "---|" * len(header))
    results.extend("| " + " | ".join(str(v) for v in r) + " |" for r in rows)


def note(text):
    results.append(f"\n{text}")


def timed(action, runs):
    action()  # warm-up, not measured
    samples = []
    for _ in range(runs):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    return round(statistics.median(samples), 2)


def plan(df) -> str:
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode="formatted")
    return buffer.getvalue()


def plan_nodes(df):
    tree = df._jdf.queryExecution().executedPlan().toString()
    return tree.count("Exchange hashpartitioning"), tree.count("SortMergeJoin"), tree.count("BroadcastHashJoin")


def slow_join(spark, lines, customers, products, runs):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    def before():
        return (lines.join(customers, "customer_id", "left").join(products, "product_id", "left")
                .filter(F.col("order_month") == "2026-10")
                .groupBy("category", "customer_segment").agg(F.sum("net_sales").alias("net_sales")))

    def after():
        slim = (lines.filter(F.col("order_month") == "2026-10")
                .select("customer_id", "product_id", "net_sales"))
        return (slim.join(F.broadcast(customers.select("customer_id", "customer_segment")), "customer_id", "left")
                .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
                .groupBy("category", "customer_segment").agg(F.sum("net_sales").alias("net_sales")))

    rows = []
    for label, build in (("before: sort-merge joins, late filter, all columns", before),
                         ("after: early filter, pruned columns, broadcast", after)):
        df = build()
        seconds = timed(lambda: build().collect(), runs)
        rows.append((label, *plan_nodes(df), seconds))
        (REPORTS / f"explain_{label.split(':')[0]}.txt").write_text(plan(df))
    assert before().exceptAll(after()).count() == 0, "optimisation changed the answer"
    table("Mission 7 / T05: slow large-to-small join",
          ["version", "shuffles", "sort-merge joins", "broadcast joins", "median seconds"], rows)
    note("Both versions return identical rows. Catalyst already pushes the filter down and prunes "
         "columns, so the gain comes mainly from removing the join shuffles and sorts. Broadcast is "
         "appropriate only because both masters are a few MB; a large dimension would exhaust memory.")


def skew(spark, lines, runs):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    counts = lines.groupBy("city").count().orderBy(F.desc("count")).collect()
    total = sum(r["count"] for r in counts)
    table("T01: data skew by city", ["city", "rows", "share"],
          [(r["city"], r["count"], f"{r['count'] / total:.1%}") for r in counts])

    def spread(df, *keys):
        sizes = [r["count"] for r in df.repartition(8, *keys).groupBy(F.spark_partition_id()).count().collect()]
        sizes += [0] * (8 - len(sizes))
        return max(sizes), int(statistics.median(sizes)), round(max(sizes) / (total / 8), 2)

    hot = counts[0]["city"]
    salts = 8
    slim = lines.select("city", "order_id", "product_id", "net_sales")
    salt = F.when(F.col("city") == hot, F.pmod(F.hash("order_id", "product_id"), F.lit(salts))).otherwise(0)
    salted = slim.withColumn("salt", salt)
    dim = spark.createDataFrame([(r["city"],) for r in counts], ["city"]).withColumn("zone", F.upper("city"))
    salted_dim = dim.withColumn(
        "salt", F.explode(F.when(F.col("city") == hot, F.sequence(F.lit(0), F.lit(salts - 1)))
                          .otherwise(F.array(F.lit(0)))))

    plain = lambda: slim.join(dim, "city").groupBy("zone").agg(F.sum("net_sales").alias("s"))
    mitigated = lambda: salted.join(salted_dim, ["city", "salt"]).groupBy("zone").agg(F.sum("net_sales").alias("s"))
    broadcast = lambda: slim.join(F.broadcast(dim), "city").groupBy("zone").agg(F.sum("net_sales").alias("s"))
    assert plain().exceptAll(mitigated()).count() == 0

    rows = [("join on city", *spread(slim, "city"), timed(lambda: plain().collect(), runs)),
            ("salted hot key", *spread(salted, "city", "salt"), timed(lambda: mitigated().collect(), runs)),
            ("broadcast dimension", "no join shuffle", "-", "-", timed(lambda: broadcast().collect(), runs))]
    table("T01: effect on 8 shuffle partitions",
          ["strategy", "largest partition rows", "median partition rows", "largest / ideal", "median seconds"], rows)
    note("Salting evens out the partitions but adds a column and replicates dimension rows. At this size "
         "the salted and unsalted timings are within run-to-run noise, so no speed-up is claimed. For this "
         "small city dimension the right fix is broadcasting; salting is kept out of the pipeline.")


def small_files(spark, fact, runs):
    rows = []
    for label, frame in (("before: repartition(200)", fact.repartition(200)),
                         ("after: repartition(order_month)", fact.repartition("order_month"))):
        path = TMP / label.split(":")[0]
        frame.write.mode("overwrite").partitionBy("order_month").parquet(str(path))
        files = list(path.rglob("*.parquet"))
        kb = sum(f.stat().st_size for f in files) / len(files) / 1024
        seconds = timed(lambda: spark.read.parquet(str(path)).agg(F.sum("net_sales")).collect(), runs)
        rows.append((label, len(files), f"{kb:.0f}", seconds))
    table("T02: too many small files", ["version", "parquet files", "average KB", "median scan seconds"], rows)
    note("One file per month suits this volume. At scale, aim for roughly 128-512 MB per file, using "
         "several files per month (spark.sql.files.maxRecordsPerFile or a secondary hash column).")


def wrong_grain(lines, payments, deliveries):
    ok = payments.filter("payment_status = 'SUCCESS'")
    naive = lines.join(ok, "order_id", "left").join(deliveries.drop("_batch_id"), "order_id", "left")
    fixed = (lines.join(transform.payments_per_order(payments), "order_id", "left")
             .join(transform.deliveries_per_order(deliveries), "order_id", "left"))
    rows = []
    for label, df in (("source order lines", lines), ("before: join raw payment rows", naive),
                      ("after: aggregate to one row per order first", fixed)):
        r = df.agg(F.count(F.lit(1)).alias("n"), F.sum("net_sales").alias("s")).first()
        rows.append((label, f"{r['n']:,}", f"{r['s']:,.2f}"))
    table("T07 / T03: row multiplication inflates revenue", ["version", "rows", "net sales"], rows)


def reruns(spark, lines):
    batch = lines.filter("order_month = '2026-10'")
    rows = []
    for mode in ("append", "overwrite"):
        path = str(TMP / mode)
        shutil.rmtree(path, ignore_errors=True)
        counts = []
        for _ in range(2):
            batch.write.mode(mode).parquet(path)
            counts.append(spark.read.parquet(path).count())
        rows.append((mode, f"{counts[0]:,}", f"{counts[1]:,}"))
    table("T08: rerun duplicates", ["write mode", "rows after run 1", "rows after run 2"], rows)
    note("The pipeline merges on the business key and swaps in a complete new table, and also skips a "
         "batch whose input checksum is already recorded in state.json.")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runs", type=int, default=5)
    args = ap.parse_args()
    REPORTS.mkdir(parents=True, exist_ok=True)
    spark = build_spark(cfg, "quickcart-lab")
    # AQE is off so that before/after plans are not silently rewritten at run time.
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    silver = {n: spark.read.parquet(str(OUT / "silver" / n))
              for n in ("orders", "customers", "products", "payments", "deliveries")}
    lines = transform.add_amounts(silver["orders"].drop("_hash", "_batch_id")).cache()
    customers = silver["customers"].drop("_hash", "_batch_id", "city").cache()
    products = silver["products"].drop("_hash", "_batch_id").cache()
    payments = silver["payments"].drop("_hash", "_batch_id")
    lines.count(), customers.count(), products.count()

    slow_join(spark, lines, customers, products, args.runs)
    skew(spark, lines, args.runs)
    small_files(spark, spark.read.parquet(str(OUT / "gold" / "fact_sales")), args.runs)
    wrong_grain(lines, payments, silver["deliveries"].drop("_hash"))
    reruns(spark, lines)

    header = (f"# Performance and troubleshooting results\n\nSpark {spark.version}, "
              f"{spark.sparkContext.defaultParallelism} cores, {lines.count():,} order lines, "
              f"{args.runs} timed runs per case, adaptive query execution disabled.")
    (REPORTS / "results.md").write_text(header + "\n" + "\n".join(results) + "\n")
    print((REPORTS / "results.md").read_text())
    spark.stop()
    shutil.rmtree(TMP, ignore_errors=True)


if __name__ == "__main__":
    main()
