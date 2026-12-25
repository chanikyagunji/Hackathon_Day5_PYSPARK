"""Mission 9: one repeatable run per batch, with Missions 6 and 8 (storage, reconciliation)."""
import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from . import transform
from .common import log, overwrite, save_report
from .incremental import apply_scd2, latest_order_date, upsert
from .ingest import COLUMNS, profile, read_raw
from .quality import KEYS, VALIDATORS

SQL_FILE = Path(__file__).resolve().parents[2] / "sql" / "checks.sql"


class ReconciliationError(RuntimeError):
    pass


def checksum(batch_dir: Path) -> str:
    digest = hashlib.sha256()
    for name in sorted(COLUMNS):
        digest.update((batch_dir / f"{name}.csv").read_bytes())
    return digest.hexdigest()


def load_state(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {"batches": {}}


def process_batch(spark: SparkSession, cfg: dict, batch_id: str, force: bool = False) -> dict:
    raw = Path(cfg["raw_dir"]) / batch_id
    out = Path(cfg["output_dir"])
    reports = out / "reports"
    state_path = out / "state.json"
    state = load_state(state_path)
    digest = checksum(raw)

    done = state["batches"].get(batch_id)
    if done and done["checksum"] == digest and not force:
        log.info("%s already processed with identical input, skipping (use --force to replay)", batch_id)
        return {"skipped": True}

    log.info("=== %s: ingest, validate, merge ===", batch_id)
    as_of = cfg["batches"][batch_id]["as_of_date"]
    profiles, recon, loads, clean_orders_count = [], [], {}, 0
    for name in COLUMNS:
        df = read_raw(spark, raw, name)
        profiles += profile(df, name)
        clean, rejected, warns = VALIDATORS[name](df)
        clean, rejected = clean.cache(), rejected.cache()
        source, accepted, bad = df.count(), clean.count(), rejected.count()
        log.info("%s %-10s source=%d accepted=%d rejected=%d", batch_id, name, source, accepted, bad)
        if source != accepted + bad:
            raise ReconciliationError(f"{name}: {source} != {accepted} + {bad}")

        overwrite(rejected, out / "rejected" / name / f"batch_id={batch_id}")
        overwrite(warns, out / "quality_warnings" / name / f"batch_id={batch_id}")
        partition = None
        if name == "orders":
            clean_orders_count = accepted
            clean = clean.withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
            partition = "order_month"
        stats = upsert(spark, clean, out / "silver" / name, KEYS[name], batch_id, partition)
        loads[name] = stats
        log.info("%s %-10s new=%d changed=%d unchanged=%d", batch_id, name, *stats.values())
        recon.append((batch_id, name, source, accepted, bad, stats["new"], stats["changed"],
                      stats["unchanged"]))
        if name == "customers":
            loads["scd2"] = apply_scd2(spark, clean, out / "gold" / "customer_history", as_of)
            log.info("%s customer history %s", batch_id, loads["scd2"])
            history = spark.read.parquet(str(out / "gold" / "customer_history"))
            changed = history.filter("not is_current").select("customer_id").orderBy("customer_id").limit(5)
            sample = (history.join(changed, "customer_id", "left_semi").drop("_hash", "email")
                      .orderBy("customer_id", "effective_start_date"))
            if sample.count():
                save_report(sample, reports / "scd2_sample.csv")
        spark.catalog.clearCache()

    build_gold(spark, out)
    recon_cols = ["batch_id", "dataset", "source_rows", "accepted", "rejected", "new", "changed", "unchanged"]
    save_report(spark.createDataFrame(recon, recon_cols), reports / batch_id / "reconciliation.csv")
    save_report(spark.createDataFrame(profiles, ["dataset", "column", "rows", "null_or_blank"]),
                reports / batch_id / "ingestion_profile.csv")
    save_report(quality_report(spark, out, batch_id), reports / batch_id / "rejected_by_issue.csv")

    state = load_state(state_path)
    state["batches"][batch_id] = {
        "checksum": digest, "order_lines_accepted": clean_orders_count, "loads": loads,
        "watermark_order_date": latest_order_date(spark, out / "silver" / "orders"),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    state_path.write_text(json.dumps(state, indent=2))
    log.info("%s committed, watermark=%s", batch_id, state["batches"][batch_id]["watermark_order_date"])
    return loads


def quality_report(spark, out: Path, batch_id: str):
    frames = None
    for name in COLUMNS:
        part = (spark.read.parquet(str(out / "rejected" / name / f"batch_id={batch_id}"))
                .select(F.explode(F.split("rejection_reason", ";")).alias("issue"))
                .groupBy("issue").count().select(F.lit(name).alias("dataset"), "issue", F.col("count").alias("rows")))
        warns = (spark.read.parquet(str(out / "quality_warnings" / name / f"batch_id={batch_id}"))
                 .groupBy("rule_id").count()
                 .select(F.lit(name).alias("dataset"), F.concat(F.lit("WARNING:"), "rule_id").alias("issue"),
                         F.col("count").alias("rows")))
        for df in (part, warns):
            frames = df if frames is None else frames.unionByName(df)
    return frames.orderBy("dataset", "issue")


def build_gold(spark: SparkSession, out: Path) -> None:
    log.info("=== building curated outputs ===")
    silver = {n: spark.read.parquet(str(out / "silver" / n)).drop("_hash", "_batch_id") for n in COLUMNS}
    lines = transform.add_amounts(silver["orders"]).cache()
    rejected_orders = spark.read.parquet(str(out / "rejected" / "orders")).cache()

    order_summary = transform.build_order_summary(
        lines, transform.payments_per_order(silver["payments"]),
        transform.deliveries_per_order(silver["deliveries"]),
        rejected_orders.select(F.trim("order_id").alias("order_id")).filter("order_id is not null"))
    overwrite(order_summary, out / "gold" / "order_summary")
    order_summary = spark.read.parquet(str(out / "gold" / "order_summary")).cache()

    fact = transform.build_fact_sales(lines, silver["customers"], silver["products"], order_summary)
    overwrite(fact, out / "gold" / "fact_sales", partition_by="order_month")
    fact = spark.read.parquet(str(out / "gold" / "fact_sales")).cache()

    # Exceptions kept for reconciliation
    known = order_summary.select("order_id")
    rejected_ids = rejected_orders.select(F.trim("order_id").alias("order_id")).distinct() \
        .withColumn("_rejected", F.lit(True))
    for name in ("payments", "deliveries"):
        orphans = (silver[name].join(known, "order_id", "left_anti").join(rejected_ids, "order_id", "left")
                   .withColumn("reason", F.when(F.col("_rejected"), "ORDER_WAS_REJECTED").otherwise("ORDER_NOT_FOUND"))
                   .drop("_rejected"))
        overwrite(orphans, out / "exceptions" / f"unmatched_{name}")
    overwrite(order_summary.filter("payment_state != 'PAID' or delivery_status = 'NO_DELIVERY_RECORD'"),
              out / "exceptions" / "order_exceptions")

    outputs = transform.business_outputs(fact, order_summary)
    for name, df in outputs.items():
        overwrite(df, out / "gold" / name)
        if name != "customer_summary":
            save_report(spark.read.parquet(str(out / "gold" / name)).orderBy(*df.columns[:2]),
                        out / "reports" / "business" / f"{name}.csv")

    verify(spark, out, lines, fact)
    spark.catalog.clearCache()


def verify(spark: SparkSession, out: Path, lines, fact) -> None:
    """Fail the run if joins multiplied rows, money changed, or a readback differs."""
    total = lambda df: df.agg(F.sum("net_sales")).first()[0]
    gold = lambda n: spark.read.parquet(str(out / "gold" / n))
    expected_rows, expected_sales = lines.count(), total(lines)
    checks = {
        "fact_rows_equal_silver_lines": (expected_rows, fact.count()),
        "net_sales_fact": (expected_sales, total(fact)),
        "net_sales_daily": (expected_sales, total(gold("daily_sales"))),
        "net_sales_monthly": (expected_sales, total(gold("monthly_sales"))),
        "net_sales_category_channel": (expected_sales, total(gold("category_channel_sales"))),
        "net_sales_order_grain": (expected_sales,
                                  gold("order_summary").agg(F.sum("order_net_sales")).first()[0]),
        "order_grain_is_unique": (gold("order_summary").count(),
                                  gold("order_summary").select("order_id").distinct().count()),
    }
    rows = [(k, str(a), str(b), "PASS" if a == b else "FAIL") for k, (a, b) in checks.items()]
    save_report(spark.createDataFrame(rows, ["check", "expected", "actual", "result"]),
                out / "reports" / "validation_checks.csv")
    for check, expected, actual, result in rows:
        log.info("check %-32s %s expected=%s actual=%s", check, result, expected, actual)

    payment_exceptions = spark.read.parquet(str(out / "exceptions" / "unmatched_payments"))
    views = {
        "orders": spark.read.parquet(str(out / "silver" / "orders")),
        "customers": spark.read.parquet(str(out / "silver" / "customers")),
        "products": spark.read.parquet(str(out / "silver" / "products")),
        "rejected_orders": spark.read.parquet(str(out / "rejected" / "orders")),
        "fact_sales": fact, "order_summary": gold("order_summary"),
        "payment_exceptions": payment_exceptions,
        "top_products_by_category": gold("top_products_by_category"),
        "top_customers_by_city": gold("top_customers_by_city"),
    }
    for name, df in views.items():
        df.createOrReplaceTempView(name)
    must_be_empty = {"duplicate_order_line_keys_in_accepted", "top_product_ranking_mismatches",
                     "top_customer_ranking_mismatches"}
    failures = [r[0] for r in rows if r[3] == "FAIL"]
    for block in re.split(r"^-- name: ", SQL_FILE.read_text(), flags=re.M)[1:]:
        name, query = block.split("\n", 1)
        result = spark.sql(query.strip().rstrip(";"))
        save_report(result, out / "reports" / "sql_checks" / f"{name.strip()}.csv")
        if name.strip() in must_be_empty and result.count():
            failures.append(name.strip())
    if failures:
        raise ReconciliationError(f"validation failed: {failures}")

    readback = [f"fact_sales rows: {fact.count()}", fact._jdf.schema().treeString(),
                "partitions: " + ", ".join(sorted(p.name for p in (out / 'gold' / 'fact_sales').glob('order_month=*'))),
                fact.orderBy("order_id", "product_id")._jdf.showString(5, 0, False)]
    (out / "reports" / "parquet_readback.txt").write_text("\n".join(readback))
