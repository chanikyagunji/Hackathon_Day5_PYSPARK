"""Missions 3-5: integration at the correct grain, metrics and window functions."""
from pyspark.sql import DataFrame, Window, functions as F

MONEY = "decimal(18,2)"


def add_amounts(orders: DataFrame) -> DataFrame:
    return (orders
            .withColumn("gross_amount", (F.col("quantity") * F.col("unit_price")).cast(MONEY))
            .withColumn("discount_amount", F.col("discount").cast(MONEY))
            .withColumn("net_sales", (F.col("gross_amount") - F.col("discount_amount")).cast(MONEY))
            .withColumn("order_month", F.date_format("order_date", "yyyy-MM")))


def payments_per_order(payments: DataFrame) -> DataFrame:
    """One row per order BEFORE joining, otherwise split payments multiply order lines."""
    ok = F.col("payment_status") == "SUCCESS"
    return payments.groupBy("order_id").agg(
        F.count(F.lit(1)).alias("payment_records"),
        F.sum(F.when(ok, F.col("payment_amount")).otherwise(0)).cast(MONEY).alias("paid_amount"),
        F.count(F.when(ok, 1)).alias("successful_payments"),
        F.count(F.when(F.col("payment_status") == "PENDING", 1)).alias("pending_payments"))


def deliveries_per_order(deliveries: DataFrame) -> DataFrame:
    """Latest dispatch wins when an order has more than one delivery record."""
    w = Window.partitionBy("order_id").orderBy(F.col("dispatch_date").desc(), F.col("delivery_id").desc())
    return (deliveries.withColumn("_r", F.row_number().over(w)).filter("_r = 1")
            .select("order_id", "delivery_status", "courier_partner", "dispatch_date", "delivery_date",
                    F.datediff("delivery_date", "dispatch_date").alias("delivery_days")))


def build_order_summary(lines: DataFrame, pay: DataFrame, dlv: DataFrame,
                        rejected_order_ids: DataFrame) -> DataFrame:
    """Order grain: the only place where paid_amount may be summed."""
    orders = lines.groupBy("order_id").agg(
        F.first("customer_id").alias("customer_id"), F.min("order_date").alias("order_date"),
        F.count(F.lit(1)).alias("line_count"), F.sum("net_sales").cast(MONEY).alias("order_net_sales"))
    flagged = rejected_order_ids.distinct().withColumn("has_rejected_lines", F.lit(True))
    joined = (orders.join(pay, "order_id", "left").join(dlv, "order_id", "left")
              .join(flagged, "order_id", "left")
              .fillna({"payment_records": 0, "has_rejected_lines": False}))
    diff = F.col("paid_amount") - F.col("order_net_sales")
    state = (F.when(F.col("payment_records") == 0, "NO_PAYMENT")
             .when((F.col("successful_payments") == 0) & (F.col("pending_payments") > 0), "PENDING")
             .when(F.col("successful_payments") == 0, "FAILED")
             .when(F.abs(diff) <= 0.01, "PAID")
             .when(diff < 0, "UNDERPAID")
             .otherwise("OVERPAID"))
    return (joined.withColumn("payment_state", state)
            .withColumn("delivery_status", F.coalesce("delivery_status", F.lit("NO_DELIVERY_RECORD"))))


def build_fact_sales(lines: DataFrame, customers: DataFrame, products: DataFrame,
                     order_summary: DataFrame) -> DataFrame:
    """Order-line grain. Left joins keep lines whose keys are unknown to the masters.
    Customer and product masters are small, so they are broadcast."""
    cust = customers.select("customer_id", "customer_name", "customer_segment",
                            F.col("city").alias("customer_city"), F.lit(True).alias("customer_matched"))
    prod = products.select("product_id", "product_name", "category", "brand",
                           F.lit(True).alias("product_matched"))
    status = order_summary.select("order_id", "payment_state", "delivery_status", "delivery_days")
    return (lines.join(F.broadcast(cust), "customer_id", "left")
            .join(F.broadcast(prod), "product_id", "left")
            .join(status, "order_id", "left")
            .fillna({"customer_matched": False, "product_matched": False, "category": "Unmatched"}))


def business_outputs(fact: DataFrame, orders: DataFrame) -> dict[str, DataFrame]:
    revenue = [F.sum("gross_amount").alias("gross_amount"), F.sum("discount_amount").alias("discount_amount"),
               F.sum("net_sales").alias("net_sales"), F.countDistinct("order_id").alias("orders")]
    daily = fact.groupBy("order_date").agg(*revenue)
    monthly = fact.groupBy("order_month").agg(*revenue).orderBy("order_month")
    category_channel = fact.groupBy("category", "channel").agg(*revenue).orderBy("category", "channel")

    # partitionBy restarts the calculation per group; orderBy sets the sequence inside it.
    month_to_date = (Window.partitionBy(F.date_format("order_date", "yyyy-MM")).orderBy("order_date")
                     .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    year_to_date = (Window.partitionBy(F.year("order_date")).orderBy("order_date")
                    .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    running = (daily.select("order_date", "net_sales",
                            F.sum("net_sales").over(month_to_date).alias("month_to_date"),
                            F.sum("net_sales").over(year_to_date).alias("year_to_date"))
               .orderBy("order_date"))

    products = (fact.filter("product_matched").groupBy("category", "product_id", "product_name")
                .agg(F.sum("net_sales").alias("net_sales")))
    by_category = Window.partitionBy("category").orderBy(F.col("net_sales").desc(), "product_id")
    top_products = (products.withColumn("rank", F.row_number().over(by_category))
                    .filter("rank <= 10").orderBy("category", "rank"))

    spend = (fact.filter("customer_matched").groupBy("customer_city", "customer_id", "customer_name")
             .agg(F.sum("net_sales").alias("total_spend")))
    by_city = Window.partitionBy("customer_city").orderBy(F.col("total_spend").desc(), "customer_id")
    top_customers = (spend.withColumn("rank", F.row_number().over(by_city))
                     .filter("rank <= 10").orderBy("customer_city", "rank"))

    newest_first = Window.partitionBy("customer_id").orderBy(F.col("order_date").desc(), F.col("order_id").desc())
    latest = (orders.withColumn("_r", F.row_number().over(newest_first)).filter("_r = 1")
              .select("customer_id", F.col("order_id").alias("latest_order_id"),
                      F.col("order_date").alias("latest_order_date")))
    customer_summary = (orders.groupBy("customer_id")
                        .agg(F.count(F.lit(1)).alias("order_count"),
                             F.sum("order_net_sales").alias("total_spend"))
                        .join(latest, "customer_id")
                        .withColumn("is_repeat_customer", F.col("order_count") > 1))

    payment_summary = (orders.groupBy("payment_state")
                       .agg(F.count(F.lit(1)).alias("orders"), F.sum("order_net_sales").alias("net_sales"),
                            F.sum("paid_amount").alias("paid_amount")).orderBy("payment_state"))
    delivery_summary = (orders.groupBy("delivery_status", "courier_partner")
                        .agg(F.count(F.lit(1)).alias("orders"),
                             F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
                             F.min("delivery_days").alias("min_days"), F.max("delivery_days").alias("max_days"))
                        .orderBy("delivery_status", "courier_partner"))
    return {
        "daily_sales": daily.orderBy("order_date"), "monthly_sales": monthly,
        "category_channel_sales": category_channel, "running_daily_revenue": running,
        "top_products_by_category": top_products, "top_customers_by_city": top_customers,
        "customer_summary": customer_summary, "payment_summary": payment_summary,
        "delivery_summary": delivery_summary,
    }
