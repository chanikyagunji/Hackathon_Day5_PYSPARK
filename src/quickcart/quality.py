"""Mission 2: typing, standardisation, rejection rules and duplicate handling.

Every validate_* function returns (clean, rejected, warnings):
  clean    typed rows that can be used
  rejected original text values plus rejection_reason (nothing is silently dropped)
  warnings row kept, but something needs attention (rule_id, record_key, severity, reason)
"""
from functools import reduce

from pyspark.sql import Column, DataFrame, Window, functions as F

from .ingest import COLUMNS

MONEY = "decimal(12,2)"
CITY_ALIASES = {"bangalore": "Bengaluru", "bombay": "Mumbai", "madras": "Chennai"}


def text(c: str) -> Column:
    trimmed = F.trim(F.col(c))
    return F.when(trimmed != "", trimmed)


def parse_date(c: str) -> Column:
    """Accept ISO and dd/MM/yyyy. Anything else (including 31-02) becomes null."""
    return F.coalesce(F.try_to_timestamp(text(c), F.lit("yyyy-MM-dd")),
                      F.try_to_timestamp(text(c), F.lit("dd/MM/yyyy"))).cast("date")


def number(c: str, dtype: str) -> Column:
    return text(c).try_cast(dtype)


def city(c: str) -> Column:
    lowered = F.lower(text(c))
    out = F.initcap(lowered)
    for alias, name in CITY_ALIASES.items():
        out = F.when(lowered == alias, F.lit(name)).otherwise(out)
    return out


def reasons(rules: list[tuple[str, Column]]) -> Column:
    """Join the codes of every failed rule; null when the row passes."""
    hits = [F.when(F.coalesce(cond, F.lit(False)), F.lit(code)) for code, cond in rules]
    joined = F.concat_ws(";", *hits)
    return F.when(joined != "", joined)


def split(df: DataFrame, rules, business_key: list[str], typed: dict[str, Column], dataset: str,
          latest_wins: str | None = None):
    """Apply rules, then classify duplicate business keys among the surviving rows.

    Exact duplicates: keep one copy, quarantine the rest.
    Conflicting duplicates: quarantine every version (we cannot know which is right),
    unless the dataset has a `latest_wins` column that gives a defensible order.
    """
    raw_cols = COLUMNS[dataset]
    all_rules = [("MALFORMED_ROW", F.col("_corrupt_record").isNotNull())] + rules
    staged = df.select(
        *[F.col(c).alias(f"raw_{c}") for c in raw_cols],
        reasons(all_rules).alias("rejection_reason"),
        *[expr.alias(name) for name, expr in typed.items()],
    )
    bad = staged.filter("rejection_reason is not null")
    good = staged.filter("rejection_reason is null")

    payload = F.xxhash64(*[F.coalesce(F.col(n).cast("string"), F.lit("~")) for n in typed])
    key_window = Window.partitionBy(*business_key)
    order = [F.col(latest_wins).desc_nulls_last()] if latest_wins else []
    good = (good.withColumn("_hash", payload)
            .withColumn("_versions", F.size(F.collect_set("_hash").over(key_window)))
            .withColumn("_rank", F.row_number().over(key_window.orderBy(*order, "_hash"))))

    if latest_wins:
        keep = F.col("_rank") == 1
        reason = F.lit("DUPLICATE_KEY")
    else:
        keep = (F.col("_versions") == 1) & (F.col("_rank") == 1)
        reason = F.when(F.col("_versions") > 1, F.lit("DUPLICATE_CONFLICT")) \
            .otherwise(F.lit("DUPLICATE_EXACT"))

    dupes = good.filter(~keep).withColumn("rejection_reason", reason)
    clean = good.filter(keep).select(*typed.keys())
    rejected = reduce(DataFrame.unionByName, [
        part.select(*[f"raw_{c}" for c in raw_cols], "rejection_reason") for part in (bad, dupes)
    ]).toDF(*raw_cols, "rejection_reason")
    return clean, rejected


def warnings_for(clean: DataFrame, dataset: str, key: Column, checks) -> DataFrame:
    frames = [clean.filter(cond).select(F.lit(dataset).alias("dataset"), F.lit(rule).alias("rule_id"),
                                        key.cast("string").alias("record_key"),
                                        F.lit(severity).alias("severity"), F.lit(why).alias("reason"))
              for rule, severity, why, cond in checks]
    return reduce(DataFrame.unionByName, frames)


def validate_orders(df: DataFrame):
    qty_text = text("quantity")
    quantity = F.when(qty_text.rlike(r"^\d+$"), qty_text.try_cast("int"))
    price = number("unit_price", MONEY)
    discount = F.when(text("discount").isNull(), F.lit(0).cast(MONEY)).otherwise(number("discount", MONEY))
    channel = F.regexp_replace(F.lower(text("channel")), r"[\s\-]+", "_")
    rules = [
        ("MISSING_ORDER_ID", text("order_id").isNull()),
        ("MISSING_CUSTOMER_ID", text("customer_id").isNull()),
        ("MISSING_PRODUCT_ID", text("product_id").isNull()),
        ("INVALID_ORDER_DATE", parse_date("order_date").isNull()),
        ("INVALID_QUANTITY", quantity.isNull() | (quantity <= 0)),
        ("INVALID_UNIT_PRICE", price.isNull() | (price <= 0)),
        ("INVALID_DISCOUNT", discount.isNull() | (discount < 0) | (discount > quantity * price)),
    ]
    typed = {
        "order_id": text("order_id"), "order_date": parse_date("order_date"),
        "customer_id": text("customer_id"), "product_id": text("product_id"),
        "quantity": quantity, "unit_price": price, "discount": discount,
        "channel": F.when(channel.isin("web", "mobile_app"), channel).otherwise(F.lit("unknown")),
        "city": F.coalesce(city("city"), F.lit("Unknown")),
    }
    clean, rejected = split(df, rules, ["order_id", "product_id"], typed, "orders")
    warns = warnings_for(clean, "orders", F.concat_ws("|", "order_id", "product_id"), [
        ("DQ_CHANNEL", "MEDIUM", "unexpected channel mapped to 'unknown'", F.col("channel") == "unknown"),
        ("DQ_HIGH_VALUE", "LOW", "line value above 20,000",
         F.col("quantity") * F.col("unit_price") > 20000),
    ])
    return clean, rejected, warns


def validate_customers(df: DataFrame):
    typed = {
        "customer_id": text("customer_id"), "customer_name": text("customer_name"),
        "email": F.lower(text("email")), "city": F.coalesce(city("city"), F.lit("Unknown")),
        "customer_segment": F.coalesce(text("customer_segment"), F.lit("Unknown")),
        "registration_date": parse_date("registration_date"),
    }
    clean, rejected = split(df, [("MISSING_CUSTOMER_ID", text("customer_id").isNull())],
                            ["customer_id"], typed, "customers", latest_wins="registration_date")
    warns = warnings_for(clean, "customers", F.col("customer_id"), [
        ("DQ_EMAIL", "LOW", "email is missing or malformed",
         F.col("email").isNull() | ~F.coalesce(F.col("email"), F.lit("")).rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
        ("DQ_REG_DATE", "MEDIUM", "registration_date is missing or malformed",
         F.col("registration_date").isNull()),
    ])
    return clean, rejected, warns


def validate_products(df: DataFrame):
    price = number("list_price", MONEY)
    flag = F.upper(text("active_flag"))
    typed = {
        "product_id": text("product_id"), "product_name": text("product_name"),
        "category": F.coalesce(F.initcap(text("category")), F.lit("Unknown")),
        "brand": text("brand"), "list_price": price,
        "active_flag": flag.isin("Y", "YES", "TRUE", "1"),
    }
    rules = [("MISSING_PRODUCT_ID", text("product_id").isNull()),
             ("INVALID_LIST_PRICE", price.isNull() | (price <= 0))]
    clean, rejected = split(df, rules, ["product_id"], typed, "products")
    warns = warnings_for(clean, "products", F.col("product_id"), [
        ("DQ_INACTIVE", "LOW", "product is inactive", ~F.col("active_flag")),
    ])
    return clean, rejected, warns


def validate_payments(df: DataFrame):
    amount = number("payment_amount", MONEY)
    status = F.upper(text("payment_status"))
    rules = [
        ("MISSING_PAYMENT_ID", text("payment_id").isNull()),
        ("MISSING_ORDER_ID", text("order_id").isNull()),
        ("INVALID_PAYMENT_DATE", parse_date("payment_date").isNull()),
        ("INVALID_PAYMENT_AMOUNT", amount.isNull() | (amount <= 0)),
        ("UNEXPECTED_PAYMENT_STATUS", status.isNull() | ~status.isin("SUCCESS", "FAILED", "PENDING", "REFUNDED")),
    ]
    typed = {
        "payment_id": text("payment_id"), "order_id": text("order_id"),
        "payment_date": parse_date("payment_date"), "payment_method": F.upper(text("payment_method")),
        "payment_amount": amount, "payment_status": status,
    }
    clean, rejected = split(df, rules, ["payment_id"], typed, "payments")
    warns = warnings_for(clean, "payments", F.col("payment_id"), [
        ("DQ_HIGH_PAYMENT", "LOW", "payment above 40,000", F.col("payment_amount") > 40000),
    ])
    return clean, rejected, warns


def validate_deliveries(df: DataFrame):
    dispatch, delivered = parse_date("dispatch_date"), parse_date("delivery_date")
    status = F.upper(text("delivery_status"))
    rules = [
        ("MISSING_DELIVERY_ID", text("delivery_id").isNull()),
        ("MISSING_ORDER_ID", text("order_id").isNull()),
        ("INVALID_DISPATCH_DATE", dispatch.isNull()),
        ("INVALID_DELIVERY_DATE", text("delivery_date").isNotNull() & delivered.isNull()),
        ("DELIVERY_BEFORE_DISPATCH", delivered < dispatch),
        ("UNEXPECTED_DELIVERY_STATUS", status.isNull() | ~status.isin("DELIVERED", "IN_TRANSIT", "RETURNED")),
    ]
    typed = {
        "delivery_id": text("delivery_id"), "order_id": text("order_id"), "dispatch_date": dispatch,
        "delivery_date": delivered, "delivery_status": status, "courier_partner": text("courier_partner"),
    }
    clean, rejected = split(df, rules, ["delivery_id"], typed, "deliveries")
    warns = warnings_for(clean, "deliveries", F.col("delivery_id"), [
        ("DQ_NO_DELIVERY_DATE", "MEDIUM", "status DELIVERED but no delivery_date",
         (F.col("delivery_status") == "DELIVERED") & F.col("delivery_date").isNull()),
    ])
    return clean, rejected, warns


VALIDATORS = {"orders": validate_orders, "customers": validate_customers,
              "products": validate_products, "payments": validate_payments,
              "deliveries": validate_deliveries}
KEYS = {"orders": ["order_id", "product_id"], "customers": ["customer_id"],
        "products": ["product_id"], "payments": ["payment_id"], "deliveries": ["delivery_id"]}
