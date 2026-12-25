# QuickCart: large-scale data processing with PySpark

Day 05 hackathon, "The Analytics Backlog". The pipeline ingests five CSV datasets in two batches,
quarantines bad records with reasons, integrates them without multiplying rows, and publishes
Parquet and CSV business outputs that are checked on every run.

## Run it

Needs Python 3.10+ and Java 17 or 21. On Windows use WSL (or Google Colab), because local Spark
writes on native Windows need extra Hadoop binaries.

```bash
pip install -r requirements.txt
python scripts/generate_data.py        # optional: data/ is committed; --lines 1000000 to scale up
python run_pipeline.py --reset         # batch_001 then batch_002, from scratch
python run_pipeline.py                 # rerun: both batches are skipped
python run_pipeline.py --batch batch_001 --force   # replay an old batch: no data changes
python labs/performance_lab.py         # before/after experiments (run from the repo root)
python -m pytest -q tests
```

Paths, batch dates, memory and shuffle partitions are in `config.json`.

## Workflow

```mermaid
flowchart LR
  A[data/raw/batch_N CSV] --> B[Ingest: explicit schema,<br/>corrupt-record column]
  B --> C{Validate}
  C -->|fail| R[output/rejected<br/>+ rejection_reason]
  C -->|warn| W[output/quality_warnings]
  C -->|pass| M[Merge on business key<br/>output/silver]
  M --> S[SCD2 customer history]
  M --> J[Aggregate payments and deliveries<br/>to order grain, then left join]
  J --> G[output/gold<br/>fact_sales by order_month + aggregates]
  J --> X[output/exceptions]
  G --> V[Validation + Spark SQL checks<br/>output/reports]
  V --> T[state.json: checksum, watermark]
```

## Layout

| Path | Contents |
|---|---|
| `run_pipeline.py`, `src/quickcart/` | `ingest`, `quality`, `incremental`, `transform`, `pipeline`, `common` |
| `scripts/generate_data.py` | Seeded generator with injected faults |
| `sql/checks.sql` | Spark SQL validation queries (results in `output/reports/sql_checks/`) |
| `labs/performance_lab.py` | Mission 7 and troubleshooting experiments |
| `output/gold/` | Curated Parquet, including `customer_history` |
| `output/reports/` | Reconciliation, quality, business CSVs, validation, performance |
| `logs/pipeline.log` | Clean run, skipped rerun and forced replay |

## Results

| batch | order lines in | accepted | rejected | new | changed | unchanged |
|---|---|---|---|---|---|---|
| batch_001 (Jan-Oct 2026) | 120,843 | 119,088 | 1,755 | 119,088 | 0 | 0 |
| batch_002 (Nov 2026) | 8,509 | 8,392 | 117 | 7,942 | 150 | 300 |

- Final fact table: 127,030 lines (119,088 + 7,942; the 150 changed lines replace old versions).
- Net sales: 557,323,001.66, identical before and after integration and across daily, monthly,
  category/channel and order-level outputs.
- All five datasets satisfy `source = accepted + rejected` in both batches (the run fails otherwise).

## Design choices

**Schemas (Mission 1).** Every column is read as text under an explicit schema, then cast with
`try_cast` / `try_to_timestamp`. Schema inference costs an extra pass and can change a column's type
when one batch contains a bad value. Typed reads would null or corrupt bad values before they could
be explained. Malformed lines are kept through `_corrupt_record`.

**Duplicates.** The order-line key is `(order_id, product_id)`. Within a batch, identical copies keep
one row (`DUPLICATE_EXACT`), and differing versions are all quarantined (`DUPLICATE_CONFLICT`).
Masters keep the latest `registration_date` or a deterministic row. Across batches, a differing
record with the same key is a correction and the higher batch wins.

**Join grain (Mission 3).** Payments and deliveries are reduced to one row per order before joining.
All joins are left joins, so lines with unknown customers or products are kept and flagged.
`paid_amount` exists only in `order_summary`, never on order lines.

**Window functions (Mission 5).**

| Output | partitionBy | orderBy |
|---|---|---|
| Top 10 products per category | category | net_sales desc, product_id |
| Top 10 customers per city | customer_city | total_spend desc, customer_id |
| Running revenue | month, and separately year | order_date |
| Latest order | customer_id | order_date desc, order_id desc |

`partitionBy` restarts the calculation for each group. `orderBy` sets the sequence inside the group.
The extra id column makes ties repeatable.

**Partitioning (Mission 6).** `fact_sales` and silver orders are partitioned by `order_month`: low
cardinality and the usual reporting filter. Data is repartitioned on that column first, giving one
file per month. Read-back schema and sample are in `output/reports/parquet_readback.txt`.

## Extensions

**A1, SCD Type 2.** `output/gold/customer_history` tracks `city` and `customer_segment`. Batch 2
closed 300 versions and inserted 400 (300 changed plus 100 new). See
`output/reports/scd2_sample.csv`. Replaying batch 1 is ignored as out of order.

**A2, incremental processing.** `state.json` records each batch's input checksum and the
`order_date` watermark. New and changed rows are found by key and row hash, not by the watermark
alone, because a date watermark would miss corrections to older orders. Rerunning an unchanged batch
is skipped; forcing it reports every row as unchanged.

## Performance investigations

Full numbers are in `output/reports/performance/results.md`, plans in the `explain_*.txt` files.
Measured on 2 cores; timings vary between runs.

| Issue | Before | After |
|---|---|---|
| T05 / Mission 7 slow join | 5 shuffles, 2 sort-merge joins, 0.64 s | 1 shuffle, 2 broadcast joins, 0.38 s |
| T01 skew (Bengaluru 45%) | largest partition 3.63x ideal | 1.89x with salting; broadcast removes the join shuffle |
| T02 small files | 2,200 files, 3.63 s scan | 11 files, 0.22 s scan |
| T07 / T03 row multiplication | 133,561 rows, 586,311,609.42 | 127,030 rows, 557,323,001.66 |
| T08 rerun duplicates | append: 12,067 to 24,134 rows | overwrite: stays 12,067 |

T06 (malformed values) is covered by `output/reports/batch_*/rejected_by_issue.csv`.

## Assumptions

- Net sales counts every accepted order line whatever its payment status; see `payment_summary` for
  what was collected.
- A missing discount means 0. Dates may be `yyyy-MM-dd` or `dd/MM/yyyy`.
- Unknown channels are kept as `unknown`. Delivery before dispatch rejects the delivery record.
- `OVERPAID` orders mostly have a rejected line, so the payment exceeds the accepted total. The
  others trace to lines rejected for a blank `order_id`. `UNDERPAID` mostly reflects quantity
  corrections in batch 2 with no matching extra payment.

## Limitations and scaling

- Tables are replaced by writing to a temporary folder and renaming. This is not atomic and works
  only on a local filesystem. On S3, ADLS or HDFS at scale, use Delta Lake or Iceberg `MERGE`.
- Silver merges and gold outputs rewrite whole tables. At scale, recompute only affected months.
- Batch ids must sort in arrival order. Run one pipeline process at a time.
- Broadcast hints assume small masters. Remove them if a master grows to hundreds of MB.
- For larger volumes: run on a cluster, raise `shuffle_partitions`, enable adaptive execution (on by
  default in the pipeline) and target 128-512 MB files.
- The data is synthetic. Executor memory pressure (T04) was not reproduced.
