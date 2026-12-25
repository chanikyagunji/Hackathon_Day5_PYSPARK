# Performance and troubleshooting results

Spark 4.3.0, 2 cores, 127,030 order lines, 5 timed runs per case, adaptive query execution disabled.

## Mission 7 / T05: slow large-to-small join

| version | shuffles | sort-merge joins | broadcast joins | median seconds |
|---|---|---|---|---|
| before: sort-merge joins, late filter, all columns | 5 | 2 | 0 | 0.64 |
| after: early filter, pruned columns, broadcast | 1 | 0 | 2 | 0.38 |

Both versions return identical rows. Catalyst already pushes the filter down and prunes columns, so the gain comes mainly from removing the join shuffles and sorts. Broadcast is appropriate only because both masters are a few MB; a large dimension would exhaust memory.

## T01: data skew by city

| city | rows | share |
|---|---|---|
| Bengaluru | 57584 | 45.3% |
| Hyderabad | 15356 | 12.1% |
| Chennai | 12905 | 10.2% |
| Mumbai | 12486 | 9.8% |
| Delhi | 11575 | 9.1% |
| Pune | 6835 | 5.4% |
| Tirupati | 5551 | 4.4% |
| Kolkata | 4738 | 3.7% |

## T01: effect on 8 shuffle partitions

| strategy | largest partition rows | median partition rows | largest / ideal | median seconds |
|---|---|---|---|---|
| join on city | 57584 | 11095 | 3.63 | 0.44 |
| salted hot key | 29936 | 16065 | 1.89 | 0.51 |
| broadcast dimension | no join shuffle | - | - | 0.27 |

Salting evens out the partitions but adds a column and replicates dimension rows. At this size the salted and unsalted timings are within run-to-run noise, so no speed-up is claimed. For this small city dimension the right fix is broadcasting; salting is kept out of the pipeline.

## T02: too many small files

| version | parquet files | average KB | median scan seconds |
|---|---|---|---|
| before: repartition(200) | 2200 | 11 | 3.63 |
| after: repartition(order_month) | 11 | 464 | 0.22 |

One file per month suits this volume. At scale, aim for roughly 128-512 MB per file, using several files per month (spark.sql.files.maxRecordsPerFile or a secondary hash column).

## T07 / T03: row multiplication inflates revenue

| version | rows | net sales |
|---|---|---|
| source order lines | 127,030 | 557,323,001.66 |
| before: join raw payment rows | 133,561 | 586,311,609.42 |
| after: aggregate to one row per order first | 127,030 | 557,323,001.66 |

## T08: rerun duplicates

| write mode | rows after run 1 | rows after run 2 |
|---|---|---|
| append | 12,067 | 24,134 |
| overwrite | 12,067 | 12,067 |

The pipeline merges on the business key and swaps in a complete new table, and also skips a batch whose input checksum is already recorded in state.json.
