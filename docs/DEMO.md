# Demo script (5-10 minutes)

1. Problem and workflow diagram in the README (1 min).
2. `python run_pipeline.py --reset`; point out the accepted/rejected counts in the log (2 min).
3. Open `output/reports/batch_001/rejected_by_issue.csv` and one business report (1 min).
4. `python run_pipeline.py` (skipped), then `--batch batch_001 --force` (all unchanged) (1 min).
5. `output/reports/scd2_sample.csv` (1 min).
6. `output/reports/performance/results.md`: join, small files, wrong grain (2 min).

## Questions to be ready for

- **Why read everything as strings?** To quarantine bad values with a reason instead of losing them.
- **Why aggregate payments before joining?** One order can have several payments, which would
  repeat its order lines and inflate revenue.
- **Why not use only a date watermark?** A correction to an old order has an old date.
- **When is broadcast wrong?** When the table does not comfortably fit in driver and executor memory.
- **Is salting used in the pipeline?** No. It is only demonstrated; broadcasting is enough here.
- **`row_number` or `dense_rank`?** `row_number` gives exactly 10 rows; `dense_rank` keeps ties.
