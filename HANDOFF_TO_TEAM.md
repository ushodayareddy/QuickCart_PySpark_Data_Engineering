# QuickCart Day 05 — data handoff from Jyothsna
**Please use the same input and accepted outputs for everyone's work.**

## Ushodaya: integration, analytics and team leadership
1. Load `outputs/batch1/clean/` using `clean_loader.load_clean(spark, path)`. The five DataFrames have explicit typed schemas ready for joins.
2. Use order_line_id as the fact key and order_id as the order-level linkage. Accepted orders have valid customer and product references; accepted master keys are unique.
3. Customers/products: join on their IDs. Payments/deliveries may have multiple rows per order. Aggregate each to one appropriate order-level row before joining to the order-line DataFrame. Keep missing links as exceptions using left joins and separate anti-joins. Never sum line-level revenue on the raw multiplied join.
4. T03/T07: baseline fact count **99,790**, distinct order IDs **45,501**, gross **430,224,866.00**, discounts **25,497,478.20**, net sales **404,727,387.80**. Correct integration preserves the accepted fact row count and net-sales control total. Multiple payments/deliveries are intentionally present, making an unsafe join reproducible. The control total includes all otherwise-valid order statuses, without assuming payment success equals revenue.
5. Use `outputs/batch1/order_link_exceptions.csv` to cross-check missing/unmatched IDs. For delivery metrics, calculate at delivery/order grain, not repeated line grain. Use defensible status/attempt selection before duration aggregation.
6. A6 and T06 are complete in this ingestion package; reference logs and CSV evidence are included. Your T03 and T07 evidence must come from your actual integration run.

## Shreya: performance, storage, incremental processing
1. Use the same typed clean DataFrame API; implement the curated Parquet partition strategy and execution investigation on integrated outputs.
2. Source and accepted order-line keys remain stable. Baseline maximum accepted date is 2026-12-20. Second batch is `outputs/batch2/clean/`, with new dates 2026-12-21 through 2026-12-24 and one old replay.
3. Baseline: 99,790 accepted lines. Second batch: 3,993 accepted (3,992 new, one replay). Replay line **L100000501** (2026-12-19), net **976.65**, must not duplicate persisted output. New-line net = **16,738,770.25**; cumulative unique lines = **103,782**, cumulative net = **421,466,158.05**.
4. Test rerun and read back actual Parquet; the module provides test inputs and expected controls, not completed A2 persistence.
5. Batch 2 customers/products mirror the original master data. Treat them as master snapshots, not new customer/product inserts. Batch 2's replay deliberately contains only the old order line, not a new payment/delivery attempt.

## Integration policy
- Keep raw and clean evidence in the project; don't silently regenerate another seed or change business keys.
- `input` has the raw baseline; `input/batch2` is second source batch. Use the accepted outputs, not the rejected records, for business revenue.
- Payment attempts can be failed or pending. Do not assume payment sum equals sales. Nonblank malformed fields and master-key defects deliberately cause rejects; valid unmatched payment/delivery rows are retained.
- `outputs/batch1/summary.json` and `outputs/batch2/summary.json` are independent pre-join controls.
- Do not merge directly to main; use assigned branches and review.

## Verification and immediate handoff
- Jyothsna verified both batches locally on Windows using PySpark 4.0.1, the Windows CSV adapter, and independent checks. Baseline Spark SQL re-read also passed.
- Reference CSV outputs and reference logs inside this package are verified artifacts with matching logical controls from the laptop run. Local Windows CSV bytes were not copied into this package.
- Read the individual contribution report and screenshot index for exact evidence and troubleshooting. Use the package as the single shared baseline. No Day 05 GitHub branch/PR has yet been verified.
