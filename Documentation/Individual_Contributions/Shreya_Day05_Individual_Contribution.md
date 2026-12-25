# QuickCart · Day 05 | Shreya Thapa Magar

**Spark Performance & Pipeline Reliability Engineer** · Missions 6–9, A2 and T08
[Implementation commit](https://github.com/shreya4018/QuickCart_PySpark_Data_Engineering/commit/2c2129b4c1f0eb27b1fde7083250b5d2216813e1) · [Run instructions](../../README.md) · [Evidence](../../Evidence/Shreya) · [Screenshots](../../Screenshots/Shreya)

**Result.** The published Parquet contains **103,782 unique order lines** across **47,320 orders**.
Net sales are **421,466,158.05**. A separate process reran batch 2 with zero writes.

## What I contributed

I added the pipeline runner, checkpoint, Parquet storage, performance investigation,
independent checks and regression tests. I used Jyothsna’s accepted data and the team’s
`load_clean`, `build_fact` and `build_reports` functions unchanged. Codex assisted with
implementation, local execution, validation and documentation. The original input
and ingestion artifacts passed the repository’s SHA-256 checks.

### 1. Count the rows before and after each step (M8)

| Batch | Raw lines | Rejected | Accepted | Replays | Newly joined | Output so far | New net sales |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100,001 | 211 | 99,790 | 0 | 99,790 | 99,790 | 404,727,387.80 |
| 2 | 4,001 | 8 | 3,993 | 1 | 3,992 | 103,782 | 16,738,770.25 |

The two batches contain 104,002 raw lines. Subtract 219 rejects and one replay.
Batch 2 accepted sales were 16,739,746.90. Removing 976.65 leaves 16,738,770.25.
The [reconciliation](../../Evidence/Shreya/reconciliation.csv) covers all ten source files.
Customer and product files are repeated master snapshots. Counting both as new records
would double the reference populations.

### 2. Decide which lines can enter the next run (A2 and M9)

An order can contain several products, so the unique key is **order_line_id**.
The watermark is the latest committed order date, December 20 after batch 1.
The runner compares older rows against the saved order fields. Line L100000501 from
December 19 matched exactly. Keeping its original version also preserves its payment and
delivery history. Only the 3,992 new lines from December 21–24 went through integration.
A changed historical record or a reused key stops the run for explicit backfill.

### 3. Save and verify the data (M6)

Each run writes a new snapshot. The fact has one Snappy Parquet file per month.
October contains 38,457 lines, November 36,718 and December 28,607. A month filter
lets Spark skip the other two folders. December includes both batches.
Overwriting it with just batch 2 would lose 24,615 earlier lines.

Spark checked all 31 column names and types, counts, unique keys, sales and sample
rows after reading the fact back. It also read all 16 reports and reconciled four revenue
summaries. Only then did the runner replace [current.json](../../outputs/curated/current.json)
with the new snapshot path, input fingerprints, controls and December 24 watermark.
A failed write leaves the prior pointer intact.

### 4. Reproduce an unsafe retry (T08)

| Experiment on temporary Parquet | Lines | Extra lines | Net sales |
|---|---:|---:|---:|
| Blind append of both batches | 103,783 | 1 | 421,467,134.70 |
| Blind append of batch 2 again | 107,776 | 3,994 | 438,206,881.60 |
| Checkpointed restart | 103,782 | 0 | 421,466,158.05 |

Append adds every row again. The fix combines the date and key checks with a stored
batch fingerprint. Matching files trigger a read-back and skip. A changed batch cannot
silently replace a committed batch. See [restart](../../Evidence/Shreya/restart.log)
and [four regression tests](../../Evidence/Shreya/tests.log).

### 5. Measure December sales by category (M7)

| Physical plan | Median runtime | Work performed |
|---|---:|---|
| Sort-merge join | 74.23 ms | Shuffle and sort by product, then aggregate |
| Broadcast hash join | 85.87 ms | Distribute 499 product rows, then aggregate |
| Use the stored category | 60.45 ms | Read category and net sales, then aggregate |

All six category totals matched in every trial. A first two-way test showed that
broadcast overhead could outweigh its benefit locally. The improved query uses the
category already present on each line. It removes the product scan and join while
retaining the aggregation shuffle. This works because the two product snapshots match.
Median time fell **18.6%** versus sort-merge for this query only.

The [comparison](../../Evidence/Shreya/investigation.log) used local Spark with two threads,
eight shuffle partitions, adaptive execution off for the comparison, one warm-up per
plan and six rotating timed runs per plan. The three formatted explain plans show the
December partition filter. Runtime varies on other machines.

### 6. Check the answers independently

[SQL](../../pipeline_checks.sql) found zero line mismatches, duplicate keys, absent
customers or absent products. Python independently recomputed sales with exact decimal
arithmetic and checked 60 product and 80 customer rankings from the clean CSVs.

Of the 47,320 orders, 5,491 had multiple payment attempts. The integration groups
attempts by order before joining. Sales remain at line level. There were 1,669 orders
without payments and 2,107 without deliveries. Separate reports retain 31 unmatched
payment records across 28 order IDs and 30 unmatched delivery records across 30 IDs.
[Validation results](../../Evidence/Shreya/validation.json) distinguish records from IDs.

## Limits and demo

This is a local, single-writer design for the two supplied immutable batches. Only new
lines are integrated, but publishing rewrites the cumulative snapshot and reports.
The runner assumes stable masters and separate new order and attempt IDs.
A larger deployment should use transactional partition updates, a late-data policy,
retention for old snapshots and distributed validation. The local Python cross-check
holds the clean lines in memory. Spark used Java fallback libraries. The unit-test log
also includes socket resource warnings during PySpark collection. All four tests passed.

**Demo sequence.** Open the reconciliation CSV and explain the one replay. Show the
three month folders and the checkpoint. Run `python spark_pipeline.py batch2` against
the completed local run and point out “0 writes”. Finish with the three timings and
the independent validation totals. The simplest takeaway is that a retry adds no sales
and a report can use the category already stored with the sale.
