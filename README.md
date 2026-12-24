# QuickCart — Day 05 PySpark ingestion and data quality
**HCL Model Hackathon | Assigned engineer: Gunda Jyothsna Sree**

This package implements Missions 1 and 2, advanced extension A6, mandatory troubleshooting T06, and ingestion-side reconciliation. It is a handoff to Ushodaya (integration/analytics) and Shreya (storage, optimization, repeatability and incremental loading). It does not claim their downstream tasks are implemented.

## Quick start (Windows Command Prompt)
Extract the ZIP and open CMD **inside the extracted Day05_QuickCart_Jyothsna folder**. Python and a working JDK are needed. Tested in the reference Spark environment and on Jyothsna’s Windows laptop (Python 3.10, Java 21 and PySpark 4.0.1).

```bat
python --version
java -version
python -m pip install -r requirements.txt
python -c "import pyspark; print(pyspark.__version__)"
```

The five baseline CSVs and second-batch files are already generated. Do not regenerate or change the team baseline unnecessarily. To reproduce generation independently, use another folder:

```bat
python generate_datasets.py --output input_demo
```

On Windows CMD, when JDK 21 is installed under the Microsoft folder, configure the active session (adjust the path if your installation differs). The adapter avoids the native Hadoop Windows CSV-permission dependency. These commands use the same shell session:

```bat
for /d %i in ("C:\Program Files\Microsoft\jdk-21*") do set "JAVA_HOME=%~i"
set "PATH=%JAVA_HOME%\bin;%PATH%"
for /f "delims=" %i in ('python -c "import sys; print(sys.executable)"') do set "PYSPARK_PYTHON=%i"
set "PYSPARK_DRIVER_PYTHON=%PYSPARK_PYTHON%"
set "SPARK_LOCAL_IP=127.0.0.1"
python -c "from ingestion import make_spark; s=make_spark(); s.createDataFrame([(1,)], ['test']).show(); s.stop()"
```

Use fresh local output directories so the reference evidence stays unchanged:

```bat
python run_ingestion_windows.py --input input --output local_outputs/batch1_final
python test_ingestion.py --input input --output local_outputs/batch1_final --baseline
python verify_clean_spark.py --output local_outputs/batch1_final
python run_ingestion_windows.py --input input/batch2 --output local_outputs/batch2_final
python test_ingestion.py --input input/batch2 --output local_outputs/batch2_final --previous local_outputs/batch1_final
```

If a target directory already has files, choose a fresh name; the runner refuses to overwrite nonempty output directories. On Linux or Colab with Java and PySpark installed, substitute `run_ingestion.py` for `run_ingestion_windows.py`, omitting Windows-specific setup. The Windows adapter changes only CSV export: all validation and analytics operations remain Spark DataFrame operations. Partitioned production storage is Shreya's separate responsibility. The original reference output remains available in `outputs/`.

## Source data and grain
All records are synthetic, generated at seed 20261225. Customer email domains are example.org. Baseline spans 2026-10-01 through 2026-12-20. The generator creates 100,000 base order-line records plus one exact duplicate. Batch 2 adds 4,000 source lines dated 2026-12-21 through 2026-12-24, plus one older replay. Each input is separate and has a CSV header.

| Dataset | Raw baseline rows | Key | Role |
| --- | ---: | --- | --- |
| customers | 5,001 | customer_id | Customer master |
| products | 501 | product_id | Product master |
| orders | 100,001 | order_line_id | Sales line facts |
| payments | 49,236 | payment_id | Payment attempts, potentially many per order |
| deliveries | 45,819 | delivery_id | Delivery records, potentially many per order |

The PDF's suggested columns are preserved; two explicit extra columns are added to orders: `order_line_id` (stable line grain) and `order_status` (cross-record A6 rule). `order_id` is **not** unique; one order can have multiple products. Do not deduplicate by order_id. Use order_line_id for idempotent storage. See `input/injected_cases.json` for reproducible fault keys.

## Design
1. SparkSession configured using local worker threads; all five CSVs have explicit string staging schemas, including the Spark corrupt-record field. This preserves raw malformed values for audit instead of silently converting them to null at read time.
2. Profile raw row count, schema, missing values and malformed CSV count per dataset. The generated CSV is syntactically valid; T06 specifically introduces malformed numeric/date field values.
3. Trim strings, uppercase IDs/status/channel, standardize cities and emails, and parse ISO or dd/MM/yyyy dates into Spark dates. Monetary amounts are decimal(18,2); quantity is accepted only if positive and integral, then cast to integer. Product active_flag is an integer (0/1).
4. Validate required fields, categories/channels/statuses, ID/reference uniqueness, positive quantities/prices, discount range, valid dates and master references. Accept only valid customer and active product references in orders. Optional dispatch/delivery dates are allowed for pending/in-transit records as appropriate.
5. For each normalized business key: retain one indistinguishable exact duplicate and reject extras; reject all conflicting raw payloads for the same key. The raw payload is retained as JSON plus original field values. Multiple distinct payment/delivery IDs per order are legitimate, not duplicate orders.
6. Retain structurally valid payment/delivery records with nonmatching order IDs for reconciliation and use anti-joins to report missing/unmatched links. Do not use inner joins to silently lose exceptions. Rejected payment/delivery records are not in accepted files.
7. Publish clean and rejected CSVs and quality summaries. Use decimal arithmetic for an independent pre-integration sales control total. No payment/delivery join is performed at ingestion stage.
8. Independently verify saved output with Python stdlib CSV reads and Spark SQL (see scripts and execution evidence).

### A6 advanced data quality
| Rule | Treatment | Baseline distinct record keys |
|---|---|---:|
| A6_01 repeated payment_id | Report warning; duplicate-key rules reject extra exact duplicates/conflicting versions | 2 |
| A6_02 conflicting order_status | Reject all affected lines | 2 |
| A6_03 net line value > 50,000 | Warning only; retain otherwise valid high-value transactions | 235 |
| A6_04 delivery_date < dispatch_date | Reject the delivery record | 1 |

A6_03 uses an illustrative threshold (not a requirement or fraud finding). The threshold is intentionally configurable in code. A6_01 warns about duplicate references, while the actual duplicate errors and rejected record counts are reported under the duplicate-key rules. Counts in `quality_issues.csv` represent distinct record-key/rule pairs, and the same source row may violate multiple rules. `rejection_reason_counts.csv` groups actual rejected rows by each associated rule, so its rule-count sum can exceed unique rejected rows.

### T06 troubleshooting
Malformed fields are visible before transformation. Seven baseline nonblank values fail numeric/date conversion (including "three", "bad", invalid calendar dates). Typed conversion uses try_cast or try_to_timestamp to avoid pipeline crashes, flags invalid values, and quarantines affected rows. No nonblank conversion failure remains in accepted rows. Legitimately absent delivery dates are separately counted, not misreported as malformed. See `outputs/batch1/t06_conversion_checks.csv` and `outputs/batch1/rejected/`.

## Verified full baseline results
| Dataset | Input | Accepted | Rejected |
|---|---:|---:|---:|
| customers | 5,001 | 4,999 | 2 |
| products | 501 | 499 | 2 |
| orders | 100,001 | 99,790 | 211 |
| payments | 49,236 | 49,231 | 5 |
| deliveries | 45,819 | 45,817 | 2 |
| **Total** | **200,558** | **200,336** | **222** |

Accepted order-line quality rate: **99.789%**. Distinct accepted orders: **45,501**.
Baseline control totals, based only on accepted order lines: gross amount **430,224,866.00**, discount **25,497,478.20**, net sales **404,727,387.80**. These are synthetic amount units and must not be mistaken for payment totals.
Missing payment links: 1,593 distinct orders; missing delivery links: 2,026. Unmatched payment links: 27 distinct order IDs; unmatched delivery links: 29. These include deliberate orphans and records whose source order lines were rejected.

### Second batch
4,001 raw sales lines, 3,993 accepted, 8 rejected. Accepted contains 3,992 new line IDs above the baseline watermark and 1 historical replay (line L100000501 dated 2026-12-19). Baseline watermark is 2026-12-20. If Shreya processes append-only dates, expected final unique accepted lines are 99,790 + 3,992 = **103,782**, and net sales control should be **421,466,158.05**. A2 persistence/recovery and actual Parquet loading are downstream work, not claimed by this module.

## Output files
- `input/`: five raw CSVs and fault manifest; `input/batch2/`: five second-batch CSVs.
- `outputs/batch1/clean/` and `outputs/batch2/clean/`: five accepted, standardized CSVs each.
- `outputs/.../rejected/`: original values, raw JSON and rejection reason codes.
- `profile.json`: raw and accepted schema and per-column missing counts.
- `reconciliation.csv`: source, accepted, rejected and quality percentage by dataset.
- `quality_issues.csv`, `quality_issue_summary.csv`, `rejection_reason_counts.csv`, `a6_summary.csv`: quality findings.
- `t06_conversion_checks.csv`: before/after numeric/date conversion failures.
- `order_link_exceptions.csv`, `order_link_exception_summary.csv`: missing/unmatched order links.
- `summary.json`: reconciliation and pre-integration sales control.
- `Evidence/Jyothsna/`: actual package-environment execution logs; not screenshots from Jyothsna's laptop.
- `Screenshots/Jyothsna/`: 14 genuine Windows execution screenshots, including error diagnosis and successful validation.

## Reusable API and handoff
```python
from ingestion import make_spark, load_raw, process, KEYS
from clean_loader import load_clean

spark = make_spark()
# Option A: use already cleaned files (recommended for teammates).
clean = load_clean(spark, "outputs/batch1/clean")
# Option B: run native ingestion in the integrated Spark session.
raw = {name: load_raw(spark, "input", name).cache() for name in KEYS}
clean, rejected, staged, issues = process(raw)
# clean["orders"], clean["customers"], clean["products"], clean["payments"], clean["deliveries"]
# unpersist raw/staged DataFrames when finished.
```

Read `HANDOFF_TO_TEAM.md` before integrating. `ingestion_checks.sql` provides Spark SQL counts, key validation and missing/unmatched checks. `verify_clean_spark.py` runs control totals and accepted-key verification; the wider analytics SQL and Window rankings are Ushodaya's work.

## Limitations and scalability
- Synthetic, seeded input by design; not production data. Currency is not prescribed by the question.
- Master conflicts are conservatively quarantined, potentially rejecting dependent orders. This avoids arbitrary data corruption.
- Rejection reason codes are per row; A6 warning flags do not reject otherwise valid records.
- Local named CSV writing deliberately uses one output part to make team sharing easy at this scale. On distributed clusters, reuse DataFrames and use parallel partitioned Parquet (Shreya's task); avoid forcing a single output file, and tune partitions based on actual workload.
- Explicit column order and supported statuses match these shared generated files. Normalize any later schema/code changes with the team before integration. Date parsing supports ISO and dd/MM/yyyy; invalid supplied dates are quarantined.
- Runtime depends on environment. Baseline reference run used actual local PySpark and took about 70 seconds; second batch about 45 seconds. Jyothsna’s Windows run completed in 74.66 seconds and 48.06 seconds respectively. Both local independent tests passed, and baseline Spark SQL verification passed. These timings are not a performance comparison.
- The full project has not yet been integrated; no claims that downstream joins, Parquet persistence, A2 or final submission are complete.
