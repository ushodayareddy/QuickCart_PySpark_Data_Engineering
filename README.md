# QuickCart — Day 05 PySpark Data Engineering

**HCL Model Hackathon | Final Integrated Team Project**

## Project Status

All three team modules have been integrated and independently verified using Apache Spark 4.0.1, Python 3.11 and Java 21.

## Team Contributions

| Team Member | Responsibility |
|---|---|
| Gunda Jyothsna Sree | Distributed ingestion, data cleansing, A6 and T06 |
| Ushodaya | Multi-source integration, business analytics, Window functions, SQL validation and final team verification |
| Shreya | Parquet storage, performance investigation, reconciliation, incremental processing and checkpoint recovery |

## Final Verified Results

| Metric | Result |
|---|---:|
| Total source order lines | 104,002 |
| Rejected order lines | 219 |
| Historical replays excluded | 1 |
| Unique accepted order lines | 103,782 |
| Distinct orders | 47,320 |
| Total net sales (synthetic units) | 421,466,158.05 |
| Duplicate order lines | 0 |
| Missing customer or product keys | 0 |
| Validated Parquet reports | 16 |
| Validated product and customer rankings | 140 |
| Regression tests | 4/4 passed |

## Incremental Execution

| Execution | New lines | Cumulative lines | Net sales |
|---|---:|---:|---:|
| Batch 1 | 99,790 | 99,790 | 404,727,387.80 |
| Batch 2 | 3,992 | 103,782 | 421,466,158.05 |
| Batch 2 restart | 0 | 103,782 | 421,466,158.05 |

The checkpointed restart performed zero writes, confirming idempotency.

## Final Verification Evidence

- [Reconciliation report](Evidence/Final_Verification/reconciliation.csv)
- [Validation report](Evidence/Final_Verification/validation.json)
- [Execution screenshots](Screenshots/Final_Verification/)
- [Individual contribution reports](Documentation/Individual_Contributions/)

## Run the Integrated Pipeline

Use an active Python environment with dependencies installed and JAVA_HOME configured. Choose a fresh output directory for a new run.

```bash
python spark_pipeline.py batch1 --output local_outputs/team_demo
python spark_pipeline.py batch2 --output local_outputs/team_demo
python spark_pipeline.py batch2 --output local_outputs/team_demo
python validate_pipeline.py --output local_outputs/team_demo
python -m unittest test_spark_pipeline -v
```

## Detailed Module Documentation

The following sections preserve the original module documentation and handoff instructions.

## Jyothsna — Ingestion and Data Quality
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
- These ingestion-stage notes describe the original handoff. The downstream implementation has since been integrated and verified.

## Shreya — running Missions 6–9, A2 and T08

The downstream pipeline now processes both **existing clean batches**. The earlier ingestion
notes describe the original handoff. No generation or ingestion command is needed.
See the [individual report and demo](Documentation/Individual_Contributions/Shreya_Day05_Individual_Contribution.md),
[execution logs and plans](Evidence/Shreya), [screenshots](Screenshots/Shreya) and
[submitted cumulative snapshot](outputs/curated/current.json).

Tested with Python 3.12.3, Java 17 and PySpark 4.0.1. Use Python 3.11 or 3.12.
Set JAVA_HOME to your JDK 17 installation. From the repository root on macOS or Linux run

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
python spark_pipeline.py batch1 batch2
python spark_pipeline.py batch2
python validate_pipeline.py
python investigate_pipeline.py
python -m unittest -v test_spark_pipeline
```

On Windows use `.venv\Scripts\Activate.ps1` in PowerShell and set
`$env:PYSPARK_PYTHON = (Get-Command python).Source`. Local Spark must support native
Parquet writes. The team’s Windows CSV adapter is for ingestion only.

By default, runs read `outputs/{batch1,batch2}/clean` and write under
`local_outputs/curated`. Pass `--inputs` and `--output` consistently to all three scripts.
The runner accepts `--master 'local[2]' --partitions 8`. The validation and investigation
scripts accept `--evidence` (default `local_outputs/evidence`). Validation also accepts
`--raw input`. To verify the committed snapshot directly run
`python validate_pipeline.py --output outputs/curated`. The regression tests use that snapshot.
Use a fresh output directory for a new demonstration. An existing checkpoint skips completed batches.

```mermaid
flowchart LR
    A[Typed clean CSVs] --> B[Check batch and date watermark]
    B -->|New lines| C[Team integration]
    B -->|Exact replay| D[Record exclusion]
    B -->|Committed batch| E[Check saved controls and skip]
    C --> F[Combine with prior fact]
    F --> G[Monthly Parquet and 16 reports]
    G --> H[Read back and validate]
    H --> I[Replace current.json]
    I --> J[Independent SQL and CSV checks]
```

Read the snapshot selected by `current.json`. Reading every snapshot together would
count earlier history repeatedly.

```python
from pathlib import Path
from spark_pipeline import latest, session
root = Path("outputs/curated")
spark = session("local[2]", 8)
fact = spark.read.parquet(str(root / latest(root)["snapshot"] / "fact"))
fact.groupBy("order_month").count().orderBy("order_month").show()
spark.stop()
```
