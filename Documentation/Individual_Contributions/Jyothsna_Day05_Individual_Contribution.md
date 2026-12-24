# Individual contribution — Day 05 QuickCart PySpark Hackathon
**Gunda Jyothsna Sree | Data Ingestion & Quality Engineer**  
**Day 05 assignment: 25 December 2026; advance preparation on 24 December 2026.**

## Assigned work
After the agreed role swap, my module covers realistic synthetic dataset generation, SparkSession and schema-based ingestion, profiling, cleansing and rejection logic, advanced data quality extension A6 and troubleshooting T06. I provide the verified output and independent reconciliation controls for the integration and performance engineers.

## Implementation
The attached reproducible Python/PySpark implementation uses a fixed seed to generate the five requested CSVs, plus a separate second batch for the downstream incremental-loading demonstration. The baseline comprises 100,001 order-line records including one intentional exact duplicate, 5,001 customer records, 501 product records, 49,236 payment records and 45,819 delivery records. Order lines have a stable order_line_id, whereas order_id may repeat across the legitimate lines of the same order. An order_status field permits A6 cross-record status checks.

The ingestion stage uses an explicit string staging schema to preserve malformed values before converting dates and monetary fields. It records schema, row counts, per-column missing values and malformed CSV count. The transformation standardizes whitespace, IDs, status/channel values, cities and emails. Dates are parsed safely into Spark dates, amounts into decimal fields and accepted quantities into integers. The validation checks cover missing keys, duplicate business keys, malformed numeric/date values, invalid categories/channels, invalid customer/product references, invalid prices, discounts and quantities, and delivery chronology. The accepted master keys are unique; exact duplicates keep one copy, whereas conflicting payloads with the same business key are quarantined.

Rejected CSVs preserve original values, raw JSON and rejection reasons. Accepted payment and delivery records with unmatched orders remain available for downstream reconciliation; otherwise valid records are not silently dropped by an inner join. The module prepares typed handoff DataFrames using clean_loader.py. It calculates a pre-integration line-level control total independently from payment/delivery records.

## Verified baseline execution results

| Dataset | Input rows | Accepted | Rejected |
|---|---:|---:|---:|
| Customers | 5,001 | 4,999 | 2 |
| Products | 501 | 499 | 2 |
| Orders | 100,001 | 99,790 | 211 |
| Payments | 49,236 | 49,231 | 5 |
| Deliveries | 45,819 | 45,817 | 2 |
| Total | 200,558 | 200,336 | 222 |

Accepted order-line percentage = 99,790 / 100,001 × 100 = **99.789%**. The baseline has 45,501 distinct accepted order IDs; gross amount = 430,224,866.00, total discount = 25,497,478.20, net sales = 404,727,387.80. The independent output checks verified the same total, unique line IDs, valid reference keys and source-to-accepted/rejected row counts.

## A6 — advanced data quality
The issue table contains rule_id, record_key, severity, reason and dataset. A6_01 reports two duplicated payment reference keys; extra exact duplicates and conflicting versions are handled by the duplicate-key rules. A6_02 identifies two lines under an order with conflicting statuses and rejects them. A6_03 identifies 235 valid high-value lines at an illustrative threshold above 50,000 and retains them with warnings. A6_04 rejects one delivery with a delivery date earlier than dispatch. Rule counts are distinct key/rule pairs, not necessarily distinct rejected records.

## T06 — troubleshooting malformed data
The generated records deliberately contain malformed dates and numeric strings (e.g., quantity "three", price "bad" and invalid calendar dates). Direct parsing could produce nulls or execution failures. Safe try_cast/try_to_timestamp conversion preserves the original raw fields, then rules quarantine invalid records. Seven nonblank fields failed conversion before cleaning; zero such failures remained among accepted rows. Legitimate missing dispatch/delivery dates are separately counted. The before/after table and rejected CSVs provide reproducible evidence. No artificial before/after runtime improvement is claimed.

## Independent validation and second-batch handoff
The included independent Python file verifies all five input/accepted/rejected counts, source preservation, uniqueness, required relationships, numeric/date constraints, A6 cases, T06 conversion results, revenue controls and anti-join exception sets. The baseline and second-batch reference executions passed 28 and 23 checks respectively. I repeated both independent validation runs on my Windows laptop; both reported that all checks passed. Second-batch results: 4,001 raw sales lines, 3,993 accepted and 8 rejected. One accepted line is a deliberate historical replay dated 2026-12-19; 3,992 are new lines above the 2026-12-20 watermark. This supports Shreya's A2 implementation without claiming incremental persistence was executed. Ushodaya receives the clean data and baseline revenue controls for T03/T07.

## Deliverables
generate_datasets.py, ingestion.py, run_ingestion.py, run_ingestion_windows.py, clean_loader.py, test_ingestion.py, verify_clean_spark.py, ingestion_checks.sql, requirements.txt, five source and clean/rejected files per batch, profile.json, quality reports, A6/T06 evidence, reconciliation summaries, reference execution logs, 14 genuine local execution screenshots and handoff instructions.

## Learning and design limitations
I can explain schema-first staging, why raw values must be preserved before type conversion, distributed Window-based duplicate handling, master-data validation, warning versus rejection severity, and anti-joins for exception reconciliation. The supplied local CSV export is for modest-size handoff; larger production runs should reuse the typed DataFrames and partitioned Parquet rather than coalescing to a single output. Data and thresholds are synthetic assumptions, not operational facts.

## Local Windows execution and troubleshooting
I personally ran the dataset generator, Spark pipeline and independent validation on 24 December 2026, ahead of the Day 05 assignment. My local environment used Python 3.10.0, Microsoft OpenJDK 21.0.13.1 and PySpark 4.0.1.

- The initial Java version was 25. I installed JDK 21, set JAVA_HOME and updated the session PATH.
- Spark successfully profiled the inputs, but the original native CSV writer failed on Windows because Hadoop's native permission helper was unavailable (HADOOP_HOME/hadoop.home.dir unset). The Windows adapter uses the same Spark transformations and streams final rows to a standard Python CSV writer. It is intended for local file handoff, not distributed cluster storage.
- The first adapter attempt encountered a Python worker connection timeout. Setting PYSPARK_PYTHON and PYSPARK_DRIVER_PYTHON to the installed interpreter, with SPARK_LOCAL_IP set to loopback, enabled a successful one-row DataFrame test and subsequent complete runs.

| Local run | Result | Runtime |
|---|---|---:|
| Baseline ingestion | PASS | 74.66 s |
| Baseline independent test | All checks passed | — |
| Baseline Spark SQL re-read | PASS; zero duplicate lines and zero unmatched customer/product IDs | — |
| Second-batch ingestion | PASS | 48.06 s |
| Second-batch independent test | All checks passed; one replay and 3,992 new lines | — |

The baseline net control was 404,727,387.80; the second-batch net control was 16,739,746.90 including the deliberately replayed line. The Spark SQL re-read confirmed 5,296 order IDs having multiple accepted payment records, which the integration engineer must aggregate before joining. Baseline order-link exceptions: 2,026 missing deliveries, 1,593 missing payments, 29 unmatched deliveries and 27 unmatched payments. These are retained for downstream reconciliation. The second batch has 14 A6_03 warnings, and one nonblank conversion failure before cleaning with zero among accepted records.

## Verification and handoff status
The packaged CSVs and logs are the independently tested reference execution artifacts. The local Windows run wrote to local_outputs/batch1_final and local_outputs/batch2_final; screenshots confirm matching logical controls and independent tests, but the laptop's actual CSV bytes have not been transferred into this package. All 14 original local screenshots are included under Screenshots/Jyothsna. The ingestion module is ready for team integration. Ushodaya owns integration, analytics and T03/T07; Shreya owns optimized storage, repeatability, A2 persistence and T08. The expected cumulative totals of 103,782 unique accepted order lines and 421,466,158.05 net sales after dropping the replay are handoff controls, not a claim of executed incremental persistence. GitHub branch, pull request, final team integration and submission are pending.
