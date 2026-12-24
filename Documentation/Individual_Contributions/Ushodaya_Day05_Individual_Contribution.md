# Individual Contribution - Day 05 QuickCart

Name: Ushodaya Namala
Role: Distributed Data Integration & Analytics Engineer
Additional Responsibility: Team Leader

## Technical Implementation

- Integrated Jyothsna's five verified clean datasets using PySpark.
- Implemented order-line-level fact processing and safe multi-table joins.
- Aggregated payments and deliveries at order grain before joining.
- Calculated gross amount, discount and net sales.
- Implemented daily, monthly, category and channel revenue analysis.
- Implemented customer lifetime spend and repeat-customer indicators.
- Implemented Window functions for product and customer rankings,
  running revenue and latest customer orders.
- Generated 16 analytics CSV reports.
- Executed independent Spark SQL validation.

## Troubleshooting Results

T03 - Unexpected Row Multiplication

Original rows: 99790
Incorrect join rows: 116986
Corrected join rows: 99790
Extra rows eliminated: 17196

T07 - Incorrect Revenue Aggregation

Original net sales: 404727387.80
Incorrect net sales: 473886695.40
Corrected net sales: 404727387.80
Revenue inflation eliminated: 69159307.60

## Validation

All 12 independent analytics validation checks passed.

Duplicate order lines: 0
Unmatched customers: 0
Unmatched products: 0
Orders with multiple payments: 5296
Orders missing payments: 1593
Orders missing deliveries: 2026
Unmatched payment order IDs: 27
Unmatched delivery order IDs: 29

Product and customer rankings matched independent Spark SQL results.

## Challenges and Solutions

The main challenge was one-to-many payment and delivery relationships.
Direct joining multiplied transactions and inflated revenue.
Pre-aggregation at order grain resolved the problem.

Configured Python 3.11, OpenJDK 21 and PySpark 4.0.1
on macOS in a separate virtual environment.

## Tools and Learning

Python, PySpark, Spark SQL, Java, Git and GitHub.
Used AI-assisted implementation guidance, executed and validated
the modules locally, and reviewed the generated results.

## Team Leadership

Verified Jyothsna's submission, uploaded it on her behalf through
a separate branch, created PR #1 and merged it into main.
Maintained the same verified baseline for all team members.

## Deliverables

integration.py
analytics.py
validate_analytics.py
analytics_checks.sql
16 analytics CSV reports
Execution logs and screenshots

## Limitations

Local Spark execution demonstrates the processing approach, not
production distributed-cluster performance. Payment amounts on the
line-level fact are non-additive because they belong to the order grain.
Incremental persistence and Parquet optimization are assigned to Shreya.
