# Jyothsna — Day 05 execution evidence

These 14 original Windows screenshots were supplied by Jyothsna during her local execution on 24 December 2026. They document setup, troubleshooting and successful runs; files have been renamed only, with no alteration of image content.

| File | Evidence |
|---|---|
| [01_Java21_Configuration.webp](01_Java21_Configuration.webp) | Java 21 and JAVA_HOME configured. |
| [02_PySpark_Installation.webp](02_PySpark_Installation.webp) | PySpark 4.0.1 installed and imported successfully. |
| [03_Source_Dataset_Generation.webp](03_Source_Dataset_Generation.webp) | Reproducible generator and baseline/second-batch source counts. |
| [04_Source_Profiling.webp](04_Source_Profiling.webp) | Raw dataset counts, missing values and staging schemas from the initial run, before its export failure. |
| [05_Hadoop_Export_Error.webp](05_Hadoop_Export_Error.webp) | Native Windows Spark CSV writing failed because HADOOP_HOME/hadoop.home.dir were unset. |
| [06_Python_Worker_Timeout.webp](06_Python_Worker_Timeout.webp) | First Windows adapter attempt hit Python worker connection timeout. |
| [07_Python_Worker_Connection_Fix.webp](07_Python_Worker_Connection_Fix.webp) | Explicit interpreter environment variables and successful one-row Spark DataFrame smoke test. |
| [08_Baseline_A6_T06_Quality_Results.webp](08_Baseline_A6_T06_Quality_Results.webp) | Baseline conversion failures before/after, legitimate optional nulls and A6 severity counts. |
| [09_Baseline_Pipeline_Pass.webp](09_Baseline_Pipeline_Pass.webp) | A6, link exceptions, pre-integration revenue controls and successful pipeline completion in 74.66 seconds. |
| [10_Baseline_Independent_Tests.webp](10_Baseline_Independent_Tests.webp) | All baseline independent ingestion checks passed. |
| [11_Spark_SQL_Verification.webp](11_Spark_SQL_Verification.webp) | Independent Spark SQL controls, zero duplicate accepted line IDs, zero missing customer/product keys, 5,296 multiple-payment orders and typed schema. |
| [12_Second_Batch_A6_T06.webp](12_Second_Batch_A6_T06.webp) | Second-batch typed schema, zero accepted malformed conversions and 14 high-value warnings. |
| [13_Second_Batch_Pipeline_Pass.webp](13_Second_Batch_Pipeline_Pass.webp) | Second-batch link exceptions, revenue controls and successful completion in 48.06 seconds. |
| [14_Second_Batch_Independent_Tests.webp](14_Second_Batch_Independent_Tests.webp) | All second-batch tests passed; 3,992 new lines and one historical replay verified. |

GitHub contribution/PR evidence is pending because the team repository has not yet been shared.
