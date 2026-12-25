# Execution evidence

[Live Spark UI](04-spark-stages.png) shows the validation stages running against the
submitted Parquet snapshot. The three other browser screenshots show selected lines
from the actual saved logs, formatted for presentation. They are labelled as excerpts.

| Capture | Full output |
|---|---|
| [Incremental load and restart](01-restart.png) | [Load](../../Evidence/Shreya/pipeline.log) and [restart](../../Evidence/Shreya/restart.log) |
| [Performance and T08](02-investigation.png) | [Investigation](../../Evidence/Shreya/investigation.log) |
| [Reconciliation](03-validation.png) | [Validation](../../Evidence/Shreya/validation.log) |
