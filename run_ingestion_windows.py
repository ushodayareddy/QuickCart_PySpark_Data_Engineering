"""Windows local-export adapter for the existing QuickCart PySpark pipeline.

Spark still does ingestion, validation, joins, Window checks, aggregation and
reconciliation. Only final named CSV serialization uses Python's standard
library to avoid Hadoop's Windows-native file permission helper.

For a modest local handoff, rows are streamed partition by partition to the
driver rather than collecting the full DataFrame. Use native distributed Spark
writing (original run_ingestion.py) for cluster-scale export.
"""
import csv
import os
import tempfile
from pathlib import Path


def csv_file_windows(df, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".quickcart_", suffix=".csv", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(df.columns)
            for row in df.toLocalIterator(prefetchPartitions=False):
                # Spark date and Decimal objects serialize as ISO dates and exact
                # decimals; None becomes an empty CSV field.
                writer.writerow(row)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def main():
    import run_ingestion
    print("WINDOWS LOCAL CSV EXPORT: Spark transformations unchanged; streaming final rows via Python CSV.", flush=True)
    run_ingestion.csv_file = csv_file_windows
    run_ingestion.main()


if __name__ == "__main__":
    main()
