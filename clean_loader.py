"""Downstream handoff: load the accepted CSVs with explicit typed schemas."""
from pathlib import Path
from pyspark.sql import types as T
from generate_datasets import COLUMNS

DATE_COLS={"registration_date","order_date","payment_date","dispatch_date","delivery_date"}
DECIMAL_COLS={"list_price","unit_price","discount","payment_amount"}
INT_COLS={"quantity","active_flag"}

def schema_for(name):
    def datatype(c):
        if c in DATE_COLS:return T.DateType()
        if c in DECIMAL_COLS:return T.DecimalType(18,2)
        if c in INT_COLS:return T.IntegerType()
        return T.StringType()
    return T.StructType([T.StructField(c,datatype(c),True) for c in COLUMNS[name]])

def load_clean(spark,clean_dir):
    """Pass outputs/batch1/clean (or outputs/batch2/clean) as clean_dir."""
    return {name:spark.read.schema(schema_for(name)).option("header",True)
            .option("enforceSchema",False).option("mode","FAILFAST")
            .option("dateFormat","yyyy-MM-dd").csv(str(Path(clean_dir)/f"{name}.csv"))
            for name in COLUMNS}
