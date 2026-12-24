"""QuickCart PySpark ingestion and cleansing (Missions 1, 2; A6; T06).

Input files use explicit all-string staging schemas so malformed values remain auditable.
Clean DataFrames keep one row per business key, typed dates/amounts, and no helper columns.
"""
from functools import reduce
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame, Window, functions as F, types as T
from generate_datasets import COLUMNS

KEYS={"customers":"customer_id","products":"product_id","orders":"order_line_id",
      "payments":"payment_id","deliveries":"delivery_id"}
DATE_COLS={"customers":["registration_date"],"products":[],"orders":["order_date"],
           "payments":["payment_date"],"deliveries":["dispatch_date","delivery_date"]}
NUM_COLS={"customers":[],"products":["list_price"],"orders":["quantity","unit_price","discount"],
          "payments":["payment_amount"],"deliveries":[]}
CATEGORIES=["Electronics","Fashion","Home","Grocery","Beauty","Sports"]
AMOUNT="decimal(18,2)"
HIGH_VALUE=50000

RULE_NAMES={
 "MISSING_KEY":"Missing required business key","MALFORMED_CSV":"Malformed CSV record",
 "DUPLICATE_KEY":"Extra exact duplicate row","CONFLICTING_DUPLICATE_KEY":"Conflicting records for the same business key",
 "MISSING_REQUIRED":"Missing required field","INVALID_DATE":"Malformed or missing required date",
 "INVALID_QUANTITY":"Quantity is not a positive integer","INVALID_PRICE":"Price must be greater than zero",
 "INVALID_DISCOUNT":"Discount must be between zero and gross amount","INVALID_PAYMENT_AMOUNT":"Payment amount must be nonnegative",
 "INVALID_CATEGORY":"Unexpected category","INVALID_CHANNEL":"Unexpected channel",
 "INVALID_STATUS":"Unexpected status","INVALID_ACTIVE_FLAG":"Invalid active flag","INVALID_EMAIL":"Invalid email format",
 "INVALID_CUSTOMER_ID":"Customer absent from accepted master","INVALID_PRODUCT_ID":"Product absent from accepted master",
 "INACTIVE_PRODUCT":"Product is inactive",
 "A6_01":"Repeated payment reference (review payment reference history)",
 "A6_02":"Conflicting order statuses for the same order",
 "A6_03":"High net transaction value: greater than 50,000 (warning only)",
 "A6_04":"Delivery date earlier than dispatch date",
}
def make_spark(master="local[2]",shuffle_partitions=8):
    return (SparkSession.builder.appName("QuickCart Day05 Ingestion")
            .master(master).config("spark.sql.shuffle.partitions",str(shuffle_partitions))
            .config("spark.sql.session.timeZone","UTC").config("spark.sql.legacy.timeParserPolicy","CORRECTED")
            .config("spark.ui.enabled","false").getOrCreate())

def load_raw(spark,input_dir,name):
    # Explicit CSV schema; the first stage preserves all values as strings.
    # Input header order is validated by Spark instead of silently shifting fields.
    cols=COLUMNS[name]
    schema=T.StructType([T.StructField(c,T.StringType(),True) for c in cols]+[
        T.StructField("_corrupt_record",T.StringType(),True)])
    return (spark.read.schema(schema).option("header",True).option("enforceSchema",False)
            .option("mode","PERMISSIVE").option("columnNameOfCorruptRecord","_corrupt_record")
            .csv(str(Path(input_dir)/f"{name}.csv")))

def missing(c): return F.col(c).isNull() | (F.length(F.trim(F.col(c).cast("string")))==0)
def any_of(xs): return reduce(lambda a,b:a|b,xs,F.lit(False))
def required(cols): return any_of([missing(c) for c in cols])
def on(flag,rule): return F.when(F.coalesce(flag,F.lit(False)),F.lit(rule))
def parse_date(c):
    return F.coalesce(F.try_to_timestamp(F.col(c),F.lit("yyyy-MM-dd")),
                      F.try_to_timestamp(F.col(c),F.lit("dd/MM/yyyy"))).cast("date")
def key_col(name):
    return F.coalesce(F.col(KEYS[name]),F.lit("<MISSING>"))

def stage(raw,name):
    # Keep raw payload as JSON, including null fields, for rejected-record audit.
    # The full-row value is also our conservative duplicate comparison.
    cols=COLUMNS[name]
    payload=F.to_json(F.struct(*[F.col(c) for c in cols]),{"ignoreNullFields":"false"})
    df=raw.withColumn("_raw_json",payload).withColumn("_row_hash",F.sha2(F.col("_raw_json"),256))
    for c in cols:
        df=df.withColumn("_raw_"+c,F.col(c))
        df=df.withColumn(c,F.when(F.length(F.trim(F.col(c)))>0,F.trim(F.col(c))))
    for c in DATE_COLS[name]: df=df.withColumn(c,parse_date(c))
    for c in NUM_COLS[name]:
        typ="decimal(18,6)" if c=="quantity" else AMOUNT
        df=df.withColumn(c,F.expr(f"try_cast(`{c}` AS {typ})"))
    # Source values standardized only after raw capture.
    upper=[c for c in cols if c.endswith("_id") or c.endswith("_status") or c in {"channel","customer_segment","payment_method"}]
    for c in upper: df=df.withColumn(c,F.upper(F.col(c)))
    if "city" in cols: df=df.withColumn("city",F.initcap(F.col("city")))
    if name=="customers": df=df.withColumn("email",F.lower(F.col("email")))
    if name=="products":
        df=df.withColumn("category",F.initcap(F.col("category")))
        df=df.withColumn("active_flag",F.expr("try_cast(active_flag AS INT)"))
    # No arbitrary choice between conflicting business keys. Exact duplicates
    # retain one indistinguishable row; conflicting versions all rejected.
    key=KEYS[name]; w=Window.partitionBy(key)
    df=(df.withColumn("_key_count",F.count("*").over(w))
        .withColumn("_min_hash",F.min("_row_hash").over(w))
        .withColumn("_max_hash",F.max("_row_hash").over(w))
        .withColumn("_dup_rank",F.row_number().over(w.orderBy("_row_hash"))))
    return df

def base_rules(df,name):
    key=KEYS[name]
    rules=[on(missing(key),"MISSING_KEY"),on(F.col("_corrupt_record").isNotNull(),"MALFORMED_CSV"),
           on(~missing(key)&(F.col("_key_count")>1)&(F.col("_min_hash")!=F.col("_max_hash")),"CONFLICTING_DUPLICATE_KEY"),
           on(~missing(key)&(F.col("_key_count")>1)&(F.col("_min_hash")==F.col("_max_hash"))&(F.col("_dup_rank")>1),"DUPLICATE_KEY")]
    # Every supplied nonempty date must parse; some delivery dates are optional.
    date_bad=[~missing("_raw_"+c)&F.col(c).isNull() for c in DATE_COLS[name]]
    if name!="deliveries": date_bad += [F.col(c).isNull() for c in DATE_COLS[name]]
    if name=="customers":
        rules += [on(required(["customer_name","email","city","customer_segment"]),"MISSING_REQUIRED"),
                  on(~missing("email")&~F.col("email").rlike(r"^[^\s@]+@[^\s@]+\.[^\s@]+$"),"INVALID_EMAIL")]
    elif name=="products":
        rules += [on(required(["product_name","category","brand"]),"MISSING_REQUIRED"),
                  on(F.col("list_price").isNull()|(F.col("list_price")<=0),"INVALID_PRICE"),
                  on(~F.col("category").isin(CATEGORIES),"INVALID_CATEGORY"),
                  on(F.col("active_flag").isNull()|~F.col("active_flag").isin(0,1),"INVALID_ACTIVE_FLAG")]
    elif name=="orders":
        rules += [on(required(["order_id","customer_id","product_id"]),"MISSING_KEY"),
                  on(required(["channel","city","order_status"]),"MISSING_REQUIRED"),
                  on(F.col("quantity").isNull()|(F.col("quantity")<=0)|(F.col("quantity")!=F.floor("quantity"))|(F.col("quantity")>2147483647),"INVALID_QUANTITY"),
                  on(F.col("unit_price").isNull()|(F.col("unit_price")<=0),"INVALID_PRICE"),
                  on(F.col("discount").isNull()|(F.col("discount")<0)|(F.col("discount")>F.col("quantity")*F.col("unit_price")),"INVALID_DISCOUNT"),
                  on(~F.col("channel").isin("WEBSITE","MOBILE_APP"),"INVALID_CHANNEL"),
                  on(~F.col("order_status").isin("CONFIRMED","SHIPPED","DELIVERED"),"INVALID_STATUS"),
                  on(F.col("_known_customer").isNull()&~missing("customer_id"),"INVALID_CUSTOMER_ID"),
                  on(F.col("_known_product").isNull()&~missing("product_id"),"INVALID_PRODUCT_ID"),
                  on(F.col("_product_active")==0,"INACTIVE_PRODUCT"),
                  on(F.col("_conflict_status"),"A6_02")]
    elif name=="payments":
        rules += [on(required(["order_id"]),"MISSING_KEY"),
                  on(required(["payment_method","payment_status"]),"MISSING_REQUIRED"),
                  on(F.col("payment_amount").isNull()|(F.col("payment_amount")<0),"INVALID_PAYMENT_AMOUNT"),
                  on(~F.col("payment_status").isin("SUCCESS","PENDING","FAILED"),"INVALID_STATUS")]
    elif name=="deliveries":
        rules += [on(required(["order_id"]),"MISSING_KEY"),on(required(["delivery_status","courier_partner"]),"MISSING_REQUIRED"),
                  on(~F.col("delivery_status").isin("PENDING","IN_TRANSIT","DELIVERED"),"INVALID_STATUS"),
                  on(F.col("delivery_date").isNotNull()&F.col("dispatch_date").isNotNull()&
                     (F.col("delivery_date")<F.col("dispatch_date")),"A6_04")]
        date_bad += [F.col("delivery_status").isin("IN_TRANSIT","DELIVERED")&F.col("dispatch_date").isNull(),
                     (F.col("delivery_status")=="DELIVERED")&F.col("delivery_date").isNull()]
    rules.append(on(any_of(date_bad),"INVALID_DATE"))
    return df.withColumn("_rules",F.array_distinct(F.filter(F.array(*rules),lambda v:v.isNotNull())))

def split(df,name):
    cols=COLUMNS[name]
    clean=df.filter(F.size("_rules")==0)
    if name=="orders": clean=clean.withColumn("quantity",F.col("quantity").cast("int"))
    clean=clean.select(*cols)
    rejected=(df.filter(F.size("_rules")>0).select(
        *[F.col("_raw_"+c).alias(c) for c in cols],F.col("_corrupt_record"),
        F.concat_ws("|","_rules").alias("rejection_reason"),F.col("_raw_json").alias("raw_record_json")))
    return clean,rejected

def issue_rows(df,name):
    # Use distinct issue per key + rule, not a count of rejected rows.
    # Counts of actual rejected records are separately published.
    return (df.select(F.lit(name).alias("dataset"),key_col(name).alias("record_key"),
                      F.explode("_rules").alias("rule_id"))
            .withColumn("severity",F.lit("ERROR")))

def advanced(df,name):
    rows=[]
    if name=="payments":
        rows.append(df.filter(~missing("payment_id")&(F.col("_key_count")>1))
                    .select(F.lit(name).alias("dataset"),key_col(name).alias("record_key"),
                            F.lit("A6_01").alias("rule_id"),F.lit("WARNING").alias("severity")))
    if name=="orders":
        rows.append(df.filter((F.size("_rules")==0)&
                   (F.col("quantity")*F.col("unit_price")-F.col("discount")>HIGH_VALUE))
                    .select(F.lit(name).alias("dataset"),key_col(name).alias("record_key"),
                            F.lit("A6_03").alias("rule_id"),F.lit("WARNING").alias("severity")))
    return rows

def process(raw):
    """Team API: process five raw Spark DataFrames. Return clean/rejected/staged/issues.
    Payments/deliveries with structurally valid but unmatched order IDs are retained:
    later left joins and anti joins reconcile them, avoiding accidental data loss.
    """
    staged={}; clean={}; rejected={}
    for name in ["customers","products","payments","deliveries"]:
        staged[name]=base_rules(stage(raw[name],name),name).cache()
        clean[name],rejected[name]=split(staged[name],name)
    df=stage(raw["orders"],"orders")
    statuses=(df.filter(~missing("order_id")&~missing("order_status"))
              .groupBy("order_id").agg(F.countDistinct("order_status").alias("_status_count"))
              .filter(F.col("_status_count")>1).select("order_id",F.lit(True).alias("_conflict_status")))
    # Accepted master keys are unique. Left joins preserve the fact grain.
    df=(df.join(clean["customers"].select(F.col("customer_id").alias("_known_customer")),
                F.col("customer_id")==F.col("_known_customer"),"left")
        .join(clean["products"].select(F.col("product_id").alias("_known_product"),F.col("active_flag").alias("_product_active")),
              F.col("product_id")==F.col("_known_product"),"left")
        .join(statuses,"order_id","left"))
    staged["orders"]=base_rules(df,"orders").cache()
    clean["orders"],rejected["orders"]=split(staged["orders"],"orders")
    issue_parts=[]
    for name,frame in staged.items():
        issue_parts.append(issue_rows(frame,name));issue_parts.extend(advanced(frame,name))
    mapping=F.create_map(*[F.lit(x) for item in RULE_NAMES.items() for x in item])
    issues=(reduce(lambda a,b:a.unionByName(b),issue_parts).distinct()
            .withColumn("reason",mapping[F.col("rule_id")])
            .select("rule_id","record_key","severity","reason","dataset"))
    return clean,rejected,staged,issues

def source_profile(raw,name):
    cols=COLUMNS[name]
    result=raw.agg(F.count("*").alias("rows"),
                   *[F.sum(F.when(missing(c),1).otherwise(0)).alias(c) for c in cols],
                   F.sum(F.when(F.col("_corrupt_record").isNotNull(),1).otherwise(0)).alias("malformed_csv")).first().asDict()
    return {"rows":result.pop("rows"),"malformed_csv":result.pop("malformed_csv"),
            "missing_by_column":result,"raw_schema":raw.schema.simpleString()}

def conversion_profile(staged,clean,name):
    """T06: show source nonblank fields whose conversions failed; then validate accepted rows."""
    cols=DATE_COLS[name]+NUM_COLS[name]
    if not cols:return []
    before=staged.agg(*[F.sum(F.when(~missing("_raw_"+c)&F.col(c).isNull(),1).otherwise(0)).alias(c) for c in cols],
                      *[F.sum(F.when((F.size("_rules")==0)&~missing("_raw_"+c)&F.col(c).isNull(),1).otherwise(0)).alias("accepted_bad_"+c) for c in cols],
                      *[F.sum(F.when((F.size("_rules")==0)&F.col(c).isNull(),1).otherwise(0)).alias("accepted_null_"+c) for c in cols]).first().asDict()
    rows=[]
    for c in cols:
        # Optional delivery dates may be legitimately null: distinguish from conversion failures.
        bad_clean=before["accepted_bad_"+c] or 0
        rows.append((name,c,int(before[c] or 0),int(bad_clean),int(before["accepted_null_"+c] or 0)))
    return rows
