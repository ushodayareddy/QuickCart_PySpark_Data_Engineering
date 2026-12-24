"""Run the ingestion stage. Example: python run_ingestion.py --input input --output outputs/batch1"""
import argparse
import csv
import json
import shutil
import tempfile
import time
from pathlib import Path
from pyspark.sql import functions as F
from ingestion import (make_spark,load_raw,process,source_profile,conversion_profile,KEYS,
                       DATE_COLS,NUM_COLS)

def csv_file(df,path):
    """Local handoff only: one named CSV suitable for shared ZIP/Excel.
    On a cluster, use returned DataFrames and distributed writers, not a single CSV."""
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    temp=Path(tempfile.mkdtemp(prefix=".spark_csv_",dir=path.parent))
    try:
        folder=temp/"parts"
        df.coalesce(1).write.mode("error").option("header",True).option("emptyValue","").csv(str(folder))
        files=list(folder.glob("part-*.csv"))
        if len(files)!=1: raise RuntimeError(f"Expected one CSV part, found {len(files)}")
        files[0].replace(path)
    finally:
        shutil.rmtree(temp)

def write_json(path,obj):
    path.write_text(json.dumps(obj,indent=2,default=str)+"\n",encoding="utf-8")

def run(spark,input_dir,output):
    started=time.perf_counter()
    output=Path(output)
    if output.exists() and any(output.iterdir()):
        raise FileExistsError(f"Output folder is not empty: {output}. Choose a new output folder.")
    output.mkdir(parents=True,exist_ok=True)
    raw={}; profiles={}
    for name in KEYS:
        raw[name]=load_raw(spark,input_dir,name).cache()
        profiles[name]=source_profile(raw[name],name)
        print(f"PROFILE {name}: source={profiles[name]['rows']}, malformed CSV={profiles[name]['malformed_csv']}, missing={profiles[name]['missing_by_column']}",flush=True)
        print(f"RAW SCHEMA {name}: {profiles[name]['raw_schema']}",flush=True)
    clean,rejected,staged,issues=process(raw)
    reconc=[]; conversions=[]; issue_parts=[]
    for name in KEYS:
        frame=staged[name]
        stat=frame.agg(F.count("*").alias("staged"),
                       F.sum(F.when(F.size("_rules")==0,1).otherwise(0)).alias("accepted"),
                       F.sum(F.when(F.size("_rules")>0,1).otherwise(0)).alias("rejected")).first().asDict()
        source=profiles[name]["rows"]; accepted=int(stat["accepted"] or 0); bad=int(stat["rejected"] or 0)
        if source!=stat["staged"] or source!=accepted+bad:
            raise AssertionError(f"Count reconciliation failed for {name}")
        if clean[name].groupBy(KEYS[name]).count().where("count > 1").limit(1).count():
            raise AssertionError(f"Duplicate business key in clean {name}")
        reconc.append((name,source,accepted,bad,round(100*accepted/source,4) if source else 0.0))
        profiles[name]["clean_schema"] = clean[name].schema.simpleString()
        profiles[name]["accepted"] = accepted; profiles[name]["rejected"] = bad
        print(f"RECONCILE {name}: {source} = {accepted} accepted + {bad} rejected; no duplicate accepted keys",flush=True)
        print(f"CLEAN SCHEMA {name}: {profiles[name]['clean_schema']}",flush=True)
        conversions.extend(conversion_profile(frame,clean[name],name))
        csv_file(clean[name],output/"clean"/f"{name}.csv")
        csv_file(rejected[name],output/"rejected"/f"{name}.csv")
        issue_parts.append(frame.select(F.lit(name).alias("dataset"),F.explode("_rules").alias("rule_id")))
    write_json(output/"profile.json",profiles)
    report=spark.createDataFrame(reconc,"dataset string, source_rows long, accepted_rows long, rejected_rows long, valid_pct double")
    csv_file(report,output/"reconciliation.csv")
    t06=spark.createDataFrame(conversions,"dataset string, field string, conversion_failures_before long, conversion_failures_after long, accepted_nulls_including_optional long")
    csv_file(t06,output/"t06_conversion_checks.csv")
    print("\nT06 - NONBLANK RAW VALUES THAT FAILED CONVERSION (before / accepted after)",flush=True)
    t06.orderBy("dataset","field").show(50,truncate=False)
    if t06.filter("conversion_failures_after > 0").count():raise AssertionError("T06 failed")
    issues=issues.cache()
    csv_file(issues,output/"quality_issues.csv")
    grouped=issues.groupBy("dataset","rule_id","severity").count().withColumnRenamed("count","distinct_record_keys")
    csv_file(grouped,output/"quality_issue_summary.csv")
    counts=issue_parts[0]
    for p in issue_parts[1:]:counts=counts.unionByName(p)
    csv_file(counts.groupBy("dataset","rule_id").count().withColumnRenamed("count","rejected_rows_with_rule"),
             output/"rejection_reason_counts.csv")
    a6=grouped.filter(F.col("rule_id").startswith("A6_"))
    print("\nA6 - ADVANCED DATA QUALITY (distinct record keys, not total rejected rows)",flush=True)
    a6.orderBy("rule_id").show(truncate=False)
    csv_file(a6,output/"a6_summary.csv")
    # Exception lists for the downstream engineer. Payments/deliveries are retained
    # whenever otherwise valid, even if no order matches this accepted batch.
    order_ids=clean["orders"].select("order_id").distinct()
    parts=[]
    for name in ["payments","deliveries"]:
        related=clean[name].select("order_id").distinct()
        parts += [order_ids.join(related,"order_id","left_anti").withColumn("exception_type",F.lit("MISSING_"+name.upper())),
                  related.join(order_ids,"order_id","left_anti").withColumn("exception_type",F.lit("UNMATCHED_"+name.upper()))]
    exceptions=parts[0]
    for part in parts[1:]:exceptions=exceptions.unionByName(part)
    csv_file(exceptions,output/"order_link_exceptions.csv")
    print("\nORDER-LEVEL LINK EXCEPTIONS (retained for downstream reconciliation)",flush=True)
    exc_summary=exceptions.groupBy("exception_type").count().cache()
    exc_summary.orderBy("exception_type").show(truncate=False)
    csv_file(exc_summary,output/"order_link_exception_summary.csv")
    # Independent pre-integration sales control total: no payment or delivery join.
    controls=clean["orders"].agg(F.count("*").alias("accepted_order_lines"),
               F.countDistinct("order_id").alias("distinct_orders"),
               F.sum(F.col("quantity")*F.col("unit_price")).alias("gross_amount"),
               F.sum("discount").alias("discount_amount"),
               F.sum(F.col("quantity")*F.col("unit_price")-F.col("discount")).alias("net_sales")).first().asDict()
    elapsed=round(time.perf_counter()-started,2)
    summary={"status":"PASS","source":str(input_dir),"counts":[dict(zip(report.columns,r)) for r in reconc],
             "pre_integration_sales_control":controls,"execution_seconds":elapsed,
             "quality_scope":"Valid sales control is based on accepted order-line facts only. Payment and delivery linkage is separate."}
    write_json(output/"summary.json",summary)
    print("\nPRE-INTEGRATION CONTROL TOTAL:",json.dumps(controls,default=str),flush=True)
    print(f"PASS: source-to-clean/rejected reconciliation; business-key uniqueness; T06 clean conversion check. {elapsed}s",flush=True)
    print(f"OUTPUT: {output.resolve()}",flush=True)
    for frame in list(raw.values())+list(staged.values())+[issues,exc_summary]:frame.unpersist()
    return summary

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,default=Path("input"))
    p.add_argument("--output",type=Path,default=Path("outputs/batch1"))
    p.add_argument("--master",default="local[2]")
    p.add_argument("--shuffle-partitions",type=int,default=8)
    a=p.parse_args()
    spark=make_spark(a.master,a.shuffle_partitions);spark.sparkContext.setLogLevel("ERROR")
    try:
        print("Spark version:",spark.version,flush=True)
        run(spark,a.input,a.output)
    finally:spark.stop()

if __name__=="__main__":main()
