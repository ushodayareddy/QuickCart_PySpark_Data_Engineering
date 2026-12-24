"""Independent CSV-output checks, using stdlib rather than the Spark transformation logic."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from generate_datasets import COLUMNS

KEYS={"customers":"customer_id","products":"product_id","orders":"order_line_id",
      "payments":"payment_id","deliveries":"delivery_id"}

def read(path):
    with Path(path).open(newline="",encoding="utf-8") as f:return list(csv.DictReader(f))

def valid_date(value):
    date.fromisoformat(value)

def check(label,cond):
    if not cond:raise AssertionError(label)
    print("PASS:",label)

def validate(input_dir,output,manifest_path=None,baseline=False,previous=None):
    raw={n:read(input_dir/f"{n}.csv") for n in KEYS}
    clean={n:read(output/"clean"/f"{n}.csv") for n in KEYS}
    rejected={n:read(output/"rejected"/f"{n}.csv") for n in KEYS}
    report={r["dataset"]:r for r in read(output/"reconciliation.csv")}
    profile=json.loads((output/"profile.json").read_text(encoding="utf-8"))
    summary=json.loads((output/"summary.json").read_text(encoding="utf-8"))
    for n,k in KEYS.items():
        check(f"{n}: source = clean + rejected, matches reports",len(raw[n])==len(clean[n])+len(rejected[n]) and
              int(report[n]["source_rows"])==len(raw[n]) and int(report[n]["accepted_rows"])==len(clean[n]) and
              int(report[n]["rejected_rows"])==len(rejected[n]) and profile[n]["rows"]==len(raw[n]))
        check(f"{n}: nonempty unique accepted business keys",all(r[k] for r in clean[n]) and len({r[k] for r in clean[n]})==len(clean[n]))
        source=Counter(tuple(r[c] for c in COLUMNS[n]) for r in raw[n])
        bad=Counter(tuple(r[c] for c in COLUMNS[n]) for r in rejected[n])
        check(f"{n}: rejection reasons and original raw values preserved",all(r["rejection_reason"] for r in rejected[n]) and
              all(v<=source[k] for k,v in bad.items()))
    customers={r["customer_id"]:r for r in clean["customers"]}
    products={r["product_id"]:r for r in clean["products"]}
    status_by_order=defaultdict(set)
    gross=Decimal("0"); discount=Decimal("0")
    for r in clean["orders"]:
        assert r["customer_id"] in customers and r["product_id"] in products and products[r["product_id"]]["active_flag"]=="1"
        valid_date(r["order_date"])
        qty=int(r["quantity"]); p=Decimal(r["unit_price"]); d=Decimal(r["discount"])
        assert qty>0 and p>0 and 0<=d<=qty*p
        assert r["channel"] in {"WEBSITE","MOBILE_APP"}
        status_by_order[r["order_id"]].add(r["order_status"])
        gross+=qty*p;discount+=d
    check("all accepted order lines: foreign keys, quantity, price, discount, dates and channel valid",True)
    check("A6 conflicting order status: none remains in clean facts",all(len(v)==1 for v in status_by_order.values()))
    for r in clean["customers"]:valid_date(r["registration_date"])
    for r in clean["payments"]:
        valid_date(r["payment_date"]);assert Decimal(r["payment_amount"])>=0
    for r in clean["products"]:assert Decimal(r["list_price"])>0 and r["active_flag"] in {"0","1"}
    for r in clean["deliveries"]:
        d1=r["dispatch_date"];d2=r["delivery_date"]
        if d1:valid_date(d1)
        if d2:valid_date(d2)
        if d1 and d2:assert date.fromisoformat(d2)>=date.fromisoformat(d1)
        if r["delivery_status"] in {"IN_TRANSIT","DELIVERED"}:assert d1
        if r["delivery_status"]=="DELIVERED":assert d2
    check("accepted master, payment and delivery values pass independent checks",True)
    expected=summary["pre_integration_sales_control"]
    check("pre-integration financial control independently reconciles",
          gross==Decimal(expected["gross_amount"]) and discount==Decimal(expected["discount_amount"])
          and gross-discount==Decimal(expected["net_sales"]) and len(clean["orders"])==expected["accepted_order_lines"]
          and len(status_by_order)==expected["distinct_orders"])
    conversions=read(output/"t06_conversion_checks.csv")
    check("T06 all accepted nonblank source conversions valid",all(int(r["conversion_failures_after"])==0 for r in conversions))
    # Independently reproduce order-ID anti-joins, verify no orphan dropped.
    orders=set(status_by_order)
    expected_exceptions=set()
    for n in ["payments","deliveries"]:
        rel={r["order_id"] for r in clean[n]}
        expected_exceptions|={(i,"MISSING_"+n.upper()) for i in orders-rel}
        expected_exceptions|={(i,"UNMATCHED_"+n.upper()) for i in rel-orders}
    actual={(r["order_id"],r["exception_type"]) for r in read(output/"order_link_exceptions.csv")}
    check("all missing/unmatched payment and delivery order links preserved",actual==expected_exceptions)
    if baseline:
        manifest=json.loads(manifest_path.read_text(encoding="utf-8"))
        issue={(r["rule_id"],r["record_key"]):r for r in read(output/"quality_issues.csv")}
        clean_lines={r["order_line_id"] for r in clean["orders"]}
        clean_payments={r["payment_id"] for r in clean["payments"]}
        duplicate=manifest["exact_duplicate_line"]
        check("exact duplicate order line retained once and extra row rejected",duplicate in clean_lines and
              sum(r["order_line_id"]==duplicate and "DUPLICATE_KEY" in r["rejection_reason"] for r in rejected["orders"])==1)
        conflict=manifest["conflicting_order"]
        check("A6_02 all affected order lines quarantined",not any(r["order_id"]==conflict for r in clean["orders"])
              and any(r["order_id"]==conflict and "A6_02" in r["rejection_reason"] for r in rejected["orders"]))
        dup=manifest["duplicate_payment_ref"]; con=manifest["conflicting_payment_ref"]
        check("A6_01 repeated payment references identified",("A6_01",dup) in issue and ("A6_01",con) in issue and
              dup in clean_payments and con not in clean_payments)
        check("A6_03 high value flagged but kept",("A6_03",manifest["high_value_line"]) in issue and
              manifest["high_value_line"] in clean_lines)
        check("A6_04 reversed delivery dates rejected",any("A6_04" in r["rejection_reason"] for r in rejected["deliveries"]))
        check("T06 malformed numeric/date samples found before correction",sum(int(r["conversion_failures_before"]) for r in conversions)>0
              and any("INVALID_QUANTITY" in r["rejection_reason"] for r in rejected["orders"]) and
              any("INVALID_DATE" in r["rejection_reason"] for r in rejected["orders"]))
        check("synthetic orphan payment and delivery deliberately preserved",
              ("O_UNKNOWN","UNMATCHED_PAYMENTS") in actual and ("O_UNKNOWN","UNMATCHED_DELIVERIES") in actual)
    if previous:
        old=read(previous/"clean"/"orders.csv")
        prior={r["order_line_id"]:r["order_date"] for r in old}
        overlap={r["order_line_id"] for r in clean["orders"]}&set(prior)
        watermark=max(prior.values())
        new=[r for r in clean["orders"] if r["order_date"]>watermark]
        check("second batch includes exactly one historical replay",len(overlap)==1)
        check("all new clean lines have dates after previous watermark",len(new)==len(clean["orders"])-1)
        print("Batch 2 handoff: accepted lines",len(clean["orders"]),"historical replay",len(overlap),
              "new lines after",watermark,len(new),"; downstream A2 persistence still to be implemented by Shreya.")
    print(f"ALL INDEPENDENT INGESTION CHECKS PASSED. Net sales control: {gross-discount}")

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",type=Path,default=Path("input"))
    p.add_argument("--output",type=Path,default=Path("outputs/batch1"))
    p.add_argument("--baseline",action="store_true",help="Check seeded baseline injection cases.")
    p.add_argument("--previous",type=Path,help="Compare second batch against baseline cleaned output.")
    a=p.parse_args()
    validate(a.input,a.output,a.input/"injected_cases.json",a.baseline,a.previous)

if __name__=="__main__":main()
