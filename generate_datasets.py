"""Reproducible synthetic QuickCart data; no real customer information."""
from pathlib import Path
import argparse
import csv
import random
import shutil
from datetime import date, timedelta
from decimal import Decimal

SEED = 20261225
COLUMNS = {
    "customers": ["customer_id","customer_name","email","city","customer_segment","registration_date"],
    "products": ["product_id","product_name","category","brand","list_price","active_flag"],
    "orders": ["order_line_id","order_id","order_date","customer_id","product_id","quantity","unit_price","discount","channel","city","order_status"],
    "payments": ["payment_id","order_id","payment_date","payment_method","payment_amount","payment_status"],
    "deliveries": ["delivery_id","order_id","dispatch_date","delivery_date","delivery_status","courier_partner"],
}
CITIES = ["Hyderabad","Bengaluru","Chennai","Mumbai","Pune","Delhi","Kolkata","Ahmedabad"]
CATEGORIES = {"Electronics":["Earbuds","Keyboard","Speaker","Power Bank"],"Fashion":["T-shirt","Shoes","Jacket","Backpack"],"Home":["Lamp","Bedsheet","Cookware","Storage Box"],"Grocery":["Rice","Tea","Oats","Coffee"],"Beauty":["Shampoo","Soap","Sunscreen","Moisturizer"],"Sports":["Yoga Mat","Football","Dumbbell","Water Bottle"]}
def money(x): return f"{Decimal(x):.2f}"
def write_csv(root,name,rows):
    with (root/f"{name}.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=COLUMNS[name]); w.writeheader(); w.writerows(rows)
def build_masters(rng):
    customers=[]
    for i in range(1,5001):
        customers.append(dict(customer_id=f"C{i:05}",customer_name=f"Customer {i:05}",
            email=f"customer{i:05}@example.org",city=rng.choice(CITIES),
            customer_segment=rng.choices(["REGULAR","PREMIUM","NEW"],[65,20,15])[0],
            registration_date=str(date(2023,1,1)+timedelta(days=rng.randrange(1250)))))
    products=[]
    for i in range(1,501):
        cat=rng.choice(list(CATEGORIES))
        unit=rng.randrange(80,2500) if cat!="Electronics" else rng.randrange(500,15000)
        products.append(dict(product_id=f"P{i:04}",product_name=f"{rng.choice(CATEGORIES[cat])} {i:04}",category=cat,
            brand=f"QuickBrand {rng.randrange(1,21):02}",list_price=money(unit),active_flag="1"))
    return customers,products
def build_batch(rng,n,batch,customers,products,start,days):
    lines=[]; payments=[]; deliveries=[]; order_num=0
    while len(lines)<n:
        order_num+=1
        oid=f"O{batch}{order_num:07}"
        c=rng.choice(customers); d=start+timedelta(days=rng.randrange(days))
        channel=rng.choices(["WEBSITE","MOBILE_APP"],[44,56])[0]
        status=rng.choices(["CONFIRMED","SHIPPED","DELIVERED"],[8,12,80])[0]
        line_n=min(n-len(lines),rng.choices([1,2,3,4],[24,42,24,10])[0])
        selected=rng.sample(products,line_n)
        total=Decimal("0")
        for p in selected:
            qty=rng.choices([1,2,3,4,5],[50,25,15,8,2])[0]
            price=Decimal(p["list_price"])
            discount=(price*qty*Decimal(rng.choice([0,0,5,10,15]))/100).quantize(Decimal(".01"))
            total+=qty*price-discount
            lines.append(dict(order_line_id=f"L{batch}{len(lines)+1:08}",order_id=oid,order_date=str(d),
                customer_id=c["customer_id"],product_id=p["product_id"],quantity=str(qty),unit_price=money(price),
                discount=money(discount),channel=channel,city=c["city"],order_status=status))
        # Multiple payment attempts are legitimate, but must NOT multiply sales.
        if rng.random()>.035:
            method=rng.choice(["UPI","CARD","NET_BANKING","COD","WALLET"])
            if rng.random()<.12:
                payments.append(dict(payment_id=f"PAY{batch}{len(payments)+1:08}",order_id=oid,payment_date=str(d),
                    payment_method=method,payment_amount=money(total),payment_status="FAILED"))
            payments.append(dict(payment_id=f"PAY{batch}{len(payments)+1:08}",order_id=oid,payment_date=str(d),
                payment_method=method,payment_amount=money(total),payment_status=rng.choices(["SUCCESS","PENDING","FAILED"],[92,5,3])[0]))
        # Missing delivery records and multiple delivery attempts are intentional.
        if rng.random()>.045:
            if status=="CONFIRMED":
                ds="PENDING"; dispatch=""; delivered=""
            elif status=="SHIPPED":
                ds="IN_TRANSIT"; dispatch=str(d+timedelta(days=1)); delivered=""
            else:
                ds="DELIVERED"; dispatch=str(d+timedelta(days=1)); delivered=str(d+timedelta(days=rng.randrange(2,9)))
            if ds=="DELIVERED" and rng.random()<.065:
                deliveries.append(dict(delivery_id=f"DEL{batch}{len(deliveries)+1:08}",order_id=oid,
                    dispatch_date=dispatch,delivery_date="",delivery_status="IN_TRANSIT",courier_partner="QuickShip"))
            deliveries.append(dict(delivery_id=f"DEL{batch}{len(deliveries)+1:08}",order_id=oid,
                dispatch_date=dispatch,delivery_date=delivered,delivery_status=ds,courier_partner=rng.choice(["QuickShip","ParcelGo","Swift Logistics"])))
    return lines,payments,deliveries

def inject(orders,customers,products,payments,deliveries):
    # Distinct intentional defects at known keys. Rows remain raw for T06/A6.
    orders[0]["quantity"]="three"
    orders[1]["order_date"]="2026-02-30"
    orders[2]["unit_price"]="bad"
    orders[3]["discount"]="9999999"
    orders[4]["customer_id"]="C99999"
    orders[5]["product_id"]="P9999"
    orders[6]["quantity"]="0"
    orders[7]["customer_id"]=""
    orders[8]["channel"]="FAX"
    orders[9]["order_date"]=date.fromisoformat(orders[9]["order_date"]).strftime("%d/%m/%Y")  # valid alternate format
    orders[10]["channel"]=" mobile_app " # valid formatting variation
    orders[11]["quantity"]="1.5"
    # Exact duplicated line, same business key and content; keep one copy.
    duplicate_line=dict(orders[20]); orders.append(duplicate_line)
    # Two conflicting statuses under same order: quarantine all its lines.
    pairs={}
    for row in orders[100:]:
        oid=row["order_id"]
        if oid in pairs:
            row["order_status"]="SHIPPED" if pairs[oid]["order_status"]!="SHIPPED" else "DELIVERED"
            conflict_order=oid; break
        pairs[oid]=row
    # high value is a warning (not a rejection).
    orders[50]["quantity"]="10"; orders[50]["unit_price"]="15000.00"; orders[50]["discount"]="0.00"
    # Valid formatting variation in masters; one invalid record per master.
    customers[1]["email"]=" CUSTOMER00002@EXAMPLE.ORG "
    customers[3]["registration_date"]="not-a-date"
    products[7]["list_price"]="-1"
    customers.append(dict(customers[10]))
    products.append(dict(products[10]))
    # Exact duplicate payment reference; a conflicting same-reference record.
    payments.append(dict(payments[10]))
    conflicting=dict(payments[11]); conflicting["payment_status"]="FAILED" if conflicting["payment_status"]!="FAILED" else "SUCCESS"
    payments.append(conflicting)
    payments[0]["payment_date"]="31/02/2026"
    payments[1]["payment_amount"]="bad"
    payments.append(dict(payment_id="PAY_ORPHAN",order_id="O_UNKNOWN",payment_date="2026-11-15",
                         payment_method="UPI",payment_amount="99.00",payment_status="SUCCESS"))
    # Reversed dates, invalid date and a valid orphan.
    deliveries[0]["dispatch_date"]="2026-11-20"; deliveries[0]["delivery_date"]="2026-11-19"; deliveries[0]["delivery_status"]="DELIVERED"
    deliveries[1]["dispatch_date"]="bad"; deliveries[1]["delivery_status"]="IN_TRANSIT"; deliveries[1]["delivery_date"]=""
    deliveries.append(dict(delivery_id="DEL_ORPHAN",order_id="O_UNKNOWN",dispatch_date="2026-11-15",
                          delivery_date="2026-11-16",delivery_status="DELIVERED",courier_partner="QuickShip"))
    return {"exact_duplicate_line":duplicate_line["order_line_id"],"conflicting_order":conflict_order,
            "high_value_line":orders[50]["order_line_id"],"duplicate_payment_ref":payments[10]["payment_id"],
            "conflicting_payment_ref":payments[11]["payment_id"]}

def main():
    import json
    p=argparse.ArgumentParser()
    p.add_argument("--output",type=Path,default=Path("input"))
    p.add_argument("--rows",type=int,default=100000)
    p.add_argument("--batch2-rows",type=int,default=4000)
    a=p.parse_args()
    if a.rows<200 or a.batch2_rows<1: p.error("Use at least 200 baseline lines and 1 second-batch line.")
    root=a.output; root.mkdir(parents=True,exist_ok=True); second=root/"batch2"; second.mkdir(exist_ok=True)
    rng=random.Random(SEED)
    customers,products=build_masters(rng)
    orders,payments,deliveries=build_batch(rng,a.rows,1,customers,products,date(2026,10,1),81)
    second_orders,second_payments,second_deliveries=build_batch(rng,a.batch2_rows,2,customers,products,date(2026,12,21),4)
    manifest=inject(orders,customers,products,payments,deliveries)
    stable_replay=next(row for row in orders[500:] if row["customer_id"] not in {"C00004"} and row["product_id"]!="P0008") if len(orders)>500 else orders[50]
    second_orders.append(dict(stable_replay)); manifest["batch2_replayed_line"]=stable_replay["order_line_id"]
    manifest["batch2_replayed_order_date"]=stable_replay["order_date"]
    base={"customers":customers,"products":products,"orders":orders,"payments":payments,"deliveries":deliveries}
    second_batch={"customers":customers,"products":products,"orders":second_orders,"payments":second_payments,"deliveries":second_deliveries}
    for name,rows in base.items(): write_csv(root,name,rows)
    for name,rows in second_batch.items(): write_csv(second,name,rows)
    manifest.update(seed=SEED,baseline_row_counts={k:len(v) for k,v in base.items()},batch2_row_counts={k:len(v) for k,v in second_batch.items()})
    (root/"injected_cases.json").write_text(json.dumps(manifest,indent=2)+"\n",encoding="utf-8")
    print(json.dumps(manifest,indent=2))

if __name__=="__main__": main()
