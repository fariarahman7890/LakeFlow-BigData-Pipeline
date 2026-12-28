import csv
import json
import random
from collections import defaultdict
from datetime import date
from pathlib import Path

FIELDS=["event_id","day","customer_id","region","product","units","unit_price_cents"]
REGIONS=("North","South","East","West")
PRODUCTS=("Cloud","Analytics","Support")
def generate(path, rows=10000, seed=42):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    rng=random.Random(seed)
    with path.open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=FIELDS); writer.writeheader()
        for i in range(rows):
            writer.writerow(dict(event_id=f"E{i:08d}",day=f"2026-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",customer_id=f"C{rng.randint(1,1000):04d}",region=rng.choice(REGIONS),product=rng.choice(PRODUCTS),units=rng.randint(1,12) if i%97 else -1,unit_price_cents=rng.randint(1000,12000)))
    return path

def normalize(row):
    if not row["event_id"] or not row["customer_id"]: raise ValueError("missing identifier")
    day=date.fromisoformat(row["day"]).isoformat()
    if row["region"] not in REGIONS or row["product"] not in PRODUCTS: raise ValueError("invalid dimension")
    units=int(row["units"]); price=int(row["unit_price_cents"])
    if units<=0 or price<=0: raise ValueError("nonpositive value")
    return dict(row,day=day,units=units,unit_price_cents=price,revenue_cents=units*price)
def run_local(source, output):
    output=Path(output); output.mkdir(parents=True,exist_ok=True)
    totals=defaultdict(lambda:[0,0,0]); seen=set(); accepted=0; rejected=0; duplicates=0
    with Path(source).open(newline="") as f, (output/"rejected.csv").open("w",newline="") as bad:
        w=csv.writer(bad); w.writerow(["event_id","reason"])
        for row in csv.DictReader(f):
            try: item=normalize(row)
            except (ValueError,TypeError,KeyError) as err:
                rejected+=1; w.writerow([row.get("event_id"),str(err)]); continue
            if item["event_id"] in seen:
                duplicates+=1; w.writerow([item["event_id"],"duplicate valid event"]); continue
            seen.add(item["event_id"]); accepted+=1
            key=(item["day"][:7],item["region"],item["product"])
            totals[key][0]+=1; totals[key][1]+=item["units"]; totals[key][2]+=item["revenue_cents"]
    with (output/"monthly_kpis.csv").open("w",newline="") as f:
        w=csv.writer(f); w.writerow(["month","region","product","events","units","revenue_cents"])
        for key,vals in sorted(totals.items()): w.writerow([*key,*vals])
    manifest={"input_rows":accepted+rejected+duplicates,"accepted":accepted,"invalid":rejected,"duplicates":duplicates,"kpi_groups":len(totals),"revenue_cents":sum(x[2] for x in totals.values())}
    (output/"manifest.json").write_text(json.dumps(manifest,indent=2)+chr(10))
    return manifest
