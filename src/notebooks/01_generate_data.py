# Databricks notebook source
# MAGIC %md ## 01 · Simulate source systems
# MAGIC Drops a new batch of **orders** (JSON, with some dirty rows + a few updates) and **products** (CSV) into the landing volume.

# COMMAND ----------
import json, random, uuid
from datetime import datetime, timedelta

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nse_etl")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
base = f"/Volumes/{catalog}/{schema}/landing"

# COMMAND ----------
random.seed()
products = [(f"P{i:03d}", n, c, p) for i, (n, c, p) in enumerate([
    ("Wireless Mouse","Electronics",799),("Mechanical Keyboard","Electronics",3499),("USB-C Hub","Electronics",1599),
    ("Notebook A5","Stationery",120),("Gel Pen Pack","Stationery",250),("Backpack","Accessories",1899),
    ("Water Bottle","Accessories",499),("Desk Lamp","Home",1299),("Yoga Mat","Fitness",899),("Dumbbell Set","Fitness",2999)], 1)]
dbutils.fs.mkdirs(f"{base}/products")
csv = "product_id,product_name,category,list_price\n" + "\n".join(",".join(map(str, p)) for p in products)
dbutils.fs.put(f"{base}/products/products.csv", csv, True)

# COMMAND ----------
batch = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
rows = []
for _ in range(2000):
    pid = random.choice(products)
    rows.append({
        "order_id": f"O{random.randint(1, 5000):06d}",          # repeated ids = updates/duplicates
        "customer_id": f"C{random.randint(1, 400):04d}",
        "product_id": pid[0],
        "quantity": random.randint(1, 5),
        "unit_price": pid[3],
        "status": random.choice(["placed","shipped","delivered","delivered","delivered","cancelled","returned"]),
        "order_ts": (datetime.utcnow() - timedelta(days=random.randint(0, 60), minutes=random.randint(0, 1440))).isoformat(),
        "updated_at": datetime.utcnow().isoformat(),
    })
# inject bad rows to exercise data-quality rules
rows += [
    {**rows[0], "order_id": ""}, {**rows[1], "quantity": -3}, {**rows[2], "unit_price": 0},
    {**rows[3], "status": "WEIRD"}, {**rows[4], "order_ts": "not-a-date"}, {**rows[5], "customer_id": None},
]
dbutils.fs.mkdirs(f"{base}/orders")
dbutils.fs.put(f"{base}/orders/orders_{batch}.json", "\n".join(json.dumps(r) for r in rows), True)
print(f"wrote {len(rows)} orders -> orders_{batch}.json")
