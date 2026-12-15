import os
import sys

import snowflake.connector
from dotenv import load_dotenv

# Loading the Snowflake login from the local .env file, which Git ignores
load_dotenv()

G = "gold_gold"

# Each mart with its primary key and the row count it has today
MARTS = {
    "fct_order_fulfillment": ("sales_order_id", 5819),
    "fct_supplier_delivery_performance": ("purchase_order_id", 18832),
    "fct_revenue_invoice_reconciliation": ("sales_invoice_id", 20914),
    "fct_customer_cash_position": ("customer_id", 211),
    "fct_inventory_health": ("item_id", 266),
}

# Each check is a name, a query that returns one number, and a rule that number must pass
CHECKS = []

for mart, (key, min_rows) in MARTS.items():
    # Catching a load that dropped rows
    CHECKS.append((f"{mart} row count", f"select count(*) from {G}.{mart}", lambda v, m=min_rows: v >= m))
    # Counting rows minus distinct keys, which catches both duplicate and null keys
    CHECKS.append((f"{mart} key unique and not null", f"select count(*) - count(distinct {key}) from {G}.{mart}", lambda v: v == 0))

# Flagging a move of more than 5 points from the late rates we saw on Day 6
CHECKS.append((
    "late order rate near 0.74",
    f"select avg(iff(delivered_on_time = false, 1, 0)) from {G}.fct_order_fulfillment",
    lambda v: abs(v - 0.74) <= 0.05,
))
CHECKS.append((
    "late purchase order rate near 0.83",
    f"select avg(iff(received_on_time = false, 1, 0)) from {G}.fct_supplier_delivery_performance",
    lambda v: abs(v - 0.83) <= 0.05,
))

# Checking the invoice mart and the customer mart agree on total invoiced
CHECKS.append((
    "total invoiced matches across marts",
    f"""select abs(
        (select sum(grand_total) from {G}.fct_revenue_invoice_reconciliation)
        - (select sum(total_invoiced) from {G}.fct_customer_cash_position))""",
    lambda v: v < 0.01,
))

# Checking that no fulfillment rate went negative
CHECKS.append((
    "no negative order fulfillment rate",
    f"select count(*) from {G}.fct_order_fulfillment where fulfillment_rate < 0",
    lambda v: v == 0,
))
CHECKS.append((
    "no negative receipt fulfillment rate",
    f"select count(*) from {G}.fct_supplier_delivery_performance where receipt_fulfillment_rate < 0",
    lambda v: v == 0,
))

conn = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    password=os.environ["SNOWFLAKE_PASSWORD"],
    role=os.environ["SNOWFLAKE_ROLE"],
    warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
    database=os.environ["SNOWFLAKE_DATABASE"],
    enable_server_session_keep_alive_auto_detection=False,
)
cur = conn.cursor()

# Running every check and printing PASS or FAIL with the value found
failed = 0
for name, sql, rule in CHECKS:
    cur.execute(sql)
    value = float(cur.fetchone()[0])
    ok = rule(value)
    print("PASS" if ok else "FAIL", name, round(value, 4))
    failed += not ok

cur.close()
conn.close()

# Exiting with an error code when any check failed, so a pipeline can stop on it later
if failed:
    sys.exit(1)