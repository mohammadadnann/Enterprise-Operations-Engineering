# Enterprise Operations Engineering

![CI](https://github.com/mohammadadnann/Enterprise-Operations-Engineering/actions/workflows/ci.yml/badge.svg)

An end to end data engineering project that follows one synthetic company across five operational systems. It ingests deliberately messy source data, cleans it through a Bronze, Silver and Gold design, and ends with tested business tables in Snowflake that show where orders, supplier deliveries, cash and inventory go wrong.

## The question

Operational problems rarely stay inside one department. A late supplier delivery affects production, a late shipment affects the customer, and both eventually show up in cash. This project connects those departments in one place so that a problem can be traced to where it started and the money behind it can be measured.

## Architecture

```mermaid
flowchart LR
    A["5 simulated source systems<br/>REST API, SFTP, S3, PostgreSQL"] --> B["Airflow<br/>daily ingestion"]
    B --> C["AWS S3<br/>raw landing"]
    A --> V["Databricks<br/>Unity Catalog volume"]
    V --> D["Databricks<br/>Bronze Delta tables"]
    D --> E["Databricks<br/>Silver Delta tables"]
    E --> F["AWS S3<br/>Silver Parquet"]
    F --> G["Snowflake<br/>Silver schema"]
    G --> H["dbt<br/>staging views and Gold tables"]
    H --> I["Monitoring script<br/>15 checks"]
    J["GitHub Actions<br/>dbt build and monitoring on every push"] -.-> H
```

## Stack

Python, SQL, Apache Airflow, AWS S3, PostgreSQL, Databricks (PySpark and Delta Lake), Snowflake, dbt Core, GitHub Actions.

## Source systems

The Charles River Accounting Dataset is a synthetic ERP dataset. I split its tables into five simulated source systems, each with its own delivery style.

| Domain | Simulated system | Format |
|---|---|---|
| Sales | REST API | JSON |
| Procurement | SFTP file drop | CSV and Excel |
| Inventory | S3 bucket | Parquet |
| Manufacturing | PostgreSQL database | Database tables |
| Finance | S3 bucket | CSV and Parquet |

## Data quality problems

I injected four known problems into the source files and recorded them in a manifest, so every fix could be checked against a known answer.

| Problem | Source | Records affected | How it is handled |
|---|---|---|---|
| Duplicate records | Purchase orders | 100 | Silver removes duplicates by primary key and saves every dropped row to an audit table for review |
| Malformed JSON | Sales orders | 3 | Bronze splits valid and broken lines and sends broken lines to a quarantine table |
| Late arriving data | Goods receipt lines | 50 | Loaded as a second batch, then flagged in Silver with an `is_late_arrival` column |
| Schema drift | Sales invoices | 500 | Loaded as a second batch, then Silver merges the two total columns into one |

## Layers

**Bronze** loads every source file into a Delta table and adds batch metadata. Each batch gets a stable id, so rerunning the notebook never loads the same data twice.

**Silver** casts date columns, applies the fixes above and removes duplicates. It also checks for negative values in key money columns and confirms that foreign keys exist in their parent tables. Every Silver table is reconciled against the rows that were dropped. In total there are 25 Silver tables.

**Gold** is built in Snowflake with dbt. Silver is exported to S3 as Parquet and loaded into Snowflake through a storage integration with an AWS IAM role, so no AWS keys are stored in Snowflake. dbt then builds 25 staging views and five business tables.

## Gold tables

| Table | Grain | Rows |
|---|---|---|
| `fct_order_fulfillment` | Sales order | 5,819 |
| `fct_supplier_delivery_performance` | Purchase order | 18,832 |
| `fct_revenue_invoice_reconciliation` | Invoice | 20,914 |
| `fct_customer_cash_position` | Customer | 211 |
| `fct_inventory_health` | Item | 266 |

## Key findings

- Of 5,819 sales orders, 4,307 (74%) were late against their requested delivery date, 1,222 were on time and 290 had not been delivered.
- Of 18,832 purchase orders, 15,572 (83%) were received late, 3,098 on time and 162 not yet received.
- Customers were invoiced £92.73 million and paid £87.90 million, which is 94.8%. The net gap is £4.83 million.
- Only 531 of 7,409 cash receipts carry an invoice reference, and all 531 match a real invoice. That links £1.41 million of cash directly to invoices, while £86.48 million of cash arrived with no invoice link.
- Of 266 items, 28 have no inventory policy and 11 have more material going out than coming in.

## Data caveats

I kept these visible in the model comments so nobody over reads the numbers.

- The invoice table only counts cash that is directly linked to an invoice. Its low reconciled figure reflects the missing links in the data, not customers who have not paid. The customer table is the reliable view of cash.
- The customer cash gap is not a true receivables balance, because unlinked cash cannot be matched to a specific invoice.
- Inventory movement is a net flow of received, produced, issued and shipped quantities. It is not stock on hand.
- `is_late_arrival` marks rows that arrived in the late batch, which is an ingestion fact. It does not mean a delivery was late. The business measures are `received_on_time` and `days_late`.
- The data is synthetic, so the findings describe this dataset and not a real company.

## Testing and monitoring

- dbt runs 12 tests on every build. These cover unique and not null keys on all five tables and a relationship test between suppliers and deliveries.
- `monitoring/monitor_gold.py` runs 15 checks on the Gold tables. They cover row counts, key quality, the late rate for orders and supplier deliveries, a money tie out between two tables and negative rates. It exits with an error code when a check fails.
- GitHub Actions runs `dbt build` and the monitoring script on every push and pull request. A failed check turns the run red.

## Repository structure

```
airflow/dags/                 Airflow DAG for daily raw ingestion
scripts/                      Numbered build scripts, from profiling to upload
notebooks/                    Databricks notebooks for Bronze and Silver
config/                       Source system configuration
enterprise_operations_dbt/    dbt project with staging models and Gold tables
monitoring/                   Gold layer monitoring script
ci/                           dbt profile used by the pipeline
.github/workflows/            GitHub Actions pipeline
```

## Running the Gold layer

Set the six Snowflake variables in a local `.env` file, which Git ignores.

```
SNOWFLAKE_ACCOUNT
SNOWFLAKE_USER
SNOWFLAKE_PASSWORD
SNOWFLAKE_ROLE
SNOWFLAKE_WAREHOUSE
SNOWFLAKE_DATABASE
```

Then build and check the Gold layer.

```
dotenv run -- dbt build --project-dir enterprise_operations_dbt --profiles-dir ci
python monitoring/monitor_gold.py
```

No credentials are stored in the repository. The pipeline reads the same variables from GitHub secrets.

## Next steps

- Add dbt source freshness once the Silver tables carry a load timestamp.
- Match unlinked cash receipts to invoices using customer and amount.
- Trigger the Databricks and dbt steps from Airflow, which currently handles raw ingestion only.

## Dataset

Charles River Accounting Dataset, a synthetic ERP dataset released under CC BY-SA 4.0.