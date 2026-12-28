# Data Quality Framework on Databricks with Spark

A small, config-driven data quality framework for an orders pipeline, built with PySpark and Delta Lake. It checks data **in motion** (while it arrives) and **at rest** (after it is stored), and deploys as one Databricks Asset Bundle.

The code is kept plain on purpose, so that you can read it from top to bottom. All data is made up.

**What it shows**

- Data quality rules in one JSON file, run by one generic engine
- Three actions for a bad record: **warn**, **quarantine**, **fail**
- A circuit breaker that stops a load when too many rows are invalid
- Streaming checks with Auto Loader, a watermark and `foreachBatch`
- Table constraints, a scan of stored data, `RESTORE` and reconciliation
- An audit table that records every rule result

---

## How data quality is done

The diagrams below are animated and use the same records as the demo.

### The whole picture

![Animated data flow: batch and streaming records pass through the quality engine to silver, quarantine and the audit table](docs/images/data_quality_overview.svg)

1. **Rules** live in one file, `conf/dq_rules.json`.
2. **Every record**, batch or streaming, goes through the same engine.
3. **Valid rows** go to silver. **Invalid rows** go to quarantine with the name of the rule they failed.
4. **Every rule result** is written to the audit table.
5. **Stored data** is checked again later.

### Data in motion: stop bad data before it lands

![Animated stream: seven events pass five quality gates and end in silver, quarantine or are removed](docs/images/data_in_motion.svg)

| Gate | Question it answers | In this demo |
|---|---|---|
| 1. Contract | What did the source agree to send? | a fixed order schema |
| 2. Read | Can the value be read? | a wrong value is kept in `rescued_data` |
| 3. Time and repeats | Is it a repeat, or too late? | 1-hour watermark |
| 4. Engine | Does it pass the rules? | the same rules as batch |
| 5. Watch | Is the stream itself healthy? | described only, not built |

### Data at rest: find and repair what got through

![Animated table: a bad write is rejected, a wrong update is found by a scan, the table is restored and the counts are reconciled](docs/images/data_at_rest.svg)

1. **Protect:** table constraints reject a negative amount or an empty order id.
2. **A mistake slips in:** no constraint covers status, so a wrong manual update is accepted.
3. **Scan:** the same rules run on the stored table and find the row.
4. **Repair:** `RESTORE TABLE` brings back the last good version.
5. **Reconcile:** bronze rows must equal silver rows plus quarantine rows.

---

## The job

Six tasks run from left to right.

```mermaid
flowchart LR
    T1["1. Setup<br/>tables and<br/>sample files"]:::s --> T2["2. Bronze<br/>load raw<br/>batch"]:::s
    T2 --> T3["3. Silver<br/>check the<br/>batches"]:::s
    T3 --> T4["4. In motion<br/>check the<br/>stream"]:::m
    T4 --> T5["5. At rest<br/>scan and<br/>repair"]:::r
    T5 --> T6["6. Validate<br/>actual vs<br/>expected"]:::g
    classDef s fill:#D6E4FF,stroke:#2F54EB,color:#000
    classDef m fill:#EDE7F6,stroke:#5E35B1,color:#000
    classDef r fill:#FCE4EC,stroke:#AD1457,color:#000
    classDef g fill:#D9F7BE,stroke:#389E0D,color:#000
```

## Project structure

```text
databricks-data-quality-framework/
├── databricks.yml                  bundle settings: catalog, schema, target
├── resources/
│   └── data_quality_demo_job.yml   the six-task job
├── conf/
│   └── dq_rules.json               all data quality rules
├── src/data_quality/
│   ├── engine.py                   check, split, audit, stop
│   ├── writers.py                  write silver and quarantine
│   └── schemas.py                  order columns
├── notebooks/                      the six steps (.ipynb), in order
├── tests/
│   └── test_dq_rules.py            checks the rules file, no Spark needed
├── docs/
│   ├── data_quality_concepts.md    the ideas, with interview answers
│   └── images/                     animated diagrams used in this README
└── .github/workflows/tests.yml     runs the tests on each push
```

**Read in this order:** `conf/dq_rules.json`, then `src/data_quality/engine.py`, then `writers.py`, then the notebooks from 01 to 06.

---

## Setup

### You need

- A Databricks workspace with **Unity Catalog** and **serverless compute**
- Permission to create a schema, volume and tables in a catalog
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) 1.0 or later (tested with 1.9.0)
- Python 3.10 or later, only to run the tests on your machine

### 1. Get the code

```bash
git clone <your-repository-url>
cd databricks-data-quality-framework
```

### 2. Sign in to your workspace

This opens your browser. No password or token is typed into the project.

```bash
databricks auth login --host https://<your-workspace-url> --profile my-workspace
```

### 3. Choose where the demo writes

The defaults are catalog `workspace` and schema `dq_demo`.

> **Warning:** the first task recreates the tables `customers`, `bronze_orders`, `silver_orders`, `quarantine_orders` and `dq_results_audit` in that schema, and clears the demo folders in its `landing` volume. Use a schema that nothing else uses.

To use other names, add this to the `validate`, `deploy` and `run` commands below:

```bash
--var="catalog=main" --var="schema=dq_sandbox"
```

### 4. Deploy and run

```bash
databricks bundle validate --target dev --profile my-workspace
databricks bundle deploy   --target dev --profile my-workspace
databricks bundle run data_quality_demo --target dev --profile my-workspace
```

The job takes a few minutes. You can also open it in the workspace under **Jobs & Pipelines**. In the `dev` target its name starts with `[dev <your-name>]`.

### 5. Run the tests (optional)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```

---

## What to observe

### Step 3: the batch

12 orders arrive. 6 go to silver and 6 go to quarantine.

| Order | Problem | Where it goes |
|---|---|---|
| O1, O6, O9, O10, O11 | none | silver |
| O2 | badly formed email (warn) | silver, recorded in audit |
| O3 | negative amount | quarantine: `order_amount_positive` |
| O4 | unknown customer C9 | quarantine: `customer_exists` |
| O5 | status LOST | quarantine: `order_status_allowed` |
| O7 (2 rows) | duplicate order id | quarantine: `order_id_unique` |
| O8 | amount missing | quarantine: `order_amount_positive` |

A second batch has 2 invalid rows out of 3 (67%, above the 60% limit). The run stops, and **none of its rows** reach silver.

### Step 4: data in motion

7 events arrive in two files.

| Event | Problem | What happens |
|---|---|---|
| S1, S3, S5 | none | silver |
| S3 sent twice | duplicate | second copy removed |
| S2 | negative amount | quarantine |
| S4 | amount is the text "abc" | quarantine, original value kept in `rescued_data` |
| S6 | 6 hours late | dropped by the watermark, no record |

### Step 5: data at rest

| Action | What happens |
|---|---|
| Write a negative amount, or an empty order id | rejected by table constraints |
| Set a status to LOST by hand | accepted, then found by the scan |
| Restore the table | the scan finds 0 invalid rows |
| Reconcile batch B1 | 12 bronze = 6 silver + 6 quarantine, 0 missing |

### Step 6: validation

The task prints one `PASS` or `FAIL` line for each of 9 checks, and fails the job if any check fails.

### Look at the tables yourself

Run these in the SQL editor. Change the names if you chose a different catalog or schema.

```sql
SELECT * FROM workspace.dq_demo.quarantine_orders ORDER BY batch_id, order_id;

SELECT run_id, rule_name, action, total_rows, failed_rows, check_status
FROM   workspace.dq_demo.dq_results_audit
WHERE  check_status = 'FAILED'
ORDER  BY checked_at;

DESCRIBE HISTORY workspace.dq_demo.silver_orders;
```

---

## Add or change a rule

Edit [conf/dq_rules.json](conf/dq_rules.json), run `pytest`, then deploy again.

| Rule type | Checks | Needs |
|---|---|---|
| `condition` | a SQL condition on each row | `condition` |
| `unique` | a key appears only once in the data being checked | `column` |
| `exists_in` | a key exists in a reference table of the same schema | `column`, `reference_table` |
| `min_rows` | the dataset has enough rows | `min_rows` |
| `freshness` | at least one record is recent | `column`, `max_age_hours` |

`action` is `warn`, `quarantine` or `fail`. A dataset rule (`min_rows`, `freshness`) can only warn or fail. Changing the sample data or the rules also changes the expected results in notebook 06.

## Before using this for real data

This is a learning project. These are the choices made to keep it readable:

- The engine counts failures one rule at a time. On large tables, count all rules in one pass.
- The stream writes to silver without first saving raw events in bronze.
- Events older than the watermark are dropped without a record.
- Silver only inserts new orders. Add an update step if orders can change.
- A replayed micro-batch can add a second set of audit lines.
- Quarantine batch ids come from the stream checkpoint. If you reset the checkpoint, make the ids unique in another way.
- Quarantine tables can hold personal data, so add access control and a retention period.

## Clean up

```bash
databricks bundle destroy --target dev --profile my-workspace
```

This removes the job and the deployed files. It does not remove the data. To remove that too, run `DROP SCHEMA workspace.dq_demo CASCADE` in the SQL editor, only if the schema holds nothing but this demo.

## Learn more

[Data quality concepts and interview answers](docs/data_quality_concepts.md)
