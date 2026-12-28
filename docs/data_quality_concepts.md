# Data Quality: Interview Guide (Databricks and Spark)

Two questions, answered step by step:

1. **How do you ensure data quality?**
2. **How do you check data quality for data at rest and data in motion?**

This guide explains the concepts. The working code that shows them is described in the [project README](../README.md).

---

## Start with this 30-second answer

> "I treat data quality as **gates** in the pipeline. The rules live in one config file and one generic engine runs them. Every rule has an action: **warn**, **quarantine** or **fail**, and every result goes to an **audit table**. For data **in motion** I check while it arrives, so bad data does not land. For data **at rest** I protect the table with constraints, scan it on a schedule, reconcile the counts and repair what went wrong."

## What "good quality" means: six dimensions

| Dimension | Plain question | Orders example |
|---|---|---|
| Completeness | Is anything missing? | every order has an id; the batch is not empty |
| Uniqueness | Is anything repeated? | one row per order id |
| Validity | Is the value allowed? | amount is above 0; status is in the list |
| Consistency | Do tables agree? | every customer id exists in the customer table |
| Timeliness | Is it fresh? | there is an order from the last 24 hours |
| Accuracy | Does it match the truth? | counts and totals match the source system |

---

# Question 1: How do you ensure data quality?

## The step-by-step flow (say it in this order)

1. **Agree the rules** with the data owner: which columns matter, what is allowed, what happens on failure.
2. **Keep the rules in config**, not in code: `conf/dq_rules.json` is the single place to add, edit or remove a rule.
3. **Build one generic engine** (`src/data_quality/engine.py`) that reads the config and runs the checks.
4. **Call it from each pipeline**: the silver notebook asks for the rules of table `silver_orders`, layer `silver`.
5. **Act on the result**: publish good rows, set bad rows aside, or stop the run.
6. **Record every check**, pass or fail, in the `dq_results_audit` table.
7. **Alert, fix, replay**: tell the owner, correct the cause, load the corrected rows again.

```mermaid
flowchart LR
    BR[("Bronze<br/>raw orders")]:::data --> NB["Silver notebook"]:::eng
    NB -- "calls" --> ENG
    CFG["Rules file<br/>what to check"]:::cfg --> ENG["DQ engine<br/>how to check"]:::eng
    ENG --> GOOD[("Silver<br/>good rows")]:::good
    ENG --> BAD[("Quarantine<br/>bad rows + reason")]:::bad
    ENG --> AUD[("Audit table<br/>every rule result")]:::audit
    AUD --> ALERT["Alert / dashboard"]:::audit
    classDef cfg fill:#FFF3CD,stroke:#B8860B,color:#000
    classDef eng fill:#D6E4FF,stroke:#2F54EB,color:#000
    classDef data fill:#EDE7F6,stroke:#5E35B1,color:#000
    classDef good fill:#D9F7BE,stroke:#389E0D,color:#000
    classDef bad fill:#FFD6D6,stroke:#CF1322,color:#000
    classDef audit fill:#E0F7FA,stroke:#00838F,color:#000
```

## Why config plus a generic engine

- **One place to change rules.** Adding a rule is one new line in the config. The pipelines do not change.
- **One place for logic.** The engine changes only when you need a new *kind* of check.
- **Five kinds of check** cover most needs: a condition on a row, uniqueness, exists in another table, minimum row count, and freshness.
- **Reviewable.** The rules file sits in Git, so every change is visible and approved.
- **Reusable.** Batch, streaming and the scheduled scan call the same engine, so the rules never drift apart.

## What the engine does

```mermaid
flowchart TD
    A["1. Read the rules for the table and layer"]:::s --> B["2. Check every rule"]:::s
    B --> C["3. Separate good rows and bad rows"]:::s
    C --> D["4. Write one audit line per rule"]:::a
    D --> E{"5. Is a fail rule broken,<br/>or are too many rows bad?"}:::q
    E -- "yes" --> F["Stop: publish nothing"]:::bad
    E -- "no" --> G["Publish good rows,<br/>keep bad rows aside"]:::good
    classDef s fill:#D6E4FF,stroke:#2F54EB,color:#000
    classDef a fill:#E0F7FA,stroke:#00838F,color:#000
    classDef q fill:#FFF3CD,stroke:#B8860B,color:#000
    classDef bad fill:#FFD6D6,stroke:#CF1322,color:#000
    classDef good fill:#D9F7BE,stroke:#389E0D,color:#000
```

Two details interviewers like to hear:

- **"Unknown" counts as failed.** Is a missing amount greater than 0? The answer is neither yes nor no. Unless you treat it as a failure, the row is neither good nor bad and silently disappears.
- **Audit first, stop second.** The results are saved before the run is stopped, so a blocked run still shows why.

## Three actions: what happens to a bad row

| Action | What happens | Use it when | Orders example |
|---|---|---|---|
| **warn** | row is published, failure is recorded | minor issue the business can live with | badly formed email |
| **quarantine** | row goes to a side table with the reason | this row is unusable, others are fine | negative amount |
| **fail** | nothing is published, run stops | the whole load cannot be trusted | empty batch |

**Circuit breaker:** one more safety limit (60% in the demo). A few bad rows are a data problem. Most rows bad means the source or the code is broken, so the whole run stops. In production, apply the percentage only above a minimum row count, so one bad row in a tiny micro-batch does not stop a stream.

## Worked example: what happened on Databricks

Today's batch had 12 orders.

| Order | Problem | Result |
|---|---|---|
| O1, O6, O9, O10, O11 | none | silver |
| O2 | badly formed email (warn) | silver, recorded in audit |
| O3 | amount is -10 | quarantine: `order_amount_positive` |
| O4 | customer C9 does not exist | quarantine: `customer_exists` |
| O5 | status is LOST | quarantine: `order_status_allowed` |
| O7 (2 rows) | same order id twice | both quarantined: `order_id_unique` |
| O8 | amount is missing | quarantine: `order_amount_positive` |

- **6 rows in silver + 6 in quarantine = 12.** Nothing is lost.
- A second, broken batch had 2 bad rows out of 3 (67%, above the 60% limit). The run stopped and **0 rows** reached silver.
- The unique rule rejects **all copies**, because it cannot know which one is right. If the business says "latest wins", remove the older copy before the check.
- **Running again is safe.** Silver inserts only order ids it does not have yet, and quarantine replaces the rows of that batch.
- Silver in this demo only inserts. If an order can change later (placed, then shipped), the load must also update.

## Alert, fix, replay

1. **Alert** from the audit table: any failed rule in the last run, sent to the table owner.
2. **Look** at the quarantine table. Each row carries the names of the rules it failed.
3. **Fix the cause** at the source or in the code, not by editing silver by hand.
4. **Replay**: load the corrected rows as a new batch. The same rules check them again.
5. **Track the trend** of the pass rate per rule, to see whether quality is getting better or worse.

---

# Question 2: Data at rest and data in motion

## The idea in one picture

Think of drinking water. **In motion** is the filter on the pipe: it stops dirt while water flows. **At rest** is testing the water in the tank: it finds what got through, or what went bad later. You need both.

| | Data in motion | Data at rest |
|---|---|---|
| Meaning | records flowing in (Kafka, new files, micro-batches) | data already stored in tables |
| Goal | **prevent** bad data from landing | **detect and repair** bad data |
| When it runs | every time new data arrives | on a schedule, or after a change |
| Can see | the new records, plus a little remembered state | the whole table and its history |
| Typical checks | schema, types, values, duplicates, late data | rules on the full table, counts, freshness, drift |
| On a problem | quarantine, or stop the stream | alert, repair, restore, backfill |

"In motion" here means data being processed. Encrypting data while it travels is a security topic, not a quality check.

```mermaid
flowchart LR
    subgraph MOTION["Data in motion: prevent"]
        S["Source"]:::src --> P["Checks while<br/>data arrives"]:::m
    end
    P -- "good" --> SV[("Silver table")]:::good
    P -- "bad" --> Q[("Quarantine")]:::bad
    subgraph REST["Data at rest: detect and repair"]
        SV --> C["Constraints, scan,<br/>reconciliation, monitoring"]:::r
    end
    P --> AL["Audit and alerts"]:::audit
    C --> AL
    classDef src fill:#FFF3CD,stroke:#B8860B,color:#000
    classDef m fill:#D6E4FF,stroke:#2F54EB,color:#000
    classDef good fill:#D9F7BE,stroke:#389E0D,color:#000
    classDef bad fill:#FFD6D6,stroke:#CF1322,color:#000
    classDef r fill:#FCE4EC,stroke:#AD1457,color:#000
    classDef audit fill:#E0F7FA,stroke:#00838F,color:#000
    style MOTION fill:#F5F8FF,stroke:#2F54EB
    style REST fill:#FFF5F9,stroke:#AD1457
```

## Part A: Data in motion

### The flow, gate by gate

```mermaid
flowchart TD
    G1["Gate 1: agreement with the source<br/>columns, types, owner"]:::src --> G2["Gate 2: read and parse<br/>wrong values are kept, not lost"]:::m
    G2 --> G3["Gate 3: time and repeats<br/>remove duplicates, drop very late events"]:::m
    G3 --> G4["Gate 4: DQ engine on each micro-batch"]:::m
    G4 -- "good" --> SV[("Silver")]:::good
    G4 -- "bad" --> Q[("Quarantine")]:::bad
    G4 -. "gate 5: watch the stream" .-> AL["Alerts"]:::audit
    classDef src fill:#FFF3CD,stroke:#B8860B,color:#000
    classDef m fill:#D6E4FF,stroke:#2F54EB,color:#000
    classDef good fill:#D9F7BE,stroke:#389E0D,color:#000
    classDef bad fill:#FFD6D6,stroke:#CF1322,color:#000
    classDef audit fill:#E0F7FA,stroke:#00838F,color:#000
```

### Gate 1: agree a data contract

- Agree column names, types, required fields and an owner with the team that produces the data.
- For Kafka, use a **schema registry** with compatibility rules, so a breaking change is rejected before it is sent.
- A contract is cheaper than any check: the bad data is never produced.

### Gate 2: read without losing anything

- **Files:** Auto Loader reads only files it has not processed before.
- **Wrong type:** the column becomes empty and the original value is kept in a **rescued data column**. In the demo, the amount `"abc"` was kept there, and the rule on amount sent the row to quarantine.
- **Unexpected columns:** with a fixed schema and the rescued column switched on, they are kept there too. A row whose other values are fine still passes, so add a rule on the rescued column if you want to catch it. With schema inference instead, the default is to stop the stream once and continue with the new column after a restart.
- **Kafka:** parse the message against a schema and send messages that cannot be parsed to a **dead-letter table**, with the original text so they can be replayed.

### Gate 3: handle duplicates and late events

- A **watermark** says how late an event may arrive (1 hour in the demo). It also limits how much the stream has to remember.
- **Duplicates** that arrive within that window are removed by their order id. Older repeats are stopped by the insert-only load into silver.
- **Events older than the watermark are dropped**, and no quarantine record is written for them. Set the window to the real maximum delay.
- Because of this, keep the raw data, compare counts, and reload late events with a batch run.

### Gate 4: run the same rules on every micro-batch

- Spark hands each small batch of new records to one function, and that function calls the DQ engine.
- The same rules file is used as for batch, so there is one definition of "good".
- This function can run **more than once** for the same batch after a failure, so every write inside it must be safe to repeat. The audit log may get a second set of lines.
- If too many rows are bad, the run stops and the same batch is processed again after the fix.
- Freshness of one micro-batch says little about the whole table, so judge freshness with the scheduled scan too.

### Gate 5: watch the stream itself

- Records arriving **faster than they are processed** means the stream is falling behind.
- **No input** for longer than normal means the source may have stopped.
- A sudden **jump in quarantined rows** means something changed at the source.

### What the demo stream did

It was sent 7 events in two files.

| Event | Problem | What happened |
|---|---|---|
| S1, S3, S5 | none | silver |
| S3 sent twice | duplicate | second copy removed, no record |
| S2 | amount is -5 | quarantine |
| S4 | amount is the text "abc" | quarantine, original value kept |
| S6 | 6 hours late | dropped, no record |

**7 events = 3 in silver + 2 in quarantine + 1 duplicate + 1 too late.** Being able to explain this sum is a strong interview answer.

The demo reads files and writes straight to silver to stay short. In a production medallion design, the stream first saves the raw events in bronze.

## Part B: Data at rest

### The flow

```mermaid
flowchart LR
    A["1. Protect<br/>table constraints"]:::r --> B["2. Scan<br/>same rules on a schedule"]:::r
    B --> C["3. Reconcile<br/>counts must add up"]:::r
    C --> D["4. Monitor<br/>unusual patterns"]:::r
    D --> E{"Problem found?"}:::q
    E -- "yes" --> F["5. Repair<br/>fix, restore or reload"]:::bad
    E -- "no" --> G["Trusted data"]:::good
    classDef r fill:#FCE4EC,stroke:#AD1457,color:#000
    classDef q fill:#FFF3CD,stroke:#B8860B,color:#000
    classDef bad fill:#FFD6D6,stroke:#CF1322,color:#000
    classDef good fill:#D9F7BE,stroke:#389E0D,color:#000
```

Why check again if the data was already checked on the way in? Because of manual updates, backfills, other jobs writing to the table, a parent record deleted later, and rules added after the data was loaded.

### 1. Protect: table constraints

- **NOT NULL** and **CHECK** are **enforced** by Delta. A write that breaks them fails as a whole, whoever runs it.
- In the demo, setting an amount to -5 and setting an order id to empty were both **rejected**.
- **Primary key, foreign key and unique are informational only** in Databricks. They are not enforced, so you must test uniqueness yourself.
- Use constraints for the few hard rules that must never be broken. Use the engine for everything else.

### 2. Scan: the same rules on the stored table

- A scheduled job runs the rules file against the whole table, or against recent partitions when the table is very large.
- The scan **reports only**. It does not silently delete or move stored rows.
- In the demo, a manual update set one status to LOST. No constraint covers status, so the write was accepted, and the scan **found 1 bad row**.

### 3. Reconcile: did we lose or change anything?

- Every input row must be explained: **bronze = silver + quarantine** (plus known duplicates or rows already loaded earlier).
- In the demo: 12 = 6 + 6, so 0 rows are missing.
- Also compare row counts and money totals with the **source system**. This is how you check accuracy, which no rule on the row itself can prove.

### 4. Monitor: problems you wrote no rule for

| Databricks feature (Unity Catalog) | What it does | Good for |
|---|---|---|
| **Anomaly detection** (per schema) | learns each table's usual pattern and flags stale or incomplete tables | wide coverage without writing rules |
| **Data profiling** (per table, formerly Lakehouse Monitoring) | statistics and drift over time, with a dashboard | important tables: share of empty values, distributions |

Both only observe: they do not block or change data. Both are billed.

### 5. Repair: when bad data already landed

1. Pause the jobs that read the table.
2. Find when it started, using the table history and the audit table.
3. Repair the rows, or **restore** the table to the last good version. In the demo, restore brought the scan back to **0 bad rows**.
4. Know the limit of restore: it also removes good writes made after that version, and it works only while the old files still exist.
5. Reload what is needed from bronze and add a rule so it is caught next time.

---

# Databricks built-in options (mention these)

Your own engine shows design skill. Also say what the platform gives you.

- **Lakeflow pipeline expectations:** rules declared on a pipeline table. On a bad row they can keep it and count it (default), drop it, or fail the update. There is no built-in quarantine, so you build it with a flag column. Uniqueness and checks against other tables need a separate validation step.
- **DQX:** a Databricks Labs library with many ready-made checks and quarantine support, for batch and streaming. Labs projects have no formal support SLA.
- **Table constraints, anomaly detection and data profiling:** covered in Part B.

| Situation | Choose |
|---|---|
| Pipeline is built with Lakeflow Declarative Pipelines | expectations |
| Spark jobs or notebooks, many ready checks needed | DQX |
| Must also run outside Databricks, or has unusual rules | your own engine |
| Rules no writer may ever break | NOT NULL and CHECK constraints |
| Unknown problems: stale data, low volume, drift | anomaly detection and data profiling |

These work together. They are not alternatives to each other.

---

# Follow-up questions

**Where do checks go in the medallion layers?**
Bronze: keep everything, check only parsing and schema. Silver: row rules, duplicates, references. Gold: business totals and reconciliation.

**Why not fail the pipeline on any bad row?**
One bad record would block millions of good ones. Fail only when publishing would be worse than being late.

**How do you stop checks from slowing the pipeline?**
Check only new data, calculate many rule counts in one pass (the demo counts rule by rule to stay readable), and run full-table scans as a separate job.

**A child record arrives before its parent. What do you do?**
Quarantine it and replay after the parent loads, or load it against an "unknown" parent and correct it later.

**Who owns a failed rule?**
Every table has a named owner. The alert goes to that owner with the rule name and sample bad rows.

**How do you test the framework itself?**
Feed known bad rows and assert what lands in silver, quarantine and audit.

**What would you add for production?**
A check of the rules file before deployment, access control and retention on quarantine tables (they can hold personal data), an owner per rule, and batch ids that stay unique even if a stream checkpoint is reset.

---

# What was run

The batch, streaming and at-rest behaviour described here was run on Databricks serverless compute with the [project code](../README.md), and all 9 validation checks passed.

**Not run (described from documentation):** unexpected extra columns, Kafka and schema registry, stream monitoring alerts, Lakeflow expectations, DQX, anomaly detection and data profiling.

# Official references

- [Constraints](https://docs.databricks.com/aws/en/tables/constraints) and [clean and validate data](https://docs.databricks.com/aws/en/transform/validate)
- [Auto Loader schema and rescued data](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [foreachBatch](https://docs.databricks.com/aws/en/structured-streaming/foreach) and [watermarks](https://docs.databricks.com/aws/en/structured-streaming/watermarks)
- [Data quality monitoring](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-quality-monitoring/)
- [Pipeline expectations](https://docs.databricks.com/aws/en/ldp/expectations)
- [DQX documentation](https://databrickslabs.github.io/dqx/)
